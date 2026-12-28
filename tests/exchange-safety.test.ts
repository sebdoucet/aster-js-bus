import { assert } from "chai";
import * as sinon from "sinon";
import {
    BUS_HEADER_FRONTEND_ONLY,
    BUS_HEADER_ORIGIN,
    BusSafetyEvent,
    DefaultMessageBus,
    IBusMessage,
    IBusMessageGuard,
    IBusTransport,
    MemoryBusHub,
    MemoryBusTransport
} from "../src";

async function flushTicks(count = 6): Promise<void> {
    for (let i = 0; i < count; i++) {
        await new Promise(resolve => setTimeout(resolve, 0));
    }
}

describe("@aster-js/bus — Exchange Safety & Flow Control (BUS-002)", () => {
    it("Should isolate per-partition bounded queues and auto-disconnect flooding partition on threshold while sibling partitions keep delivering", async () => {
        const bus = new DefaultMessageBus();
        const events: BusSafetyEvent[] = [];

        bus.declareExchange("sandbox.signals", "pattern", {
            partitionBy: msg => (msg.payload as { sessionId: string }).sessionId,
            queue: {
                maxSize: 8,
                disconnectThreshold: 5,
                maxBatchPerTick: 2
            },
            onSafetyEvent: ev => events.push(ev)
        });

        const receivedA: string[] = [];
        const receivedB: string[] = [];

        bus.subscribe<{ sessionId: string; text: string }>("sandbox.signals", /^sandbox\.signal\./, msg => {
            if (msg.payload.sessionId === "sess-a") receivedA.push(msg.payload.text);
            if (msg.payload.sessionId === "sess-b") receivedB.push(msg.payload.text);
        });

        // Flood sess-a synchronously with unique counter payloads to defeat dedupe and cross threshold (5)
        for (let i = 1; i <= 10; i++) {
            await bus.publish("sandbox.signals", "sandbox.signal.notify", { sessionId: "sess-a", text: `spam-${i}` });
        }

        // Send legitimate messages to sibling partition sess-b
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { sessionId: "sess-b", text: "ok-1" });
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { sessionId: "sess-b", text: "ok-2" });

        await flushTicks(8);

        // sess-a tripped threshold before drain -> flushed backlog, 0 delivered, marked disconnected
        assert.equal(receivedA.length, 0);
        assert.deepEqual(receivedB, ["ok-1", "ok-2"]);

        const snap = bus.safety.getSnapshot("sandbox.signals")!;
        const partA = snap.partitions.find(p => p.partitionId === "sess-a")!;
        assert.isTrue(partA.disconnected);
        assert.equal(partA.disconnectReason, "queue_threshold_exceeded");
        assert.isTrue(events.some(e => e.kind === "disconnected" && e.partitionId === "sess-a"));

        // Further messages to sess-a are ignored at O(1)
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { sessionId: "sess-a", text: "still-blocked" });
        await flushTicks(4);
        assert.equal(receivedA.length, 0);

        // Explicit reconnect restores delivery
        bus.safety.reconnectPartition("sandbox.signals", "sess-a");
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { sessionId: "sess-a", text: "after-reconnect" });
        await flushTicks(6);
        assert.deepEqual(receivedA, ["after-reconnect"]);

        bus[Symbol.dispose]();
    });

    it("Should support exchange kill switch without disrupting sibling exchanges on a shared transport", async () => {
        const hub = new MemoryBusHub();
        const sender = new DefaultMessageBus("sender");
        const receiver = new DefaultMessageBus("receiver");

        const senderTransport = new MemoryBusTransport(hub);
        const receiverTransport = new MemoryBusTransport(hub);

        sender.declareExchange("shell.events", "pattern");
        sender.declareExchange("sandbox.signals", "pattern");
        sender.bindTransport("shell.events", senderTransport, { direction: "outbound" });
        sender.bindTransport("sandbox.signals", senderTransport, { direction: "outbound" });

        receiver.declareExchange("shell.events", "pattern");
        receiver.declareExchange("sandbox.signals", "pattern", {
            queue: { maxSize: 16 }
        });
        receiver.bindTransport("shell.events", receiverTransport, { direction: "inbound" });
        receiver.bindTransport("sandbox.signals", receiverTransport, { direction: "inbound" });

        const shellReceived: string[] = [];
        const signalsReceived: string[] = [];

        receiver.subscribe<string>("shell.events", /^workspace\./, msg => { shellReceived.push(msg.payload); });
        receiver.subscribe<string>("sandbox.signals", /^sandbox\.signal\./, msg => { signalsReceived.push(msg.payload); });

        // Kill sandbox.signals on receiver
        receiver.safety.killExchange("sandbox.signals", "emergency_stop");
        assert.isTrue(receiver.safety.isExchangeKilled("sandbox.signals"));

        await sender.publish("sandbox.signals", "sandbox.signal.notify", "dropped-1");
        await sender.publish("shell.events", "workspace.updated", "kept-1");
        await flushTicks(6);

        assert.deepEqual(signalsReceived, []);
        assert.deepEqual(shellReceived, ["kept-1"]);

        // Resume sandbox.signals
        receiver.safety.resumeExchange("sandbox.signals");
        assert.isFalse(receiver.safety.isExchangeKilled("sandbox.signals"));

        await sender.publish("sandbox.signals", "sandbox.signal.notify", "accepted-after-resume");
        await flushTicks(6);

        assert.deepEqual(signalsReceived, ["accepted-after-resume"]);

        sender[Symbol.dispose]();
        receiver[Symbol.dispose]();
    });

    it("Should pause and resume dedicated transports when disconnectTransportOnKill is true", () => {
        const bus = new DefaultMessageBus();
        let paused = false;
        const dedicatedTransport: IBusTransport = {
            id: "dedicated-1",
            kind: "custom",
            start: () => { },
            send: () => { },
            pause: () => { paused = true; },
            resume: () => { paused = false; },
            [Symbol.dispose]: () => { }
        };

        bus.declareExchange("isolated.feed", "pattern", { queue: { maxSize: 8 } });
        bus.bindTransport("isolated.feed", dedicatedTransport, {
            direction: "inbound",
            disconnectTransportOnKill: true
        });

        bus.safety.killExchange("isolated.feed");
        assert.isTrue(paused);

        bus.safety.resumeExchange("isolated.feed");
        assert.isFalse(paused);

        bus[Symbol.dispose]();
    });

    it("Should enforce ordered authorization guards and apply message sanitization", async () => {
        const bus = new DefaultMessageBus();
        const drops: BusSafetyEvent[] = [];

        const whitelistGuard: IBusMessageGuard = {
            name: "whitelist",
            order: 10,
            evaluate: msg => msg.routingKey === "sandbox.signal.notify"
                ? { allowed: true }
                : { allowed: false, code: "forbidden_type", reason: "Not whitelisted" }
        };

        const sanitizeGuard: IBusMessageGuard = {
            name: "sanitize",
            order: 20,
            evaluate: msg => ({
                allowed: true,
                transformedMessage: {
                    ...msg,
                    payload: String(msg.payload).replace(/<[^>]+>/g, "").trim()
                }
            })
        };

        bus.declareExchange("sandbox.signals", "pattern", {
            guards: [sanitizeGuard, whitelistGuard], // Intentionally out of order to verify sorting by order
            onSafetyEvent: ev => { if (ev.kind === "dropped") drops.push(ev); }
        });

        const received: string[] = [];
        bus.subscribe<string>("sandbox.signals", /.*/, msg => { received.push(msg.payload); });

        await bus.publish("sandbox.signals", "sandbox.signal.forbidden", "nope");
        await bus.publish("sandbox.signals", "sandbox.signal.notify", "  <b>Hello</b>  ");
        await flushTicks(4);

        assert.deepEqual(received, ["Hello"]);
        assert.equal(drops.length, 1);
        assert.equal(drops[0].reason, "guard_denied");
        assert.equal(drops[0].guardName, "whitelist");

        bus[Symbol.dispose]();
    });

    it("Should enforce latches (with allowWhileLatched without unlocking), auto-latch on burst, and muting", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("sandbox.signals", "pattern", {
            partitionBy: msg => (msg.payload as { s: string }).s,
            latches: [
                {
                    matchers: ["sandbox.signal.attention"],
                    latchAfterCount: 1,
                    allowWhileLatched: msg => Boolean((msg.payload as { clear?: boolean }).clear)
                },
                {
                    matchers: ["sandbox.signal.notify"],
                    latchAfterCount: 2
                }
            ]
        });

        const received: Array<{ key: string; msg: string; clear?: boolean }> = [];
        bus.subscribe<{ s: string; msg: string; clear?: boolean }>("sandbox.signals", /^sandbox\.signal\./, m => {
            received.push({ key: m.routingKey, msg: m.payload.msg, clear: m.payload.clear });
        });

        // 1. Attention latches immediately after 1st emission
        await bus.publish("sandbox.signals", "sandbox.signal.attention", { s: "s1", msg: "need input 1" });
        await bus.publish("sandbox.signals", "sandbox.signal.attention", { s: "s1", msg: "need input 2 (blocked)" });
        // Clear passes through WITHOUT unlocking latch
        await bus.publish("sandbox.signals", "sandbox.signal.attention", { s: "s1", msg: "clearing", clear: true });
        await bus.publish("sandbox.signals", "sandbox.signal.attention", { s: "s1", msg: "still blocked after clear" });
        await flushTicks(4);

        assert.deepEqual(
            received.filter(r => r.key === "sandbox.signal.attention").map(r => r.msg),
            ["need input 1", "clearing"]
        );

        // Unlock latch -> next emission goes through
        bus.safety.unlockLatch("sandbox.signals", "s1", "sandbox.signal.attention");
        await bus.publish("sandbox.signals", "sandbox.signal.attention", { s: "s1", msg: "after unlock" });
        await flushTicks(4);

        assert.deepEqual(
            received.filter(r => r.key === "sandbox.signal.attention").map(r => r.msg),
            ["need input 1", "clearing", "after unlock"]
        );

        // 2. Notify auto-latches after 2 emissions
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s1", msg: "n1" });
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s1", msg: "n2" });
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s1", msg: "n3-blocked" });
        await flushTicks(4);

        assert.deepEqual(
            received.filter(r => r.key === "sandbox.signal.notify").map(r => r.msg),
            ["n1", "n2"]
        );

        // 3. Muting suppresses delivery
        bus.safety.unlockLatch("sandbox.signals", "s1");
        bus.safety.mutePartition("sandbox.signals", "s1", true);
        await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s1", msg: "muted" });
        await flushTicks(4);
        assert.equal(received.filter(r => r.msg === "muted").length, 0);

        bus[Symbol.dispose]();
    });

    it("Should enforce token-bucket rate limits, coalesce-latest throttling, content dedupe, and violation auto-disconnect", async () => {
        const clock = sinon.useFakeTimers({ now: 1_000_000 });
        try {
            const bus = new DefaultMessageBus();
            bus.declareExchange("sandbox.signals", "pattern", {
                partitionBy: msg => (msg.payload as { s: string }).s,
                queue: {
                    maxSize: 32,
                    disconnectThreshold: 32,
                    maxViolationsBeforeDisconnect: 3,
                    violationWindowMs: 30_000
                },
                rateLimit: {
                    maxPerWindow: 2,
                    windowMs: 10_000,
                    burst: 2,
                    perKey: [
                        {
                            matcher: "sandbox.signal.progress",
                            maxPerWindow: 20,
                            windowMs: 60_000,
                            minIntervalMs: 2_000,
                            throttleMode: "coalesce-latest"
                        }
                    ]
                },
                contentDedupe: { windowMs: 5_000 }
            });

            const received: Array<{ key: string; val: string }> = [];
            bus.subscribe<{ s: string; val: string }>("sandbox.signals", /^sandbox\.signal\./, msg => {
                received.push({ key: msg.routingKey, val: msg.payload.val });
            });

            // 1. Coalesce-latest on progress (s-prog)
            await bus.publish("sandbox.signals", "sandbox.signal.progress", { s: "s-prog", val: "10%" });
            await clock.tickAsync(10);
            await bus.publish("sandbox.signals", "sandbox.signal.progress", { s: "s-prog", val: "40%" });
            await bus.publish("sandbox.signals", "sandbox.signal.progress", { s: "s-prog", val: "70%" });
            await bus.publish("sandbox.signals", "sandbox.signal.progress", { s: "s-prog", val: "100%" });
            await clock.tickAsync(50);

            assert.deepEqual(
                received.filter(r => r.key === "sandbox.signal.progress").map(r => r.val),
                ["10%"]
            );

            // After 2000ms minInterval, only the latest ("100%") is delivered
            await clock.tickAsync(2_100);
            assert.deepEqual(
                received.filter(r => r.key === "sandbox.signal.progress").map(r => r.val),
                ["10%", "100%"]
            );

            // 2. Content deduplication within 5000ms (s-dedupe)
            await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s-dedupe", val: "same" });
            await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s-dedupe", val: "same" });
            await clock.tickAsync(50);
            assert.equal(received.filter(r => r.val === "same").length, 1);

            // 3. Rate limit + violation auto-disconnect (s-spam)
            // Burst = 2 allowed; next 3 unique messages trigger 3 rate_limited violations -> auto-disconnect
            for (let i = 1; i <= 5; i++) {
                await bus.publish("sandbox.signals", "sandbox.signal.notify", { s: "s-spam", val: `c-${i}` });
            }
            await clock.tickAsync(50);

            const spamReceived = received.filter(r => r.val.startsWith("c-")).map(r => r.val);
            assert.deepEqual(spamReceived, ["c-1", "c-2"]);

            const snap = bus.safety.getSnapshot("sandbox.signals")!;
            const spamPart = snap.partitions.find(p => p.partitionId === "s-spam")!;
            assert.isTrue(spamPart.disconnected);
            assert.equal(spamPart.disconnectReason, "violations_threshold_exceeded");

            bus[Symbol.dispose]();
        } finally {
            clock.restore();
        }
    });

    it("Should evict least-recently-used idle partitions when maxPartitions is exceeded", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("sandbox.signals", "pattern", {
            partitionBy: msg => String(msg.payload),
            queue: { maxSize: 4, maxPartitions: 3 }
        });

        for (let i = 1; i <= 5; i++) {
            await bus.publish("sandbox.signals", "sandbox.signal.notify", `p-${i}`);
            await flushTicks(3);
        }

        const snap = bus.safety.getSnapshot("sandbox.signals")!;
        assert.isAtMost(snap.partitions.length, 3);
        assert.isDefined(snap.partitions.find(p => p.partitionId === "p-5"));

        bus[Symbol.dispose]();
    });

    it("Should ban terminal-originated and frontendOnly messages from outbound transport forwarding", async () => {
        const hub = new MemoryBusHub();
        const busA = new DefaultMessageBus("browser-a");
        const busB = new DefaultMessageBus("backend-b");

        const transportA = new MemoryBusTransport(hub);
        const transportB = new MemoryBusTransport(hub);

        busA.declareExchange("shell.events", "pattern");
        busA.declareExchange("sandbox.signals", "pattern", { frontendOnly: true });
        busA.bindTransport("shell.events", transportA, { direction: "duplex" });
        busA.bindTransport("sandbox.signals", transportA, { direction: "duplex" });

        busB.declareExchange("shell.events", "pattern");
        busB.declareExchange("sandbox.signals", "pattern");
        busB.bindTransport("shell.events", transportB, { direction: "duplex" });
        busB.bindTransport("sandbox.signals", transportB, { direction: "duplex" });

        const localReceived: IBusMessage[] = [];
        const remoteReceived: IBusMessage[] = [];

        busA.subscribe("sandbox.signals", /.*/, msg => { localReceived.push(msg); });
        busB.subscribe("shell.events", /.*/, msg => { remoteReceived.push(msg); });
        busB.subscribe("sandbox.signals", /.*/, msg => { remoteReceived.push(msg); });

        // 1. frontendOnly exchange delivers locally with x-luna-frontend-only=true, never forwards outbound
        await busA.publish("sandbox.signals", "sandbox.signal.notify", { ok: true });
        // 2. Terminal-origin-flagged message on shell.events is banned from outbound transport forwarding
        await busA.publish("shell.events", "workspace.config.updated", { spoof: true }, {
            headers: { [BUS_HEADER_ORIGIN]: "terminal" }
        });
        // 3. Normal non-terminal message on shell.events still forwards outbound normally
        await busA.publish("shell.events", "workspace.config.updated", { legitimate: true });

        await flushTicks(6);

        assert.equal(localReceived.length, 1);
        assert.isTrue(localReceived[0].headers[BUS_HEADER_FRONTEND_ONLY] === true);
        assert.equal(remoteReceived.length, 1);
        assert.deepEqual(remoteReceived[0].payload, { legitimate: true });

        busA[Symbol.dispose]();
        busB[Symbol.dispose]();
    });

    it("Should detect 3 rejections within 120s per partition and reset on clearRejections or window expiry", async () => {
        const clock = sinon.useFakeTimers({ now: 2_000_000 });
        try {
            const bus = new DefaultMessageBus();
            const bursts: BusSafetyEvent[] = [];

            bus.declareExchange("sandbox.signals", "pattern", {
                rejections: [
                    { matchers: ["sandbox.signal.workitem.propose"], burstThreshold: 3, windowMs: 120_000 }
                ],
                onSafetyEvent: ev => {
                    if (ev.kind === "rejection_burst") bursts.push(ev);
                }
            });

            const r1 = bus.safety.recordRejection("sandbox.signals", "ws1:s1", "sandbox.signal.workitem.propose");
            assert.isFalse(r1.burstDetected);
            assert.equal(r1.countInWindow, 1);

            await clock.tickAsync(30_000);
            const r2 = bus.safety.recordRejection("sandbox.signals", "ws1:s1", "sandbox.signal.workitem.propose");
            assert.isFalse(r2.burstDetected);
            assert.equal(r2.countInWindow, 2);

            // Different session has independent counter
            const other = bus.safety.recordRejection("sandbox.signals", "ws1:s2", "sandbox.signal.workitem.propose");
            assert.isFalse(other.burstDetected);
            assert.equal(other.countInWindow, 1);

            // 3rd rejection within 120s triggers burstDetected + rejection_burst safety event
            await clock.tickAsync(30_000);
            const r3 = bus.safety.recordRejection("sandbox.signals", "ws1:s1", "sandbox.signal.workitem.propose");
            assert.isTrue(r3.burstDetected);
            assert.equal(r3.countInWindow, 3);
            assert.equal(bursts.length, 1);
            assert.equal(bursts[0].partitionId, "ws1:s1");

            // Single approval clears rejections
            bus.safety.clearRejections("sandbox.signals", "ws1:s1", "sandbox.signal.workitem.propose");
            const afterApprove = bus.safety.recordRejection("sandbox.signals", "ws1:s1", "sandbox.signal.workitem.propose");
            assert.isFalse(afterApprove.burstDetected);
            assert.equal(afterApprove.countInWindow, 1);

            // Expiry past 120s drops old timestamps
            await clock.tickAsync(125_000);
            const afterExpiry = bus.safety.recordRejection("sandbox.signals", "ws1:s1", "sandbox.signal.workitem.propose");
            assert.equal(afterExpiry.countInWindow, 1);

            bus[Symbol.dispose]();
        } finally {
            clock.restore();
        }
    });
});
