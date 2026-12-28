import { assert } from "chai";
import { IDisposable } from "@aster-js/core";
import { IoCKernel } from "@aster-js/ioc";
import {
    addBusHandler,
    BroadcastBusTransport,
    BUS_REPLY_EXCHANGE,
    BusServiceId,
    configureBus,
    DefaultMessageBus,
    IBusMessage,
    IMessageBus,
    MemoryBusHub,
    MemoryBusTransport,
    OnMessage,
    WebSocketBusTransport
} from "../src";

describe("@aster-js/bus", () => {
    it("Should define unique BusServiceId identifiers", () => {
        const id = BusServiceId("ITestBusService");
        assert.isDefined(id);
        assert.isDefined(IMessageBus);
    });

    it("Should route exact matches on an exact exchange and reject RegExp matchers", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("commands", "exact");

        const received: IBusMessage<string>[] = [];
        const sub = bus.subscribe<string>("commands", "docs.save", msg => {
            received.push(msg);
        });

        await bus.publish("commands", "docs.save", "doc-1");
        await bus.publish("commands", "docs.delete", "doc-2");

        assert.equal(received.length, 1);
        assert.equal(received[0].payload, "doc-1");
        assert.equal(received[0].routingKey, "docs.save");

        assert.throws(() => {
            bus.subscribe("commands", /^docs\./, () => { });
        }, /does not accept RegExp/);

        sub[Symbol.dispose]();
        await bus.publish("commands", "docs.save", "doc-3");
        assert.equal(received.length, 1);

        bus[Symbol.dispose]();
    });

    it("Should route RegExp and string matchers on a pattern exchange", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("events", "pattern");

        const regexMatches: string[] = [];
        const exactMatches: string[] = [];

        bus.subscribe("events", /^docs\.(created|updated)$/g, msg => {
            regexMatches.push(msg.routingKey);
        });
        bus.subscribe("events", "docs.created", msg => {
            exactMatches.push(msg.routingKey);
        });

        await bus.publish("events", "docs.created", { id: 1 });
        await bus.publish("events", "docs.updated", { id: 2 });
        await bus.publish("events", "docs.deleted", { id: 3 });

        assert.deepEqual(regexMatches, ["docs.created", "docs.updated"]);
        assert.deepEqual(exactMatches, ["docs.created"]);

        bus[Symbol.dispose]();
    });

    it("Should forward messages across exchange-to-exchange bindings without infinite loops", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("a", "pattern");
        bus.declareExchange("b", "pattern");

        bus.bindExchange("b", "a", /^sync\./);
        bus.bindExchange("a", "b", /^sync\./);

        const hitsA: string[] = [];
        const hitsB: string[] = [];
        bus.subscribe<string>("a", /^sync\./, msg => { hitsA.push(msg.payload); });
        bus.subscribe<string>("b", /^sync\./, msg => { hitsB.push(msg.payload); });

        await bus.publish("a", "sync.item", "hello");

        assert.deepEqual(hitsA, ["hello"]);
        assert.deepEqual(hitsB, ["hello"]);

        bus[Symbol.dispose]();
    });

    it("Should support RPC request/reply and timeout", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("rpc", "exact");

        bus.subscribe<{ x: number }>("rpc", "math.double", async msg => {
            if (msg.replyTo) {
                await bus.publish(BUS_REPLY_EXCHANGE, msg.replyTo, msg.payload.x * 2, {
                    correlationId: msg.correlationId
                });
            }
        });

        const result = await bus.request<{ x: number }, number>("rpc", "math.double", { x: 21 }, 500);
        assert.equal(result, 42);

        let timedOut = false;
        try {
            await bus.request("rpc", "math.missing", {}, 30);
        } catch {
            timedOut = true;
        }
        assert.isTrue(timedOut);

        bus[Symbol.dispose]();
    });

    it("Should bridge two buses via MemoryBusTransport with matcher and direction filtering", async () => {
        const hub = new MemoryBusHub();
        const busA = new DefaultMessageBus("node-a");
        const busB = new DefaultMessageBus("node-b");

        busA.declareExchange("events", "pattern");
        busB.declareExchange("events", "pattern");

        busA.bindTransport("events", new MemoryBusTransport(hub), {
            direction: "duplex",
            matcher: /^shared\./
        });
        busB.bindTransport("events", new MemoryBusTransport(hub), {
            direction: "duplex",
            matcher: /^shared\./
        });

        const receivedAtB: string[] = [];
        const receivedAtA: string[] = [];

        busB.subscribe<string>("events", /.*/, msg => { receivedAtB.push(`${msg.routingKey}:${msg.payload}`); });
        busA.subscribe<string>("events", /.*/, msg => { receivedAtA.push(`${msg.routingKey}:${msg.payload}`); });

        await busA.publish("events", "shared.ping", "from-a");
        await busA.publish("events", "local.only", "ignored-by-bridge");

        // Allow microtasks from bridged inbound delivery to settle
        await new Promise(resolve => setTimeout(resolve, 10));

        assert.deepEqual(receivedAtB, ["shared.ping:from-a"]);
        assert.deepEqual(receivedAtA, ["shared.ping:from-a", "local.only:ignored-by-bridge"]);

        busA[Symbol.dispose]();
        busB[Symbol.dispose]();
    });

    it("Should bridge two buses via BroadcastBusTransport", async () => {
        if (typeof BroadcastChannel === "undefined") {
            return;
        }

        const channelName = `test-bus-${Date.now()}`;
        const busA = new DefaultMessageBus("tab-a");
        const busB = new DefaultMessageBus("tab-b");

        busA.declareExchange("shell.events", "pattern");
        busB.declareExchange("shell.events", "pattern");

        busA.bindTransport("shell.events", new BroadcastBusTransport(channelName), { direction: "outbound" });
        busB.bindTransport("shell.events", new BroadcastBusTransport(channelName), { direction: "inbound" });

        const received: string[] = [];
        busB.subscribe<string>("shell.events", /^tab\./, msg => {
            received.push(msg.payload);
        });

        await busA.publish("shell.events", "tab.hello", "cross-tab");
        await new Promise(resolve => setTimeout(resolve, 50));

        assert.deepEqual(received, ["cross-tab"]);

        busA[Symbol.dispose]();
        busB[Symbol.dispose]();
    });

    it("Should register and configure IMessageBus in an IoC container", async () => {
        const kernel = configureBus(IoCKernel.create(), bus => {
            bus.declareExchange("shell.events", "pattern");
        }).build();

        const bus = kernel.services.get(IMessageBus, true);
        const events: string[] = [];
        bus.subscribe<string>("shell.events", /^user\./, msg => {
            events.push(msg.payload);
        });

        await bus.publish("shell.events", "user.signed-in", "Ada");
        assert.deepEqual(events, ["Ada"]);

        IDisposable.safeDispose(kernel);
    });

    it("Should always dispatch handlers asynchronously on the browser task queue", async () => {
        const bus = new DefaultMessageBus();
        bus.declareExchange("async.events", "exact");

        const order: string[] = [];
        bus.subscribe("async.events", "ping", () => {
            order.push("handler");
        });

        const publishPromise = bus.publish("async.events", "ping", null);
        order.push("after-publish-call");

        await Promise.resolve();
        order.push("after-microtask");

        await publishPromise;
        assert.deepEqual(order, ["after-publish-call", "after-microtask", "handler"]);

        bus[Symbol.dispose]();
    });

    it("Should bind @OnMessage controller methods via addBusHandler", async () => {
        const received: string[] = [];

        class SampleController {
            @OnMessage("shell.events", /^docs\./)
            onDocEvent(msg: IBusMessage<string>): void {
                received.push(`${msg.routingKey}:${msg.payload}`);
            }
        }

        const builder = IoCKernel.create();
        configureBus(builder, bus => {
            bus.declareExchange("shell.events", "pattern");
        });
        addBusHandler(builder, SampleController);

        const kernel = builder.build();
        await kernel.start();

        const bus = kernel.services.get(IMessageBus, true);
        await bus.publish("shell.events", "docs.opened", "intro.md");
        await bus.publish("shell.events", "other.ignored", "nope");

        assert.deepEqual(received, ["docs.opened:intro.md"]);

        IDisposable.safeDispose(kernel);
    });

    it("Should bridge multiple exchanges over a single WebSocketBusTransport with reconnect and loop safety", async () => {
        const sockets: Array<{
            url: string;
            readyState: number;
            sent: string[];
            onopen: ((ev: Event) => void) | null;
            onmessage: ((ev: MessageEvent) => void) | null;
            onerror: ((ev: Event) => void) | null;
            onclose: ((ev: CloseEvent) => void) | null;
            send(data: string): void;
            close(): void;
        }> = [];

        const transport = new WebSocketBusTransport("ws://localhost:5000/api/orchestrator/bus/ws", {
            peerId: "browser-test",
            initialReconnectDelayMs: 50,
            maxReconnectDelayMs: 100,
            webSocketFactory: (socketUrl: string) => {
                const fake = {
                    url: socketUrl,
                    readyState: 0,
                    sent: [] as string[],
                    onopen: null as ((ev: Event) => void) | null,
                    onmessage: null as ((ev: MessageEvent) => void) | null,
                    onerror: null as ((ev: Event) => void) | null,
                    onclose: null as ((ev: CloseEvent) => void) | null,
                    send(data: string) {
                        this.sent.push(data);
                    },
                    close() {
                        this.readyState = 3;
                        this.onclose?.({} as CloseEvent);
                    }
                };
                sockets.push(fake);
                return fake as unknown as WebSocket;
            }
        });

        const bus = new DefaultMessageBus("browser-node-1");
        bus.declareExchange("shell.events", "pattern");
        bus.declareExchange("observability.logs", "pattern");

        bus.bindTransport("shell.events", transport, { direction: "duplex", matcher: /^(orchestrator|workflow)\./ });
        bus.bindTransport("observability.logs", transport, { direction: "inbound", matcher: /^logs\./ });

        // Only ONE shared WebSocket should have been created across both bindings
        assert.equal(sockets.length, 1);
        assert.include(sockets[0].url, "peer=browser-test");

        const shellEvents: string[] = [];
        const logEvents: string[] = [];
        bus.subscribe<string>("shell.events", /^orchestrator\./, m => { shellEvents.push(m.payload); });
        bus.subscribe<string>("observability.logs", /^logs\./, m => { logEvents.push(m.payload); });

        // Sending while disconnected should be a silent no-op
        await bus.publish("shell.events", "workflow.ping", "while-offline");
        assert.equal(sockets[0].sent.length, 0);

        // Open socket
        sockets[0].readyState = 1;
        sockets[0].onopen?.({} as Event);
        assert.isTrue(transport.connected);

        // Publish outbound
        await bus.publish("shell.events", "workflow.ping", "online-msg");
        assert.equal(sockets[0].sent.length, 1);
        const sentMsg = JSON.parse(sockets[0].sent[0]) as IBusMessage<string>;
        assert.equal(sentMsg.routingKey, "workflow.ping");
        assert.equal(sentMsg.payload, "online-msg");

        // Receive inbound for both exchanges + loop prevention (own sourceId ignored)
        const emitInbound = (msg: IBusMessage) => {
            sockets[sockets.length - 1].onmessage?.({ data: JSON.stringify(msg) } as MessageEvent);
        };
        emitInbound({
            id: "echo-self",
            exchange: "shell.events",
            routingKey: "orchestrator.state",
            payload: "ignored-self",
            sourceId: "browser-node-1",
            timestamp: Date.now(),
            ttl: 3,
            headers: {}
        });
        emitInbound({
            id: "remote-1",
            exchange: "shell.events",
            routingKey: "orchestrator.state",
            payload: "healthy",
            sourceId: "luna-api-orchestrator",
            timestamp: Date.now(),
            ttl: 3,
            headers: {}
        });
        emitInbound({
            id: "log-1",
            exchange: "observability.logs",
            routingKey: "logs.workflow.info",
            payload: "started",
            sourceId: "workflow-1",
            timestamp: Date.now(),
            ttl: 3,
            headers: {}
        });

        await new Promise(resolve => setTimeout(resolve, 25));
        assert.deepEqual(shellEvents, ["healthy"]);
        assert.deepEqual(logEvents, ["started"]);

        // Simulate disconnect -> auto reconnect
        sockets[0].close();
        assert.isFalse(transport.connected);
        await new Promise(resolve => setTimeout(resolve, 90));
        assert.equal(sockets.length, 2);

        // Dispose stops further reconnects
        bus[Symbol.dispose]();
        assert.isTrue(transport.disposed);
    });

    it("Should isolate window-targeted messages by instanceId and enforce targetOnly handlers across 3 bridged windows", async () => {
        const hub = new MemoryBusHub();
        const winA = new DefaultMessageBus("win-a");
        const winB = new DefaultMessageBus("win-b");
        const winC = new DefaultMessageBus("win-c");

        assert.equal(winA.instanceId, "win-a");
        assert.equal(winB.instanceId, "win-b");
        assert.equal(winC.instanceId, "win-c");

        for (const bus of [winA, winB, winC]) {
            const transport = new MemoryBusTransport(hub);
            bus.declareExchange("shell.events", "pattern");
            bus.declareExchange("shell.commands", "exact");
            bus.bindTransport("shell.events", transport, { direction: "duplex" });
            bus.bindTransport("shell.commands", transport, { direction: "duplex" });
            bus.bindTransport(BUS_REPLY_EXCHANGE, transport, { direction: "duplex" });
        }

        const broadcastHits = { a: [] as string[], b: [] as string[], c: [] as string[] };
        const targetedHits = { a: [] as string[], b: [] as string[], c: [] as string[] };

        winA.subscribe<string>("shell.events", /^terminal\./, m => { broadcastHits.a.push(m.payload); });
        winB.subscribe<string>("shell.events", /^terminal\./, m => { broadcastHits.b.push(m.payload); });
        winC.subscribe<string>("shell.events", /^terminal\./, m => { broadcastHits.c.push(m.payload); });

        winA.subscribe<string>("shell.events", /^terminal\./, m => { targetedHits.a.push(m.payload); }, { targetOnly: true });
        winB.subscribe<string>("shell.events", /^terminal\./, m => { targetedHits.b.push(m.payload); }, { targetOnly: true });
        winC.subscribe<string>("shell.events", /^terminal\./, m => { targetedHits.c.push(m.payload); }, { targetOnly: true });

        // 1. Self-targeted publish from Window A stays strictly inside Window A
        await winA.publish("shell.events", "terminal.focus", "only-a", { targetId: winA.instanceId });
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.deepEqual(broadcastHits, { a: ["only-a"], b: [], c: [] });
        assert.deepEqual(targetedHits, { a: ["only-a"], b: [], c: [] });

        // 2. Cross-window targeted publish from Window A to Window B delivers ONLY to Window B
        await winA.publish("shell.events", "terminal.focus", "only-b", { targetId: winB.instanceId });
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.deepEqual(broadcastHits, { a: ["only-a"], b: ["only-b"], c: [] });
        assert.deepEqual(targetedHits, { a: ["only-a"], b: ["only-b"], c: [] });

        // 3. Untargeted broadcast delivers to normal subscribers on all 3 windows, but NEVER to targetOnly handlers
        await winA.publish("shell.events", "terminal.sync", "all-windows");
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.deepEqual(broadcastHits, {
            a: ["only-a", "all-windows"],
            b: ["only-b", "all-windows"],
            c: ["all-windows"]
        });
        assert.deepEqual(targetedHits, { a: ["only-a"], b: ["only-b"], c: [] });

        // 4. Targeted RPC request/reply from Window A to Window B using bus.reply() over a single multiplexed transport
        const rpcInvocations: string[] = [];
        for (const [label, bus] of [["a", winA], ["b", winB], ["c", winC]] as const) {
            bus.subscribe<{ path: string; sourceInstanceId: string }>("shell.commands", "explorer.pick", async msg => {
                rpcInvocations.push(`${label}:${msg.payload.sourceInstanceId}`);
                await bus.reply(msg, `${label}:${msg.payload.path}`);
            }, { targetOnly: true });
        }

        const localReply = await winA.request<{ path: string; sourceInstanceId: string }, string>(
            "shell.commands",
            "explorer.pick",
            { path: "specs/a.md", sourceInstanceId: winA.instanceId },
            { timeoutMs: 500, targetId: winA.instanceId }
        );
        assert.equal(localReply, "a:specs/a.md");
        assert.deepEqual(rpcInvocations, ["a:win-a"]);

        const remoteReply = await winA.request<{ path: string; sourceInstanceId: string }, string>(
            "shell.commands",
            "explorer.pick",
            { path: "specs/b.md", sourceInstanceId: winA.instanceId },
            { timeoutMs: 500, targetId: winB.instanceId }
        );
        assert.equal(remoteReply, "b:specs/b.md");
        assert.deepEqual(rpcInvocations, ["a:win-a", "b:win-a"]);

        winA[Symbol.dispose]();
        winB[Symbol.dispose]();
        winC[Symbol.dispose]();
    });

    it("Should support @OnMessage targetOnly option via addBusHandler", async () => {
        const hits: string[] = [];

        class TargetedController {
            @OnMessage("shell.events", /^sandbox\./, { targetOnly: true })
            onSandboxAction(msg: IBusMessage<string>): void {
                hits.push(msg.payload);
            }
        }

        const builder = IoCKernel.create();
        configureBus(builder, bus => {
            bus.declareExchange("shell.events", "pattern");
        }, new DefaultMessageBus("win-target-test"));
        addBusHandler(builder, TargetedController);

        const kernel = builder.build();
        await kernel.start();

        const bus = kernel.services.get(IMessageBus, true);
        await bus.publish("shell.events", "sandbox.focus", "broadcast-ignored");
        await bus.publish("shell.events", "sandbox.focus", "other-window-ignored", { targetId: "win-other" });
        await bus.publish("shell.events", "sandbox.focus", "targeted-delivered", { targetId: bus.instanceId });

        assert.deepEqual(hits, ["targeted-delivered"]);

        IDisposable.safeDispose(kernel);
    });
});
