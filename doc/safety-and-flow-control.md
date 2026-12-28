# Exchange Safety & Flow Control

This guide covers the built-in safety pipeline configured via `ExchangeOptions` on `declareExchange(...)` and controlled at runtime through `bus.safety` (`IBusSafetyController`).

These primitives protect browser UIs and multi-tenant exchanges from untrusted or runaway emitters (such as AI terminals, sandboxed processes, or noisy remote peers) without tearing down the rest of the application.

---

## 1. Enabling Safety & Full Pipeline Order

Passing any property in `ExchangeOptions` attaches an `ExchangeSafetyPipeline` to that exchange. (Exchange kill switches and snapshots work on *all* exchanges even without `ExchangeOptions`.)

Every message entering a protected exchange passes through three phases in exact order:

```text
Phase A — Synchronous Ingress (ExchangeSafetyPipeline.submit)
  1. Exchange kill switch        -> drop("exchange_killed")
  2. Partition resolution        -> partitionBy(msg) || "__default__" (LRU evict idle if >= maxPartitions)
  3. Partition disconnected      -> O(1) drop("partition_disconnected")
  4. Partition muted             -> drop("partition_muted")
  5. Routing key muted           -> drop("key_muted")
  6. Bounded async queue         -> threshold check -> disconnectPartition("queue_threshold_exceeded") & flush
                                    overflow check  -> drop("queue_overflow") [VIOLATION]
                                    enqueue -> post-push threshold check -> schedule macrotask drain

Phase B — Per-Item Evaluation (ExchangeSafetyPipeline.processItem)
  0. Re-check killed / disconnected / muted / mutedKeys
  1. Ordered guards              -> sorted by `order` asc; deny -> drop("guard_denied") [VIOLATION]
                                    or sanitize via `transformedMessage`
  2. Content deduplication       -> duplicate within `windowMs` -> drop("content_deduplicated")
  3. Latch check                 -> latched + `allowWhileLatched(msg)` -> dispatch directly (stays latched)
                                    latched otherwise -> drop("key_latched")
  4. Rate limit & throttle       -> a) `minIntervalMs` ("drop" -> drop("throttled") | "coalesce-latest" -> trailing timer)
                                    b) perKey TokenBucket -> drop("rate_limited") [VIOLATION]
                                    c) base TokenBucket   -> drop("rate_limited") [VIOLATION]
  5. Latch arming                -> increment counter; if >= `latchAfterCount` -> latch + emit("latched")

Phase C — Delivery (DefaultMessageBus.deliverToExchange)
  1. frontendOnly stamping       -> stamps `x-luna-frontend-only: true` if exchange is `frontendOnly`
  2. Local delivery              -> async macrotask delivery honoring `targetId` and `targetOnly`
  3. Outbound transport gate     -> BLOCKED if exchange is `frontendOnly` OR message carries taint headers
  4. Exchange forwarding         -> preserves `x-luna-frontend-only` / `x-luna-origin` taint headers downstream
```

---

## 2. Frontend-Only Isolation & Origin Tainting

Use `frontendOnly: true` for exchanges whose signals must **never** escape to backend services or remote transports (even if a transport is bound `"duplex"` or the exchange forwards into another exchange).

```ts
import { BUS_HEADER_FRONTEND_ONLY, BUS_HEADER_ORIGIN } from "@aster-js/bus";

bus.declareExchange("sandbox.signals", "pattern", {
    frontendOnly: true
});
```

### How Outbound Blocking Works
Outbound transport forwarding is unconditionally banned whenever **any** of the following holds:
1. The exchange was declared with `frontendOnly: true`.
2. `message.headers["x-luna-frontend-only"]` (`BUS_HEADER_FRONTEND_ONLY`) is `true` or `"true"`.
3. `message.headers["x-luna-origin"]` (`BUS_HEADER_ORIGIN`) is `"terminal"` or `"ai-terminal"`.

Additionally, when a message is delivered on a `frontendOnly: true` exchange, `DefaultMessageBus` stamps `x-luna-frontend-only: true` onto `effectiveMessage.headers`. If that exchange forwards into a downstream exchange via `bindExchange`, the taint travels with the message and continues blocking outbound transports there too.

---

## 3. Partitioned Bounded Async Queues & LRU Eviction

`partitionBy` isolates emitters (e.g., per terminal session, tenant, or peer) so one noisy sender cannot starve or freeze sibling partitions.

```ts
bus.declareExchange("sandbox.signals", "pattern", {
    partitionBy: msg => `${(msg.payload as any)?.workspaceId}:${(msg.payload as any)?.sessionId}`,
    queue: {
        maxSize: 32,
        disconnectThreshold: 24,
        maxViolationsBeforeDisconnect: 8,
        violationWindowMs: 30_000,
        maxBatchPerTick: 4,
        maxPartitions: 128
    }
});
```

| Option | Default | Behavior |
| :--- | :--- | :--- |
| `maxSize` | *(required)* | Hard queue capacity per partition (min `1`). |
| `disconnectThreshold` | `maxSize` | Queue depth that immediately trips hard-disconnect (clamped to `[1, maxSize]`). Checked **both** before and after pushing each item. |
| `maxViolationsBeforeDisconnect` | `undefined` (disabled) | Number of violations within `violationWindowMs` that trips hard-disconnect. |
| `violationWindowMs` | `30_000` ms | Sliding window for counting violations (min `1_000` ms). |
| `maxBatchPerTick` | `8` | Maximum items drained per `setTimeout(..., 0)` macrotask tick so UI frames stay smooth. |
| `maxPartitions` | `128` | Maximum tracked partitions per exchange. When full, evicts the least-recently-used idle partition (fallback: oldest non-disconnected partition). |

- If `partitionBy` is omitted, returns `""`, or throws, the partition ID defaults to `"__default__"`.
- When a session terminates, call `bus.safety.removePartition(exchange, partitionId)` to flush timers/queues and free memory immediately.

---

## 4. Threshold Auto-Disconnect, Violations & Reconnect

A partition transitions to `disconnected = true` when:
1. **Queue threshold exceeded**: `partition.queue.length >= disconnectThreshold` (`reason: "queue_threshold_exceeded"`).
2. **Violation burst exceeded**: `violationTimestamps.length >= maxViolationsBeforeDisconnect` within `violationWindowMs` (`reason: "violations_threshold_exceeded"`).
3. **Manual disconnect**: `bus.safety.disconnectPartition(exchange, partitionId, reason?)`.

### What Counts as a Violation?
Only these drop reasons record a violation timestamp:
- `queue_overflow`
- `guard_denied`
- `rate_limited`

Operational/expected suppressions (`exchange_killed`, `partition_disconnected`, `partition_muted`, `key_muted`, `content_deduplicated`, `key_latched`, `throttled`) do **not** increment the violation counter.

### Disconnect & Reconnect Behavior
- **On disconnect**: Clears the partition's pending queue and coalesced trailing timers (adding flushed items to `droppedCount`), emits a `"disconnected"` safety event, and drops all future messages for that partition in O(1) at ingress. Sibling partitions are completely unaffected.
- **On reconnect**: Call `bus.safety.reconnectPartition(exchange, partitionId)` to restore delivery, clear `violationTimestamps`, reset token buckets, and emit a `"reconnected"` safety event.

---

## 5. Exchange Kill Switch

Emergency stop an entire exchange without closing shared multiplexed transports (such as a shared `WebSocketBusTransport` carrying other exchanges):

```ts
// Stop all inbound and outbound flow on "sandbox.signals"
bus.safety.killExchange("sandbox.signals", "emergency_stop");
bus.safety.isExchangeKilled("sandbox.signals"); // true

// Resume later
bus.safety.resumeExchange("sandbox.signals");
```

- Killing an exchange immediately flushes all partition queues and pending coalesce timers, emits `"killed"`, and drops all inbound/outbound messages with `reason: "exchange_killed"`.
- Sibling exchanges sharing the same transport continue operating normally.
- **Dedicated transports only**: If an exchange owns a dedicated custom transport that implements `pause()` / `resume()`, pass `{ disconnectTransportOnKill: true }` to `bindTransport(...)` so killing/resuming the exchange also pauses/resumes that transport.

---

## 6. Ordered Authorization & Sanitization Guards

Guards run synchronously in ascending `order` (default `0`) before content dedupe, latching, and rate limiting. Each guard can deny a message (counting as a violation) or return a sanitized replacement via `transformedMessage`:

```ts
import { IBusMessageGuard } from "@aster-js/bus";

const allowlistGuard: IBusMessageGuard = {
    name: "allowlist",
    order: 10,
    evaluate(msg) {
        if (msg.routingKey.startsWith("sandbox.signal.")) {
            return { allowed: true };
        }
        return { allowed: false, code: "forbidden_key", reason: "Routing key not allowed" };
    }
};

const stripHtmlGuard: IBusMessageGuard = {
    name: "strip-html",
    order: 20,
    evaluate(msg) {
        if (typeof msg.payload !== "string") return { allowed: true };
        return {
            allowed: true,
            transformedMessage: {
                ...msg,
                payload: msg.payload.replace(/<[^>]+>/g, "").trim()
            }
        };
    }
};

bus.declareExchange("sandbox.signals", "pattern", {
    guards: [stripHtmlGuard, allowlistGuard] // sorted automatically by `order`
});
```

Denied messages emit `{ kind: "dropped", reason: "guard_denied", guardName: "allowlist", ... }`.

---

## 7. Token-Bucket Rate Limiting & Throttling (`coalesce-latest`)

Rate limits are tracked independently per partition using `TokenBucket` (continuous refill at `maxPerWindow / windowMs`, capped at `burst ?? maxPerWindow`).

```ts
bus.declareExchange("sandbox.signals", "pattern", {
    partitionBy: msg => (msg.payload as { sessionId: string }).sessionId,
    rateLimit: {
        maxPerWindow: 15,
        windowMs: 60_000,
        burst: 6,
        perKey: [
            {
                matcher: "sandbox.signal.progress",
                maxPerWindow: 30,
                windowMs: 60_000,
                minIntervalMs: 2_000,
                throttleMode: "coalesce-latest"
            },
            {
                matcher: /^sandbox\.signal\.toast/,
                minIntervalMs: 1_000,
                throttleMode: "drop"
            }
        ]
    }
});
```

### Evaluation Semantics
1. `perKey` overrides are matched in declaration order; omitted fields inherit from the base `rateLimit` rule.
2. **`minIntervalMs` check**:
   - `"drop"` (default): Drops messages arriving sooner than `minIntervalMs` after the previous accepted message (`reason: "throttled"`, not a violation).
   - `"coalesce-latest"`: Retains only the most recent message during the interval and delivers it automatically when the remaining interval elapses (ideal for progress bars: `10% -> 40% -> 70% -> 100%` delivers `10%` immediately and `100%` after `minIntervalMs`).
3. **Dual-bucket enforcement**: If a `perKey` override matched, the per-key `TokenBucket` is consumed first, followed by the partition-wide base `TokenBucket`. Ensure the partition-wide `maxPerWindow` / `burst` is high enough to cover aggregate traffic across all keys in that partition.

---

## 8. Content Deduplication

Suppresses identical payloads within a sliding time window per partition (default key: `${msg.routingKey}:${JSON.stringify(msg.payload)}`):

```ts
bus.declareExchange("sandbox.signals", "pattern", {
    contentDedupe: {
        windowMs: 30_000,
        keySelector: msg => `${msg.routingKey}:${(msg.payload as any)?.title}`
    }
});
```

Duplicate messages emit `dropped` with `reason: "content_deduplicated"` and do not count as violations.

---

## 9. Latches (`latchAfterCount` & `allowWhileLatched`)

Latches prevent a noisy emitter from repeatedly triggering high-attention UI elements (like badges or notifications) until the user acknowledges or interacts.

```ts
bus.declareExchange("sandbox.signals", "pattern", {
    partitionBy: msg => (msg.payload as { sessionId: string }).sessionId,
    latches: [
        {
            matchers: ["sandbox.signal.attention"],
            latchAfterCount: 1, // latch immediately after 1st emission
            allowWhileLatched: msg => Boolean((msg.payload as { clear?: boolean }).clear)
        },
        {
            matchers: ["sandbox.signal.notify"],
            latchAfterCount: 3  // auto-latch after 3 unacknowledged notifications
        }
    ]
});
```

- When `latchAfterCount` accepted emissions are reached for `(partitionId, routingKey)`, the key becomes latched and emits `{ kind: "latched", ... }`.
- Subsequent messages are dropped (`reason: "key_latched"`) **unless** `allowWhileLatched(msg)` returns `true` — in which case that message passes through immediately **without** unlocking the latch (useful for allowing an explicit "clear badge" signal while keeping new attention requests blocked).
- Unlock a specific key or all keys for a partition after verified user interaction:

```ts
bus.safety.unlockLatch("sandbox.signals", "ws1:sess-1", "sandbox.signal.attention");
// Or unlock all latched keys for the partition:
bus.safety.unlockLatch("sandbox.signals", "ws1:sess-1");
```

---

## 10. Rejection-Burst Detection

For interactive approval workflows (e.g., an AI agent proposing actions the user repeatedly clicks "Reject" on), declare `rejections` policies and report rejections from your UI:

```ts
bus.declareExchange("sandbox.signals", "pattern", {
    rejections: [
        {
            matchers: ["sandbox.signal.workitem.propose"],
            burstThreshold: 3,
            windowMs: 120_000
        }
    ]
});

// Called when the user clicks "Reject" on a proposal:
const status = bus.safety.recordRejection("sandbox.signals", "ws1:sess-1", "sandbox.signal.workitem.propose");
if (status.burstDetected) {
    // status: { countInWindow: 3, threshold: 3, windowMs: 120_000, burstDetected: true, firstRejectionMs }
    // Escalate in UI: offer to mute or disconnect this session
}

// Clear counter on user approval or "Normal behavior":
bus.safety.clearRejections("sandbox.signals", "ws1:sess-1", "sandbox.signal.workitem.propose");
```

When `countInWindow >= burstThreshold`, the pipeline also emits a `BusSafetyEvent` with `kind: "rejection_burst"`.

---

## 11. Muting, Live Snapshots & Safety Events

### Muting
- `bus.safety.mutePartition(exchange, partitionId, true)` flushes the partition's queue/coalesce timers and drops all messages (`reason: "partition_muted"`).
- `bus.safety.setMutedKeys(exchange, partitionId, ["sandbox.signal.notify"])` replaces the muted routing key set for a partition (`reason: "key_muted"`). Pass `[]` to unmute all keys.

### Snapshots & Observability

```ts
// Point-in-time snapshot for diagnostics or a safety status panel
const snapshot = bus.safety.getSnapshot("sandbox.signals");
if (snapshot) {
    console.log(snapshot.killed, snapshot.totalDropped);
    for (const p of snapshot.partitions) {
        console.log(p.partitionId, {
            disconnected: p.disconnected,
            muted: p.muted,
            latchedKeys: p.latchedKeys,
            queueDepth: p.queueDepth,
            droppedCount: p.droppedCount,
            violationCount: p.violationCount
        });
    }
}

// Global observer across all exchanges (or use ExchangeOptions.onSafetyEvent for one exchange)
const sub = bus.safety.onSafetyEvent(event => {
    if (event.kind === "disconnected" || event.kind === "rejection_burst") {
        console.warn(`[bus-safety] ${event.kind} on ${event.exchange}/${event.partitionId}`, event.reason);
    }
});

sub[Symbol.dispose]();
```

Observer exceptions in both `ExchangeOptions.onSafetyEvent` and `bus.safety.onSafetyEvent` are caught and isolated so monitoring code can never disrupt message delivery or safety enforcement.
