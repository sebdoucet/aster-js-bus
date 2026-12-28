# `@aster-js/bus`

Lightweight, transport-agnostic Exchange + Binding + Transport Bridge message bus for Aster.js with built-in exchange safety, flow control, and IoC integration.

## Architecture & Specifications

- [`BUS-001`](../../specs/aster-js-bus/001-message-bus.md) — Core Exchange, Binding, Window Instance Targeting, RPC & Transport Bridge Architecture
- [`BUS-002`](../../specs/aster-js-bus/002-exchange-safety-and-flow-control.md) — Built-In Exchange Safety, Partitioned Async Queues, Rate Limiting, Guards, Latching & Kill Switches

## Key Features

- **Exchanges & Routing**: `"exact"` (verbatim key equality) and `"pattern"` (`RegExp`) exchanges, exchange-to-exchange forwarding, and `@OnMessage` controller decorators.
- **Pluggable Transports**: Built-in `MemoryBusTransport`, `BroadcastBusTransport` (`BroadcastChannel`), and `WebSocketBusTransport` with `inbound` / `outbound` / `duplex` directions, per-binding key matchers, loop prevention (`nodeId` / `instanceId`), bounded deduplication, and hop `ttl`.
- **Window Targeting & RPC**: `instanceId`, `targetId`, `SubscribeOptions.targetOnly`, `bus.request(...)`, and `bus.reply(...)`.
- **Built-In Exchange Safety (`ExchangeOptions` & `bus.safety`)**:
  - **Frontend-Only & Origin Taint Isolation (`frontendOnly: true`)**: Stamps `x-luna-frontend-only: true` and bans outbound transport forwarding for `frontendOnly` exchanges and messages carrying `x-luna-origin: "terminal" | "ai-terminal"` or `x-luna-frontend-only: true`.
  - **Per-Partition Bounded Async Queues (`partitionBy` + `queue`)**: Isolates each sender/session in a bounded async queue drained in `maxBatchPerTick` chunks so UI rendering never blocks.
  - **Threshold & Violation Hard Disconnect**: Exceeding `disconnectThreshold` or `maxViolationsBeforeDisconnect` flushes the partition backlog and drops all subsequent messages at O(1) cost until explicitly reconnected via `bus.safety.reconnectPartition(...)`.
  - **Exchange Kill Switch**: `bus.safety.killExchange(name)` / `resumeExchange(name)` immediately cuts off an exchange without tearing down shared multiplexed transports (optional `disconnectTransportOnKill: true` pauses dedicated transports).
  - **Rate Limiting & Throttling (`rateLimit`)**: Token-bucket rate limiting with per-key overrides and `minIntervalMs` (`"drop"` or `"coalesce-latest"` trailing delivery).
  - **Authorization Guards (`guards`)**: Ordered `IBusMessageGuard` chain supporting allow/deny verdicts and payload sanitization (`transformedMessage`).
  - **Latching, Muting, Rejection-Burst Detection & Deduplication**: `latches` (`latchAfterCount`, `allowWhileLatched`, `bus.safety.unlockLatch`), `rejections` (`BusRejectionPolicy`, `bus.safety.recordRejection` / `clearRejections`, `rejection_burst` event), `mutePartition`, `setMutedKeys`, `contentDedupe`, LRU partition eviction (`maxPartitions`), live snapshots (`getSnapshot`), and `onSafetyEvent`.

## Example: Protected Exchange

```ts
import { configureBus, WebSocketBusTransport } from "@aster-js/bus";

configureBus(builder, bus => {
    bus.declareExchange("sandbox.signals", "pattern", {
        frontendOnly: true,
        partitionBy: msg => `${(msg.payload as any)?.workspaceId}:${(msg.payload as any)?.sessionId}`,
        queue: {
            maxSize: 32,
            disconnectThreshold: 24,
            maxViolationsBeforeDisconnect: 8,
            maxBatchPerTick: 4
        },
        rateLimit: {
            maxPerWindow: 15,
            windowMs: 60_000,
            burst: 6,
            perKey: [
                { matcher: "sandbox.signal.progress", minIntervalMs: 2_000, throttleMode: "coalesce-latest" }
            ]
        },
        latches: [
            { matchers: ["sandbox.signal.attention"], latchAfterCount: 1 },
            { matchers: ["sandbox.signal.notify"], latchAfterCount: 3 }
        ],
        contentDedupe: { windowMs: 30_000 }
    });

    bus.bindTransport("sandbox.signals", new WebSocketBusTransport("/api/orchestrator/bus/ws"), {
        direction: "inbound",
        matcher: /^sandbox\.signal\./
    });
});
```

## Commands

```bash
npm run build       # Compile TypeScript declarations and ESM output to ./lib
npm run test:node   # Run full Mocha/Chai/Sinon test suite in Node (headless)
npm test            # Run Karma + ChromeHeadless browser test suite
```
