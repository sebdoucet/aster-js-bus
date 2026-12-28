# `@aster-js/bus`

Lightweight, transport-agnostic **Exchange + Binding + Transport Bridge** message bus for TypeScript and Aster.js, with window instance targeting, RPC request/reply, `@aster-js/ioc` integration, and built-in exchange safety & flow control.

## Key Features

- **Exchanges & Routing**: `"exact"` (verbatim string equality) and `"pattern"` (`RegExp` + string) exchanges, cycle-safe exchange-to-exchange forwarding (`bindExchange`), and macrotask-scheduled asynchronous handler delivery.
- **Pluggable Transports**: Built-in `MemoryBusTransport` (+ `MemoryBusHub`), `BroadcastBusTransport` (`BroadcastChannel`), and `WebSocketBusTransport` (shared multiplexed socket with exponential-backoff reconnect), with `inbound` / `outbound` / `duplex` directions, per-binding matchers, loop prevention (`sourceId === nodeId`), bounded FIFO deduplication (`2048` IDs), and hop `ttl`.
- **Window Targeting & RPC**: Per-bus `instanceId` (alias of `nodeId`), unicast `targetId`, `SubscribeOptions.targetOnly`, `bus.request(...)` with timeouts, and `bus.reply(...)` over the built-in `__bus.reply` exchange.
- **IoC & Decorators**: `configureBus(builder, cb)` for `@aster-js/ioc` registration, `@OnMessage(exchange, matcher, options?)` method decorator, `addBusHandler(builder, Controller)`, and `bindMessageHandlers(bus, instance)`.
- **Built-In Exchange Safety (`ExchangeOptions` & `bus.safety`)**:
  - **Frontend-Only & Origin Taint Isolation**: `frontendOnly: true` stamps `x-luna-frontend-only: true` and blocks outbound transport forwarding for `frontendOnly` exchanges and messages tagged with `x-luna-origin: "terminal" | "ai-terminal"` or `x-luna-frontend-only: true`.
  - **Per-Partition Bounded Async Queues**: `partitionBy` + `queue` isolates senders/sessions in bounded queues drained in `maxBatchPerTick` chunks with LRU partition eviction (`maxPartitions`).
  - **Auto-Disconnect Circuit Breaker & Kill Switch**: Exceeding `disconnectThreshold` or `maxViolationsBeforeDisconnect` flushes the partition and drops subsequent messages in O(1) until `bus.safety.reconnectPartition(...)`. `bus.safety.killExchange(...)` / `resumeExchange(...)` cuts off an exchange without tearing down shared multiplexed transports.
  - **Guards, Rate Limiting, Throttling, Latches & Deduplication**: Ordered `IBusMessageGuard` allow/deny + payload sanitization, token-bucket `rateLimit` with `perKey` overrides and `"drop"` / `"coalesce-latest"` throttling, `latches` (`latchAfterCount`, `allowWhileLatched`), `rejections` burst detection, `contentDedupe`, muting, live snapshots (`getSnapshot`), and `onSafetyEvent`.

## Install

```bash
npm install @aster-js/bus
```

## Quick Start

### Standalone Bus (Pub/Sub & RPC)

```ts
import { DefaultMessageBus } from "@aster-js/bus";

const bus = new DefaultMessageBus();
bus.declareExchange("app.events", "pattern");
bus.declareExchange("app.rpc", "exact");

// Pattern subscription
const sub = bus.subscribe<{ docId: string }>("app.events", /^docs\./, msg => {
    console.log(msg.routingKey, msg.payload.docId);
});

await bus.publish("app.events", "docs.opened", { docId: "readme" });

// RPC request / reply
bus.subscribe<{ x: number }>("app.rpc", "math.double", async msg => {
    await bus.reply(msg, msg.payload.x * 2);
});

const doubled = await bus.request<{ x: number }, number>("app.rpc", "math.double", { x: 21 }, 2_000);
console.log(doubled); // 42

sub[Symbol.dispose]();
bus[Symbol.dispose]();
```

### IoC Container & `@OnMessage`

```ts
import { IoCKernel } from "@aster-js/ioc";
import { configureBus, addBusHandler, OnMessage, IBusMessage, IMessageBus } from "@aster-js/bus";

class DocsController {
    @OnMessage("shell.events", /^docs\./)
    onDocEvent(msg: IBusMessage<{ path: string }>): void {
        console.log(`Doc event ${msg.routingKey}: ${msg.payload.path}`);
    }
}

const builder = IoCKernel.create();
configureBus(builder, bus => {
    bus.declareExchange("shell.events", "pattern");
});
addBusHandler(builder, DocsController);

const kernel = builder.build();
await kernel.start();

const bus = kernel.services.get(IMessageBus, true);
await bus.publish("shell.events", "docs.saved", { path: "guide.md" });
```

### Protected Exchange (Safety & Flow Control)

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

## AI-Ready Documentation

- **[`llms.txt`](./llms.txt)** — Concise LLM discovery index & quick-start entry point.
- **[`AGENTS.md`](./AGENTS.md)** — Complete, self-contained AI coding-agent reference (exact TypeScript signatures, transports, loop/TTL/dedupe rules, safety pipeline execution order, and common pitfalls).

## Documentation Guides

| Guide | Topics Covered |
| :--- | :--- |
| [`doc/architecture-and-transports.md`](./doc/architecture-and-transports.md) | Exchanges (`exact` vs `pattern`), exchange forwarding, `@OnMessage` & IoC, window targeting (`instanceId`/`targetId`/`targetOnly`), RPC (`request`/`reply`), built-in & custom transports |
| [`doc/safety-and-flow-control.md`](./doc/safety-and-flow-control.md) | `frontendOnly` & origin tainting, partitioned async queues, auto-disconnect & reconnect, kill switches, token-bucket rate limiting & `coalesce-latest`, guards, latches, rejection bursts, muting, snapshots & `onSafetyEvent` |

## Commands

```bash
npm run build       # Compile TypeScript declarations and ESM output to ./lib
npm run test:node   # Run full Mocha/Chai/Sinon test suite in Node (headless)
npm test            # Run Karma + ChromeHeadless browser test suite
npm run debug       # Run Karma in interactive debug mode
```
