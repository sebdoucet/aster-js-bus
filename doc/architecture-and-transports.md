# Architecture & Transports

This guide explains how `@aster-js/bus` routes messages through exchanges, forwards across exchanges, wires handlers via `@OnMessage` and `@aster-js/ioc`, targets specific browser windows, runs correlated RPC, and bridges remote peers with built-in or custom transports.

---

## 1. Exchanges: `"exact"` vs `"pattern"`

Every message is published to a declared exchange with a string `routingKey`. Exchanges are declared via `bus.declareExchange(name, type?, options?)` and backed by `BusExchange`.

| Exchange Type | Allowed Matchers | Routing Behavior |
| :--- | :--- | :--- |
| `"exact"` (default) | `string` only (or `undefined` on exchange/transport bindings to match all keys) | Strict equality (`matcher === routingKey`). Passing a `RegExp` to `subscribe`, `bindExchange`, or `bindTransport` throws immediately. |
| `"pattern"` | `string` or `RegExp` (or `undefined` on exchange/transport bindings) | Exact match for strings; `matcher.test(routingKey)` for `RegExp`s (`lastIndex` is reset automatically for `/g` and `/y` regexes). |

```ts
import { DefaultMessageBus } from "@aster-js/bus";

const bus = new DefaultMessageBus();

bus.declareExchange("commands", "exact");
bus.declareExchange("events", "pattern");

// Exact exchange: string matchers only
bus.subscribe("commands", "docs.save", msg => {
    console.log("Saving", msg.payload);
});

// Pattern exchange: both RegExp and exact strings work
bus.subscribe("events", /^docs\.(created|updated)$/g, msg => {
    console.log("Pattern hit:", msg.routingKey);
});
bus.subscribe("events", "docs.created", msg => {
    console.log("Exact hit:", msg.routingKey);
});
```

### Declaration & Lifecycle Rules
- Calling `declareExchange` twice with the same `name` and same `type` is idempotent (a no-op; existing `ExchangeOptions` are preserved). Calling it with a different `type` throws.
- `subscribe`, `bindExchange`, and `bindTransport` throw if the exchange has not been declared.
- `publish` to an undeclared exchange silently returns without throwing.
- `deleteExchange(name)` clears all subscriptions, exchange bindings, transport bindings, and disposes any safety pipeline on that exchange. Deleting the built-in reply exchange (`BUS_REPLY_EXCHANGE = "__bus.reply"`) throws.
- All local handlers and outbound transport sends are scheduled asynchronously on the macrotask queue (`setTimeout(..., 0)`), guaranteeing non-reentrant dispatch.

---

## 2. Exchange-to-Exchange Forwarding

Use `bus.bindExchange(destination, source, matcher?)` to compose routing topologies without duplicating subscribers.

```ts
bus.declareExchange("domain.events", "pattern");
bus.declareExchange("audit.events", "pattern");

// Forward every "workspace.*" event from domain.events into audit.events
const forwarding = bus.bindExchange("audit.events", "domain.events", /^workspace\./);

bus.subscribe("audit.events", /.*/, msg => {
    console.log(msg.exchange, msg.routingKey); // "audit.events", "workspace.created"
});

await bus.publish("domain.events", "workspace.created", { id: "ws-1" });

forwarding[Symbol.dispose]();
```

### Cycle Protection & Header Propagation
- Each dispatch tracks a `visitedExchanges: Set<string>`. Even if `A -> B` and `B -> A` are mutually bound, a single publication visits `A` once and `B` once — never looping infinitely.
- Forwarded messages receive `{ ...effectiveMessage, exchange: destination }`, preserving `id`, `sourceId`, `targetId`, `correlationId`, `ttl`, and `headers` (including `x-luna-frontend-only: true` if stamped by a `frontendOnly` source exchange).

---

## 3. IoC Configuration & `@OnMessage` Decorators

### Wiring with `@aster-js/ioc`
Use `configureBus` to declare exchanges and bind transports during container construction, and `addBusHandler` to register controller/service classes containing `@OnMessage` methods.

```ts
import { IoCKernel } from "@aster-js/ioc";
import {
    configureBus, addBusHandler, OnMessage, IBusMessage, IMessageBus
} from "@aster-js/bus";

class WorkspaceController {
    @OnMessage("shell.events", /^workspace\./)
    onWorkspaceEvent(msg: IBusMessage<{ id: string }>): void {
        console.log(msg.routingKey, msg.payload.id);
    }

    @OnMessage("shell.events", /^sandbox\./, { targetOnly: true })
    onTargetedSandboxEvent(msg: IBusMessage<string>): void {
        console.log("Only for this window:", msg.payload);
    }
}

const builder = IoCKernel.create();

configureBus(builder, bus => {
    bus.declareExchange("shell.events", "pattern");
});
addBusHandler(builder, WorkspaceController);

const kernel = builder.build();
await kernel.start(); // Required for addBusHandler() subscriptions to activate

const bus = kernel.services.get(IMessageBus, true);
await bus.publish("shell.events", "workspace.opened", { id: "ws-42" });
```

### Manual Binding Outside IoC
If you instantiate a class manually (outside `addBusHandler`), call `bindMessageHandlers(bus, instance)` directly:

```ts
import { bindMessageHandlers } from "@aster-js/bus";

const controller = new WorkspaceController();
const sub = bindMessageHandlers(bus, controller);

// Later, unsubscribe all decorated methods at once:
sub[Symbol.dispose]();
```

- `@OnMessage` descriptors are inherited across prototype chains (`getMessageBindings` walks prototypes up to `Object.prototype`).
- `configureBus` registers `IMessageBus` with `ServiceScope.both`, making the same bus instance available in root and child IoC containers.
- Optionally pass a pre-created bus as the third argument: `configureBus(builder, cb, new DefaultMessageBus("win-main"))`.

---

## 4. Window Instance Targeting (`instanceId`, `targetId`, `targetOnly`)

When multiple browser tabs, iframes, or Electron/web windows bridge the same exchanges over `BroadcastBusTransport` or `WebSocketBusTransport`, every `DefaultMessageBus` has a unique `instanceId` (alias of `nodeId`).

```ts
const winA = new DefaultMessageBus("win-a");
const winB = new DefaultMessageBus("win-b");

// Normal handler: receives untargeted broadcasts AND messages targeted to this window
winB.subscribe("shell.events", /^terminal\./, msg => { /* ... */ });

// targetOnly handler: receives ONLY messages with targetId === winB.instanceId
winB.subscribe("shell.events", /^terminal\./, msg => { /* ... */ }, { targetOnly: true });

// 1. Self-targeted: stays strictly local to winA (NEVER leaves via outbound transports)
await winA.publish("shell.events", "terminal.focus", "local-only", {
    targetId: winA.instanceId
});

// 2. Unicast to winB: skipped locally on winA, bridged across transports, delivered ONLY on winB
await winA.publish("shell.events", "terminal.focus", "for-b", {
    targetId: winB.instanceId
});

// 3. Broadcast: delivered to normal subscribers on all windows, ignored by targetOnly handlers
await winA.publish("shell.events", "terminal.sync", "everyone");
```

### Delivery Matrix

| `message.targetId` | Local Normal Handler | Local `targetOnly: true` Handler | Outbound Transports |
| :--- | :---: | :---: | :---: |
| Omitted / `""` | Delivered | Ignored | Forwarded |
| `=== bus.instanceId` | Delivered | Delivered | **Blocked** (stays local) |
| `!== bus.instanceId` | Ignored | Ignored | Forwarded |

---

## 5. Correlated RPC (`request` / `reply`)

Every `DefaultMessageBus` pre-declares `BUS_REPLY_EXCHANGE` (`"__bus.reply"`, type `"exact"`).

- `bus.request<TReq, TRes>(exchange, routingKey, payload, timeoutMsOrOptions?)` generates a `correlationId` and `replyTo = "reply." + correlationId`, subscribes temporarily on `BUS_REPLY_EXCHANGE`, publishes the request, and rejects if no matching reply arrives within `timeoutMs` (default `5000` ms).
- `bus.reply(requestMessage, payload, options?)` publishes to `BUS_REPLY_EXCHANGE` with routing key `requestMessage.replyTo`, automatically setting `correlationId = requestMessage.correlationId` and `targetId = requestMessage.sourceId`.

### Local & Cross-Window RPC Example

```ts
import { BUS_REPLY_EXCHANGE, DefaultMessageBus, MemoryBusHub, MemoryBusTransport } from "@aster-js/bus";

const hub = new MemoryBusHub();
const winA = new DefaultMessageBus("win-a");
const winB = new DefaultMessageBus("win-b");

for (const bus of [winA, winB]) {
    const transport = new MemoryBusTransport(hub);
    bus.declareExchange("shell.commands", "exact");
    bus.bindTransport("shell.commands", transport, { direction: "duplex" });
    // Required so replies cross the transport bridge back to the requester:
    bus.bindTransport(BUS_REPLY_EXCHANGE, transport, { direction: "duplex" });
}

winB.subscribe<{ path: string }>("shell.commands", "explorer.pick", async msg => {
    await winB.reply(msg, `picked:${msg.payload.path}`);
}, { targetOnly: true });

const reply = await winA.request<{ path: string }, string>(
    "shell.commands",
    "explorer.pick",
    { path: "README.md" },
    { timeoutMs: 2_000, targetId: winB.instanceId }
);
console.log(reply); // "picked:README.md"
```

---

## 6. Transports, Bridging & Loop Safety

### Transport Binding Options

```ts
bus.bindTransport("shell.events", transport, {
    direction: "duplex",              // "inbound" | "outbound" | "duplex" (default: "duplex")
    matcher: /^(orchestrator|sync)\./, // Optional RoutingMatcher filter for inbound & outbound
    disconnectTransportOnKill: false  // Optional: call transport.pause()/resume() on exchange kill/resume
});
```

### Loop Prevention, Deduplication & Hop TTL
Across multi-hop or diamond topologies (`Bus A <-> Bus B <-> Bus C`), `@aster-js/bus` prevents storms automatically:
1. **Source loop block**: Inbound messages with `message.sourceId === bus.nodeId` are dropped immediately.
2. **Origin transport exclusion**: Inbound messages are never re-forwarded back out through the same `originTransportId`.
3. **Bounded FIFO deduplication**: `DeduplicationFilter` retains the last `2048` message IDs (both locally published and remotely received), dropping duplicates before dispatch.
4. **Hop TTL**: Local `publish()` defaults `ttl` to `4`. Each outbound transport hop sends `ttl - 1`; messages with `nextTtl < 0` are not forwarded, and inbound messages with `ttl <= 0` are ignored.

### Built-In Transports

#### 1. `MemoryBusTransport` + `MemoryBusHub`
Connects multiple `DefaultMessageBus` instances inside the same JS runtime (tests, isolated IoC modules, micro-frontends).

```ts
const hub = new MemoryBusHub();
busA.bindTransport("events", new MemoryBusTransport(hub), { direction: "duplex", matcher: /^shared\./ });
busB.bindTransport("events", new MemoryBusTransport(hub), { direction: "duplex", matcher: /^shared\./ });
```

#### 2. `BroadcastBusTransport`
Bridges exchanges across same-origin browser tabs, windows, and workers via the native `BroadcastChannel` API. Safely no-ops in environments where `BroadcastChannel` is unavailable (such as Node.js).

```ts
bus.bindTransport("shell.events", new BroadcastBusTransport("luna-shell"), {
    direction: "duplex"
});
```

#### 3. `WebSocketBusTransport`
Bridges one or more exchanges with a remote WebSocket bus hub over a **single shared socket** (multiplexed by `message.exchange`), with automatic exponential-backoff reconnection and graceful silent degradation while offline.

```ts
const wsTransport = new WebSocketBusTransport("/api/orchestrator/bus/ws", {
    peerId: "browser-main",
    initialReconnectDelayMs: 1_000,
    maxReconnectDelayMs: 15_000,
    onStateChange: connected => console.log("Bus WS connected:", connected)
});

// Multiplex multiple exchanges over the exact same WebSocket connection:
bus.bindTransport("shell.events", wsTransport, { direction: "duplex", matcher: /^orchestrator\./ });
bus.bindTransport("observability.logs", wsTransport, { direction: "inbound", matcher: /^logs\./ });
```

Key `WebSocketBusTransport` details:
- Relative paths are automatically expanded to `ws://` or `wss://` using `window.location`.
- Query parameters `peer=<peerId>&kind=browser` are appended automatically if `peer=` is absent.
- `send()` silently drops frames when the socket is not `OPEN` (`readyState === 1`); there is no offline buffer.
- **Important**: `WebSocketBusTransport` initiates `connect()` inside `start()`. Because `bindTransport` only calls `start()` when `direction !== "outbound"`, bind at least one `"inbound"` or `"duplex"` exchange (or call `wsTransport.start(() => {})`) to open the socket.

---

## 7. Authoring a Custom `IBusTransport`

Implement `IBusTransport` (typically extending `DisposableHost` from `@aster-js/core`) to bridge iframes (`postMessage`), WebRTC `RTCDataChannel`, Worker ports, Electron IPC, or Server-Sent Events:

```ts
import { DisposableHost } from "@aster-js/core";
import { IBusMessage, IBusTransport } from "@aster-js/bus";

export class PostMessageBusTransport extends DisposableHost implements IBusTransport {
    readonly id: string;
    readonly kind = "post-message";

    private readonly _listeners = new Set<(message: IBusMessage) => void>();
    private _paused = false;

    constructor(
        private readonly _targetWindow: Window,
        private readonly _targetOrigin: string,
        id = "post-message-1"
    ) {
        super();
        this.id = id;
        window.addEventListener("message", this._onWindowMessage);
    }

    start(onMessage: (message: IBusMessage) => void): void {
        this.checkIfDisposed();
        this._listeners.add(onMessage);
    }

    send(message: IBusMessage): void {
        if (this.disposed || this._paused) return;
        this._targetWindow.postMessage({ __asterBus: true, message }, this._targetOrigin);
    }

    pause(): void {
        this._paused = true;
    }

    resume(): void {
        this._paused = false;
    }

    private readonly _onWindowMessage = (event: MessageEvent): void => {
        if (this.disposed || this._paused) return;
        if (this._targetOrigin !== "*" && event.origin !== this._targetOrigin) return;
        if (!event.data?.__asterBus || !event.data?.message) return;

        for (const listener of this._listeners) {
            try {
                listener(event.data.message as IBusMessage);
            } catch {
                // Isolate listener failures
            }
        }
    };

    protected dispose(): void {
        this._listeners.clear();
        window.removeEventListener("message", this._onWindowMessage);
    }
}
```

Implementing the optional `pause()` and `resume()` methods also enables `disconnectTransportOnKill: true` when binding a dedicated (non-multiplexed) transport to an exchange.
