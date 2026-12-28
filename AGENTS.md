# `@aster-js/bus` — AI Agent Reference

> Stand-alone, exhaustive technical reference for AI coding agents consuming, extending, or maintaining `@aster-js/bus` (v0.1.0). Every signature and invariant below is verified directly against `src/`.

## 1. Overview & Mental Model

`@aster-js/bus` is a transport-agnostic **Exchange + Binding + Transport Bridge** message bus built on `@aster-js/core` (`IDisposable` / `DisposableHost`) and `@aster-js/ioc`.

Core architectural invariants:
- **Exchanges, not flat topics**: Messages are published to a named exchange (`"exact"` or `"pattern"`) with a string `routingKey`. Subscribers, downstream exchanges, and transports attach via bindings with optional `RoutingMatcher` filters. (Note: there is no `IExchange` interface; exchanges are managed through `IMessageBus` methods and backed by the exported `BusExchange` class.)
- **Always asynchronous**: Local subscriber handlers and outbound transport `send()` calls are scheduled on the macrotask queue (`setTimeout(..., 0)`), never invoked synchronously inside `publish()`.
- **Multi-layer loop & storm safety**: Bridged transports enforce `sourceId === nodeId` loop dropping, bounded FIFO `DeduplicationFilter` (capacity `2048`), origin-transport exclusion, per-publish `visitedExchanges` cycle prevention, and hop `ttl` decrementing (default `4`).
- **Window-scoped unicast & RPC**: Each bus owns a unique `instanceId` (alias of `nodeId`). Publishing with `targetId` delivers only to the matching bus instance; `SubscribeOptions.targetOnly: true` ignores untargeted broadcasts. `request()` / `reply()` run over the built-in exact exchange `BUS_REPLY_EXCHANGE` (`"__bus.reply"`).
- **Opt-in per-exchange safety pipeline**: Passing any `ExchangeOptions` field to `declareExchange()` attaches an `ExchangeSafetyPipeline` implementing `frontendOnly` + origin taint bans, per-partition bounded async queues, auto-disconnect circuit breakers, kill switches, ordered guards, content deduplication, latches, token-bucket rate limiting + `coalesce-latest` throttling, rejection-burst tracking, muting, snapshots, and safety events.

---

## 2. Core Types & Exact TypeScript Signatures

### 2.1 Service Token & `IMessageBus` (`src/abstraction/bus-service-id.ts`, `imessage-bus.ts`)

```ts
export function BusServiceId<T>(name: string): ServiceIdentifier<T>;
// namespace: "@aster-js/bus", unique: true

export type ExchangeType = "exact" | "pattern";

export const IMessageBus: ServiceIdentifier<IMessageBus>;
export const BUS_REPLY_EXCHANGE = "__bus.reply";

export interface IMessageBus extends IDisposable {
    readonly nodeId: string;
    readonly instanceId: string; // alias of nodeId
    readonly safety: IBusSafetyController;

    declareExchange(name: string, type?: ExchangeType, options?: ExchangeOptions): void;
    deleteExchange(name: string): void;

    subscribe<TPayload = unknown>(
        exchange: string,
        matcher: RoutingMatcher,
        handler: BusMessageHandler<TPayload>,
        options?: SubscribeOptions
    ): IDisposable;

    bindExchange(destination: string, source: string, matcher?: RoutingMatcher): IDisposable;
    bindTransport(exchange: string, transport: IBusTransport, options?: TransportBindingOptions): IDisposable;

    publish<TPayload = unknown>(
        exchange: string,
        routingKey: string,
        payload: TPayload,
        options?: PublishOptions
    ): Promise<void>;

    request<TRequest = unknown, TResponse = unknown>(
        exchange: string,
        routingKey: string,
        payload: TRequest,
        timeoutMsOrOptions?: number | RequestOptions
    ): Promise<TResponse>;

    reply<TResponse = unknown>(
        requestMessage: IBusMessage,
        payload: TResponse,
        options?: PublishOptions
    ): Promise<void>;
}
```

Concrete implementation (`src/core/default-message-bus.ts`):
```ts
export class DefaultMessageBus extends DisposableHost implements IMessageBus {
    constructor(instanceId?: string); // defaults to crypto.randomUUID() or timestamp-random fallback
}
```

### 2.2 Messages & Options (`src/abstraction/ibus-message.ts`)

```ts
export interface IBusMessage<TPayload = unknown> {
    readonly id: string;
    readonly exchange: string;
    readonly routingKey: string;
    readonly payload: TPayload;
    readonly sourceId: string;
    readonly targetId?: string;
    readonly timestamp: number;
    readonly correlationId?: string;
    readonly replyTo?: string;
    readonly ttl?: number;
    readonly headers: Readonly<Record<string, unknown>>;
}

export interface PublishOptions {
    readonly targetId?: string;
    readonly correlationId?: string;
    readonly replyTo?: string;
    readonly headers?: Readonly<Record<string, unknown>>;
    readonly ttl?: number; // default: 4
}

export interface RequestOptions {
    readonly timeoutMs?: number; // default: 5000
    readonly targetId?: string;
    readonly headers?: Readonly<Record<string, unknown>>;
    readonly ttl?: number;
}

export interface SubscribeOptions {
    readonly targetOnly?: boolean; // default: false
}

export type BusMessageHandler<TPayload = unknown> = (
    message: IBusMessage<TPayload>
) => Promise<void> | void;
```

### 2.3 Transports & Routing Matchers (`src/abstraction/ibus-transport.ts`)

```ts
export type RoutingMatcher = string | RegExp;
export type TransportDirection = "inbound" | "outbound" | "duplex";

export interface TransportBindingOptions {
    readonly direction?: TransportDirection; // default: "duplex"
    readonly matcher?: RoutingMatcher;
    readonly disconnectTransportOnKill?: boolean; // default: false
}

export interface IBusTransport extends IDisposable {
    readonly id: string;
    readonly kind: string;
    start(onMessage: (message: IBusMessage) => void): Promise<void> | void;
    send(message: IBusMessage): Promise<void> | void;
    pause?(): void;
    resume?(): void;
}
```

### 2.4 `BusExchange`, Routing Helpers & `DeduplicationFilter` (`src/core/`)

```ts
export class BusExchange {
    readonly name: string;
    readonly type: ExchangeType;
    readonly safety?: ExchangeSafetyPipeline;
    readonly frontendOnly: boolean;
    get isKilled(): boolean;

    constructor(name: string, type: ExchangeType, safety?: ExchangeSafetyPipeline, frontendOnly?: boolean);
    kill(reason?: string): void; // default reason: "killed_by_user"
    resume(): void;
    recordKilledDrop(): void;
    getSafetySnapshot(): BusExchangeSafetySnapshot;
    addSubscription<TPayload>(matcher: RoutingMatcher, handler: BusMessageHandler<TPayload>, options?: SubscribeOptions): IDisposable;
    addExchangeBinding(destination: string, matcher?: RoutingMatcher): IDisposable;
    addTransportBinding(transport: IBusTransport, direction: TransportDirection, matcher?: RoutingMatcher, disconnectTransportOnKill?: boolean): IDisposable;
    getKillableTransports(): IBusTransport[];
    getMatchingHandlers(routingKey: string, isTargetedToSelf?: boolean): BusMessageHandler<any>[];
    getMatchingDestinations(routingKey: string): string[];
    getMatchingOutboundTransports(routingKey: string, excludeTransportId?: string): IBusTransport[];
    acceptsInbound(message: IBusMessage, transportId: string): boolean;
    clear(): void;
}

export function validateMatcher(exchangeType: ExchangeType, matcher?: RoutingMatcher): void;
export function matchRoutingKey(matcher: RoutingMatcher | undefined, routingKey: string): boolean;

export class DeduplicationFilter {
    constructor(capacity?: number); // default: 2048
    has(id: string): boolean;
    add(id: string): boolean; // returns false if already seen
    clear(): void;
}
```

---

## 3. IoC Configuration & `@OnMessage` Decorators

### 3.1 `configureBus`, `BusBuilder` & `addBusHandler` (`src/configuration/`)

```ts
export interface IBusBuilder {
    readonly instanceId: string;
    declareExchange(name: string, type?: ExchangeType, options?: ExchangeOptions): this;
    bindExchange(destination: string, source: string, matcher?: RoutingMatcher): this;
    bindTransport(exchange: string, transport: IBusTransport, options?: TransportBindingOptions): this;
}

export class BusBuilder implements IBusBuilder {
    constructor(bus: IMessageBus);
}

export type BusConfigureCallback = (bus: IBusBuilder) => void;

export function configureBus<TBuilder extends IIoCContainerBuilder>(
    builder: TBuilder,
    configure?: BusConfigureCallback,
    busInstance?: IMessageBus
): TBuilder;

export function addBusHandler<T extends object, TBuilder extends IIoCContainerBuilder>(
    builder: TBuilder,
    ctor: Constructor<T>
): TBuilder;
```

Key IoC behaviors:
- `configureBus` registers `IMessageBus` via `services.addInstance(IMessageBus, bus, { scope: ServiceScope.both })` (visible in both root and child containers).
- `addBusHandler` resolves `serviceId = resolveServiceId(ctor)`, registers `ctor` as `ServiceScope.container` scoped, attaches an internal `BusHandlerBinder` via `builder.setupMany(BusHandlerBinder, () => {}, true)`, and automatically unsubscribes all `@OnMessage` handlers when the container disposes.
- Because `addBusHandler` hooks into `setupMany`, you **must** call `await kernel.start()` (or start the `@aster-js/app` application) for `@OnMessage` bindings to activate.

### 3.2 `@OnMessage`, `getMessageBindings` & `bindMessageHandlers` (`src/decorators/on-message.ts`)

```ts
export interface BusMessageBindingDescriptor {
    readonly exchange: string;
    readonly matcher: RoutingMatcher;
    readonly propertyKey: string | symbol;
    readonly options?: SubscribeOptions;
}

export function OnMessage(
    exchange: string,
    matcher: RoutingMatcher,
    options?: SubscribeOptions
): MethodDecorator;

export function getMessageBindings(target: object): ReadonlyArray<BusMessageBindingDescriptor>;
export function bindMessageHandlers(bus: IMessageBus, instance: object): IDisposable;
```

- `@OnMessage` throws synchronously if `exchange` is empty or not a string.
- `getMessageBindings` walks the full prototype chain (excluding `Object.prototype`), so inherited decorated methods are supported.
- `bindMessageHandlers` binds every decorated method with `fn.call(instance, msg)` and returns a composite `IDisposable`.

---

## 4. Built-In Transports (`src/transports/`)

| Class | `kind` | Constructor | `pause`/`resume`? | Notes |
| :--- | :--- | :--- | :---: | :--- |
| `MemoryBusHub` | — | `new MemoryBusHub()` | — | Shared in-process router (`register(id, listener)`, `dispatch(senderId, msg)`). Excludes sender on dispatch. |
| `MemoryBusTransport` | `"memory"` | `new MemoryBusTransport(hub: MemoryBusHub, id?: string)` | No | Bridges isolated `DefaultMessageBus` instances or IoC containers in-memory (ideal for unit tests & micro-frontends). |
| `BroadcastBusTransport` | `"broadcast"` | `new BroadcastBusTransport(channelName: string, id?: string)` | No | Browser `BroadcastChannel` bridge across same-origin tabs/windows/workers. Silently no-ops if `BroadcastChannel` is undefined (e.g., Node). |
| `WebSocketBusTransport` | `"websocket"` | `new WebSocketBusTransport(endpointUrl: string, options?: WebSocketBusTransportOptions)` | No | Single shared multiplexed WebSocket across multiple exchanges; exponential-backoff reconnect; silent no-op while disconnected; `get connected(): boolean`. |

```ts
export interface WebSocketBusTransportOptions {
    readonly id?: string;
    readonly peerId?: string;                  // default: "browser-<random>"
    readonly initialReconnectDelayMs?: number; // default: 1_000 (min: 50)
    readonly maxReconnectDelayMs?: number;     // default: 15_000 (min: initialReconnectDelayMs)
    readonly webSocketFactory?: (url: string) => WebSocket;
    readonly onStateChange?: (connected: boolean) => void;
}
```

`WebSocketBusTransport` URL resolution:
- Relative paths (not matching `/^wss?:\/\//i`) are resolved against `window.location` (`https:` -> `wss:`, else `ws:`).
- Appends `?peer=<peerId>&kind=browser` (or `&peer=...`) unless `peer=` is already present in the URL.
- Drops malformed JSON or payloads missing string `id`, `exchange`, or `routingKey`.

---

## 5. Routing, Loop Prevention, TTL, Targeting & RPC Rules

### 5.1 Exchange & Matcher Rules
- `declareExchange(name, type = "exact", options?)`:
  - Re-declaring an existing exchange with the **same** `type` is a silent no-op (existing `options` are **not** replaced or merged).
  - Re-declaring with a **different** `type` throws an `Error`.
- `type === "exact"` rejects `RegExp` matchers on `subscribe`, `bindExchange`, and `bindTransport` (`validateMatcher` throws).
- `matchRoutingKey` resets `matcher.lastIndex = 0` when `matcher.global || matcher.sticky` is true, preventing stateful `/g` or `/y` misses.
- `subscribe`, `bindExchange`, `bindTransport` throw `Exchange "<name>" is not declared.` if the exchange does not exist. `publish` to an undeclared exchange silently no-ops.
- `deleteExchange(BUS_REPLY_EXCHANGE)` throws.

### 5.2 Inbound Transport Gate & Loop/TTL/Dedupe Rules
When a message arrives on a bound transport for `exchangeName`:
1. Drop if `this.disposed`.
2. Drop if `message.exchange && message.exchange !== exchangeName`.
3. **Self-loop block**: Drop if `message.sourceId === this.nodeId`.
4. **Message ID dedupe**: Drop if `this._dedup.has(message.id)` (FIFO window of `2048` IDs; `publish()` also inserts local IDs into `_dedup`).
5. **Hop TTL gate**: Drop if `message.ttl !== undefined && message.ttl <= 0`.
6. **Kill check**: If `exchange.isKilled`, record drop + emit `dropped` (`reason: "exchange_killed"`), return.
7. **Binding filter**: Drop if `!exchange.acceptsInbound(message, transportId)` (verifies a binding for `transportId` with `direction !== "outbound"` whose `matcher` matches `routingKey`).
8. Record `message.id` in `_dedup`, normalize `exchange: exchangeName`, dispatch into exchange.

On outbound transport forwarding:
- `nextTtl = (message.ttl ?? 4) - 1`. Forwarded only when `nextTtl >= 0`.
- Excludes bindings with `direction === "inbound"` and excludes `originTransportId` (never echoes back to the transport it arrived from).
- Exchange-to-exchange forwarding (`bindExchange(destination, source, matcher?)`) tracks `visitedExchanges: Set<string>` per dispatch to prevent cycles (`A -> B -> A` visits each exchange once).

### 5.3 Window Targeting & RPC
- `hasTarget = typeof message.targetId === "string" && message.targetId.length > 0`
- `isTargetedToSelf = hasTarget && message.targetId === this.nodeId`
- **Local delivery** occurs iff `!hasTarget || isTargetedToSelf`.
- **Outbound transport forwarding** occurs iff `!hasTarget || !isTargetedToSelf` (self-targeted messages **never** cross outbound transports).
- **`SubscribeOptions.targetOnly: true`**: Handler is invoked **only** when `isTargetedToSelf === true`; untargeted broadcasts are ignored.
- **`bus.request(exchange, routingKey, payload, timeoutMsOrOptions = 5000)`**:
  - Generates `correlationId` and `replyTo = "reply." + correlationId`.
  - Subscribes temporarily on `BUS_REPLY_EXCHANGE` (`"__bus.reply"`) for exact key `replyTo`, filtering `msg.correlationId === correlationId`.
  - Rejects with `Bus request to "<exchange>/<routingKey>" timed out after <timeoutMs>ms.` on timeout and cleans up subscription.
- **`bus.reply(requestMessage, payload, options?)`**:
  - No-op if `!requestMessage.replyTo`.
  - Publishes to `BUS_REPLY_EXCHANGE` with routing key `requestMessage.replyTo`, defaulting `correlationId: requestMessage.correlationId` and `targetId: requestMessage.sourceId`.
  - **Cross-bus RPC requirement**: Every participating bus must bind `BUS_REPLY_EXCHANGE` to the shared transport (`direction: "duplex"`).

---

## 6. Exchange Safety & Flow Control APIs (`src/abstraction/ibus-safety.ts`)

### 6.1 Header Constants & `ExchangeOptions`

```ts
export const BUS_HEADER_ORIGIN = "x-luna-origin";
export const BUS_HEADER_FRONTEND_ONLY = "x-luna-frontend-only";

export type BusPartitionKeyResolver = (message: IBusMessage) => string;

export interface ExchangeOptions {
    readonly frontendOnly?: boolean;
    readonly partitionBy?: BusPartitionKeyResolver;
    readonly guards?: ReadonlyArray<IBusMessageGuard>;
    readonly rateLimit?: BusRateLimitPolicy;
    readonly queue?: BusQueuePolicy;
    readonly latches?: ReadonlyArray<BusLatchPolicy>;
    readonly rejections?: ReadonlyArray<BusRejectionPolicy>;
    readonly contentDedupe?: BusContentDedupePolicy;
    readonly onSafetyEvent?: (event: BusSafetyEvent) => void;
}
```

### 6.2 Policy & Guard Types

```ts
export interface BusRateLimitRule {
    readonly maxPerWindow: number;
    readonly windowMs: number;
    readonly burst?: number;                               // default: maxPerWindow
    readonly minIntervalMs?: number;
    readonly throttleMode?: "drop" | "coalesce-latest";    // default: "drop"
}

export interface BusPerKeyRateLimitRule extends Partial<BusRateLimitRule> {
    readonly matcher: RoutingMatcher;
}

export interface BusRateLimitPolicy extends BusRateLimitRule {
    readonly perKey?: ReadonlyArray<BusPerKeyRateLimitRule>;
}

export interface BusQueuePolicy {
    readonly maxSize: number;
    readonly disconnectThreshold?: number;           // default: maxSize (clamped to [1, maxSize])
    readonly maxViolationsBeforeDisconnect?: number;
    readonly violationWindowMs?: number;             // default: 30_000 (min: 1_000)
    readonly maxBatchPerTick?: number;               // default: 8 (min: 1)
    readonly maxPartitions?: number;                 // default: 128 (min: 1)
}

export interface BusLatchPolicy {
    readonly matchers: ReadonlyArray<RoutingMatcher>;
    readonly latchAfterCount?: number;               // default: 1
    readonly allowWhileLatched?: (message: IBusMessage) => boolean;
}

export interface BusContentDedupePolicy {
    readonly windowMs: number;
    readonly keySelector?: (message: IBusMessage) => string;
    // default key: `${message.routingKey}:${JSON.stringify(message.payload)}`
}

export interface BusRejectionPolicy {
    readonly matchers: ReadonlyArray<RoutingMatcher>;
    readonly burstThreshold: number;
    readonly windowMs: number;
}

export interface BusRejectionStatus {
    readonly countInWindow: number;
    readonly threshold: number;
    readonly windowMs: number;
    readonly burstDetected: boolean;
    readonly firstRejectionMs?: number;
}

export interface BusGuardContext {
    readonly exchange: string;
    readonly partitionId: string;
    readonly originTransportId?: string;
}

export type BusAuthorizationDecision =
    | { readonly allowed: true; readonly transformedMessage?: IBusMessage }
    | { readonly allowed: false; readonly code: string; readonly reason: string };

export interface IBusMessageGuard {
    readonly name: string;
    readonly order?: number; // sorted ascending; default: 0
    evaluate(message: IBusMessage, context: BusGuardContext): BusAuthorizationDecision;
}
```

### 6.3 Events, Snapshots & `IBusSafetyController`

```ts
export type BusSafetyDropReason =
    | "exchange_killed"
    | "partition_disconnected"
    | "partition_muted"
    | "key_muted"
    | "key_latched"
    | "guard_denied"
    | "rate_limited"
    | "throttled"
    | "content_deduplicated"
    | "queue_overflow";

export type BusSafetyEventKind =
    | "dropped"
    | "disconnected"
    | "reconnected"
    | "killed"
    | "resumed"
    | "latched"
    | "unlocked"
    | "muted"
    | "rejection_burst";

export interface BusSafetyEvent {
    readonly kind: BusSafetyEventKind;
    readonly exchange: string;
    readonly partitionId: string;
    readonly routingKey?: string;
    readonly reason?: BusSafetyDropReason | string;
    readonly guardName?: string;
    readonly queueDepth?: number;
    readonly timestamp: number;
}

export interface BusPartitionSafetySnapshot {
    readonly partitionId: string;
    readonly disconnected: boolean;
    readonly disconnectReason?: string;
    readonly muted: boolean;
    readonly mutedKeys: ReadonlyArray<string>;
    readonly latchedKeys: ReadonlyArray<string>;
    readonly queueDepth: number;
    readonly droppedCount: number;
    readonly violationCount: number;
}

export interface BusExchangeSafetySnapshot {
    readonly exchange: string;
    readonly killed: boolean;
    readonly killReason?: string;
    readonly totalDropped: number;
    readonly partitions: ReadonlyArray<BusPartitionSafetySnapshot>;
}

export interface IBusSafetyController {
    killExchange(exchange: string, reason?: string): void;
    resumeExchange(exchange: string): void;
    isExchangeKilled(exchange: string): boolean;
    disconnectPartition(exchange: string, partitionId: string, reason?: string): void;
    reconnectPartition(exchange: string, partitionId: string): void;
    mutePartition(exchange: string, partitionId: string, muted: boolean): void;
    setMutedKeys(exchange: string, partitionId: string, keys: ReadonlyArray<string>): void;
    unlockLatch(exchange: string, partitionId: string, routingKey?: string): void;
    recordRejection(exchange: string, partitionId: string, routingKey: string): BusRejectionStatus;
    clearRejections(exchange: string, partitionId: string, routingKey?: string): void;
    removePartition(exchange: string, partitionId: string): void;
    getSnapshot(exchange: string): BusExchangeSafetySnapshot | undefined;
    onSafetyEvent(listener: (event: BusSafetyEvent) => void): IDisposable;
}
```

---

## 7. Exact Safety Pipeline Execution Order

Verified directly from `ExchangeSafetyPipeline.submit()`, `ExchangeSafetyPipeline.processItem()`, and `DefaultMessageBus.deliverToExchange()`:

```text
Ingress (publish or inbound transport after sourceId/dedupe/TTL/matcher gate)
  │
  ├─ [Phase A: Synchronous Ingress — ExchangeSafetyPipeline.submit()]
  │   1. Exchange kill switch        -> drop("exchange_killed") [no violation]
  │   2. Partition resolution        -> partitionBy(msg) || "__default__" (LRU evict if >= maxPartitions)
  │   3. Partition disconnected      -> O(1) drop("partition_disconnected") [no violation]
  │   4. Partition muted             -> drop("partition_muted") [no violation]
  │   5. Key muted                   -> drop("key_muted") [no violation]
  │   6. Bounded async queue (if `queue` configured):
  │        - queue.length >= disconnectThreshold -> disconnectPartition("queue_threshold_exceeded") & flush
  │        - queue.length >= maxSize             -> drop("queue_overflow") [VIOLATION]
  │        - enqueue; re-check queue.length >= disconnectThreshold -> disconnectPartition & flush
  │        - schedule macrotask drain (up to maxBatchPerTick per tick)
  │        (If `queue` is omitted, jumps directly to Phase B.)
  │
  ├─ [Phase B: Per-Item Evaluation — ExchangeSafetyPipeline.processItem()]
  │   0. Re-check killed / disconnected / muted / mutedKeys
  │   1. Ordered guards (`order` asc) -> deny: drop("guard_denied", guardName) [VIOLATION]
  │                                   -> allow + transformedMessage: replaces message for later stages
  │   2. Content deduplication        -> duplicate in windowMs: drop("content_deduplicated") [no violation]
  │   3. Latch check                  -> latched & allowWhileLatched(msg): bypass rate limit & dispatch
  │                                      (does NOT unlock latch)
  │                                   -> latched otherwise: drop("key_latched") [no violation]
  │   4. Rate limit & throttle:
  │        a. minIntervalMs check     -> throttleMode === "coalesce-latest": store latest & schedule trailing timer
  │                                   -> throttleMode === "drop": drop("throttled") [no violation]
  │        b. perKey TokenBucket      -> empty: drop("rate_limited") [VIOLATION]
  │        c. base TokenBucket        -> empty: drop("rate_limited") [VIOLATION]
  │        d. record lastAcceptedByRule timestamp
  │   5. Latch arming                 -> increment count; if >= latchAfterCount -> latch + emit("latched")
  │
  └─ [Phase C: Delivery — DefaultMessageBus.deliverToExchange()]
      1. frontendOnly stamping        -> if exchange.frontendOnly, stamps `x-luna-frontend-only: true`
      2. Window targeting             -> local delivery if !targetId || targetId === nodeId (honoring targetOnly)
      3. Outbound transport gate      -> BLOCKED if exchange.frontendOnly
                                         OR headers["x-luna-frontend-only"] === true | "true"
                                         OR headers["x-luna-origin"] === "terminal" | "ai-terminal"
                                         OR self-targeted OR nextTtl < 0
      4. Exchange-to-exchange forward -> clones with destination exchange (preserving taint headers!)
```

**Violations counting toward `maxViolationsBeforeDisconnect`**: ONLY `queue_overflow`, `guard_denied`, and `rate_limited` increment `violationTimestamps`. Drops from `exchange_killed`, `partition_disconnected`, `partition_muted`, `key_muted`, `content_deduplicated`, `key_latched`, and `throttled` do **not** trip violation auto-disconnect.

---

## 8. Common Pitfalls & Anti-Patterns

1. **Importing a nonexistent `IExchange` interface**: `@aster-js/bus` exports `IMessageBus`, `ExchangeType`, `ExchangeOptions`, and the concrete `BusExchange` class — there is no `IExchange` interface.
2. **Binding `WebSocketBusTransport` exclusively with `direction: "outbound"`**: `DefaultMessageBus.bindTransport` only calls `transport.start(...)` when `direction !== "outbound"`, and `WebSocketBusTransport` opens its socket inside `start()`. If a `WebSocketBusTransport` is bound *only* as `"outbound"`, the socket will never connect unless at least one `"inbound"`/`"duplex"` binding exists or `transport.start(...)` is called explicitly.
3. **Forgetting to bind `BUS_REPLY_EXCHANGE` for cross-bus RPC**: `bus.request()` and `bus.reply()` route replies through `BUS_REPLY_EXCHANGE` (`"__bus.reply"`). If two buses communicate over `MemoryBusTransport`, `BroadcastBusTransport`, or `WebSocketBusTransport`, both buses must bind `BUS_REPLY_EXCHANGE` (`direction: "duplex"`) to the transport, or RPC calls will always time out.
4. **Assuming `declareExchange()` merges or updates `ExchangeOptions`**: Re-declaring an already-declared exchange with the same `type` is a silent no-op — new `options` are ignored. Declare exchanges with their full `ExchangeOptions` once during bootstrap (or delete and re-declare).
5. **Passing `RegExp` matchers to `"exact"` exchanges**: `subscribe`, `bindExchange`, and `bindTransport` all throw when given a `RegExp` on an `"exact"` exchange. Use `"pattern"` whenever regex matching is needed.
6. **Expecting `await bus.publish()` to wait for handlers on queued exchanges**: Without `options.queue`, `await bus.publish(...)` resolves after scheduled local handlers complete. With `options.queue`, `publish()` resolves immediately after enqueuing; handlers run asynchronously on subsequent macrotask drain ticks.
7. **Forgetting `await kernel.start()` with `addBusHandler()`**: `addBusHandler()` uses `builder.setupMany(...)`, so `@OnMessage` subscriptions are not active until the IoC container starts.
8. **Using `disconnectTransportOnKill: true` on a multiplexed transport**: Never set `disconnectTransportOnKill: true` on a transport shared across multiple exchanges (like a single `WebSocketBusTransport`). Also note that none of the three built-in transports implement `pause()`/`resume()`; this flag only affects custom transports that implement those optional methods.
9. **Assuming `perKey` rate limits replace the partition-wide token bucket**: When a `perKey` rule matches, **both** the per-key `TokenBucket` and the partition-wide base `TokenBucket` must succeed. Make sure the base `maxPerWindow`/`burst` accommodates the sum of all per-key allowances in the partition.
10. **Calling partition safety methods on an exchange without `ExchangeOptions`**: `killExchange`/`resumeExchange`/`isExchangeKilled`/`getSnapshot` work on all exchanges, but partition methods (`disconnectPartition`, `mutePartition`, `unlockLatch`, `setMutedKeys`, `removePartition`, `recordRejection`) require an `ExchangeSafetyPipeline` (declared by passing at least one `ExchangeOptions` property).
11. **Disposing a `bindTransport()` handle expecting it to close the transport**: Disposing the `IDisposable` returned by `bindTransport` removes only that exchange binding. Bound transports are disposed when the `DefaultMessageBus` itself is disposed (or when you dispose the transport directly).
12. **Setting `disconnectThreshold` equal to your expected normal burst**: Because `submit()` checks `queue.length >= disconnectThreshold` **after** pushing each item, accumulating `disconnectThreshold` items before a drain tick runs immediately flushes the queue and disconnects the partition (delivering 0 of those queued items). Set `disconnectThreshold` above normal synchronous burst size.

---

## 9. Commands & Detailed Guides

```bash
npm run build       # Compile TypeScript declarations and ESM output to ./lib
npm run test:node   # Run full Mocha/Chai/Sinon test suite in Node (headless)
npm test            # Run Karma + ChromeHeadless browser test suite
npm run debug       # Run Karma in interactive debug mode
```

For deep-dive guides with full examples, see:
- [`doc/architecture-and-transports.md`](./doc/architecture-and-transports.md)
- [`doc/safety-and-flow-control.md`](./doc/safety-and-flow-control.md)
