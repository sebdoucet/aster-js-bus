import { DisposableHost, IDisposable } from "@aster-js/core";
import {
    BUS_HEADER_FRONTEND_ONLY, BUS_HEADER_ORIGIN, BusMessageHandler, ExchangeOptions, ExchangeType,
    IBusMessage, IBusSafetyController, IBusTransport, IMessageBus, PublishOptions, RequestOptions,
    RoutingMatcher, SubscribeOptions, TransportBindingOptions
} from "../abstraction";
import { BusExchange } from "./bus-exchange";
import { DeduplicationFilter } from "./deduplication-filter";
import { DefaultBusSafetyController, ExchangeSafetyPipeline } from "./safety";

export const BUS_REPLY_EXCHANGE = "__bus.reply";

function generateId(): string {
    if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
        return crypto.randomUUID();
    }
    return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

function scheduleAsync<T>(fn: () => Promise<T> | T): Promise<T> {
    return new Promise<T>((resolve, reject) => {
        setTimeout(() => {
            Promise.resolve().then(fn).then(resolve, reject);
        }, 0);
    });
}

function hasSafetyOptions(options?: ExchangeOptions): options is ExchangeOptions {
    if (!options) return false;
    return Boolean(
        options.frontendOnly
        || options.partitionBy
        || (options.guards && options.guards.length > 0)
        || options.rateLimit
        || options.queue
        || (options.latches && options.latches.length > 0)
        || (options.rejections && options.rejections.length > 0)
        || options.contentDedupe
        || options.onSafetyEvent
    );
}

function isFrontendOnlyMessage(message: IBusMessage): boolean {
    const headers = message.headers;
    if (!headers) return false;
    if (headers[BUS_HEADER_FRONTEND_ONLY] === true || headers[BUS_HEADER_FRONTEND_ONLY] === "true") {
        return true;
    }
    const origin = headers[BUS_HEADER_ORIGIN];
    return typeof origin === "string" && (origin === "terminal" || origin === "ai-terminal");
}

export class DefaultMessageBus extends DisposableHost implements IMessageBus {
    private readonly _exchanges = new Map<string, BusExchange>();
    private readonly _dedup = new DeduplicationFilter();
    private readonly _ownedTransports = new Set<IBusTransport>();
    private readonly _safetyController: DefaultBusSafetyController;

    readonly nodeId: string;

    get instanceId(): string {
        return this.nodeId;
    }

    get safety(): IBusSafetyController {
        return this._safetyController;
    }

    constructor(instanceId?: string) {
        super();
        this.nodeId = instanceId ?? generateId();
        this._safetyController = new DefaultBusSafetyController(
            name => this._exchanges.get(name),
            (exchange, killed) => {
                for (const transport of exchange.getKillableTransports()) {
                    try {
                        if (killed) {
                            transport.pause?.();
                        } else {
                            transport.resume?.();
                        }
                    } catch {
                        // Ignore transport lifecycle hook errors
                    }
                }
            }
        );
        this.declareExchange(BUS_REPLY_EXCHANGE, "exact");
    }

    declareExchange(name: string, type: ExchangeType = "exact", options?: ExchangeOptions): void {
        this.checkIfDisposed();
        const existing = this._exchanges.get(name);
        if (existing) {
            if (existing.type !== type) {
                throw new Error(`Exchange "${name}" is already declared with type "${existing.type}" (requested "${type}").`);
            }
            return;
        }

        const safetyPipeline = hasSafetyOptions(options)
            ? new ExchangeSafetyPipeline(
                name,
                options,
                (msg, visited, originTransportId) => this.deliverToExchange(name, msg, visited, originTransportId),
                ev => this._safetyController.emitEvent(ev)
            )
            : undefined;

        this._exchanges.set(name, new BusExchange(name, type, safetyPipeline, options?.frontendOnly === true));
    }

    deleteExchange(name: string): void {
        this.checkIfDisposed();
        if (name === BUS_REPLY_EXCHANGE) {
            throw new Error(`Cannot delete built-in reply exchange "${BUS_REPLY_EXCHANGE}".`);
        }
        const exchange = this._exchanges.get(name);
        if (exchange) {
            exchange.clear();
            this._exchanges.delete(name);
        }
    }

    subscribe<TPayload = unknown>(
        exchange: string,
        matcher: RoutingMatcher,
        handler: BusMessageHandler<TPayload>,
        options?: SubscribeOptions
    ): IDisposable {
        this.checkIfDisposed();
        const target = this.getExchangeOrThrow(exchange);
        return target.addSubscription(matcher, handler, options);
    }

    bindExchange(destination: string, source: string, matcher?: RoutingMatcher): IDisposable {
        this.checkIfDisposed();
        this.getExchangeOrThrow(destination);
        const src = this.getExchangeOrThrow(source);
        return src.addExchangeBinding(destination, matcher);
    }

    bindTransport(
        exchange: string,
        transport: IBusTransport,
        options?: TransportBindingOptions
    ): IDisposable {
        this.checkIfDisposed();
        const target = this.getExchangeOrThrow(exchange);
        const direction = options?.direction ?? "duplex";
        const bindingDisposable = target.addTransportBinding(
            transport,
            direction,
            options?.matcher,
            options?.disconnectTransportOnKill === true
        );

        this._ownedTransports.add(transport);

        if (direction !== "outbound") {
            void transport.start(incoming => {
                void this.handleInboundTransportMessage(exchange, transport.id, incoming);
            });
        }

        return IDisposable.create(() => {
            bindingDisposable[Symbol.dispose]();
        });
    }

    async publish<TPayload = unknown>(
        exchange: string,
        routingKey: string,
        payload: TPayload,
        options?: PublishOptions
    ): Promise<void> {
        this.checkIfDisposed();
        const message: IBusMessage<TPayload> = {
            id: generateId(),
            exchange,
            routingKey,
            payload,
            sourceId: this.nodeId,
            targetId: options?.targetId,
            timestamp: Date.now(),
            correlationId: options?.correlationId,
            replyTo: options?.replyTo,
            ttl: options?.ttl ?? 4,
            headers: options?.headers ? { ...options.headers } : {}
        };

        this._dedup.add(message.id);
        await this.dispatchToExchange(exchange, message, new Set<string>());
    }

    request<TRequest = unknown, TResponse = unknown>(
        exchange: string,
        routingKey: string,
        payload: TRequest,
        timeoutMsOrOptions: number | RequestOptions = 5000
    ): Promise<TResponse> {
        this.checkIfDisposed();
        const opts: RequestOptions = typeof timeoutMsOrOptions === "number"
            ? { timeoutMs: timeoutMsOrOptions }
            : timeoutMsOrOptions;
        const timeoutMs = opts.timeoutMs ?? 5000;
        const correlationId = generateId();
        const replyTo = `reply.${correlationId}`;

        return new Promise<TResponse>((resolve, reject) => {
            let settled = false;

            const timer = setTimeout(() => {
                if (!settled) {
                    settled = true;
                    subscription[Symbol.dispose]();
                    reject(new Error(`Bus request to "${exchange}/${routingKey}" timed out after ${timeoutMs}ms.`));
                }
            }, timeoutMs);

            const subscription = this.subscribe<TResponse>(BUS_REPLY_EXCHANGE, replyTo, msg => {
                if (msg.correlationId !== correlationId || settled) return;
                settled = true;
                clearTimeout(timer);
                subscription[Symbol.dispose]();
                resolve(msg.payload);
            });

            this.publish(exchange, routingKey, payload, {
                targetId: opts.targetId,
                correlationId,
                replyTo,
                headers: opts.headers,
                ttl: opts.ttl
            }).catch(err => {
                if (!settled) {
                    settled = true;
                    clearTimeout(timer);
                    subscription[Symbol.dispose]();
                    reject(err);
                }
            });
        });
    }

    async reply<TResponse = unknown>(
        requestMessage: IBusMessage,
        payload: TResponse,
        options?: PublishOptions
    ): Promise<void> {
        this.checkIfDisposed();
        if (!requestMessage.replyTo) return;
        await this.publish(BUS_REPLY_EXCHANGE, requestMessage.replyTo, payload, {
            ...options,
            correlationId: options?.correlationId ?? requestMessage.correlationId,
            targetId: options?.targetId ?? requestMessage.sourceId
        });
    }

    private async handleInboundTransportMessage(
        exchangeName: string,
        transportId: string,
        message: IBusMessage
    ): Promise<void> {
        if (this.disposed) return;
        if (message.exchange && message.exchange !== exchangeName) return;
        if (message.sourceId === this.nodeId) return;
        if (this._dedup.has(message.id)) return;
        if (message.ttl !== undefined && message.ttl <= 0) return;

        const exchange = this._exchanges.get(exchangeName);
        if (!exchange) return;
        if (exchange.isKilled) {
            if (!exchange.safety) {
                exchange.recordKilledDrop();
                this._safetyController.emitEvent({
                    kind: "dropped",
                    exchange: exchangeName,
                    partitionId: "__default__",
                    routingKey: message.routingKey,
                    reason: "exchange_killed",
                    timestamp: Date.now()
                });
            } else {
                await exchange.safety.submit(message, new Set<string>(), transportId);
            }
            return;
        }
        if (!exchange.acceptsInbound(message, transportId)) return;

        this._dedup.add(message.id);
        const inboundMessage: IBusMessage = {
            ...message,
            exchange: exchangeName
        };
        await this.dispatchToExchange(exchangeName, inboundMessage, new Set<string>(), transportId);
    }

    private async dispatchToExchange(
        exchangeName: string,
        message: IBusMessage,
        visitedExchanges: Set<string>,
        originTransportId?: string
    ): Promise<void> {
        if (visitedExchanges.has(exchangeName)) return;
        visitedExchanges.add(exchangeName);

        const exchange = this._exchanges.get(exchangeName);
        if (!exchange) return;

        if (exchange.safety) {
            await exchange.safety.submit(message, visitedExchanges, originTransportId);
            return;
        }

        if (exchange.isKilled) {
            exchange.recordKilledDrop();
            this._safetyController.emitEvent({
                kind: "dropped",
                exchange: exchangeName,
                partitionId: "__default__",
                routingKey: message.routingKey,
                reason: "exchange_killed",
                timestamp: Date.now()
            });
            return;
        }

        await this.deliverToExchange(exchangeName, message, visitedExchanges, originTransportId);
    }

    private async deliverToExchange(
        exchangeName: string,
        message: IBusMessage,
        visitedExchanges: Set<string>,
        originTransportId?: string
    ): Promise<void> {
        if (this.disposed) return;

        const exchange = this._exchanges.get(exchangeName);
        if (!exchange || exchange.isKilled) return;

        const effectiveMessage: IBusMessage = exchange.frontendOnly && !message.headers[BUS_HEADER_FRONTEND_ONLY]
            ? {
                ...message,
                headers: {
                    ...message.headers,
                    [BUS_HEADER_FRONTEND_ONLY]: true
                }
            }
            : message;

        const hasTarget = typeof effectiveMessage.targetId === "string" && effectiveMessage.targetId.length > 0;
        const isTargetedToSelf = hasTarget && effectiveMessage.targetId === this.nodeId;
        const isForThisInstance = !hasTarget || isTargetedToSelf;
        const shouldForwardToTransports = !hasTarget || !isTargetedToSelf;

        const tasks: Promise<void>[] = [];

        if (isForThisInstance) {
            const handlers = exchange.getMatchingHandlers(effectiveMessage.routingKey, isTargetedToSelf);
            for (const handler of handlers) {
                tasks.push(scheduleAsync(() => handler(effectiveMessage)));
            }
        }

        const nextTtl = (effectiveMessage.ttl ?? 4) - 1;
        const bannedFromOutbound = exchange.frontendOnly || isFrontendOnlyMessage(effectiveMessage);
        if (shouldForwardToTransports && !bannedFromOutbound && nextTtl >= 0) {
            const transports = exchange.getMatchingOutboundTransports(effectiveMessage.routingKey, originTransportId);
            const bridgedMessage: IBusMessage = { ...effectiveMessage, ttl: nextTtl };
            for (const transport of transports) {
                tasks.push(scheduleAsync(() => transport.send(bridgedMessage)));
            }
        }

        const destinations = exchange.getMatchingDestinations(effectiveMessage.routingKey);
        for (const dest of destinations) {
            const forwarded: IBusMessage = { ...effectiveMessage, exchange: dest };
            tasks.push(this.dispatchToExchange(dest, forwarded, visitedExchanges, originTransportId));
        }

        await Promise.all(tasks);
    }

    private getExchangeOrThrow(name: string): BusExchange {
        const exchange = this._exchanges.get(name);
        if (!exchange) {
            throw new Error(`Exchange "${name}" is not declared.`);
        }
        return exchange;
    }

    protected dispose(): void {
        this._safetyController.clearListeners();
        for (const exchange of this._exchanges.values()) {
            exchange.clear();
        }
        this._exchanges.clear();
        for (const transport of this._ownedTransports) {
            IDisposable.safeDispose(transport);
        }
        this._ownedTransports.clear();
        this._dedup.clear();
    }
}
