import { IDisposable } from "@aster-js/core";
import {
    BusExchangeSafetySnapshot, BusMessageHandler, ExchangeType, IBusMessage, IBusTransport,
    RoutingMatcher, SubscribeOptions, TransportDirection
} from "../abstraction";
import { matchRoutingKey, validateMatcher } from "./routing-matcher";
import { ExchangeSafetyPipeline } from "./safety";

export interface SubscriptionBinding {
    readonly matcher: RoutingMatcher;
    readonly handler: BusMessageHandler<any>;
    readonly targetOnly: boolean;
}

export interface ExchangeForwardBinding {
    readonly destination: string;
    readonly matcher?: RoutingMatcher;
}

export interface TransportBridgeBinding {
    readonly transport: IBusTransport;
    readonly direction: TransportDirection;
    readonly matcher?: RoutingMatcher;
    readonly disconnectTransportOnKill: boolean;
}

export class BusExchange {
    private readonly _subscriptions = new Set<SubscriptionBinding>();
    private readonly _exchangeBindings = new Set<ExchangeForwardBinding>();
    private readonly _transportBindings = new Set<TransportBridgeBinding>();
    private _killed = false;
    private _killReason?: string;
    private _killedDrops = 0;

    get isKilled(): boolean {
        return this.safety ? this.safety.isKilled : this._killed;
    }

    constructor(
        readonly name: string,
        readonly type: ExchangeType,
        readonly safety?: ExchangeSafetyPipeline,
        readonly frontendOnly = false
    ) { }

    kill(reason = "killed_by_user"): void {
        this._killed = true;
        this._killReason = reason;
        this.safety?.kill(reason);
    }

    resume(): void {
        this._killed = false;
        this._killReason = undefined;
        this.safety?.resume();
    }

    recordKilledDrop(): void {
        this._killedDrops++;
    }

    getSafetySnapshot(): BusExchangeSafetySnapshot {
        if (this.safety) {
            return this.safety.getSnapshot();
        }
        return {
            exchange: this.name,
            killed: this._killed,
            killReason: this._killReason,
            totalDropped: this._killedDrops,
            partitions: []
        };
    }

    addSubscription<TPayload>(
        matcher: RoutingMatcher,
        handler: BusMessageHandler<TPayload>,
        options?: SubscribeOptions
    ): IDisposable {
        validateMatcher(this.type, matcher);
        const binding: SubscriptionBinding = {
            matcher,
            handler,
            targetOnly: options?.targetOnly === true
        };
        this._subscriptions.add(binding);
        return IDisposable.create(() => {
            this._subscriptions.delete(binding);
        });
    }

    addExchangeBinding(destination: string, matcher?: RoutingMatcher): IDisposable {
        validateMatcher(this.type, matcher);
        const binding: ExchangeForwardBinding = { destination, matcher };
        this._exchangeBindings.add(binding);
        return IDisposable.create(() => {
            this._exchangeBindings.delete(binding);
        });
    }

    addTransportBinding(
        transport: IBusTransport,
        direction: TransportDirection,
        matcher?: RoutingMatcher,
        disconnectTransportOnKill = false
    ): IDisposable {
        validateMatcher(this.type, matcher);
        const binding: TransportBridgeBinding = {
            transport,
            direction,
            matcher,
            disconnectTransportOnKill
        };
        this._transportBindings.add(binding);
        return IDisposable.create(() => {
            this._transportBindings.delete(binding);
        });
    }

    getKillableTransports(): IBusTransport[] {
        const result: IBusTransport[] = [];
        for (const binding of this._transportBindings) {
            if (binding.disconnectTransportOnKill) {
                result.push(binding.transport);
            }
        }
        return result;
    }

    getMatchingHandlers(routingKey: string, isTargetedToSelf = false): BusMessageHandler<any>[] {
        const result: BusMessageHandler<any>[] = [];
        for (const sub of this._subscriptions) {
            if (sub.targetOnly && !isTargetedToSelf) continue;
            if (matchRoutingKey(sub.matcher, routingKey)) {
                result.push(sub.handler);
            }
        }
        return result;
    }

    getMatchingDestinations(routingKey: string): string[] {
        const result: string[] = [];
        for (const binding of this._exchangeBindings) {
            if (matchRoutingKey(binding.matcher, routingKey)) {
                result.push(binding.destination);
            }
        }
        return result;
    }

    getMatchingOutboundTransports(routingKey: string, excludeTransportId?: string): IBusTransport[] {
        const result: IBusTransport[] = [];
        for (const binding of this._transportBindings) {
            if (binding.direction === "inbound") continue;
            if (excludeTransportId && binding.transport.id === excludeTransportId) continue;
            if (matchRoutingKey(binding.matcher, routingKey)) {
                result.push(binding.transport);
            }
        }
        return result;
    }

    acceptsInbound(message: IBusMessage, transportId: string): boolean {
        if (this.isKilled) return false;
        for (const binding of this._transportBindings) {
            if (binding.transport.id !== transportId) continue;
            if (binding.direction === "outbound") continue;
            if (matchRoutingKey(binding.matcher, message.routingKey)) {
                return true;
            }
        }
        return false;
    }

    clear(): void {
        this.safety?.dispose();
        this._subscriptions.clear();
        this._exchangeBindings.clear();
        this._transportBindings.clear();
    }
}
