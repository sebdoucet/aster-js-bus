import {
    ExchangeOptions, ExchangeType, IBusTransport, IMessageBus, RoutingMatcher, TransportBindingOptions
} from "../abstraction";

export interface IBusBuilder {
    /** Unique identifier of the underlying bus / window instance. */
    readonly instanceId: string;
    declareExchange(name: string, type?: ExchangeType, options?: ExchangeOptions): this;
    bindExchange(destination: string, source: string, matcher?: RoutingMatcher): this;
    bindTransport(exchange: string, transport: IBusTransport, options?: TransportBindingOptions): this;
}

export class BusBuilder implements IBusBuilder {
    get instanceId(): string {
        return this._bus.instanceId;
    }

    constructor(private readonly _bus: IMessageBus) { }

    declareExchange(name: string, type: ExchangeType = "exact", options?: ExchangeOptions): this {
        this._bus.declareExchange(name, type, options);
        return this;
    }

    bindExchange(destination: string, source: string, matcher?: RoutingMatcher): this {
        this._bus.bindExchange(destination, source, matcher);
        return this;
    }

    bindTransport(exchange: string, transport: IBusTransport, options?: TransportBindingOptions): this {
        this._bus.bindTransport(exchange, transport, options);
        return this;
    }
}
