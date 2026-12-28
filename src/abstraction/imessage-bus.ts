import { IDisposable } from "@aster-js/core";
import { BusServiceId } from "./bus-service-id";
import { BusMessageHandler, IBusMessage, PublishOptions, RequestOptions, SubscribeOptions } from "./ibus-message";
import { ExchangeOptions, IBusSafetyController } from "./ibus-safety";
import { IBusTransport, RoutingMatcher, TransportBindingOptions } from "./ibus-transport";

export type ExchangeType = "exact" | "pattern";

export const IMessageBus = BusServiceId<IMessageBus>("IMessageBus");

export interface IMessageBus extends IDisposable {
    readonly nodeId: string;
    /** Unique identifier for this bus / window instance (alias of {@link nodeId}). */
    readonly instanceId: string;
    /** Built-in exchange safety controller (kill switches, partition disconnect, latches, mutes, snapshots). */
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

    /**
     * Publishes a targeted reply back to the originating bus instance (`requestMessage.sourceId`)
     * on `BUS_REPLY_EXCHANGE` using `requestMessage.replyTo` and `requestMessage.correlationId`.
     */
    reply<TResponse = unknown>(
        requestMessage: IBusMessage,
        payload: TResponse,
        options?: PublishOptions
    ): Promise<void>;
}
