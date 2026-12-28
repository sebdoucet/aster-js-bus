export interface IBusMessage<TPayload = unknown> {
    readonly id: string;
    readonly exchange: string;
    readonly routingKey: string;
    readonly payload: TPayload;
    readonly sourceId: string;
    /** Optional target bus instance ID. When set, only the matching bus instance delivers the message locally. */
    readonly targetId?: string;
    readonly timestamp: number;
    readonly correlationId?: string;
    readonly replyTo?: string;
    readonly ttl?: number;
    readonly headers: Readonly<Record<string, unknown>>;
}

export interface PublishOptions {
    /** Optional target bus instance ID for unicast or window-scoped delivery. Omit for broadcast. */
    readonly targetId?: string;
    readonly correlationId?: string;
    readonly replyTo?: string;
    readonly headers?: Readonly<Record<string, unknown>>;
    readonly ttl?: number;
}

export interface RequestOptions {
    readonly timeoutMs?: number;
    /** Optional target bus instance ID for unicast or window-scoped RPC. */
    readonly targetId?: string;
    readonly headers?: Readonly<Record<string, unknown>>;
    readonly ttl?: number;
}

export interface SubscribeOptions {
    /**
     * When true, only messages explicitly targeted to this bus instance
     * (`message.targetId === bus.instanceId`) are delivered to this handler.
     */
    readonly targetOnly?: boolean;
}

export type BusMessageHandler<TPayload = unknown> = (
    message: IBusMessage<TPayload>
) => Promise<void> | void;
