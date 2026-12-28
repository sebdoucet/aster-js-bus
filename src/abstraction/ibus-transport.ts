import { IDisposable } from "@aster-js/core";
import { IBusMessage } from "./ibus-message";

export type RoutingMatcher = string | RegExp;
export type TransportDirection = "inbound" | "outbound" | "duplex";

export interface TransportBindingOptions {
    readonly direction?: TransportDirection;
    readonly matcher?: RoutingMatcher;
    /**
     * When true, killing the bound exchange also pauses/resumes the underlying transport if supported.
     * Leave false (default) for multiplexed transports shared across multiple exchanges (e.g., WebSocketBusTransport).
     */
    readonly disconnectTransportOnKill?: boolean;
}

export interface IBusTransport extends IDisposable {
    readonly id: string;
    readonly kind: string;
    start(onMessage: (message: IBusMessage) => void): Promise<void> | void;
    send(message: IBusMessage): Promise<void> | void;
    pause?(): void;
    resume?(): void;
}
