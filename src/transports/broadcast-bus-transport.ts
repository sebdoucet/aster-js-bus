import { DisposableHost } from "@aster-js/core";
import { IBusMessage, IBusTransport } from "../abstraction";

let nextBroadcastTransportId = 1;

/**
 * Browser {@link BroadcastChannel} transport bridging an exchange across tabs,
 * windows, and workers sharing the same origin.
 */
export class BroadcastBusTransport extends DisposableHost implements IBusTransport {
    readonly id: string;
    readonly kind = "broadcast";

    private readonly _listeners = new Set<(message: IBusMessage) => void>();
    private _channel?: BroadcastChannel;

    constructor(
        readonly channelName: string,
        id?: string
    ) {
        super();
        this.id = id ?? `broadcast-${channelName}-${nextBroadcastTransportId++}`;
    }

    start(onMessage: (message: IBusMessage) => void): void {
        this.checkIfDisposed();
        if (typeof BroadcastChannel === "undefined") {
            return;
        }
        this._listeners.add(onMessage);
        const channel = this.ensureChannel();
        if (!channel.onmessage) {
            channel.onmessage = (event: MessageEvent<IBusMessage>) => {
                if (this.disposed || !event.data || typeof event.data !== "object") {
                    return;
                }
                for (const listener of this._listeners) {
                    try {
                        listener(event.data);
                    } catch {
                        // Isolate listener failures
                    }
                }
            };
        }
    }

    send(message: IBusMessage): void {
        if (this.disposed || typeof BroadcastChannel === "undefined") {
            return;
        }
        this.ensureChannel().postMessage(message);
    }

    private ensureChannel(): BroadcastChannel {
        if (!this._channel) {
            this._channel = new BroadcastChannel(this.channelName);
        }
        return this._channel;
    }

    protected dispose(): void {
        this._listeners.clear();
        if (this._channel) {
            this._channel.onmessage = null;
            this._channel.close();
            this._channel = undefined;
        }
    }
}
