import { DisposableHost, IDisposable } from "@aster-js/core";
import { IBusMessage, IBusTransport } from "../abstraction";
import { MemoryBusHub } from "./memory-bus-hub";

let nextMemoryTransportId = 1;

export class MemoryBusTransport extends DisposableHost implements IBusTransport {
    readonly id: string;
    readonly kind = "memory";

    private readonly _listeners = new Set<(message: IBusMessage) => void>();
    private _subscription?: IDisposable;

    constructor(
        private readonly _hub: MemoryBusHub,
        id?: string
    ) {
        super();
        this.id = id ?? `memory-${nextMemoryTransportId++}`;
    }

    start(onMessage: (message: IBusMessage) => void): void {
        this.checkIfDisposed();
        this._listeners.add(onMessage);
        if (!this._subscription) {
            this._subscription = this._hub.register(this.id, message => {
                if (this.disposed) return;
                for (const listener of this._listeners) {
                    try {
                        listener(message);
                    } catch {
                        // Isolate listener failures
                    }
                }
            });
        }
    }

    send(message: IBusMessage): void {
        if (this.disposed) return;
        this._hub.dispatch(this.id, message);
    }

    protected dispose(): void {
        this._listeners.clear();
        this._subscription?.[Symbol.dispose]();
        this._subscription = undefined;
    }
}
