import { IDisposable } from "@aster-js/core";
import { IBusMessage } from "../abstraction";

export type MemoryHubListener = (message: IBusMessage) => void;

/**
 * Shared in-memory hub connecting multiple {@link MemoryBusTransport} instances across
 * isolated IoC containers or tests.
 */
export class MemoryBusHub {
    private readonly _listeners = new Map<string, MemoryHubListener>();

    register(transportId: string, listener: MemoryHubListener): IDisposable {
        this._listeners.set(transportId, listener);
        return IDisposable.create(() => {
            this._listeners.delete(transportId);
        });
    }

    dispatch(senderTransportId: string, message: IBusMessage): void {
        for (const [id, listener] of this._listeners) {
            if (id === senderTransportId) continue;
            listener(message);
        }
    }
}
