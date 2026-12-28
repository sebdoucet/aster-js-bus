import { IDisposable } from "@aster-js/core";
import { BusExchangeSafetySnapshot, BusRejectionStatus, BusSafetyEvent, IBusSafetyController } from "../../abstraction";
import { BusExchange } from "../bus-exchange";

export class DefaultBusSafetyController implements IBusSafetyController {
    private readonly _listeners = new Set<(event: BusSafetyEvent) => void>();

    constructor(
        private readonly _getExchange: (name: string) => BusExchange | undefined,
        private readonly _onExchangeKillChanged: (exchange: BusExchange, killed: boolean) => void
    ) { }

    emitEvent(event: BusSafetyEvent): void {
        for (const listener of this._listeners) {
            try {
                listener(event);
            } catch {
                // Never allow observer exceptions to disrupt safety pipeline
            }
        }
    }

    killExchange(exchangeName: string, reason = "killed_by_user"): void {
        const exchange = this._getExchange(exchangeName);
        if (!exchange) return;
        exchange.kill(reason);
        this._onExchangeKillChanged(exchange, true);
    }

    resumeExchange(exchangeName: string): void {
        const exchange = this._getExchange(exchangeName);
        if (!exchange) return;
        exchange.resume();
        this._onExchangeKillChanged(exchange, false);
    }

    isExchangeKilled(exchangeName: string): boolean {
        return this._getExchange(exchangeName)?.isKilled ?? false;
    }

    disconnectPartition(exchangeName: string, partitionId: string, reason = "disconnected_by_user"): void {
        this._getExchange(exchangeName)?.safety?.disconnectPartition(partitionId, reason);
    }

    reconnectPartition(exchangeName: string, partitionId: string): void {
        this._getExchange(exchangeName)?.safety?.reconnectPartition(partitionId);
    }

    mutePartition(exchangeName: string, partitionId: string, muted: boolean): void {
        this._getExchange(exchangeName)?.safety?.mutePartition(partitionId, muted);
    }

    setMutedKeys(exchangeName: string, partitionId: string, keys: ReadonlyArray<string>): void {
        this._getExchange(exchangeName)?.safety?.setMutedKeys(partitionId, keys);
    }

    unlockLatch(exchangeName: string, partitionId: string, routingKey?: string): void {
        this._getExchange(exchangeName)?.safety?.unlockLatch(partitionId, routingKey);
    }

    recordRejection(exchangeName: string, partitionId: string, routingKey: string): BusRejectionStatus {
        const safety = this._getExchange(exchangeName)?.safety;
        if (!safety) {
            return { countInWindow: 0, threshold: 3, windowMs: 120_000, burstDetected: false };
        }
        return safety.recordRejection(partitionId, routingKey);
    }

    clearRejections(exchangeName: string, partitionId: string, routingKey?: string): void {
        this._getExchange(exchangeName)?.safety?.clearRejections(partitionId, routingKey);
    }

    removePartition(exchangeName: string, partitionId: string): void {
        this._getExchange(exchangeName)?.safety?.removePartition(partitionId);
    }

    getSnapshot(exchangeName: string): BusExchangeSafetySnapshot | undefined {
        return this._getExchange(exchangeName)?.getSafetySnapshot();
    }

    onSafetyEvent(listener: (event: BusSafetyEvent) => void): IDisposable {
        this._listeners.add(listener);
        return IDisposable.create(() => {
            this._listeners.delete(listener);
        });
    }

    clearListeners(): void {
        this._listeners.clear();
    }
}
