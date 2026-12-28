import {
    BusExchangeSafetySnapshot,
    BusLatchPolicy,
    BusPartitionSafetySnapshot,
    BusRateLimitRule,
    BusRejectionPolicy,
    BusRejectionStatus,
    BusSafetyDropReason,
    BusSafetyEvent,
    ExchangeOptions,
    IBusMessage,
    IBusMessageGuard
} from "../../abstraction";
import { matchRoutingKey } from "../routing-matcher";
import { TokenBucket } from "./token-bucket";

const DEFAULT_PARTITION_ID = "__default__";
const DEFAULT_MAX_BATCH_PER_TICK = 8;
const DEFAULT_VIOLATION_WINDOW_MS = 30_000;
const DEFAULT_MAX_PARTITIONS = 128;

export interface QueuedDeliveryItem {
    readonly message: IBusMessage;
    readonly visitedExchanges: Set<string>;
    readonly originTransportId?: string;
}

export type SafetyDispatchCallback = (
    message: IBusMessage,
    visitedExchanges: Set<string>,
    originTransportId?: string
) => Promise<void>;

interface PendingCoalesceSlot {
    item: QueuedDeliveryItem;
    timer?: ReturnType<typeof setTimeout>;
}

interface PartitionRuntimeState {
    readonly partitionId: string;
    disconnected: boolean;
    disconnectReason?: string;
    muted: boolean;
    mutedKeys: Set<string>;
    readonly latchedKeys: Set<string>;
    readonly latchCounts: Map<string, number>;
    readonly rejectionTimesByKey: Map<string, number[]>;
    readonly queue: QueuedDeliveryItem[];
    drainTimer?: ReturnType<typeof setTimeout>;
    draining: boolean;
    droppedCount: number;
    readonly violationTimestamps: number[];
    readonly bucket: TokenBucket | null;
    readonly perKeyBuckets: Map<number, TokenBucket>;
    readonly lastAcceptedByRule: Map<string, number>;
    readonly pendingCoalesce: Map<string, PendingCoalesceSlot>;
    readonly contentDedupeSeen: Map<string, number>;
    lastAccessMs: number;
}

function defaultContentKey(message: IBusMessage): string {
    try {
        return `${message.routingKey}:${JSON.stringify(message.payload)}`;
    } catch {
        return `${message.routingKey}:${String(message.payload)}`;
    }
}

export class ExchangeSafetyPipeline {
    private readonly _options: ExchangeOptions;
    private readonly _sortedGuards: ReadonlyArray<IBusMessageGuard>;
    private readonly _partitions = new Map<string, PartitionRuntimeState>();
    private readonly _maxPartitions: number;
    private readonly _violationWindowMs: number;
    private readonly _maxBatchPerTick: number;
    private _killed = false;
    private _killReason?: string;
    private _totalDropped = 0;
    private _disposed = false;

    get isKilled(): boolean {
        return this._killed;
    }

    get killReason(): string | undefined {
        return this._killReason;
    }

    constructor(
        readonly exchangeName: string,
        options: ExchangeOptions,
        private readonly _dispatch: SafetyDispatchCallback,
        private readonly _emitSafetyEvent: (event: BusSafetyEvent) => void
    ) {
        this._options = options;
        this._sortedGuards = [...(options.guards ?? [])].sort((a, b) => (a.order ?? 0) - (b.order ?? 0));
        this._maxPartitions = Math.max(1, options.queue?.maxPartitions ?? DEFAULT_MAX_PARTITIONS);
        this._violationWindowMs = Math.max(1_000, options.queue?.violationWindowMs ?? DEFAULT_VIOLATION_WINDOW_MS);
        this._maxBatchPerTick = Math.max(1, options.queue?.maxBatchPerTick ?? DEFAULT_MAX_BATCH_PER_TICK);
    }

    /**
     * Entry point for every message entering this exchange (via publish or inbound transport).
     * Never blocks when a queue is configured; returns immediately after enqueuing or dropping.
     */
    submit(
        message: IBusMessage,
        visitedExchanges: Set<string>,
        originTransportId?: string
    ): Promise<void> {
        if (this._disposed) return Promise.resolve();

        const now = Date.now();
        if (this._killed) {
            this._totalDropped++;
            this.notify({
                kind: "dropped",
                exchange: this.exchangeName,
                partitionId: DEFAULT_PARTITION_ID,
                routingKey: message.routingKey,
                reason: "exchange_killed",
                timestamp: now
            });
            return Promise.resolve();
        }

        const partitionId = this.resolvePartitionId(message);
        const partition = this.getOrCreatePartition(partitionId, now);

        if (partition.disconnected) {
            this.recordDrop(partition, message.routingKey, "partition_disconnected", now, false);
            return Promise.resolve();
        }

        if (partition.muted) {
            this.recordDrop(partition, message.routingKey, "partition_muted", now, false);
            return Promise.resolve();
        }

        if (partition.mutedKeys.has(message.routingKey)) {
            this.recordDrop(partition, message.routingKey, "key_muted", now, false);
            return Promise.resolve();
        }

        const item: QueuedDeliveryItem = {
            message,
            visitedExchanges: new Set(visitedExchanges),
            originTransportId
        };

        const queuePolicy = this._options.queue;
        if (!queuePolicy) {
            return this.processItem(partition, item, now);
        }

        const maxSize = Math.max(1, queuePolicy.maxSize);
        const disconnectThreshold = Math.max(1, Math.min(maxSize, queuePolicy.disconnectThreshold ?? maxSize));

        if (partition.queue.length >= disconnectThreshold) {
            this.disconnectPartition(partitionId, "queue_threshold_exceeded");
            return Promise.resolve();
        }

        if (partition.queue.length >= maxSize) {
            this.recordDrop(partition, message.routingKey, "queue_overflow", now, true);
            return Promise.resolve();
        }

        partition.queue.push(item);

        if (partition.queue.length >= disconnectThreshold) {
            this.disconnectPartition(partitionId, "queue_threshold_exceeded");
            return Promise.resolve();
        }

        this.scheduleDrain(partition);
        return Promise.resolve();
    }

    kill(reason = "killed_by_user"): void {
        if (this._killed) return;
        this._killed = true;
        this._killReason = reason;
        for (const partition of this._partitions.values()) {
            this.flushPartitionBuffers(partition);
        }
        this.notify({
            kind: "killed",
            exchange: this.exchangeName,
            partitionId: DEFAULT_PARTITION_ID,
            reason,
            timestamp: Date.now()
        });
    }

    resume(): void {
        if (!this._killed) return;
        this._killed = false;
        this._killReason = undefined;
        this.notify({
            kind: "resumed",
            exchange: this.exchangeName,
            partitionId: DEFAULT_PARTITION_ID,
            timestamp: Date.now()
        });
    }

    disconnectPartition(partitionId: string, reason = "disconnected_by_user"): void {
        const now = Date.now();
        const partition = this.getOrCreatePartition(partitionId, now);
        const wasDisconnected = partition.disconnected;
        const depth = partition.queue.length;

        partition.disconnected = true;
        partition.disconnectReason = reason;
        this.flushPartitionBuffers(partition);

        if (!wasDisconnected) {
            this.notify({
                kind: "disconnected",
                exchange: this.exchangeName,
                partitionId,
                reason,
                queueDepth: depth,
                timestamp: now
            });
        }
    }

    reconnectPartition(partitionId: string): void {
        const now = Date.now();
        const partition = this._partitions.get(partitionId);
        if (!partition) return;
        const wasDisconnected = partition.disconnected;
        partition.disconnected = false;
        partition.disconnectReason = undefined;
        partition.violationTimestamps.length = 0;
        partition.bucket?.reset(now);
        for (const b of partition.perKeyBuckets.values()) {
            b.reset(now);
        }
        partition.lastAccessMs = now;

        if (wasDisconnected) {
            this.notify({
                kind: "reconnected",
                exchange: this.exchangeName,
                partitionId,
                timestamp: now
            });
        }
    }

    mutePartition(partitionId: string, muted: boolean): void {
        const now = Date.now();
        const partition = this.getOrCreatePartition(partitionId, now);
        partition.muted = muted;
        if (muted) {
            this.flushPartitionBuffers(partition);
        }
        this.notify({
            kind: "muted",
            exchange: this.exchangeName,
            partitionId,
            reason: muted ? "partition_muted" : "partition_unmuted",
            timestamp: now
        });
    }

    setMutedKeys(partitionId: string, keys: ReadonlyArray<string>): void {
        const now = Date.now();
        const partition = this.getOrCreatePartition(partitionId, now);
        partition.mutedKeys = new Set(keys);
        this.notify({
            kind: "muted",
            exchange: this.exchangeName,
            partitionId,
            reason: keys.length > 0 ? "key_muted" : "key_unmuted",
            timestamp: now
        });
    }

    unlockLatch(partitionId: string, routingKey?: string): void {
        const partition = this._partitions.get(partitionId);
        if (!partition) return;
        let changed = false;
        if (routingKey) {
            if (partition.latchedKeys.delete(routingKey)) {
                changed = true;
            }
            if (partition.latchCounts.delete(routingKey)) {
                changed = true;
            }
        } else if (partition.latchedKeys.size > 0 || partition.latchCounts.size > 0) {
            partition.latchedKeys.clear();
            partition.latchCounts.clear();
            changed = true;
        }
        if (changed) {
            this.notify({
                kind: "unlocked",
                exchange: this.exchangeName,
                partitionId,
                routingKey,
                timestamp: Date.now()
            });
        }
    }

    recordRejection(partitionId: string, routingKey: string): BusRejectionStatus {
        const now = Date.now();
        const policy = this.findMatchingRejectionPolicy(routingKey);
        const threshold = Math.max(1, policy?.burstThreshold ?? 3);
        const windowMs = Math.max(1_000, policy?.windowMs ?? 120_000);

        const partition = this.getOrCreatePartition(partitionId, now);
        let list = partition.rejectionTimesByKey.get(routingKey);
        if (!list) {
            list = [];
            partition.rejectionTimesByKey.set(routingKey, list);
        }

        const cutoff = now - windowMs;
        while (list.length > 0 && list[0] < cutoff) {
            list.shift();
        }
        list.push(now);

        const burstDetected = list.length >= threshold;
        if (burstDetected) {
            this.notify({
                kind: "rejection_burst",
                exchange: this.exchangeName,
                partitionId,
                routingKey,
                reason: `rejected_${list.length}_in_${Math.round(windowMs / 1000)}s`,
                timestamp: now
            });
        }

        return {
            countInWindow: list.length,
            threshold,
            windowMs,
            burstDetected,
            firstRejectionMs: list[0]
        };
    }

    clearRejections(partitionId: string, routingKey?: string): void {
        const partition = this._partitions.get(partitionId);
        if (!partition) return;
        if (routingKey) {
            partition.rejectionTimesByKey.delete(routingKey);
        } else {
            partition.rejectionTimesByKey.clear();
        }
    }

    removePartition(partitionId: string): void {
        const partition = this._partitions.get(partitionId);
        if (!partition) return;
        this.flushPartitionBuffers(partition);
        this._partitions.delete(partitionId);
    }

    getSnapshot(): BusExchangeSafetySnapshot {
        const now = Date.now();
        const partitions: BusPartitionSafetySnapshot[] = [];
        for (const p of this._partitions.values()) {
            this.pruneViolations(p, now);
            partitions.push({
                partitionId: p.partitionId,
                disconnected: p.disconnected,
                disconnectReason: p.disconnectReason,
                muted: p.muted,
                mutedKeys: [...p.mutedKeys],
                latchedKeys: [...p.latchedKeys],
                queueDepth: p.queue.length,
                droppedCount: p.droppedCount,
                violationCount: p.violationTimestamps.length
            });
        }
        return {
            exchange: this.exchangeName,
            killed: this._killed,
            killReason: this._killReason,
            totalDropped: this._totalDropped,
            partitions
        };
    }

    dispose(): void {
        this._disposed = true;
        for (const partition of this._partitions.values()) {
            this.flushPartitionBuffers(partition);
        }
        this._partitions.clear();
    }

    private resolvePartitionId(message: IBusMessage): string {
        if (!this._options.partitionBy) return DEFAULT_PARTITION_ID;
        try {
            const resolved = this._options.partitionBy(message);
            return typeof resolved === "string" && resolved.length > 0 ? resolved : DEFAULT_PARTITION_ID;
        } catch {
            return DEFAULT_PARTITION_ID;
        }
    }

    private getOrCreatePartition(partitionId: string, now: number): PartitionRuntimeState {
        const existing = this._partitions.get(partitionId);
        if (existing) {
            existing.lastAccessMs = now;
            return existing;
        }

        if (this._partitions.size >= this._maxPartitions) {
            this.evictOldestIdlePartition();
        }

        const rateLimit = this._options.rateLimit;
        const created: PartitionRuntimeState = {
            partitionId,
            disconnected: false,
            muted: false,
            mutedKeys: new Set<string>(),
            latchedKeys: new Set<string>(),
            latchCounts: new Map<string, number>(),
            rejectionTimesByKey: new Map<string, number[]>(),
            queue: [],
            draining: false,
            droppedCount: 0,
            violationTimestamps: [],
            bucket: rateLimit ? new TokenBucket(rateLimit.maxPerWindow, rateLimit.windowMs, rateLimit.burst, now) : null,
            perKeyBuckets: new Map<number, TokenBucket>(),
            lastAcceptedByRule: new Map<string, number>(),
            pendingCoalesce: new Map<string, PendingCoalesceSlot>(),
            contentDedupeSeen: new Map<string, number>(),
            lastAccessMs: now
        };
        this._partitions.set(partitionId, created);
        return created;
    }

    private evictOldestIdlePartition(): void {
        let candidateKey: string | undefined;
        let oldestAccess = Number.POSITIVE_INFINITY;

        for (const [key, p] of this._partitions.entries()) {
            const isIdle = p.queue.length === 0 && !p.draining && p.pendingCoalesce.size === 0 && !p.disconnected && !p.muted;
            if (isIdle && p.lastAccessMs < oldestAccess) {
                oldestAccess = p.lastAccessMs;
                candidateKey = key;
            }
        }

        // Fallback: evict oldest non-disconnected partition if all have state
        if (!candidateKey) {
            for (const [key, p] of this._partitions.entries()) {
                if (!p.disconnected && p.lastAccessMs < oldestAccess) {
                    oldestAccess = p.lastAccessMs;
                    candidateKey = key;
                }
            }
        }

        if (candidateKey) {
            this.removePartition(candidateKey);
        }
    }

    private scheduleDrain(partition: PartitionRuntimeState): void {
        if (this._disposed || partition.draining || partition.drainTimer !== undefined) return;
        partition.drainTimer = setTimeout(() => {
            partition.drainTimer = undefined;
            void this.drainPartitionBatch(partition);
        }, 0);
    }

    private async drainPartitionBatch(partition: PartitionRuntimeState): Promise<void> {
        if (this._disposed || partition.draining) return;
        partition.draining = true;

        try {
            let processed = 0;
            while (
                processed < this._maxBatchPerTick
                && partition.queue.length > 0
                && !this._disposed
                && !this._killed
                && !partition.disconnected
                && !partition.muted
            ) {
                const next = partition.queue.shift()!;
                await this.processItem(partition, next, Date.now());
                processed++;
            }
        } finally {
            partition.draining = false;
            if (
                partition.queue.length > 0
                && !this._disposed
                && !this._killed
                && !partition.disconnected
                && !partition.muted
            ) {
                this.scheduleDrain(partition);
            }
        }
    }

    private async processItem(
        partition: PartitionRuntimeState,
        item: QueuedDeliveryItem,
        now: number
    ): Promise<void> {
        if (this._disposed || this._killed || partition.disconnected || partition.muted) {
            return;
        }

        let currentMessage = item.message;
        if (partition.mutedKeys.has(currentMessage.routingKey)) {
            this.recordDrop(partition, currentMessage.routingKey, "key_muted", now, false);
            return;
        }

        // 1. Ordered authorization / data-filtering guards
        for (const guard of this._sortedGuards) {
            const verdict = guard.evaluate(currentMessage, {
                exchange: this.exchangeName,
                partitionId: partition.partitionId,
                originTransportId: item.originTransportId
            });
            if (!verdict.allowed) {
                this.recordDrop(partition, currentMessage.routingKey, "guard_denied", now, true, guard.name);
                return;
            }
            if (verdict.transformedMessage) {
                currentMessage = verdict.transformedMessage;
            }
        }

        // 2. Content deduplication
        const dedupe = this._options.contentDedupe;
        if (dedupe && dedupe.windowMs > 0) {
            this.pruneContentDedupe(partition, now, dedupe.windowMs);
            const key = dedupe.keySelector ? dedupe.keySelector(currentMessage) : defaultContentKey(currentMessage);
            const seenAt = partition.contentDedupeSeen.get(key);
            if (seenAt !== undefined && now - seenAt < dedupe.windowMs) {
                this.recordDrop(partition, currentMessage.routingKey, "content_deduplicated", now, false);
                return;
            }
            partition.contentDedupeSeen.set(key, now);
        }

        // 3. Latch check
        const matchingLatch = this.findMatchingLatch(currentMessage.routingKey);
        const isLatched = matchingLatch !== undefined && partition.latchedKeys.has(currentMessage.routingKey);
        if (isLatched) {
            if (matchingLatch.allowWhileLatched?.(currentMessage)) {
                // Permitted through WITHOUT unlocking the latch
                await this._dispatch(currentMessage, item.visitedExchanges, item.originTransportId);
                return;
            }
            this.recordDrop(partition, currentMessage.routingKey, "key_latched", now, false);
            return;
        }

        // 4. Rate limiting & throttling
        const rateLimit = this._options.rateLimit;
        if (rateLimit) {
            const { rule, ruleId, perKeyIndex } = this.resolveRateLimitRule(currentMessage.routingKey);
            const minIntervalMs = rule.minIntervalMs ?? 0;

            if (minIntervalMs > 0) {
                const lastAccepted = partition.lastAcceptedByRule.get(ruleId);
                if (lastAccepted !== undefined && now - lastAccepted < minIntervalMs) {
                    if (rule.throttleMode === "coalesce-latest") {
                        this.scheduleCoalescedTrailing(
                            partition,
                            ruleId,
                            { ...item, message: currentMessage },
                            minIntervalMs - (now - lastAccepted)
                        );
                        return;
                    }
                    this.recordDrop(partition, currentMessage.routingKey, "throttled", now, false);
                    return;
                }
            }

            if (perKeyIndex >= 0) {
                let keyBucket = partition.perKeyBuckets.get(perKeyIndex);
                if (!keyBucket) {
                    keyBucket = new TokenBucket(rule.maxPerWindow, rule.windowMs, rule.burst, now);
                    partition.perKeyBuckets.set(perKeyIndex, keyBucket);
                }
                if (!keyBucket.tryConsume(now)) {
                    this.recordDrop(partition, currentMessage.routingKey, "rate_limited", now, true);
                    return;
                }
            }

            if (partition.bucket && !partition.bucket.tryConsume(now)) {
                this.recordDrop(partition, currentMessage.routingKey, "rate_limited", now, true);
                return;
            }

            if (minIntervalMs > 0) {
                partition.lastAcceptedByRule.set(ruleId, now);
            }
        }

        // 5. Latch arming
        if (matchingLatch) {
            const threshold = Math.max(1, matchingLatch.latchAfterCount ?? 1);
            const nextCount = (partition.latchCounts.get(currentMessage.routingKey) ?? 0) + 1;
            partition.latchCounts.set(currentMessage.routingKey, nextCount);
            if (nextCount >= threshold) {
                partition.latchedKeys.add(currentMessage.routingKey);
                this.notify({
                    kind: "latched",
                    exchange: this.exchangeName,
                    partitionId: partition.partitionId,
                    routingKey: currentMessage.routingKey,
                    timestamp: now
                });
            }
        }

        // 6. Dispatch to subscribers, transports & downstream exchange bindings
        await this._dispatch(currentMessage, item.visitedExchanges, item.originTransportId);
    }

    private scheduleCoalescedTrailing(
        partition: PartitionRuntimeState,
        ruleId: string,
        item: QueuedDeliveryItem,
        delayMs: number
    ): void {
        const existing = partition.pendingCoalesce.get(ruleId);
        if (existing) {
            existing.item = item;
            return;
        }
        const slot: PendingCoalesceSlot = { item };
        slot.timer = setTimeout(() => {
            partition.pendingCoalesce.delete(ruleId);
            if (this._disposed || this._killed || partition.disconnected || partition.muted) return;
            const now = Date.now();
            partition.lastAcceptedByRule.set(ruleId, now);
            void this._dispatch(slot.item.message, slot.item.visitedExchanges, slot.item.originTransportId);
        }, Math.max(1, delayMs));
        partition.pendingCoalesce.set(ruleId, slot);
    }

    private findMatchingLatch(routingKey: string): BusLatchPolicy | undefined {
        const latches = this._options.latches;
        if (!latches || latches.length === 0) return undefined;
        for (const policy of latches) {
            for (const matcher of policy.matchers) {
                if (matchRoutingKey(matcher, routingKey)) {
                    return policy;
                }
            }
        }
        return undefined;
    }

    private findMatchingRejectionPolicy(routingKey: string): BusRejectionPolicy | undefined {
        const policies = this._options.rejections;
        if (!policies || policies.length === 0) return undefined;
        for (const policy of policies) {
            for (const matcher of policy.matchers) {
                if (matchRoutingKey(matcher, routingKey)) {
                    return policy;
                }
            }
        }
        return undefined;
    }

    private resolveRateLimitRule(routingKey: string): {
        rule: BusRateLimitRule;
        ruleId: string;
        perKeyIndex: number;
    } {
        const base = this._options.rateLimit!;
        const overrides = base.perKey;
        if (overrides) {
            for (let i = 0; i < overrides.length; i++) {
                const ov = overrides[i];
                if (matchRoutingKey(ov.matcher, routingKey)) {
                    return {
                        rule: {
                            maxPerWindow: ov.maxPerWindow ?? base.maxPerWindow,
                            windowMs: ov.windowMs ?? base.windowMs,
                            burst: ov.burst ?? ov.maxPerWindow ?? base.burst,
                            minIntervalMs: ov.minIntervalMs ?? base.minIntervalMs,
                            throttleMode: ov.throttleMode ?? base.throttleMode
                        },
                        ruleId: `key:${i}:${routingKey}`,
                        perKeyIndex: i
                    };
                }
            }
        }
        return { rule: base, ruleId: `base:${routingKey}`, perKeyIndex: -1 };
    }

    private recordDrop(
        partition: PartitionRuntimeState,
        routingKey: string,
        reason: BusSafetyDropReason,
        now: number,
        countsAsViolation: boolean,
        guardName?: string
    ): void {
        partition.droppedCount++;
        this._totalDropped++;

        this.notify({
            kind: "dropped",
            exchange: this.exchangeName,
            partitionId: partition.partitionId,
            routingKey,
            reason,
            guardName,
            queueDepth: partition.queue.length,
            timestamp: now
        });

        const maxViolations = this._options.queue?.maxViolationsBeforeDisconnect;
        if (countsAsViolation && maxViolations && maxViolations > 0) {
            this.pruneViolations(partition, now);
            partition.violationTimestamps.push(now);
            if (partition.violationTimestamps.length >= maxViolations) {
                this.disconnectPartition(partition.partitionId, "violations_threshold_exceeded");
            }
        }
    }

    private pruneViolations(partition: PartitionRuntimeState, now: number): void {
        const cutoff = now - this._violationWindowMs;
        while (partition.violationTimestamps.length > 0 && partition.violationTimestamps[0] < cutoff) {
            partition.violationTimestamps.shift();
        }
    }

    private pruneContentDedupe(partition: PartitionRuntimeState, now: number, windowMs: number): void {
        if (partition.contentDedupeSeen.size <= 64) return;
        const cutoff = now - windowMs;
        for (const [k, ts] of partition.contentDedupeSeen.entries()) {
            if (ts < cutoff) {
                partition.contentDedupeSeen.delete(k);
            }
        }
    }

    private flushPartitionBuffers(partition: PartitionRuntimeState): void {
        if (partition.drainTimer !== undefined) {
            clearTimeout(partition.drainTimer);
            partition.drainTimer = undefined;
        }
        if (partition.queue.length > 0) {
            partition.droppedCount += partition.queue.length;
            this._totalDropped += partition.queue.length;
            partition.queue.length = 0;
        }
        for (const slot of partition.pendingCoalesce.values()) {
            if (slot.timer !== undefined) clearTimeout(slot.timer);
        }
        partition.pendingCoalesce.clear();
    }

    private notify(event: BusSafetyEvent): void {
        try {
            this._options.onSafetyEvent?.(event);
        } catch {
            // Never allow observer exceptions to affect bus stability
        }
        this._emitSafetyEvent(event);
    }
}
