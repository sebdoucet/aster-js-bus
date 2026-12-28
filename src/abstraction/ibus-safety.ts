import { IDisposable } from "@aster-js/core";
import { IBusMessage } from "./ibus-message";
import { RoutingMatcher } from "./ibus-transport";

export type BusPartitionKeyResolver = (message: IBusMessage) => string;

export interface BusRateLimitRule {
    /** Max messages accepted per rolling window. */
    readonly maxPerWindow: number;
    /** Rolling window duration in milliseconds. */
    readonly windowMs: number;
    /** Optional token-bucket burst allowance (defaults to maxPerWindow). */
    readonly burst?: number;
    /** Optional minimum interval between accepted messages in milliseconds. */
    readonly minIntervalMs?: number;
    /** Behavior when throttled by minIntervalMs (default: "drop"). */
    readonly throttleMode?: "drop" | "coalesce-latest";
}

export interface BusPerKeyRateLimitRule extends Partial<BusRateLimitRule> {
    readonly matcher: RoutingMatcher;
}

export interface BusRateLimitPolicy extends BusRateLimitRule {
    /** Optional per-routing-key overrides evaluated in declaration order. */
    readonly perKey?: ReadonlyArray<BusPerKeyRateLimitRule>;
}

export interface BusQueuePolicy {
    /** Maximum queued messages per partition (or per exchange if unpartitioned). */
    readonly maxSize: number;
    /**
     * Queue depth that immediately trips automatic hard-disconnect for the partition.
     * Defaults to maxSize when omitted.
     */
    readonly disconnectThreshold?: number;
    /**
     * Number of safety violations (drops / rate-limit / guard rejections) within violationWindowMs
     * that trips automatic hard-disconnect for the partition.
     */
    readonly maxViolationsBeforeDisconnect?: number;
    /** Sliding window (ms) for counting violations before auto-disconnect (default: 30_000). */
    readonly violationWindowMs?: number;
    /** Max messages drained per macrotask tick so UI rendering stays responsive (default: 8). */
    readonly maxBatchPerTick?: number;
    /** Max tracked partitions before evicting least-recently-used idle partitions (default: 128). */
    readonly maxPartitions?: number;
}

export interface BusLatchPolicy {
    /** Routing key matcher(s) covered by this latch policy. */
    readonly matchers: ReadonlyArray<RoutingMatcher>;
    /**
     * Number of accepted emissions allowed before latching the routing key
     * (default: 1 = immediate latch; e.g., 3 = auto-latch after 3 unacknowledged emissions).
     */
    readonly latchAfterCount?: number;
    /**
     * Optional predicate permitting a specific message through while latched WITHOUT
     * unlocking the latch (e.g., clearing an active attention badge).
     */
    readonly allowWhileLatched?: (message: IBusMessage) => boolean;
}

export interface BusContentDedupePolicy {
    readonly windowMs: number;
    /** Custom fingerprint selector (defaults to `${message.routingKey}:${JSON.stringify(message.payload)}`). */
    readonly keySelector?: (message: IBusMessage) => string;
}

export interface BusRejectionPolicy {
    /** Routing key matcher(s) tracked for rapid user rejections. */
    readonly matchers: ReadonlyArray<RoutingMatcher>;
    /** Number of rejections within windowMs that triggers a spam-check escalation (e.g., 3). */
    readonly burstThreshold: number;
    /** Sliding window duration in milliseconds (e.g., 120_000). */
    readonly windowMs: number;
}

export interface BusRejectionStatus {
    readonly countInWindow: number;
    readonly threshold: number;
    readonly windowMs: number;
    readonly burstDetected: boolean;
    readonly firstRejectionMs?: number;
}

export interface BusGuardContext {
    readonly exchange: string;
    readonly partitionId: string;
    readonly originTransportId?: string;
}

export type BusAuthorizationDecision =
    | { readonly allowed: true; readonly transformedMessage?: IBusMessage }
    | { readonly allowed: false; readonly code: string; readonly reason: string };

export interface IBusMessageGuard {
    readonly name: string;
    readonly order?: number;
    evaluate(message: IBusMessage, context: BusGuardContext): BusAuthorizationDecision;
}

export type BusSafetyDropReason =
    | "exchange_killed"
    | "partition_disconnected"
    | "partition_muted"
    | "key_muted"
    | "key_latched"
    | "guard_denied"
    | "rate_limited"
    | "throttled"
    | "content_deduplicated"
    | "queue_overflow";

export type BusSafetyEventKind =
    | "dropped"
    | "disconnected"
    | "reconnected"
    | "killed"
    | "resumed"
    | "latched"
    | "unlocked"
    | "muted"
    | "rejection_burst";

export interface BusSafetyEvent {
    readonly kind: BusSafetyEventKind;
    readonly exchange: string;
    readonly partitionId: string;
    readonly routingKey?: string;
    readonly reason?: BusSafetyDropReason | string;
    readonly guardName?: string;
    readonly queueDepth?: number;
    readonly timestamp: number;
}

export const BUS_HEADER_ORIGIN = "x-luna-origin";
export const BUS_HEADER_FRONTEND_ONLY = "x-luna-frontend-only";

export interface ExchangeOptions {
    /**
     * Marks this exchange as strictly frontend-only: messages are stamped with
     * `x-luna-frontend-only: true` and are banned from outbound transport forwarding.
     */
    readonly frontendOnly?: boolean;
    /** Partition key extractor (e.g., msg => `${msg.payload.workspaceId}:${msg.payload.sessionId}`). */
    readonly partitionBy?: BusPartitionKeyResolver;
    /** Ordered synchronous authorization / filtering guards. */
    readonly guards?: ReadonlyArray<IBusMessageGuard>;
    /** Rate limiting & throttling rules (applied per partition). */
    readonly rateLimit?: BusRateLimitPolicy;
    /** Bounded async queue & threshold auto-disconnect circuit breaker (applied per partition). */
    readonly queue?: BusQueuePolicy;
    /** Latch-until-unlocked policies (applied per partition + routing key). */
    readonly latches?: ReadonlyArray<BusLatchPolicy>;
    /** Rejection-burst detection policies for interactive approval modals (applied per partition + routing key). */
    readonly rejections?: ReadonlyArray<BusRejectionPolicy>;
    /** Content deduplication window (applied per partition). */
    readonly contentDedupe?: BusContentDedupePolicy;
    /** Optional exchange-scoped safety event observer. */
    readonly onSafetyEvent?: (event: BusSafetyEvent) => void;
}

export interface BusPartitionSafetySnapshot {
    readonly partitionId: string;
    readonly disconnected: boolean;
    readonly disconnectReason?: string;
    readonly muted: boolean;
    readonly mutedKeys: ReadonlyArray<string>;
    readonly latchedKeys: ReadonlyArray<string>;
    readonly queueDepth: number;
    readonly droppedCount: number;
    readonly violationCount: number;
}

export interface BusExchangeSafetySnapshot {
    readonly exchange: string;
    readonly killed: boolean;
    readonly killReason?: string;
    readonly totalDropped: number;
    readonly partitions: ReadonlyArray<BusPartitionSafetySnapshot>;
}

export interface IBusSafetyController {
    /** Kill switch: immediately disables the exchange, flushes all queues, and drops all inbound/outbound messages. */
    killExchange(exchange: string, reason?: string): void;
    /** Re-enables a killed exchange. */
    resumeExchange(exchange: string): void;
    isExchangeKilled(exchange: string): boolean;

    /** Hard-disconnects one partition, discarding its queue and ignoring all future messages at O(1). */
    disconnectPartition(exchange: string, partitionId: string, reason?: string): void;
    /** Explicitly reconnects a disconnected partition and resets its violation counter. */
    reconnectPartition(exchange: string, partitionId: string): void;

    /** Mutes or unmutes an entire partition. */
    mutePartition(exchange: string, partitionId: string, muted: boolean): void;
    /** Replaces the muted routing key set for a partition. */
    setMutedKeys(exchange: string, partitionId: string, keys: ReadonlyArray<string>): void;

    /** Unlocks one or all latched routing keys for a partition (e.g., after verified user interaction or ack). */
    unlockLatch(exchange: string, partitionId: string, routingKey?: string): void;

    /**
     * Records an explicit user rejection for a (partitionId, routingKey) and returns whether
     * the configured rejection-burst threshold was reached within the sliding window.
     */
    recordRejection(exchange: string, partitionId: string, routingKey: string): BusRejectionStatus;
    /** Clears recorded rejection timestamps for a partition (e.g., on user approval or "Normal behavior"). */
    clearRejections(exchange: string, partitionId: string, routingKey?: string): void;

    /** Evicts queue and state for a terminated partition (e.g., closed terminal session). */
    removePartition(exchange: string, partitionId: string): void;

    /** Returns a point-in-time safety snapshot for UI rendering or diagnostics. */
    getSnapshot(exchange: string): BusExchangeSafetySnapshot | undefined;

    /** Subscribes to safety lifecycle events across all exchanges. */
    onSafetyEvent(listener: (event: BusSafetyEvent) => void): IDisposable;
}
