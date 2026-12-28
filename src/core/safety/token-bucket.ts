export class TokenBucket {
    private _tokens: number;
    private _lastRefillMs: number;
    private readonly _capacity: number;
    private readonly _refillPerMs: number;

    constructor(maxPerWindow: number, windowMs: number, burst?: number, nowMs = Date.now()) {
        const safeMax = Math.max(1, maxPerWindow);
        const safeWindow = Math.max(1, windowMs);
        this._capacity = Math.max(1, burst ?? safeMax);
        this._refillPerMs = safeMax / safeWindow;
        this._tokens = this._capacity;
        this._lastRefillMs = nowMs;
    }

    tryConsume(nowMs = Date.now()): boolean {
        if (nowMs > this._lastRefillMs) {
            const elapsed = nowMs - this._lastRefillMs;
            this._tokens = Math.min(this._capacity, this._tokens + elapsed * this._refillPerMs);
            this._lastRefillMs = nowMs;
        }
        if (this._tokens >= 1) {
            this._tokens -= 1;
            return true;
        }
        return false;
    }

    reset(nowMs = Date.now()): void {
        this._tokens = this._capacity;
        this._lastRefillMs = nowMs;
    }
}
