/**
 * Bounded FIFO set of seen message IDs to prevent duplicate delivery across bridged transports.
 */
export class DeduplicationFilter {
    private readonly _seen = new Set<string>();
    private readonly _order: string[] = [];

    constructor(private readonly _capacity = 2048) { }

    has(id: string): boolean {
        return this._seen.has(id);
    }

    add(id: string): boolean {
        if (this._seen.has(id)) {
            return false;
        }
        this._seen.add(id);
        this._order.push(id);

        if (this._order.length > this._capacity) {
            const oldest = this._order.shift();
            if (oldest !== undefined) {
                this._seen.delete(oldest);
            }
        }
        return true;
    }

    clear(): void {
        this._seen.clear();
        this._order.length = 0;
    }
}
