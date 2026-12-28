import { DisposableHost } from "@aster-js/core";
import { IBusMessage, IBusTransport } from "../abstraction";

let nextWebSocketTransportId = 1;

export interface WebSocketBusTransportOptions {
    readonly id?: string;
    readonly peerId?: string;
    readonly initialReconnectDelayMs?: number;
    readonly maxReconnectDelayMs?: number;
    readonly webSocketFactory?: (url: string) => WebSocket;
    readonly onStateChange?: (connected: boolean) => void;
}

/**
 * Browser WebSocket transport bridging one or more exchanges with a remote Bus Hub
 * (such as Luna API Orchestrator's `/api/orchestrator/bus/ws`).
 *
 * Supports multi-exchange listener multiplexing over a single shared WebSocket,
 * automatic exponential-backoff reconnection, and graceful silent degradation
 * when the hub is offline.
 */
export class WebSocketBusTransport extends DisposableHost implements IBusTransport {
    readonly id: string;
    readonly kind = "websocket";

    private readonly _endpointUrl: string;
    private readonly _peerId: string;
    private readonly _initialDelayMs: number;
    private readonly _maxDelayMs: number;
    private readonly _factory?: (url: string) => WebSocket;
    private readonly _onStateChange?: (connected: boolean) => void;

    private readonly _listeners = new Set<(message: IBusMessage) => void>();
    private _socket?: WebSocket;
    private _reconnectTimer?: ReturnType<typeof setTimeout>;
    private _currentDelayMs: number;
    private _started = false;
    private _connected = false;

    get connected(): boolean {
        return this._connected;
    }

    constructor(endpointUrl: string, options: WebSocketBusTransportOptions = {}) {
        super();
        const seq = nextWebSocketTransportId++;
        this._endpointUrl = endpointUrl;
        this.id = options.id ?? `websocket-${seq}`;
        this._peerId = options.peerId ?? `browser-${Math.random().toString(36).slice(2, 10)}`;
        this._initialDelayMs = Math.max(50, options.initialReconnectDelayMs ?? 1_000);
        this._maxDelayMs = Math.max(this._initialDelayMs, options.maxReconnectDelayMs ?? 15_000);
        this._currentDelayMs = this._initialDelayMs;
        this._factory = options.webSocketFactory;
        this._onStateChange = options.onStateChange;
    }

    start(onMessage: (message: IBusMessage) => void): void {
        this.checkIfDisposed();
        this._listeners.add(onMessage);
        if (!this._started) {
            this._started = true;
            this.connect();
        }
    }

    send(message: IBusMessage): void {
        if (this.disposed) return;
        const socket = this._socket;
        if (!socket || socket.readyState !== 1 /* WebSocket.OPEN */) {
            return;
        }
        try {
            socket.send(JSON.stringify(message));
        }
        catch {
            // Silently ignore transient send errors; reconnect loop handles recovery.
        }
    }

    private connect(): void {
        if (this.disposed) return;
        if (this._socket && (this._socket.readyState === 0 || this._socket.readyState === 1)) {
            return;
        }

        const createSocket = this._factory
            ?? (typeof WebSocket !== "undefined" ? (u: string) => new WebSocket(u) : undefined);

        if (!createSocket) {
            return;
        }

        const resolvedUrl = this.resolveUrl();
        let socket: WebSocket;
        try {
            socket = createSocket(resolvedUrl);
        }
        catch {
            this.scheduleReconnect();
            return;
        }

        this._socket = socket;

        socket.onopen = () => {
            if (this.disposed || this._socket !== socket) return;
            this._currentDelayMs = this._initialDelayMs;
            this.setConnected(true);
        };

        socket.onmessage = (event: MessageEvent) => {
            if (this.disposed || this._socket !== socket) return;
            if (typeof event.data !== "string" || !event.data) return;

            let parsed: unknown;
            try {
                parsed = JSON.parse(event.data);
            }
            catch {
                return;
            }

            if (!parsed || typeof parsed !== "object") return;
            const msg = parsed as IBusMessage;
            if (typeof msg.id !== "string" || typeof msg.exchange !== "string" || typeof msg.routingKey !== "string") {
                return;
            }

            for (const listener of this._listeners) {
                try {
                    listener(msg);
                }
                catch {
                    // Isolate listener failures
                }
            }
        };

        socket.onerror = () => {
            // Browser fires onclose right after onerror; stay silent when orchestrator is offline.
        };

        socket.onclose = () => {
            if (this._socket === socket) {
                this._socket = undefined;
            }
            this.setConnected(false);
            if (!this.disposed && this._started) {
                this.scheduleReconnect();
            }
        };
    }

    private scheduleReconnect(): void {
        if (this.disposed || this._reconnectTimer !== undefined) return;
        const delay = this._currentDelayMs;
        this._currentDelayMs = Math.min(this._maxDelayMs, this._currentDelayMs * 2);
        this._reconnectTimer = setTimeout(() => {
            this._reconnectTimer = undefined;
            if (!this.disposed && this._started) {
                this.connect();
            }
        }, delay);
    }

    private resolveUrl(): string {
        let base = this._endpointUrl;
        if (!/^wss?:\/\//i.test(base)) {
            if (typeof window !== "undefined" && window.location) {
                const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
                const prefix = base.startsWith("/") ? "" : "/";
                base = `${proto}//${window.location.host}${prefix}${base}`;
            }
        }
        if (!/[?&]peer=/i.test(base)) {
            const sep = base.includes("?") ? "&" : "?";
            base = `${base}${sep}peer=${encodeURIComponent(this._peerId)}&kind=browser`;
        }
        return base;
    }

    private setConnected(value: boolean): void {
        if (this._connected === value) return;
        this._connected = value;
        try {
            this._onStateChange?.(value);
        }
        catch {
            // Ignore observer errors
        }
    }

    protected dispose(): void {
        this._started = false;
        this._listeners.clear();
        if (this._reconnectTimer !== undefined) {
            clearTimeout(this._reconnectTimer);
            this._reconnectTimer = undefined;
        }
        if (this._socket) {
            const sock = this._socket;
            this._socket = undefined;
            sock.onopen = null;
            sock.onmessage = null;
            sock.onerror = null;
            sock.onclose = null;
            try { sock.close(); } catch { /* ignore */ }
        }
        this.setConnected(false);
    }
}
