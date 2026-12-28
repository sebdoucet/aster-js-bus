import { IDisposable } from "@aster-js/core";
import { IBusMessage, IMessageBus, RoutingMatcher, SubscribeOptions } from "../abstraction";

export interface BusMessageBindingDescriptor {
    readonly exchange: string;
    readonly matcher: RoutingMatcher;
    readonly propertyKey: string | symbol;
    readonly options?: SubscribeOptions;
}

const BUS_BINDINGS_SYMBOL = Symbol("@aster-js/bus:message-bindings");

/**
 * Method decorator that binds a controller or service method to an {@link IMessageBus}
 * exchange and routing matcher (exact string or RegExp), mirroring `@RoutePath` in `@aster-js/app`.
 *
 * @example
 * ```ts
 * export class DocsController {
 *     @OnMessage("shell.events", /^docs\./)
 *     onDocEvent(message: IBusMessage<DocEvent>): void { ... }
 * }
 * ```
 */
export function OnMessage(
    exchange: string,
    matcher: RoutingMatcher,
    options?: SubscribeOptions
): MethodDecorator {
    if (!exchange || typeof exchange !== "string") {
        throw new Error(`@OnMessage requires a non-empty exchange name.`);
    }
    return (target: object, propertyKey: string | symbol) => {
        const ownBindings: BusMessageBindingDescriptor[] =
            Object.prototype.hasOwnProperty.call(target, BUS_BINDINGS_SYMBOL)
                ? (target as Record<symbol, BusMessageBindingDescriptor[]>)[BUS_BINDINGS_SYMBOL]
                : [];

        if (!Object.prototype.hasOwnProperty.call(target, BUS_BINDINGS_SYMBOL)) {
            Object.defineProperty(target, BUS_BINDINGS_SYMBOL, {
                value: ownBindings,
                enumerable: false,
                configurable: false
            });
        }

        ownBindings.push({ exchange, matcher, propertyKey, options });
    };
}

/**
 * Reads all `@OnMessage` bindings declared on a target instance or prototype chain.
 */
export function getMessageBindings(target: object): ReadonlyArray<BusMessageBindingDescriptor> {
    const result: BusMessageBindingDescriptor[] = [];
    let proto: object | null = typeof target === "function" ? target.prototype : Object.getPrototypeOf(target);

    while (proto && proto !== Object.prototype) {
        if (Object.prototype.hasOwnProperty.call(proto, BUS_BINDINGS_SYMBOL)) {
            const bindings = (proto as Record<symbol, BusMessageBindingDescriptor[]>)[BUS_BINDINGS_SYMBOL];
            result.push(...bindings);
        }
        proto = Object.getPrototypeOf(proto);
    }
    return result;
}

/**
 * Subscribes all `@OnMessage`-decorated methods on `instance` to `bus`.
 * Disposing the returned {@link IDisposable} unsubscribes every bound handler.
 */
export function bindMessageHandlers(bus: IMessageBus, instance: object): IDisposable {
    const bindings = getMessageBindings(instance);
    const disposables: IDisposable[] = [];

    for (const binding of bindings) {
        const fn = (instance as Record<string | symbol, unknown>)[binding.propertyKey];
        if (typeof fn !== "function") {
            throw new Error(
                `@OnMessage target "${String(binding.propertyKey)}" on "${instance.constructor?.name ?? "Object"}" is not a function.`
            );
        }
        const sub = bus.subscribe(
            binding.exchange,
            binding.matcher,
            (msg: IBusMessage) => (fn as (message: IBusMessage) => Promise<void> | void).call(instance, msg),
            binding.options
        );
        disposables.push(sub);
    }

    return IDisposable.create(() => {
        IDisposable.safeDisposeAll(disposables);
        disposables.length = 0;
    });
}
