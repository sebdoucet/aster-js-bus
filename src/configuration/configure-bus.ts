import { Constructor, DisposableHost } from "@aster-js/core";
import {
    IIoCContainerBuilder, IServiceProvider, resolveServiceId,
    ServiceIdentifier, ServiceScope
} from "@aster-js/ioc";
import { IMessageBus } from "../abstraction";
import { DefaultMessageBus } from "../core";
import { bindMessageHandlers } from "../decorators";
import { BusBuilder, IBusBuilder } from "./bus-builder";

export type BusConfigureCallback = (bus: IBusBuilder) => void;

export function configureBus<TBuilder extends IIoCContainerBuilder>(
    builder: TBuilder,
    configure?: BusConfigureCallback,
    busInstance?: IMessageBus
): TBuilder {
    const bus = busInstance ?? new DefaultMessageBus();
    if (configure) {
        configure(new BusBuilder(bus));
    }
    builder.configure(services => {
        services.addInstance(IMessageBus, bus, { scope: ServiceScope.both });
    });
    return builder;
}

class BusHandlerBinder extends DisposableHost {
    constructor(
        serviceId: ServiceIdentifier<object>,
        @IMessageBus bus: IMessageBus,
        @IServiceProvider provider: IServiceProvider
    ) {
        super();
        const instance = provider.get(serviceId, true);
        this.registerForDispose(bindMessageHandlers(bus, instance));
    }
}

/**
 * Registers a controller or service class with `@OnMessage` method decorators on an IoC
 * container or `@aster-js/app` part builder, automatically subscribing its handlers on start
 * and unsubscribing when the container disposes.
 */
export function addBusHandler<T extends object, TBuilder extends IIoCContainerBuilder>(
    builder: TBuilder,
    ctor: Constructor<T>
): TBuilder {
    const serviceId = resolveServiceId(ctor);
    builder.configure(services => {
        services.addScoped(serviceId, ctor, { scope: ServiceScope.container });
        services.addScoped(BusHandlerBinder, {
            baseArgs: [serviceId],
            scope: ServiceScope.container
        });
    });
    builder.setupMany(BusHandlerBinder, () => { }, true);
    return builder;
}
