import { ServiceIdentifier } from "@aster-js/ioc";

export function BusServiceId<T>(name: string): ServiceIdentifier<T> {
    return ServiceIdentifier<T>({ name, namespace: "@aster-js/bus", unique: true });
}
