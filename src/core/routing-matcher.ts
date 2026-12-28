import { ExchangeType, RoutingMatcher } from "../abstraction";

export function validateMatcher(exchangeType: ExchangeType, matcher?: RoutingMatcher): void {
    if (exchangeType === "exact" && matcher instanceof RegExp) {
        throw new Error(`Exchange of type "exact" does not accept RegExp matchers (${matcher.toString()}).`);
    }
}

export function matchRoutingKey(matcher: RoutingMatcher | undefined, routingKey: string): boolean {
    if (matcher === undefined) {
        return true;
    }
    if (typeof matcher === "string") {
        return matcher === routingKey;
    }
    if (matcher.global || matcher.sticky) {
        matcher.lastIndex = 0;
    }
    return matcher.test(routingKey);
}
