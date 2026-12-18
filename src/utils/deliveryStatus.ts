// src/utils/deliveryStatus.ts

export type DeliveryStatus = 'server_ack' | 'delivered' | 'read' | 'error';

/**
 * Baileys WAMessageStatus numeric values (proto.WebMessageInfo.Status):
 * 0 = ERROR, 1 = PENDING, 2 = SERVER_ACK, 3 = DELIVERY_ACK, 4 = READ, 5 = PLAYED
 */
export const mapWaMessageStatus = (status: number | null | undefined): DeliveryStatus | null => {
    switch (status) {
        case 0:
            return 'error';
        case 2:
            return 'server_ack';
        case 3:
            return 'delivered';
        case 4:
        case 5:
            return 'read';
        default:
            return null;
    }
};

const DELIVERY_RANK: Record<DeliveryStatus, number> = {
    error: 0,
    server_ack: 1,
    delivered: 2,
    read: 3,
};

/**
 * Monotonic guard: prevents out-of-order ACKs across the 3 messages of a DTE
 * (text, PDF, JSON) from downgrading a higher delivery state.
 */
export const shouldAdvanceDeliveryStatus = (
    current: DeliveryStatus | null | undefined,
    next: DeliveryStatus,
): boolean => {
    if (!current) return true;
    if (current === 'delivered' || current === 'read') {
        return DELIVERY_RANK[next] > DELIVERY_RANK[current];
    }
    if (next === 'error') {
        return current !== 'error';
    }
    return DELIVERY_RANK[next] > DELIVERY_RANK[current];
};

/**
 * Exponential reconnect backoff (5s, 10s, 20s, 40s, capped at 60s).
 */
export const computeReconnectDelayMs = (attempt: number): number => {
    const safeAttempt = Math.max(1, Math.floor(attempt));
    const baseMs = 5_000;
    const maxMs = 60_000;
    return Math.min(maxMs, baseMs * Math.pow(2, safeAttempt - 1));
};
