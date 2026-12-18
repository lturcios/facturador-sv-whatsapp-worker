// src/scripts/test_delivery_status.ts
import assert from 'node:assert/strict';
import {
    computeReconnectDelayMs,
    mapWaMessageStatus,
    shouldAdvanceDeliveryStatus,
} from '../utils/deliveryStatus';

function runTests() {
    console.log('Running WhatsApp worker delivery & backoff unit tests (D1 to D3)...');

    // D1: Baileys WAMessageStatus mapping
    {
        assert.equal(mapWaMessageStatus(0), 'error');
        assert.equal(mapWaMessageStatus(1), null); // PENDING
        assert.equal(mapWaMessageStatus(2), 'server_ack');
        assert.equal(mapWaMessageStatus(3), 'delivered');
        assert.equal(mapWaMessageStatus(4), 'read');
        assert.equal(mapWaMessageStatus(5), 'read'); // PLAYED
        assert.equal(mapWaMessageStatus(undefined), null);
        console.log('✓ D1: Mapeo de WAMessageStatus coincide con Baileys 7.2.3');
    }

    // D2: Monotonic status advancement never downgrades delivered/read
    {
        assert.equal(shouldAdvanceDeliveryStatus(null, 'server_ack'), true);
        assert.equal(shouldAdvanceDeliveryStatus('server_ack', 'delivered'), true);
        assert.equal(shouldAdvanceDeliveryStatus('delivered', 'read'), true);
        assert.equal(shouldAdvanceDeliveryStatus('delivered', 'server_ack'), false);
        assert.equal(shouldAdvanceDeliveryStatus('read', 'delivered'), false);
        assert.equal(shouldAdvanceDeliveryStatus('read', 'error'), false);
        assert.equal(shouldAdvanceDeliveryStatus('delivered', 'error'), false);
        assert.equal(shouldAdvanceDeliveryStatus('server_ack', 'error'), true);
        console.log('✓ D2: Transiciones monotónicas nunca degradan delivered ni read');
    }

    // D3: Exponential reconnect backoff (5s -> 10s -> 20s -> 40s -> 60s cap)
    {
        assert.equal(computeReconnectDelayMs(1), 5_000);
        assert.equal(computeReconnectDelayMs(2), 10_000);
        assert.equal(computeReconnectDelayMs(3), 20_000);
        assert.equal(computeReconnectDelayMs(4), 40_000);
        assert.equal(computeReconnectDelayMs(5), 60_000);
        assert.equal(computeReconnectDelayMs(12), 60_000);
        console.log('✓ D3: Backoff exponencial de reconexión crece de 5s hasta tope de 60s');
    }

    console.log('\nAll 3 WhatsApp worker delivery/backoff tests (D1-D3) passed! ✨');
}

runTests();
