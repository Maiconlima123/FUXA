'use strict';

const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const redisBridge = require('../../runtime/redisBridge');

/*
 * Regression tests for values that never change (e.g. RPM_MOINHO-07 = 2600):
 * the ready-time full rewrite happens before the first PLC poll, so the bridge
 * must treat the first scan of each device as a first observation, keep
 * unpublished changes pending until the client is ready and run a periodic full
 * rewrite of fuxa:catalog:values.
 */

function createLogger() {
    const entries = { info: [], warn: [], error: [] };
    return {
        entries,
        info(message) { entries.info.push(message); },
        warn(message) { entries.warn.push(message); },
        error(message) { entries.error.push(message); }
    };
}

function sleep(ms) {
    return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

function createFakeClient(overrides) {
    const client = {
        status: 'wait',
        connectCalls: 0,
        quitCalls: 0,
        xaddCalls: [],
        hsetCalls: [],
        setCalls: [],
        listeners: {},
        connect() { this.connectCalls++; this.status = 'ready'; return Promise.resolve(); },
        xadd() { this.xaddCalls.push(Array.from(arguments)); return Promise.resolve('1-0'); },
        hset() { this.hsetCalls.push(Array.from(arguments)); return Promise.resolve(1); },
        set() { this.setCalls.push(Array.from(arguments)); return Promise.resolve('OK'); },
        on(name, listener) { this.listeners[name] = listener; },
        quit() { this.quitCalls++; return Promise.resolve('OK'); },
        disconnect() {}
    };
    return Object.assign(client, overrides || {});
}

function setup(config) {
    config = config || {};
    const events = new EventEmitter();
    const logger = createLogger();
    const client = config.client || createFakeClient();
    const bridgeOptions = Object.assign({
        events: events,
        logger: logger,
        env: Object.assign({ FUXA_REDIS_ENABLED: 'true' }, config.env || {}),
        createClient: function () { return client; }
    }, config.options || {});
    const bridge = redisBridge.create(bridgeOptions);
    return { events: events, logger: logger, client: client, bridge: bridge };
}

/** Emit one scan of a device (all of its tags, like a real PLC poll). */
function emitScan(ctx, deviceId, values, timestamp) {
    const tags = {};
    for (const tagId of Object.keys(values)) {
        tags[tagId] = {
            id: tagId,
            value: values[tagId],
            timestamp: timestamp === undefined ? 1700000000000 : timestamp,
            quality: 'good'
        };
    }
    ctx.events.emit('device-value:changed', { id: deviceId, values: tags });
}

function publishedEvents(client) {
    return client.xaddCalls.map(function (args) {
        const eventIndex = args.indexOf('event');
        assert.notEqual(eventIndex, -1, 'xadd must carry an event field');
        return JSON.parse(args[eventIndex + 1]);
    });
}

/** Only the tag.changed events (device.updated shares the same stream). */
function tagChangedEvents(client) {
    return publishedEvents(client).filter(function (event) {
        return event.type === 'tag.changed';
    });
}

/** Flatten the HSET calls recorded by the fake client into tagId -> record. */
function writtenHash(client) {
    const out = {};
    for (const args of client.hsetCalls) {
        for (let index = 1; index < args.length; index += 2) {
            out[args[index]] = JSON.parse(args[index + 1]);
        }
    }
    return out;
}

describe('runtime redis bridge first value', function () {
    it('publishes and writes the first value of a stable tag', function () {
        const ctx = setup();
        assert.equal(ctx.bridge.start(), true);

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 1, 'the first observation is published');
        assert.equal(events[0].type, 'tag.changed');
        assert.equal(events[0].payload.tagId, 'rpm');
        assert.equal(events[0].payload.value, 2600);

        // the hash is written right after the first scan, not only on the
        // interval: a stable value must never be missing from the catalog
        assert.equal(ctx.client.hsetCalls.length, 1);
        assert.deepEqual(writtenHash(ctx.client).rpm, {
            value: 2600,
            timestamp: 1000,
            quality: 'good',
            deviceId: 'dev1'
        });

        // a second scan with the same value is still deduplicated
        emitScan(ctx, 'dev1', { rpm: 2600 }, 2000);
        assert.equal(publishedEvents(ctx.client).length, 1);
        assert.equal(ctx.bridge.flushValues(), true);
        assert.equal(ctx.client.hsetCalls.length, 1, 'unchanged value: no rewrite');
        assert.equal(ctx.bridge.getLatestValues().rpm.timestamp, 2000,
            'the latest record is still updated for the next forced rewrite');
    });

    it('writes one full snapshot per device first scan (multi-device project)', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        emitScan(ctx, 'dev2', { temp: 41 }, 1001);

        const written = writtenHash(ctx.client);
        assert.equal(written.rpm.value, 2600);
        assert.equal(written.temp.value, 41);
        // second device first scan rewrites every known tag
        assert.equal(ctx.client.hsetCalls.length, 2);
    });

    it('does not treat the initial connect-ok as a reconnect', function () {
        const ctx = setup();
        ctx.bridge.start();

        ctx.events.emit('device-status:changed', { id: 'dev1', status: 'connect-ok' });
        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        emitScan(ctx, 'dev1', { rpm: 2600 }, 2000);

        assert.equal(tagChangedEvents(ctx.client).length, 1,
            'the second scan of the same connection stays deduplicated');
    });

    it('republishes unchanged tags after a device reconnect', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        emitScan(ctx, 'dev1', { rpm: 2600 }, 2000);
        assert.equal(tagChangedEvents(ctx.client).length, 1);

        ctx.events.emit('device-status:changed', { id: 'dev1', status: 'connect-error' });
        ctx.events.emit('device-status:changed', { id: 'dev1', status: 'connect-ok' });

        const hsetBefore = ctx.client.hsetCalls.length;
        emitScan(ctx, 'dev1', { rpm: 2600 }, 3000);

        const events = tagChangedEvents(ctx.client);
        assert.equal(events.length, 2, 'first value after a reconnect is published again');
        assert.equal(events[1].payload.value, 2600);
        assert.equal(events[1].payload.timestamp, 3000);
        assert.equal(ctx.client.hsetCalls.length, hsetBefore + 1,
            'the reconnect also rewrites the values key');
    });

    it('does not lose a value that arrived while the client was not ready', function () {
        const ctx = setup();
        ctx.bridge.start();

        ctx.client.status = 'reconnecting';
        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);

        assert.equal(ctx.client.xaddCalls.length, 0);
        assert.equal(ctx.client.hsetCalls.length, 0);
        assert.equal(ctx.bridge.status.skippedNotReady, 1);
        assert.equal(ctx.bridge.status.pendingPublish, 1);

        // Redis is back: the ready handler publishes the pending value and
        // rewrites the values key without waiting for another PLC scan
        ctx.client.status = 'ready';
        ctx.client.listeners['ready']();

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 1, 'the pending value is published on ready');
        assert.equal(events[0].payload.value, 2600);
        assert.equal(writtenHash(ctx.client).rpm.value, 2600);
        assert.equal(ctx.bridge.status.pendingPublish, 0);
        assert.equal(ctx.bridge.status.published, 1);
    });

    it('publishes the pending value on the periodic tick as well', function () {
        const ctx = setup({ options: { valuesFullFlushMs: 120, valuesFirstFlushMs: 0 } });
        ctx.bridge.start();

        ctx.client.status = 'reconnecting';
        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        assert.equal(ctx.bridge.status.pendingPublish, 1);

        // no 'ready' event, only the periodic tick: the pending value is retried
        ctx.client.status = 'ready';
        ctx.bridge.flushPending();

        assert.equal(publishedEvents(ctx.client).length, 1);
        assert.equal(ctx.bridge.status.pendingPublish, 0);
    });

    it('periodic full flush includes a tag that never changed', async function () {
        const ctx = setup({
            options: {
                valuesFlushMs: 60000,
                valuesFullFlushMs: 120,
                valuesFirstFlushMs: 0
            }
        });
        ctx.bridge.start();

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        assert.equal(ctx.client.hsetCalls.length, 1);
        // simulate a Redis restart that lost the key without a client reconnect
        ctx.client.hsetCalls.length = 0;

        emitScan(ctx, 'dev1', { rpm: 2600 }, 2000);
        await sleep(260);

        assert.ok(ctx.client.hsetCalls.length >= 1, 'the periodic tick rewrites the map');
        assert.equal(writtenHash(ctx.client).rpm.value, 2600);
        assert.ok(ctx.bridge.status.flushFull >= 1);
        assert.ok(ctx.logger.entries.info.some(function (message) {
            return message.indexOf('full values flush') !== -1;
        }), 'the periodic tick logs the diagnostics summary');

        await ctx.bridge.stop();
    });

    it('rewrites the values key shortly after start (one-shot first flush)', async function () {
        const ctx = setup({
            options: {
                valuesFlushMs: 60000,
                valuesFullFlushMs: 0,
                valuesFirstFlushMs: 120
            }
        });
        ctx.bridge.start();

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        assert.equal(ctx.client.hsetCalls.length, 1);
        ctx.client.hsetCalls.length = 0;

        await sleep(260);

        assert.equal(ctx.client.hsetCalls.length, 1, 'the one-shot flush runs after start');
        assert.equal(writtenHash(ctx.client).rpm.value, 2600);
        assert.ok(ctx.logger.entries.info.some(function (message) {
            return message.indexOf('first full values flush after start') !== -1;
        }));

        await ctx.bridge.stop();
    });

    it('exposes the diagnostic counters in status', function () {
        const ctx = setup();
        ctx.bridge.start();

        const empty = ctx.bridge.status;
        assert.deepEqual(Object.keys(empty).sort(), [
            'errors', 'eventsOnChange', 'flushFull', 'knownDevices', 'knownTags',
            'pendingPublish', 'published', 'ready', 'skippedNotReady', 'skippedSameValue'
        ]);
        assert.equal(empty.published, 0);
        assert.equal(empty.pendingPublish, 0);

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        emitScan(ctx, 'dev1', { rpm: 2600 }, 2000);

        const status = ctx.bridge.status;
        assert.equal(status.published, 1);
        assert.equal(status.skippedSameValue, 1, 'the repeated scan is counted');
        assert.equal(status.flushFull, 1, 'the first scan forced one full rewrite');
        assert.equal(status.knownTags, 1);
        assert.equal(status.knownDevices, 1);
        assert.equal(status.ready, true);
        assert.equal(status.eventsOnChange, true);
        assert.equal(status.errors, 0);
    });

    it('keeps the legacy behaviour when FUXA_REDIS_EVENTS_ON_CHANGE=false', function () {
        const ctx = setup({ env: { FUXA_REDIS_EVENTS_ON_CHANGE: 'false' } });
        ctx.bridge.start();
        assert.equal(ctx.bridge.eventsOnChange, false);

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        emitScan(ctx, 'dev1', { rpm: 2600 }, 2000);

        assert.equal(tagChangedEvents(ctx.client).length, 2, 'every scan is published again');
        assert.equal(ctx.bridge.status.skippedSameValue, 0);
        assert.equal(ctx.bridge.flushValues(), true);
        assert.equal(writtenHash(ctx.client).rpm.value, 2600);
    });

    it('keeps a batch that could not be published for the next attempt', function () {
        const ctx = setup({
            options: { batchEnabled: true, batchWindowMs: 500, valuesEnabled: false }
        });
        ctx.bridge.start();

        emitScan(ctx, 'dev1', { rpm: 2600 }, 1000);
        ctx.client.status = 'reconnecting';
        assert.equal(ctx.bridge.flushBatch(), false);
        assert.equal(ctx.client.xaddCalls.length, 0);
        assert.equal(ctx.bridge.status.skippedNotReady, 1,
            'the dropped change is counted, not silently lost');

        ctx.client.status = 'ready';
        assert.equal(ctx.bridge.flushBatch(), true);

        const batches = publishedEvents(ctx.client).filter(function (event) {
            return event.type === 'tag.changed.batch';
        });
        assert.equal(batches.length, 1);
        assert.equal(batches[0].payload.changes[0].value, 2600);
    });

    it('parses the new full/first flush variables', function () {
        const defaults = redisBridge.resolveConfig({}, {});
        assert.equal(defaults.valuesFullFlushMs, 60000);
        assert.equal(defaults.valuesFirstFlushMs, 15000);
        assert.equal(redisBridge.DEFAULT_VALUES_FULL_FLUSH_MS, 60000);

        const disabled = redisBridge.resolveConfig({}, {
            FUXA_REDIS_VALUES_FULL_FLUSH_MS: '0',
            FUXA_REDIS_VALUES_FIRST_FLUSH_MS: '0'
        });
        assert.equal(disabled.valuesFullFlushMs, 0, '0 disables the periodic rewrite');
        assert.equal(disabled.valuesFirstFlushMs, 0, '0 disables the one-shot rewrite');

        const clamped = redisBridge.resolveConfig({}, {
            FUXA_REDIS_VALUES_FULL_FLUSH_MS: '5',
            FUXA_REDIS_VALUES_FIRST_FLUSH_MS: '99999999'
        });
        assert.equal(clamped.valuesFullFlushMs, 100);
        assert.equal(clamped.valuesFirstFlushMs, 3600000);

        const fallback = redisBridge.resolveConfig({}, {
            FUXA_REDIS_VALUES_FULL_FLUSH_MS: 'abc',
            FUXA_REDIS_VALUES_FIRST_FLUSH_MS: ''
        });
        assert.equal(fallback.valuesFullFlushMs, 60000);
        assert.equal(fallback.valuesFirstFlushMs, 15000);
    });
});
