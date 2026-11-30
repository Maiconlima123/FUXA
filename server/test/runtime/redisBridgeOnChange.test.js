'use strict';

const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const redisBridge = require('../../runtime/redisBridge');

function createLogger() {
    const entries = { info: [], warn: [], error: [] };
    return {
        entries,
        info(message) { entries.info.push(message); },
        warn(message) { entries.warn.push(message); },
        error(message) { entries.error.push(message); }
    };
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
    const bridge = redisBridge.create({
        events: events,
        logger: logger,
        env: Object.assign({ FUXA_REDIS_ENABLED: 'true' }, config.env || {}),
        createClient: function () { return client; }
    });
    return { events: events, logger: logger, client: client, bridge: bridge };
}

/** Emit one scanned value for a single tag. */
function emitValue(ctx, deviceId, tagId, value, quality, timestamp) {
    ctx.events.emit('device-value:changed', {
        id: deviceId,
        values: {
            [tagId]: {
                id: tagId,
                value: value,
                timestamp: timestamp === undefined ? 1700000000000 : timestamp,
                quality: quality === undefined ? 'good' : quality
            }
        }
    });
}

function publishedEvents(client) {
    return client.xaddCalls.map(function (args) {
        const eventIndex = args.indexOf('event');
        assert.notEqual(eventIndex, -1, 'xadd must carry an event field');
        return JSON.parse(args[eventIndex + 1]);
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

describe('runtime redis bridge publish only on change', function () {
    it('publishes the same value only once (a)', function () {
        const ctx = setup();
        assert.equal(ctx.bridge.start(), true);
        assert.equal(ctx.bridge.eventsOnChange, true, 'on-change is the default');

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 2000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 3000);

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 1);
        assert.equal(ctx.client.xaddCalls.length, 1);
        assert.equal(events[0].type, 'tag.changed');
        assert.equal(events[0].payload.v, 1, 'the payload carries the additive version field');
        assert.equal(events[0].payload.value, 10);
        assert.equal(events[0].payload.timestamp, 1000, 'the first value keeps its own timestamp');
    });

    it('does not rewrite the values hash for a repeated value', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        assert.equal(ctx.bridge.flushValues(), true);
        assert.equal(ctx.client.hsetCalls.length, 1);

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 2000);
        assert.equal(ctx.bridge.flushValues(), true);
        assert.equal(ctx.client.hsetCalls.length, 1, 'nothing dirty: no second HSET');

        // the latest record is still kept, so a forced rewrite is up to date
        assert.equal(ctx.bridge.getLatestValues().tag1.timestamp, 2000);
    });

    it('publishes when the value changes (b)', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        emitValue(ctx, 'dev1', 'tag1', 11, 'good', 2000);
        emitValue(ctx, 'dev1', 'tag1', 11, 'good', 3000);
        emitValue(ctx, 'dev1', 'tag1', '11', 'good', 4000); // same value, other JS type
        emitValue(ctx, 'dev1', 'tag1', 12, 'good', 5000);

        const events = publishedEvents(ctx.client);
        assert.deepEqual(events.map(function (event) { return event.payload.value; }), [10, 11, 12]);
    });

    it('publishes when only the quality changes (c)', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'bad', 2000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'bad', 3000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 4000);

        const events = publishedEvents(ctx.client);
        assert.deepEqual(events.map(function (event) { return event.payload.quality; }),
            ['good', 'bad', 'good']);

        assert.equal(ctx.bridge.flushValues(), true);
        // one rewrite for the first scan + one for the dirty quality change
        assert.equal(ctx.client.hsetCalls.length, 2);
        assert.equal(writtenHash(ctx.client).tag1.quality, 'good');
    });

    it('tracks the cache per device+tag so a reused tag id is not swallowed', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good');
        emitValue(ctx, 'dev2', 'tag1', 10, 'good');
        emitValue(ctx, 'dev1', 'tag1', 10, 'good');
        emitValue(ctx, 'dev1', 'tag2', 10, 'good');

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 3);
        assert.deepEqual(events.map(function (event) {
            return event.payload.deviceId + '/' + event.payload.tagId;
        }), ['dev1/tag1', 'dev2/tag1', 'dev1/tag2']);
    });

    it('republicates after a (re)connect because the cache is cleared (d)', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 2000);
        assert.equal(ctx.client.xaddCalls.length, 1);

        // ready fires on every (re)connect
        ctx.client.listeners['ready']();
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 3000);

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 2, 'the first value after a reconnect is published');
        assert.equal(events[1].payload.timestamp, 3000);
    });

    it('republicates after a project reload (project-tags:changed) (d)', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 2000);
        assert.equal(ctx.client.xaddCalls.length, 1);

        ctx.events.emit('project-tags:changed', { deviceId: 'dev1', change: 'SetDevice' });
        // the reload also rewrites the values key (full load, no diffing);
        // the first scan already wrote it once, the reload adds the second
        assert.equal(ctx.client.hsetCalls.length, 2);
        assert.equal(writtenHash(ctx.client).tag1.value, 10);

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 3000);

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 2);
        assert.equal(events[1].payload.timestamp, 3000);
    });

    it('exposes resetChangeCache() for embedders and tests', function () {
        const ctx = setup();
        ctx.bridge.start();

        emitValue(ctx, 'dev1', 'tag1', 10, 'good');
        assert.deepEqual(Object.keys(ctx.bridge.getChangeCache()).length, 1);

        ctx.bridge.resetChangeCache();
        assert.deepEqual(ctx.bridge.getChangeCache(), {});

        emitValue(ctx, 'dev1', 'tag1', 10, 'good');
        assert.equal(ctx.client.xaddCalls.length, 2);
    });

    it('publishes every scan again when FUXA_REDIS_EVENTS_ON_CHANGE=false (e)', function () {
        const ctx = setup({ env: { FUXA_REDIS_ENABLED: 'true', FUXA_REDIS_EVENTS_ON_CHANGE: 'false' } });
        ctx.bridge.start();
        assert.equal(ctx.bridge.eventsOnChange, false);

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 2000);
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 3000);

        assert.equal(ctx.client.xaddCalls.length, 3, 'the legacy behaviour publishes every scan');
        assert.equal(ctx.bridge.flushValues(), true);
        // legacy mode marks every scan dirty, like before the filter existed
        assert.equal(writtenHash(ctx.client).tag1.timestamp, 3000);
    });

    it('keeps the on-change filter enabled by default and parses the flag', function () {
        assert.equal(redisBridge.resolveConfig({}, {}).eventsOnChange, true);
        assert.equal(redisBridge.resolveConfig({}, { FUXA_REDIS_EVENTS_ON_CHANGE: '0' }).eventsOnChange, false);
        assert.equal(redisBridge.resolveConfig({}, { FUXA_REDIS_EVENTS_ON_CHANGE: 'true' }).eventsOnChange, true);
        assert.equal(redisBridge.resolveConfig({}, { FUXA_REDIS_EVENTS_ON_CHANGE: 'bogus' }).eventsOnChange, true);
    });

    it('does not swallow a value that could not be handed to Redis yet', function () {
        const ctx = setup();
        ctx.bridge.start();
        ctx.client.status = 'reconnecting';

        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 1000);
        assert.equal(ctx.client.xaddCalls.length, 0);

        ctx.client.status = 'ready';
        emitValue(ctx, 'dev1', 'tag1', 10, 'good', 2000);

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 1, 'the same value is retried until it is published');
        assert.equal(events[0].payload.timestamp, 2000);
    });

    it('keeps device.updated unfiltered', function () {
        const ctx = setup();
        ctx.bridge.start();

        ctx.events.emit('device-status:changed', { id: 'dev1', status: 'connect-ok' });
        ctx.events.emit('device-status:changed', { id: 'dev1', status: 'connect-ok' });

        const events = publishedEvents(ctx.client);
        assert.equal(events.length, 2);
        assert.equal(events[0].type, 'device.updated');
    });
});
