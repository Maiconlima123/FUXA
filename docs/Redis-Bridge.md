# Redis Bridge

FUXA can publish live tag changes, tag values, and the tag catalog to Redis, and can receive tag-write commands from Redis Streams. This page documents the connection settings and the optional **publication route**.

## Settings

Open **Settings > Redis** in the FUXA editor and configure:

| Field | Description |
| --- | --- |
| Enabled | Enables the Redis bridge. |
| Host / Port | Redis server address. |
| Username / Password | Optional Redis credentials. |
| TLS | Enables TLS for the Redis connection. |
| Database | Redis database number (0-15 by default). |
| Publication route | Optional namespace applied to every FUXA Redis key. |
| Max length | Optional stream trimming limit (0 keeps the current behavior). |
| URL | Optional full `redis://` or `rediss://` URL. |

The publication route is the recommended way to run multiple FUXA installations against the same Redis server and the same database.

## Publication route

> **Note:** The editor no longer exposes a separate Stream field. With a publication route set, the base event stream is fixed to `stream:fuxa:events`; a `stream` value persisted by older versions is ignored. An empty route still honors a legacy custom stream.

A publication route is a logical namespace. It is not a Redis database and it is not a security boundary.

- Leave it empty to keep the legacy keys.
- Use letters, numbers, dot, hyphen, underscore, or colon.
- A trailing separator is removed automatically; FUXA adds one colon when building the key.
- The route is applied once. If a configured key already starts with the route prefix, FUXA does not duplicate it.

Example with route `empresa-2`:

| Purpose | Legacy key | Key with route |
| --- | --- | --- |
| Tag events | `stream:fuxa:events` | `empresa-2:stream:fuxa:events` |
| Tag values | `fuxa:catalog:values` | `empresa-2:fuxa:catalog:values` |
| Tag catalog | `fuxa:catalog:tags` | `empresa-2:fuxa:catalog:tags` |
| Commands | `stream:fuxa:commands` | `empresa-2:stream:fuxa:commands` |
| Command results | `stream:fuxa:commands` | `empresa-2:stream:fuxa:commands` |

Command results use the same stream as commands unless a separate result stream is configured.

## Message contract

Every record uses the same versioned envelope:

```json
{
  "version": 1,
  "eventId": "6c2e9f4a-1b1c-4e2a-9c3b-3f5a1d2e7b90",
  "type": "tag.changed",
  "ts": "2026-12-14T13:34:27.123Z",
  "source": "fuxa",
  "payload": {}
}
```

A stream entry has two fields: `event` (the JSON above) and `type` (same as the envelope `type`). The contract is additive: consumers must ignore unknown fields (`v: 1` identifies the tag-change payload shape).

### Events (`stream:fuxa:events`)

| `type` | When | `payload` |
| --- | --- | --- |
| `tag.changed` | A tag value or quality changed, and every tag on the first scan of a device after start/reconnect | `{ v: 1, deviceId, tagId, value, timestamp, quality }` |
| `tag.changed.batch` | Batching enabled (`FUXA_REDIS_BATCH_ENABLED=true`): changes coalesced per window (last write wins per device+tag) | `{ count, changes: [{ v: 1, deviceId, tagId, value, timestamp, quality }] }` |
| `device.updated` | Device connection status changed (`connect-ok`, `connect-error`, `connect-off`, `connect-failed`) or the device was edited | `{ deviceId, status }` |
| `alarm.status` | Aggregate alarm status event, passed through as is | driver payload |
| `tag.snapshot` | Catalog start / runtime restart | `{ count, tags: [<tag>, ...] }` |
| `tag.created` / `tag.updated` / `tag.deleted` | Project tag catalog changed (debounced and diffed); `tag.deleted` carries the last known metadata | `<tag>` |

`tag.changed` example:

```json
{
  "version": 1,
  "eventId": "6c2e9f4a-1b1c-4e2a-9c3b-3f5a1d2e7b90",
  "type": "tag.changed",
  "ts": "2026-12-14T13:34:27.123Z",
  "source": "fuxa",
  "payload": {
    "v": 1,
    "deviceId": "1",
    "tagId": "tag-mot-1-rpm",
    "value": 1480,
    "timestamp": 1796996067123,
    "quality": 192
  }
}
```

`<tag>` (catalog entry):

```json
{
  "tagId": "tag-mot-1-rpm",
  "deviceId": "1",
  "name": "Motor 1 RPM",
  "description": "",
  "protocol": "s7",
  "deviceType": "SiemensS7",
  "type": "Int",
  "tagType": "Int",
  "address": "DB1.DBW0",
  "dataType": "Int",
  "registerType": null,
  "unit": null,
  "source": "fuxa"
}
```

`protocol` is the normalized connection protocol (`s7`, `modbus-tcp`, `modbus-rtu`, `opcua`, `mqtt`, `iothttp`, `httprequest`, `ethernetip`, ...), `deviceType` is the raw FUXA device type, `registerType` is the canonical Modbus table (or the driver-provided register type). Only type metadata is exposed, never connection settings or credentials.

### Keys

| Key | Redis type | Content |
| --- | --- | --- |
| `fuxa:catalog:tags` | string (JSON) | `{ version: 1, updatedAt, count, tags: [<tag>, ...] }` — refreshed on catalog changes (debounced) and periodically (`FUXA_REDIS_SNAPSHOT_INTERVAL_MS`, default 5 minutes) |
| `fuxa:catalog:values` | hash (default) | field `tagId` -> JSON `{ value, timestamp, quality, deviceId }`, flushed at most once per `FUXA_REDIS_VALUES_FLUSH_MS` (default 1 s), fully rewritten on connect/first scan/reload and periodically |
| `fuxa:catalog:values` | string, when `FUXA_REDIS_VALUES_KEY_TYPE=string` | `{ version: 1, count, values: { "<tagId>": { value, timestamp, quality, deviceId } } }` as one JSON document |
| `stream:fuxa:commands` | stream | commands (input) and `command.result` events (output), unless a separate result stream is configured |

### Commands (`stream:fuxa:commands`)

A command is a stream entry with fields `event` (JSON envelope below) and `type` (`tag.write`):

```json
{
  "version": 1,
  "commandId": "cmd-2026-12-14-0001",
  "type": "tag.write",
  "ts": "2026-12-14T13:40:00.000Z",
  "source": "maintenance",
  "payload": {
    "tagId": "tag-mot-1-setpoint",
    "value": 1200,
    "requestedBy": "operator@plant",
    "reason": "setpoint adjustment"
  }
}
```

`tag.write` is the only accepted command. The tag must exist in the project and be exposed by an active device, the value must be a scalar accepted by the tag data type, and the optional `FUXA_REDIS_COMMAND_TAG_ALLOWLIST` (comma-separated tag ids) restricts which tags may be written. `commandId` is required and deduplicated (the last `FUXA_REDIS_COMMAND_DEDUPE_SIZE` ids are remembered for `FUXA_REDIS_COMMAND_DEDUPE_TTL_MS`).

### Command results

FUXA answers with a `command.result` event on the command stream (or on `FUXA_COMMAND_RESULTS_STREAM` when set; `FUXA_COMMAND_RESULTS_ALSO_EVENTS=true` also publishes it on the event stream). Match `payload.commandId` to the command:

```json
{
  "version": 1,
  "eventId": "a3d1c8b2-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
  "type": "command.result",
  "ts": "2026-12-14T13:40:00.412Z",
  "source": "fuxa",
  "payload": {
    "commandId": "cmd-2026-12-14-0001",
    "commandType": "tag.write",
    "ok": true,
    "tagId": "tag-mot-1-setpoint",
    "requestedValue": 1200,
    "value": 1200,
    "status": "ok",
    "error": null,
    "ts": "2026-12-14T13:40:00.412Z",
    "requestedBy": "operator@plant"
  }
}
```

`error` is `null` on success and `{ code, message }` on failure. `status` is a stable machine-readable string: `ok`, `readback-mismatch`, `unconfirmed`, `invalid-envelope`, `unsupported-version`, `unsupported-command`, `invalid-value`, `tag-not-found`, `tag-not-allowed`, `tag-not-active`, `write-failed`, `timeout`, `error`.

## Environment variables

The editor settings take precedence over environment variables. The route can also be supplied at startup:

```text
FUXA_REDIS_PUBLISH_ROUTE=empresa-2
```

Individual keys can still be overridden when needed:

```text
FUXA_REDIS_STREAM=empresa-2:stream:fuxa:events
FUXA_REDIS_VALUES_KEY=empresa-2:fuxa:catalog:values
FUXA_REDIS_CATALOG_KEY=empresa-2:fuxa:catalog:tags
FUXA_REDIS_COMMAND_STREAM=empresa-2:stream:fuxa:commands
```

The publication route is applied to these values as well. An override that already contains the route is not prefixed twice.

Connection and stream:

| Variable | Default | Description |
| --- | --- | --- |
| `FUXA_REDIS_ENABLED` | `false` | Enables the bridge (editor `Enabled` has precedence). |
| `FUXA_REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis URL (`redis://` or `rediss://`). |
| `FUXA_REDIS_PUBLISH_ROUTE` | empty | Publication route applied to every key. |
| `FUXA_REDIS_STREAM` | `stream:fuxa:events` | Event stream. |
| `FUXA_REDIS_MAXLEN` | empty | Approximate stream cap (`XADD MAXLEN ~`). |
| `FUXA_REDIS_EVENTS_ON_CHANGE` | `true` | Publish `tag.changed` only when value/quality changes. |
| `FUXA_REDIS_BATCH_ENABLED` | `false` | Coalesce changes into `tag.changed.batch` events. |
| `FUXA_REDIS_BATCH_WINDOW_MS` | `200` (100-500) | Coalescing window. |
| `FUXA_REDIS_BATCH_MAX` | `1000` | Max changes per batch event. |
| `FUXA_REDIS_VALUES_ENABLED` | `true` | Maintain the live values key. |
| `FUXA_REDIS_VALUES_KEY` | `fuxa:catalog:values` | Live values key. |
| `FUXA_REDIS_VALUES_KEY_TYPE` | `hash` | `hash` or `string` (legacy single JSON document). |
| `FUXA_REDIS_VALUES_FLUSH_MS` | `1000` (100-60000) | Values flush interval. |
| `FUXA_REDIS_VALUES_FULL_FLUSH_MS` | `60000` (0 disables) | Full values rewrite interval. |
| `FUXA_REDIS_VALUES_FIRST_FLUSH_MS` | `15000` (0 disables) | One-shot full rewrite after start. |
| `FUXA_REDIS_VALUES_MAX_TAGS` | `20000` | In-memory bound of the values map. |
| `FUXA_REDIS_CATALOG_KEY` | `fuxa:catalog:tags` | Catalog JSON key. |
| `FUXA_REDIS_SNAPSHOT_INTERVAL_MS` | `300000` (0 disables) | Periodic catalog key/snapshot interval. |
| `FUXA_REDIS_SNAPSHOT_KEY_ONLY` | `false` | Periodic tick refreshes only the catalog key (no `tag.snapshot` event). |

Commands:

| Variable | Default | Description |
| --- | --- | --- |
| `FUXA_REDIS_COMMAND_ENABLED` | `false` | Consume `tag.write` commands from Redis. |
| `FUXA_REDIS_COMMAND_STREAM` | `stream:fuxa:commands` | Command stream. |
| `FUXA_REDIS_COMMAND_GROUP` | `fuxa-command-executor` | Consumer group. |
| `FUXA_REDIS_COMMAND_CONSUMER` | `fuxa-<host>-<pid>` | Consumer name. |
| `FUXA_REDIS_COMMAND_START_ID` | `$` | First id for a new group. |
| `FUXA_REDIS_COMMAND_TIMEOUT_MS` | `5000` | Write + read-back timeout. |
| `FUXA_REDIS_COMMAND_BLOCK_MS` | `5000` | `XREADGROUP` block time. |
| `FUXA_REDIS_COMMAND_SETTLE_MS` | `0` | Wait before the read-back. |
| `FUXA_REDIS_COMMAND_TAG_ALLOWLIST` | empty | Comma-separated tag ids allowed to be written. |
| `FUXA_REDIS_COMMAND_DEDUPE_SIZE` | `1000` | Remembered command ids. |
| `FUXA_REDIS_COMMAND_DEDUPE_TTL_MS` | `86400000` (24 h) | Dedupe retention. |
| `FUXA_COMMAND_RESULTS_STREAM` | command stream | Separate result stream. |
| `FUXA_REDIS_COMMAND_RESULT_STREAM` | - | Legacy alias of `FUXA_COMMAND_RESULTS_STREAM`. |
| `FUXA_COMMAND_RESULTS_ALSO_EVENTS` | `false` | Also publish `command.result` on the event stream. |

## Common layouts

### One FUXA per company, one Redis database per company

```text
Company A: route empresa-a, database 5
Company B: route empresa-b, database 6
```

Both the route and the database separate the installations. This is the simplest physical isolation.

### Several companies on the same Redis database

```text
Company A: route empresa-a, database 5
Company B: route empresa-b, database 5
```

Use this when the Redis provider limits the number of databases. Every FUXA instance must publish with its own route.

### Shared/global data

A separate FUXA or gateway can publish shared data with a route such as `all`:

```text
all:stream:fuxa:events
all:fuxa:catalog:tags
all:fuxa:catalog:values
```

Consumers should treat `all` as shared, read-only data by default. Do not send write commands to a shared route unless the target device explicitly supports them. FUXA itself does not enforce read-only semantics; that policy belongs to the consumer.

### Legacy installation

Leave the publication route empty to keep the original keys:

```text
stream:fuxa:events
fuxa:catalog:values
fuxa:catalog:tags
stream:fuxa:commands
```

Existing installations continue to work without changes.

## Migration notes

- Configure the route before tags are monitored by the consumer. Changing the route creates a new namespace; old keys are not renamed.
- If the route changes, update the consumer configuration to the same route.
- The route must match exactly on both sides. A mismatch usually looks like a successful Redis connection with an empty catalog.
- Use a separate Redis database or Redis ACLs when strong isolation is required. A publication route is a naming convention, not an authorization mechanism.

## Troubleshooting

1. Confirm the connection with **Test** in the Redis settings.
2. Check that the route is the same in FUXA and in the consumer.
3. Inspect the effective keys in Redis:

```bash
redis-cli -n 6 --scan --pattern 'empresa-2:*'
redis-cli -n 6 XLEN empresa-2:stream:fuxa:events
redis-cli -n 6 TYPE empresa-2:fuxa:catalog:tags
redis-cli -n 6 HLEN empresa-2:fuxa:catalog:values
```

If the connection works but the catalog is empty, the most common causes are a wrong database, a route mismatch, or a FUXA instance that has not published its catalog yet.
