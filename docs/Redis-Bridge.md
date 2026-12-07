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
