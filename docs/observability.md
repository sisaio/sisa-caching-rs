# Observability

The stores trace through `tracing` and record metrics through the OpenTelemetry metrics API. They
don't export anything themselves: install an OpenTelemetry SDK, for example with an OTLP exporter,
and a `tracing` subscriber with the `tracing-opentelemetry` layer.

The [example](../examples/users-api/src/telemetry.rs) does all of that with one call to
[`sisa-telemetry`](https://crates.io/crates/sisa-telemetry)'s `init`: traces and metrics over OTLP,
logs on stdout, and the W3C propagators. Its 0.1.0 exports no logs over OTLP, has no TLS to the
collector, and doesn't read `RUST_LOG`: the example reads the variable and passes it on as the
log filter. That filter decides which spans exist as well as which lines are printed, so it
filters the traces too: `RUST_LOG=warn` drops the `info` spans of a hybrid write and its
invalidations along with the log lines. A setup of your own must build on the `opentelemetry` version the stores use, 0.33:
a second version in the build has its own global providers, and the stores would record into
the ones you didn't install.

Install the meter provider before building the first store. The stores create their instruments
then, from the provider installed at that time, so a provider installed later never sees them.
Hits and misses are counted in the store and reported when the provider collects, so a read costs
no more with a provider than without one.

## Metrics

All under the meter `sisa-caching`, each with a `store` attribute naming the store. The
[`metrics` module docs](https://docs.rs/sisa-caching-core/latest/sisa_caching_core/metrics/) list
every metric with its attributes and what it counts.

Each store name and layer keeps its hit and miss counters, about 4 KB, for the life of the process,
so a store built again under the same name counts on instead of starting over. Keep store names a
fixed set and put tenants or other variable parts in the keys: a store per tenant would keep one
set of counters, and one series in the SDK, for every tenant it ever saw.

Worth an alert ([Failures](architecture.md#failures) says what causes each and how stale
reads can get meanwhile):
- `errors` above 0: the store can't be reached, refuses writes, or holds data the code can't
  read. Meanwhile one `get_or_set` per key at a time runs its loader, and a hybrid node serves
  what it holds in memory.
- `publish.failures` above 0: other nodes clear their local layers once the writer's heartbeats
  cover the lost write, usually a second later, so hit rates dip.
- `invalidations.delivered` falling while writes go on: a node stopped listening.
- `backplane.connected` at 0: that node reads everything from Redis.
- `backplane.unreadable` above 0: something publishes messages this release can't read, and each
  one clears the local layer.
- `local.clears` growing: each clear empties a node's local layer, so its hit rate dips; `reason`
  says why.
- `evictions` growing fast: `max_entries` is smaller than the working set.

## Spans

| Span | Level | Fields |
| --- | --- | --- |
| `hybrid set`, `hybrid remove`, `hybrid remove_prefix`, `hybrid clear` | info | `store` |
| `hybrid apply_invalidation` | info | `store`, `kind`; a child of the writer's span, such as `hybrid set` |
| `hybrid resync` | info | `store`, `connected` |
| `cache get_or_set` | debug | `key` |
| `memory get`, `memory set`, `memory remove` | debug | `key` |
| `memory remove_prefix`, `memory clear`, `memory purge` | debug | `store`, plus `prefix` or `removed` |
| `redis get`, `redis set`, `redis remove` | debug | `key` |
| `redis remove_prefix`, `redis clear` | debug | `store`, plus `prefix` |
| `hybrid get` | debug | `key` |

`kind` is `key`, `prefix` or `clear`. Info spans and warnings never carry a key or a value, so
they are safe to keep in production; only debug spans carry the full key. Failed Redis and hybrid
calls mark their span as an error and log the error at debug.

At info, a hybrid store makes one span per write on the writer, including the write of a
`get_or_set` that loaded, and one per invalidation on every other node, so their number grows with
writes times nodes. On a store that writes often, sample traces, with a
`ParentBased(TraceIdRatioBased)` sampler for example, so a write and the spans it causes on other
nodes are kept or dropped together.

A hybrid write and the `hybrid apply_invalidation` spans it causes on other nodes share one trace.
This needs a text map propagator, such as `TraceContextPropagator`, installed at startup. It also
needs the `tracing-opentelemetry` layer's context activation, which is on by default: the writer
sends OpenTelemetry's current context, and that holds the span only while activation is on. With
`with_context_activation(false)`, invalidations carry no trace context, and nothing warns.

## Logs

The stores warn only about errors they handle themselves. A few info lines mark workers and
recoveries, and a worker's panic logs an error.

`get_or_set` handles its failed store calls: a key it couldn't read, so it loads and stores the
loaded value over it, and a loaded value it couldn't store. The first failure of a run logs a
warning with the store, the `operation` (`get` or `set`) and the error, and the next success of
that operation logs `store calls work again` at info. So an outage logs two lines per store and
operation, however many calls fail, while `sisa.caching.errors` counts each failure.

A hybrid store does the same for the distributed reads it answers from its local copy because
they failed: the first of a run logs a warning with the store and the error, and the next read
the distributed store answers logs `distributed reads work again` at info, while
`sisa.caching.errors` counts each one with `operation` `get`.

Publish failures include timeouts and a full set of publish permits.
For invalidations it can't publish, the first of a run logs a
warning with the store, the `kind` and the error, and the next one it publishes logs `invalidations
are published again` at info, while `sisa.caching.publish.failures` counts each failure.

Each of these warnings comes once a minute at most, per store and operation. So a failure that comes
and goes, such as one shard of a cluster down, logs one pair a minute. An outage that starts within a
minute of the last warning logs at its first failure after that minute, or not at all if none comes,
and a recovery logs only after a warning. The counters show every failure at once.

The other warnings fire every time: a loaded value that `get_or_set` couldn't remove after its key
changed during the write, which may leave an older value until it expires, a refresh whose load
failed while the cached value was still live, which serves that value, a lock wait that timed out, a
backplane subscription lost or failing, a backplane message that couldn't be read, and a local layer
cleared because an invalidation went missing or a node's heartbeats stopped. When a node stops
without calling `shutdown`, every other node logs that clear `heartbeat_timeout_ms` later, so such a
rolling deploy logs it once for each node it replaces. The backplane worker also logs at info when
it subscribes. Each store's worker logs starting and stopping at info, and a panic at error, with
the worker's name in `worker` and the store's in `store`.

`shutdown` logs `told the other nodes this one is stopping` at info once its stop message is out. It
warns instead when that message can't be published, or the server doesn't answer within two seconds,
so the other nodes clear once its heartbeats stop, and when writes were still publishing their
invalidations after its two-second wait, so the other nodes may clear once.

Warnings name the store, not the key, and quote no value. A `get_or_set` warning fires inside the
`cache get_or_set` debug span, so with debug on it shows next to the key. A Redis decode error
says where the stored JSON stops fitting the type; serde's own message, which can quote the data,
is the error's `source`. A warning about a backplane message that can't be read names the kind of
problem, and the full message, which can quote keys, logs at debug. So does a failed Sentinel
lookup, once however many calls share it; each call returns its own error.

Every target starts with `sisa_caching`, so one filter covers all crates:

```sh
RUST_LOG=info,sisa_caching=debug
```
