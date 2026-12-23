# ADR-0008: A hybrid node keeps what the distributed store refuses, and `get_or_set` hands a load to its waiters

- Status: **Accepted**
- Date: 2026-12-12
- Deciders: Sang Au

## Context

Until 0.4.0, a `get_or_set` whose store failed lost the protection it gives while the store works.
With the server down, callers of one key stopped waiting for each other and each ran its loader,
so 200 concurrent calls for one key made 200 loads against the database behind the cache, at the
moment it matters most. With the server up but refusing writes, as Redis and Valkey do when full
under `noeviction`, the read works and the write fails, so callers took turns at the key's lock
and each ran its loader again. A hybrid node also evicted its local copy on every failed write and
read only from the distributed store while its backplane was down, so nothing it loaded during an
outage was kept anywhere.

## Decision

- A `get_or_set` that loads under its key's lock and can't store the value leaves it on the lock.
  Each caller that was already waiting for that load gets it instead of reading or loading again.
  A caller that comes after the load reads, and loads, as before. The lock is never given up
  because the store fails.
- A hybrid write the distributed store refuses (`HybridCacheError::Distributed`) keeps its entry
  in the node's local layer, unless the key changed on this node or an invalidation for it came
  in since the write started. The error is still returned, and the other nodes are still told.
- A hybrid read that the distributed store fails answers from the node's local copy when there is
  one, even while local reads are off. It counts a `get` in `sisa.caching.errors`, and a run of
  them warns once. The clear when the backplane subscribes again drops those copies.

## Consequences

- While the server is down or full, one call per key at a time runs its loader, and a hybrid node
  serves what it loaded from memory until the server is back.
- A copy kept during an outage, or one a node already held, can be stale while the server is
  down, since no invalidation reaches the node: for up to the local `ttl_secs` (60 s by default),
  or until the backplane subscribes again, whichever comes first. A node cut off from a server the
  others still reach serves such copies the same way. Before this, such a node read through after
  about 6 s.
- A write the server refused but applied anyway, as when its reply timed out, leaves the same
  value in the writer's local layer. One it didn't apply leaves this node serving its own value
  while the others read the old one, for up to the local `ttl_secs` or until the next
  invalidation of the key.
- Every hybrid write clones its entry once, to keep it if the distributed store refuses it.
- `sisa.caching.errors` also counts the distributed reads a hybrid node answered from memory.

## Alternatives considered

- **Coalescing in each calling service:** repeats the same lock in every service, and misses the
  hybrid node's local copy.
- **Keeping the lock without handing the value over:** callers would take turns, each loading
  again, which is the `noeviction` case this fixes.
- **Keeping the local copy only for `get_or_set`:** each store has one write path, `set_entry`,
  which can't tell a `get_or_set` write from a `set`.
