---
name: review-changes
description: Reviews a diff or pull request in sisa-caching-rs, code and docs alike, against CI's checks, the design rules, the settled decisions and the docs conventions, and reports findings by severity. Use when asked to review, evaluate or check a change, a branch, a PR or a docs page, even if the word "review" isn't used.
---

# Review changes

Review what changed, not the whole crate, unless asked to review the whole repository (below).
Report findings; don't push fixes unless asked.

## Workflow

- [ ] Get the diff: the PR's diff, or `git diff main...HEAD` on a branch.
- [ ] Run the checks in [CONTRIBUTING.md](../../../CONTRIBUTING.md#build-and-check). Note each
      failure with its first error.
- [ ] Check the diff against the
      [rules](../../../docs/architecture.md#rules-that-hold-the-design-together), the
      [decisions](../../../docs/adr/README.md) and the
      [hard rules](../../../AGENTS.md#hard-rules) in AGENTS.md. The ones most often broken:
<!-- own: rules -->
  - each store keeps one read path (`get_entry`) and one write path (`set_entry`);
  - only the clock module reads the wall clock;
  - invalidations touch the local layer only, never Redis;
  - no new dependency in a library crate, and no `moka`.
<!-- end own -->
- [ ] Check what goes with the change: a test for each new behavior, doc comments on new public
      items, the crate's [spec](../../../docs/specs/README.md) when what it does changed, the page
      that lists a data format, a setting or a metric that changed
      ([docs index](../../../docs/README.md)), an [ADR](../../../docs/adr/README.md) for a choice
      that is hard to reverse, and `breaking` on the PR if any of what
      [Public API and breaking changes](../../../CONTRIBUTING.md#public-api-and-breaking-changes)
      lists changed.
- [ ] Check the docs in the diff: doc comments are short and plain with an example where it
      helps, and never link a Markdown file; `docs/` pages use Mermaid for diagrams and tables
      over long lists; every relative link and `#anchor` resolves.
- [ ] Check each commit subject and the PR title against
      [Commit messages](../../../CONTRIBUTING.md#commit-messages): the type matches the change
      (`feat` only for something users can do now, `!` for a breaking change).
- [ ] Look for bugs: a lock held across `.await`, arithmetic on a duration that can overflow, an
      error swallowed without a log, and the patterns past reviews found (below).
- [ ] Look for what only shows at scale or during an outage: a std lock or a long loop on an
      async thread, a second copy of something meant to run once, a queue or buffer with no bound,
      and how many log lines and metric points each call makes while its server is down.
<!-- own: look -->
- [ ] Look for a lock held across a value's drop, a key written without its store's prefix, and two
      workers for one store.
<!-- end own -->

## Bugs past reviews found

Each was real and passed CI in one of the sisaio crate repositories. Look for the same shape
anywhere in a change.

- A flag released before a final recheck, with no ordering that makes the other side's writes
  visible. Pair the swaps with `AcqRel` and recheck after releasing.
- A last-owner check (`Arc::strong_count`) made outside the lock that hands out clones.
- A time read before waiting for a lock, then compared with what was written during the wait.
- Callers that wait on a shared operation and take its success for granted. Hand them its error,
  and let them redo it if its owner was cancelled.
- A future dropped halfway (a caller's timeout, a `select!`) that leaves shared state behind: a
  claim, a held lock, an open transaction, a shutdown.
- A watermark that vouches for a run of finished items while an earlier one is still running.
- A batch pulled from a server ahead of the work: its last items time out while they wait, and
  the server hands them to somebody else.
- A log line on a helper another path also calls, or one per failed call, which floods the logs in
  an outage.
- A test against a container that started but wasn't ready yet: wait for the server's own "ready"
  line.
- A test that can't fail: a wait for a value the test never set, or a sleep standing in for proof
  that something happened. Break the code the test guards and watch it fail.

## Whole-repository review

- [ ] Start from `main`'s head and note its commit. Read
      [Architecture](../../../docs/architecture.md) first: the guarantees, the failures and the
      [rules](../../../docs/architecture.md#rules-that-hold-the-design-together). Then each crate.
- [ ] For each invariant below, check a test still guards it: break the code and see it fail.
      An invariant the docs promise with no test is a finding. Name the test in the table once
      it exists.
- [ ] Measure before calling something slow, in alternating rounds of the old and the new code;
      for a change under 5%, compare callgrind instruction counts instead.
- [ ] Write the findings as one document: severity, evidence, and the fix grouped into proposed
      PRs, each needing its own issue.

<!-- own: invariants -->
| Invariant | Test |
| --- | --- |
| A hybrid write evicts this node's copy before it returns, and other nodes' on delivery | `a_write_updates_the_distributed_layer_and_evicts_the_local_copy`, `every_write_evicts_only_the_copies_it_changes_on_other_nodes` |
| A failed, panicking or abandoned write still evicts everywhere | `a_failed_write_still_evicts_on_every_node`, `a_write_that_panics_returns_an_error_and_still_reaches_other_nodes`, `a_write_whose_caller_gives_up_after_it_was_applied_still_reaches_other_nodes` |
| A read racing a write or an invalidation copies no old value | `a_read_during_a_write_does_not_copy_the_old_value`, `a_read_during_a_removal_does_not_restore_the_value`, `a_promotion_after_an_invalidation_is_dropped` |
| A lost invalidation clears other nodes at the writer's heartbeat, once the writes before it finish | `a_number_missing_below_a_heartbeat_is_a_gap`, `a_publish_refused_on_every_try_clears_the_other_nodes_at_the_next_heartbeat`, `a_lost_invalidation_clears_the_other_nodes_once_the_writes_before_it_finish` |
| A writer that stops or goes silent makes the others clear | `a_node_whose_heartbeats_stop_makes_the_others_clear`, `a_shutdown_that_gives_up_on_a_write_makes_the_other_nodes_clear` |
| A node that calls `shutdown` is forgotten without a clear | `a_node_that_shuts_down_is_forgotten_without_a_clear` |
| A lost subscription turns local reads off until it is back and cleared | `a_lost_subscription_reads_through_until_it_is_back`, `a_closed_subscription_clears_the_copies_and_subscribes_again`, `a_local_copy_from_before_the_worker_subscribes_is_cleared` |
| A local copy lives at most the local TTL | `local_copies_expire_after_60_seconds_unless_set_otherwise`, `a_read_copies_a_distributed_hit_unchanged_for_the_local_ttl` |
| Deadlines follow the monotonic clock, not the wall clock | `a_wall_clock_change_does_not_move_a_deadline` |
| A memory store full past `max_entries` trims to nine tenths, on the blocking pool | `a_full_store_trims_to_nine_tenths_of_its_limit`, `a_trim_runs_on_the_blocking_pool_while_the_write_goes_on` |
| A per-key lock nobody holds is removed | `a_lock_nobody_holds_is_removed` |
| Calls behind Sentinel fail after the reply timeout while the primary is down | `calls_while_the_primary_is_down_fail_without_queueing_for_lookups`, `callers_that_wait_for_a_failed_lookup_get_its_error` |
| The Redis hash and the backplane message keep their formats | `entries_are_stored_as_the_documented_hash`, `messages_keep_the_existing_json_format` |
<!-- end own -->

## Gotchas

- `cargo +<rust-version> check` can fail where stable passes. Read the exit code, not a piped tail.
<!-- own: gotchas -->
- Integer literals default to `i32`: `store.set(&key, 5, None)` stores an `i32`, and a later
  `get::<u64>` from the memory store or the hybrid's local layer fails with `TypeMismatch`.
  Tests and examples need a suffix (`5u64`).
- `cargo +1.89 check` can fail where stable passes: a `get_or_set` loader that borrows generic
  state isn't provably `Send` there. Move a cloned `Arc` into the loader. Read the exit code, not
  a piped tail.
- Not bugs, by design: a loading `get_or_set` counts two misses; a read during a write may copy
  Redis into the local layer (the write's second evict removes it); a malformed Redis hash is the
  writer's bug, so the fix is in the docs, not the reader.
<!-- end own -->

## Report

```markdown
**Blocking**
- `crates/core/src/settings.rs:120`: what is wrong. Fix: what would fix it.

**Not blocking**
- `file:line`: what is wrong. Fix: what would fix it.

Checks: all passed, or the failing check and its first error.
```

If nothing blocks, say so in one line instead of the Blocking section.
