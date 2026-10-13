# Detached M2 offline ledger

October 13, 2026. `adf_api.offline_review_ledger` implements actual PostgreSQL
transactions for **simulation only**. It has no HTTP router, migration/startup
registration, outbox dispatch, CLI, source transport, Git operation or cleanup.
Operational M1 grants and source-mode native gates remain unchanged. An offline
record cannot satisfy source-capsule-v1 runtime output/evidence schemas.

## Storage and cutoffs

`OfflineReviewLedger` accepts only PostgreSQL databases named `adf_api_test` or
`adf_api_test_<suffix>`. Explicit `initialize()` checks the connected database and
creates a separate `adf_review_offline` schema; API startup never calls it. This
guard is an accidental-use boundary, not a sandbox for a hostile DB administrator.
There are no tables added to operational Base/Alembic metadata.

Closed typed scopes bind project/run/target/reviewer/capsule IDs, generation/lease,
recipient/requirements/check/request/policy hashes, exact trees, version manifest,
criteria, deadlines and retention. They contain no source, filenames, argv, tokens
or provider text. Register is insert-on-conflict plus locked exact-digest validation;
it cannot revive a revoked/cancelled case. It does not import a real source grant.

The case row combines the simulated run/control/consent scope. All acquire,
revoke/cancel, receipt and judgment operations lock that same row first. Action
storage uses a unique `(case_id, kind)` constraint and global action ID bound to
exact request bytes. A committed action is the simulation cutoff; identical retries
return it, while changed bytes conflict. Returning an existing action after revoke
or expiry does not grant a new effect. Live DB `clock_timestamp()` is read after
locking, preventing pre-wait transaction time from defeating expiry.

Delivery and commit have separate one-shot slots. Offline commit checks the
simulated complete receipt, sufficient approve judgment, exact criterion coverage,
matching digests, original simulated commit policy and current lifecycle versions.
It never creates a physical Git permit. Cancellation/revocation before its cutoff
blocks it; cancellation afterwards preserves the consumed immutable record.

Receipts/judgments are immutable and digest-bound, including incomplete, uncertain,
reject and needs_context records. An uncertain attempt stays consumed across
restart; there is no refund or replay. `simulated_ack` is supplied synthetic
transport evidence. Host-calculated `simulation_complete` measures its exact
version manifest only. **Every output has `mode=offline-simulation` and
`effect_authorized=false`; every delivery receipt/action has
`delivery_complete=false`.** No positive native capability/account/view witness is
created. `native_delivery()` always refuses `REVIEW_CAPABILITY_UNVERIFIED`.

## Verification and remaining work

Real PostgreSQL tests use independent concurrent connections, actual row-lock wait
witnesses, one-slot races, idempotent retries/register, changed digests/revisions,
revoke/cancel, expiry while blocked, immutable uncertain/reject/needs-context
receipts, original commit policy and distinct commit cutoff. No mocked transaction
or SQLite test is called evidence for those races. CI's existing disposable DB
preparation publishes its synthetic test-admin connection for this separate schema;
operational roles/permissions and migrations are unchanged.

The current tests cover API storage restart and uncertain classification, not a
worker fsync/transport/Git crash chain. Durable local send/commit intents, physical
effects, native witnesses and real-grant lock mapping remain unimplemented.
Operational integration must use the existing run-first lock order with grants,
target/check evidence, leases and controls; copying this fused case-row simulation
into that path without review would be incorrect. It also needs least-privilege
migrations/roles and generated native receipt contracts. No such deployment or
authority change is included here.

See the [offline worksheet](../../../docs/plans/tasks/source-capsule-m2-offline.md)
and [current checkpoint](../../../docs/source-capsule-m2-ledger-checkpoint.md).
