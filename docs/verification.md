# Verification and implementation plan

This is a derived plan for the behavior in [the specification](specification.md),
[the Cycle profile](cycle-profile.md) and [integrations](integrations.md). It does
not add alternative semantics. [Implementation evidence](implementation.md) records
actual runtime tests and measurements separately from this acceptance plan. A
scenario listed here is not, by itself, evidence that its experiment passed.

## 1. Test philosophy and evidence levels

Use Pest and TDD. For each behavior slice, first write a test against the public
contract and observe its intended failure; implement the smallest coherent change;
then refactor while preserving that behavior. A failing assertion must identify a
missing guarantee, not a missing private helper. Do not generate a complete mock
implementation and call it a transport proof.

Use real values and policies for deterministic logic. Stubs isolate external
inputs such as time or a random integer; spies capture observable handler and
publisher effects. Mocks are appropriate when the communication protocol itself
is the contract, such as not acknowledging before failure-copy acceptance.
Keep assertions outside handlers and callbacks that the worker is allowed to
catch as application failures. Every rejection scenario needs a valid-input
control so a test cannot pass merely because the implementation rejects all work.

The six cases in `PortableDeliveryContract` run against Redis, the in-memory
queue and the Cycle adapters. They exercise acknowledgment, validation, the
single outstanding delivery, settlement, close and retry through the same
publisher and receiver interfaces. `PortableQueueContract` adds leases,
deduplication and failure storage for the in-memory and Cycle adapters.

| Evidence | Establishes | Does not establish |
| --- | --- | --- |
| Recording publisher | Application selected the recorded message/delay; configured codec accepted encoding | Persistence, scheduling, handler execution |
| Codec/value tests | Bytes, validation, immutable snapshots, deterministic encoding | Broker delivery or SQL concurrency |
| In-memory conformance | Portable behavior and local delivery lifecycle | Persistence across processes or database locking |
| Worker boundary tests | Outcome selection, invocation, settlement errors | Successful real database commits |
| Real PostgreSQL conformance | Atomic transitions, fencing, commit/recovery behavior | External side-effect idempotency |
| CQRS/App/CLI integration | Composition, context trust, build parity, process lifecycle | Universal correctness of every third-party adapter |

Pure backoff and clock-based tests do not sleep. Integration tests involving lease
expiry or process signals may use bounded real deadlines and synchronization
barriers. Avoid timing races disguised as arbitrary sleeps. Do not test private
methods by reflection or assert an incidental SQL string.

## 2. Core acceptance scenarios

The identifiers below provide traceability, not a mandatory test-count target.
Several input variants can share a named Pest dataset; materially different
failure boundaries need their own scenario.

| ID | Scenario and required observable result | Proof |
| --- | --- | --- |
| C01 | Round-trip empty, UTF-8 and arbitrary binary bodies; identity, type/version and headers remain exact | Real codec |
| C02 | Caller mutates referenced input header variables after construction; message and encoded snapshot do not change | Value boundary |
| C03 | Invalid format/version/schema types, duplicate JSON members, invalid base64, unknown fields and configured size/depth excess are rejected | Codec datasets, valid controls |
| C04 | Malformed envelope is received as raw data, never invokes a handler, and failure capture retains the exact raw bytes | Worker + codec + real store integration |
| C05 | No work returns `Idle`; a transport exception escapes and is never mistaken for emptiness | Worker boundary |
| C06 | Handler succeeds; acknowledgment occurs after return and result is `Acknowledged` | Spy, state inspection |
| C07 | Handler succeeds but acknowledgment is no-effect/unknown; no retry/failure disposition is attempted | Fault injection at settlement boundary |
| C08 | Handler fails; retry/failure success precedes its success-looking result; a storage failure leaves recoverable work | Worker plus real transaction test |
| C09 | Handler and settlement/policy both fail; both errors remain observable, without overwriting the original cause | Exception contract |
| C10 | Codec implementation fails unexpectedly; it is not mislabeled as a malformed message and the source is not acknowledged | Worker boundary |
| C11 | Initial delivery has zero scheduled retries; each accepted retry increments once; native redelivery does not increment it | Shared suite + profile tests |
| C12 | Finite retry policy stops at its configured limit; classifier, cap, full-jitter bounds and overflow handling are correct | Pure policy datasets |
| C13 | Unknown alias/schema never constructs an application object; duplicate registrations fail at composition | Registry/handler integration |
| C14 | Handler sees metadata and renewal capability, but no settlement/native connection access | Public signature and behavior review |
| C15 | Unsupported/invalid delay or renewal fails before a side effect; supported delay cannot execute early | Shared suite + adapter time authority |
| C16 | Repeated/opposite settlement, receive with outstanding delivery, and retained lease after settlement fail before I/O | Local lifecycle conformance |
| C17 | Indeterminate/lost delivery invalidates the session; no opposite disposition or handler replay occurs | State/fault scenarios |
| C18 | Closing is idempotent, prevents further receive, never acknowledges active work and does not close a borrowed application connection | Resource boundary |
| C19 | Logger failure does not change disposition or turn handler success into failure | Throwing logger double |
| C20 | Message A's tenant/request state does not appear in B; scope cleanup failure is not acknowledged as success | App/handler decorator integration |
| C21 | Failure lookup distinguishes not-found from storage errors; pages are bounded, body-free and enforce cursor scope | Failure store conformance |
| C22 | Redrive preserves ID/raw content and starts one run; same parameters are idempotent; conflicting redrive/discard cannot cancel later work | Shared store suite + database concurrency |
| C23 | Renewal fails inside the handler, whether propagated or caught; no policy or disposition follows, receiver closes, and original/close failures remain observable | Lease/worker boundary |

Check repeated/indeterminate operations with both negative and successful
controls. Mock call ordering alone is insufficient for durable guarantees.
Represent all local delivery states explicitly in the conformance fixture, but
assert their externally observable operations rather than private state fields.

## 3. PostgreSQL proof

Use PostgreSQL with at least two independent physical write connections and,
where crash boundaries matter, separate PHP processes. The test fixture records
the server version, isolation and durability settings, schema and timeouts.
SQLite, a mocked `PDO`, or two handles sharing one transaction do not substitute
for these tests.

| ID | Required experiment |
| --- | --- |
| D01 | Competing consumers: a committed reservation has one current token; another consumer can acquire a different unlocked ready row |
| D02 | Claim rollback leaves no durable counter increment; handler execution begins only after a known successful claim commit |
| D03 | Process exits after claim and before handler; expired work becomes eligible and exact delivery count includes the lost reservation |
| D04 | After reclaim, old acknowledge/retry/fail/renew attempts cannot affect the newer reservation |
| D05 | Hold a row lock until the original lease expires; the waiting settlement obtains the lock, reads fresh DB time, and rejects the expired token |
| D06 | Lease equality boundary is expired; renewal replaces the remaining duration from DB time and cannot revive an expired lease |
| D07 | Retry commits its availability/counter/token change together; a confirmed rollback leaves the transition unapplied |
| D08 | Failure insertion fails; source work remains recoverable and no completed tombstone is created |
| D09 | A record exhausts delivery budget through crashes; a later bounded recovery pass quarantines it instead of leaving an immortal leased row |
| D10 | Concurrent same-ID/same-content publication yields one retained logical record; different bytes/headers/original delay conflict; ID/queue byte limits and byte-distinct Unicode/case identities obey the profile |
| D11 | Retained completion prevents a late duplicate; explicit terminal cleanup permits a new incarnation without rebinding historical failure IDs |
| D12 | Transactional staging is invisible before business commit and disappears on rollback; it never commits the caller's transaction |
| D13 | Long staging transaction consumes the staging-based delay but cannot expose work before commit |
| D14 | Ordinary publisher/consumer/settlement rejects an unrelated open transaction; a savepoint is not treated as durable commit |
| D15 | Connection loss around commit produces the correct uncertain outcome; reconnection does not justify speculative handler execution |
| D16 | Concurrent redrive of one failure creates one new generation; differing parameters and redrive/discard races have deterministic conflicts |
| D17 | Cleanup races publication/redrive without deleting live work or changing a newer incarnation; unresolved failures survive unrelated retention expiry |
| D18 | All authority-bearing reads use the write connection; replica lag cannot make a stale token valid |
| D19 | Invalid backend/version/configuration is rejected before consuming; no quiet downgrade to a weaker algorithm occurs |

Use barriers to control lock acquisition and release. To test uncertain commit,
use a fault boundary that can forward COMMIT and suppress its response, and
inspect actual durable state independently afterward. A fake exception labeled
"connection lost" proves only worker classification; it does not prove whether a
real driver can identify the commit boundary. Record both the committed and
rolled-back cases without assuming which one a disconnected caller can know.

Recovery scanning and claim behavior must also be exercised with many exhausted
rows before ready work, a large delayed backlog, and a large terminal history.
Verify bounded work per poll and that a later poll can make progress. The suite
must not interpret a `null` poll as a global empty-queue assertion.

## 4. Integration proof

Use the criteria in [integrations](integrations.md) for the actual CQRS 5 and App 6
target sources. In particular:

- Async dispatch publishes; consuming dispatches in trusted synchronous mode and
  does not enqueue recursively. Message ID/original-operation provenance remain
  stable while the new runtime operation has a new identity and timestamp.
- An uncertain publish before `dispatch()` returns retains the original message,
  destination and delay in its bridge exception; recovery does not regenerate ID
  by redispatching the command.
- Unknown aliases and forged runtime context cannot trigger constructor execution
  or overwrite the trusted execution mode. Synchronous queries never use the queue.
- Local CQRS retries and durable queue retries have a documented owner and budget;
  transaction boundaries are checked when the local retry option is used.
- Source, prepared and warm registrations give identical routes, conflicts,
  errors, codec selections and behavior. Preparation starts from fresh source
  definitions and a failed build publishes no partial map.
- CLI help/list do not acquire messages or open unnecessary external connections.
  SIGTERM/SIGINT stop new polling and drain current work; hard process termination
  still recovers through lease expiry. No SQL runs from signal callbacks.
- Legacy/new queues use explicit separate formats and destinations. Drain/import
  verification never converts completed tombstones or failed records into work
  without an explicit disposition.

Tests for authorization and external service idempotency belong to their owning
application boundary. Include an end-to-end example with a transactional local
inbox when demonstrating that guarantee; do not market the queue itself as
exactly-once execution.

## 5. Performance evidence

Use phpbench for deterministic local subjects: message/header validation,
encoding/decoding for small and larger configured payloads, registry dispatch,
backoff calculation, and a worker step through an in-memory adapter. Consume
results so a benchmark does not measure dead code. Separate fixture setup and
message creation from the operation under measurement where appropriate.

Use a separate real-PostgreSQL workload for committed publication, claim,
acknowledgment, retry, failure capture and whole publish-to-handler latency.
Measure one consumer and competing processes, empty/delayed/ready backlogs,
failure-heavy traffic, expired leases and tombstone growth. Report throughput,
latency distributions, CPU/RSS, query/connection counts and contention alongside
PHP/database versions, payload sizes and durability settings. Do not compare a
no-op fake with a committed database write as though they were equivalent work.

The specification establishes no numeric SLO. Establish a repeatable baseline
before optimization. Accept an optimization only when the same behavioral and
concurrency suite passes and a repeated measurement demonstrates its benefit.
Source/prepared startup cost and steady-state handling cost are separate subjects.
Observed measurements are kept in [implementation evidence](implementation.md) and its linked baseline records, rather than inferred from this plan.

## 6. Ordered implementation slices

These slices record the original implementation order. All five packages now
have independent repositories and Composer manifests; the PostgreSQL adapter
lives in [queue-cycle](https://github.com/componenta/queue-cycle). Current executed
checks are recorded in [implementation evidence](implementation.md), and the
integration packages document their exact development dependency baselines.

### Slice 1 — One processable message

**Depends on:** none. **Targets:** I1, I7, I8; C01–C06, C13, C14.

Write a failing round-trip and successful worker-step scenario. Add the core
manifest/autoloading and the values, default codec, narrow ports, concrete worker
and in-memory fixture needed to satisfy it. Do not add empty interfaces or
abstract job hierarchies without a client. Confirm that malformed bytes remain
available after decoding fails. The slice is done when a message can be published,
received, handled and acknowledged through public APIs and invalid messages have
the specified observable failure path.

### Slice 2 — Controlled failure and delivery lifecycle

**Depends on:** slice 1. **Targets:** I2–I8; C07–C12, C15–C23.

First reproduce incorrect handling of acknowledgment uncertainty, counter limits,
retained delivery capabilities, and handler-plus-settlement errors. Implement the
bounded policy/backoff, local states, failure models, recovery API and diagnostics
that make those tests pass. Add the shared conformance suite for core ports and
profile-independent failure-store behavior. Done means every worker outcome has
a defined error path and no automatic disposition can lose the original work.

### Slice 3 — Durable PostgreSQL publication and claim

**Depends on:** settled core ports from slices 1–2. **Targets:** Cycle sections
2–6 and 8; D01–D06, D10, D14, D18–D19.

Create the separate `queue-cycle` package and migrations for the specified state,
constraints and access paths. Use real PostgreSQL tests first, including a stale
worker blocked until after expiry. Implement idempotent publication, claim,
acknowledgment, strict renewal, authoritative DB time and ownership checks.
Run the publication/claim/acknowledgment/renewal subset of the portable suite and
the corresponding parts of D04 against this adapter. The complete managed
delivery contract, full D04 and full portable suite are acceptance gates after
slice 4; do not publish an incomplete adapter as conforming or hide unfinished
retry/fail behavior behind successful no-ops. This slice establishes the durable
reservation seam and its stronger database ownership rules.

### Slice 4 — Durable recovery, failed work and transactional staging

**Depends on:** slice 3. **Targets:** Cycle sections 4–9; D07–D17, C04, C21–C22.

First demonstrate the crash/commit and failed-storage gaps, then implement atomic
retry/quarantine, exhausted-budget recovery, redrive/discard, bounded retention
cleanup and explicit staging in the application transaction. Exercise concurrent
administrative requests and late publications. Done means no tested failure
window silently removes work, retention/replay guarantees match their stated
scope, and the full portable and PostgreSQL suites pass. A local SQL queue does
not require a duplicate outbox subsystem.

### Slice 5 — Ordinary application use and CLI supervision

**Depends on:** slices 1–4. **Targets:** worker lifecycle and integration criteria.

Provide a documented non-CQRS example with a registered handler and an explicit
idempotent local business effect. Build the separate console loop and bounded
failure administration using the core contracts. Verify process signals and
termination independently of business tests. Done means the library is useful
outside Componenta App and CQRS and can run under a process supervisor.

### Slice 6 — CQRS and App integration

**Depends on:** stable core behavior and the dependency/source gates in
[integrations](integrations.md). **Targets:** I8–I9 and all integration criteria.

Implement only the chosen `cqrs-queue` bridge and `queue-app` composition. Verify
trusted redispatch and build parity first. Document and test explicit legacy
drain/conversion. Remove superseded glue from the migrated application when that
application no longer uses its legacy route; do not delete unrelated published
packages or silently leave two implementations claiming the same route.
Done means one deliberate integration path exists, with verified Composer
resolution and no assumed unreleased tag.

### Slice 7 — Release evidence and optimization

**Depends on:** the slices included in the proposed release. Run the relevant
suite on supported PHP/database targets, static analysis, source/prepared parity
where applicable, and the reproducible benchmark workload. Resolve material drift
between code and the normative specification. Publish only packages with passing
evidence and satisfiable declared dependencies. There is no requirement to finish
deferred brokers before releasing a proven PostgreSQL-backed version.

## 7. Acceptance traceability and completion

| Invariant | Principal proof |
| --- | --- |
| I1 — identity/authority | C01, C11, C16–C17; D01–D06, D10–D11 |
| I2 — recoverability | C07–C09; D07–D09, D15–D17 |
| I3 — uncertainty | C07, C09, C17, C23; D02, D15 |
| I4 — handling boundary | C04–C10, C13 |
| I5 — scheduling | C12, C15; D07, D12–D13 |
| I6 — bounded repetition | C11–C12; D03, D09, D16 |
| I7 — raw preservation | C01, C03–C04; D08 |
| I8 — isolation | C02, C14, C16–C20; CQRS context and App scope tests |
| I9 — mode parity | Source/prepared/warm integration matrix |

Review API call sites as well as tests: an ordinary publisher, a custom handler,
a worker runner and a failed-message operator must each complete their task
without native clients, private receipts or fragile external mutation sequences.
Check actual dependency direction from the manifest/import graph. Static checks
can guard that constraint, but they do not replace runtime evidence.

After implementation, record which scenarios executed, the exact environment and
remaining limitations. Classify divergence as missing, partial, contradictory or
unrequested behavior and correct its owning source. A syntax check, test count,
coverage percentage or benchmark number alone is not the completion criterion.

## 8. Shared Redis integration — 2026-12-12

The migration belongs to `refactor/unify-redis-delivery`, not `main`.
The adapter uses the shared `RedisExecutorInterface`, script executor and
keyspace contracts from `componenta/redis`; the former closure executor
contract is removed. CI verifies the provisional ^1.0 dependency against
the exact Redis source revision `a22ada5e8ba8c0077f62d67ca4dc8962f410ecd2`.
No package release is implied by this integration.

Evidence:

- RED: [48969710118](https://github.com/componenta/queue/actions/runs/48969710118),
  five new contract tests failed against the legacy closure seam; 328 existing
  tests passed.
- GREEN behavior: [48969869655](https://github.com/componenta/queue/actions/runs/48969869655),
  all 333 tests and static analysis passed; the remaining formatting violation
  was corrected before the acceptance run.
- Acceptance: [48970140444](https://github.com/componenta/queue/actions/runs/48970140444),
  revision `5365e8122f46e95c348b3f1fd22f2e838ce333e0`. All three Redis
  environments (6.2, 7.4 and 8.4) passed: 335 tests, 4524 assertions,
  PHPStan, coding style, examples, coverage and mutation commands.
- The complete Queue source reports 95.9% line coverage and an 81.95%
  mutation score in each environment (1107 tested, 171 untested,
  75 uncovered and 10 timeouts). The earlier baseline
  [48795019433](https://github.com/componenta/queue/actions/runs/48795019433)
  reported 95.5% line coverage and 80.97% mutation score. The mutation
  denominators differ. These figures do not measure the shared Redis
  dependency, and passing the existing CI does not establish a 90% mutation gate.

The persisted key names, hash tag, stream/group semantics and Lua program
bytes are unchanged. Commands and scripts now supply explicit keys and
operation effects. Only a structured BUSYGROUP error is treated as an
existing group; arbitrary error text is not sufficient. Confirmed nonexecution
is distinguished from an indeterminate outcome. The integration suite checks
the execution metadata and verifies that a definite settlement failure leaves
the delivery active for a subsequent valid settlement. No automatic replay is
introduced for an unknown mutation outcome.

Remaining gates: investigate surviving, uncovered and timed-out mutations;
complete independent shared Redis quality verification and a controlled
performance comparison. Predis integration here is standalone Redis, not a
claim of Queue cluster support. No main-branch merge or release was performed.

### Additional Redis migration contract audit — 2026-12-12

[CI 48971831868](https://github.com/componenta/queue/actions/runs/48971831868), tested commit
`ead2ed7c0c74fc9f545007029ff8c5efefbb6c5c`: 3/3 Redis 6.2, 7.4 and 8.4 jobs on PHP 8.5.13 passed. Each executed 363 tests and 4596 assertions, PHPStan MAX, PSR-12 checking, the example and the complete PHP coverage/mutation commands. No Queue production source changed.

The 28 additional cases cover existing destination configuration grammar,
minimum and maximum accepted durations, invalid durations before I/O, exact
key and delay bytes, unconfirmed publication replies, and the real-server
delivery state after an invalid retry or confirmed settlement. Assertions use
the public publisher/receiver/delivery seam; test doubles only model the
external Redis executor.

| Metric | Migration baseline | Current |
| --- | ---: | ---: |
| Tests | 335 | 363 |
| Assertions | 4524 | 4596 |
| Line coverage | 95.9% | 96.5% |
| Mutation score | 81.95% | 83.64% |
| Tested mutations | 1107 | 1130 |
| Untested | 171 | 148 |
| Uncovered | 75 | 75 |
| Timeout | 10 | 10 |

The denominator remained 1363 generated PHP mutants. The additional tests
detect 23 more mutants. A 90% mutation target is not attained. Retain all
remaining uncovered, untested and timed-out cases in the denominator; investigate
behaviorally relevant remaining cases in a separate slice rather than asserting
third-party implementation details or altering production contracts just for
a score. No change to migration branch policy, no main merge and no release.

### Automatic failure capture and further Redis delivery audit — 2026-12-12

The direct receiver could previously retain a reserved delivery that was never
returned to the application if automatic failure capture after exceeding the
delivery budget failed with a proven no-effect settlement error. The source
entry remained pending, but the live receiver retained its outstanding slot.
The receive operation is a multi-step transition: reservation has already
occurred, even when the subsequent settlement did not apply.

[RED 48973330855](https://github.com/componenta/queue/actions/runs/48973330855)
at 9d47a70: all three Redis versions failed the new regression with the
original TransportException, 363 earlier tests passed. The test uses a
disposable failure destination that refuses a replacement.
[GREEN 48973490175](https://github.com/componenta/queue/actions/runs/48973490175)
at 4e0eb2d: all three jobs passed, 364 tests and 4611 assertions. The receiver
now revokes the unexposed local delivery and closes the session without
acknowledging the pending entry. The receive error retains the settlement
failure as its cause and reports a partial outcome; already classified
lost/indeterminate exceptions retain their identity. A new receiver can
reclaim the original message and capture it after the destination recovers.
No Lua, persisted fields, or direct caller-owned settlement semantics change.

Additional public delivery contract checks at 01d47ed:
[CI 48973757172](https://github.com/componenta/queue/actions/runs/48973757172),
3/3 Redis 6.2/7.4/8.4 jobs passed, each with 384 tests, 4698 assertions,
PHPStan MAX, PSR-12, example and coverage/mutation commands. The tests cover
reclaim and cursor advancement, owned-delivery snapshots, counter boundaries,
selected failure metadata, terminal settlement outcomes and cleanup
classification. External transport fixtures model the shared Redis reply seam;
real-server tests verify the actual pending-entry recovery.

| Metric | Previous | Current |
| --- | ---: | ---: |
| Tests | 363 | 384 |
| PHP line coverage | 96.5% | 98.2% |
| Pest reported mutation score | 83.64% | 85.56% |
| Strict detected / generated, excluding timeouts as evidence | 82.91% (1130/1363) | 84.83% (1163/1371) |
| Untested | 148 | 125 |
| Uncovered | 75 | 73 |
| Timed out | 10 | 10 |

Pest's reported score includes timeouts in the numerator: (1163 + 10) / 1371
in the current run. They are not confirmed behavioral detections. The original
reporter does not include timeout details in its end-of-suite mutation summary;
the ten remain unresolved. Enable its native profiling output for further
diagnosis rather than altering the timeout threshold, suppressing mutants,
or treating them as proof of the contract. The strict 90% mutation target
remains open. No merge to main or release.

### Redis reply confirmation and comparative migration benchmark — 2026-12-12

The common Redis executor returns successful RESP2 values, not command-specific
business acknowledgements. The adapter formerly accepted arbitrary strings or
integers as XADD success, ignored group and promotion acknowledgements, and
could interpret unexpected reservation results as empty work.

[RED 48974966321](https://github.com/componenta/queue/actions/runs/48974966321),
revision 5ffb4a5: 22 new contract tests failed on the old behavior, 384 earlier
tests passed. [GREEN 48975111545](https://github.com/componenta/queue/actions/runs/48975111545),
revision c5c7099: all three Redis versions passed 406 tests and 4753 assertions,
PHPStan MAX and coding style. Publication requires a valid nonzero stream ID;
group creation requires OK or a structured BUSYGROUP error, promotion an
integer count within its requested limit. The reservation decoder checks the
RESP2 list shape, expected stream identity, cursor and entry identity, and
string-valued field pairs. Redis 6.2 two-element and Redis 7+ three-element
XAUTOCLAIM replies are supported. Nonempty malformed reservation results do
not represent idle polls and are indeterminate; the local receiver is closed.
This intentionally does not retain legacy client-specific associative response
normalization outside the shared RESP2 list contract. Valid persisted message
and Lua formats are unchanged.

| Metric | Previous | Current |
| --- | ---: | ---: |
| Tests | 384 | 406 |
| Assertions | 4698 | 4753 |
| PHP line coverage | 98.2% | 98.2% |
| Pest score | 85.56% | 86.38% |
| Strict detected / generated | 84.83% (1163/1371) | 85.75% (1228/1432) |
| Untested | 125 | 124 |
| Uncovered | 73 | 71 |
| Timeout | 10 | 9 |

The original profile [48974145446](https://github.com/componenta/queue/actions/runs/48974145446)
reported ten slowest mutants at approximately 5.01 seconds each, in InMemory
failure pagination, Redis field traversal/polling, JSON scanning and fractional
backoff. Profile rankings alone do not prove individual timeout outcomes.
The obsolete string-map traversal was removed as part of the RESP2 contract
correction; the new run reports nine timeouts. They remain outside the strict
detected numerator. No timeout threshold or mutation exclusion was changed.

#### Paired benchmark

[CI 48975417235](https://github.com/componenta/queue/actions/runs/48975417235),
benchmark job 150635633982, revision b309d59, compared exact pre-migration Queue
719b8107c11d143d731a18cecdee480e43ab9b01 with the migrated/fixed source.
Both processes loaded the same dependencies (Predis 3.8.0, PHP 8.5.13),
the same disposable Redis 8.4.10 server, and the same deterministic binary
workload. Each trial used independent keys, 50 warmup round trips and 300
measured round trips; five paired trials per payload, alternating order.
The 6000 measured round trips include publication, reservation, decoding,
message and metadata validation, acknowledgement. Every run verified no
remaining pending, delayed, failed or live work. JSON artifact 16617306265
contains paired ratios and per-phase percentiles.

| Payload | Baseline p50/p95/p99 ms | Shared p50/p95/p99 ms | Median paired mean latency ratio |
| --- | --- | --- | ---: |
| 256 bytes | 0.6781 / 0.7892 / 0.8504 | 0.7229 / 0.8235 / 0.8671 | 1.0569 |
| 64 KiB | 1.0295 / 1.2007 / 1.2542 | 1.0711 / 1.2486 / 1.2929 | 1.0501 |

Reported percentiles are medians of the five trial percentiles, not pooled
percentiles. The paired mean latency ratios indicate about 5.7% and 5.0%
higher latency in this CI experiment. The comparison includes both transport
migration and subsequent validation changes; it does not isolate parser cost,
or establish production throughput under concurrency, TLS, network delay, or
failover. No speed threshold is asserted. Keep correctness guarantees during
subsequent optimization. The benchmark does not compare Lock or Rate Limiter.

Remaining: strict 90% Queue mutation target, per-mutant timeout diagnosis,
remaining public contract audit, paired benchmarks for other consumers.
All changes are confined to the unification branch.

### Additional Redis retry and settlement contract verification — 2026-12-12

[CI 48976784798](https://github.com/componenta/queue/actions/runs/48976784798),
revision 108f644: all three Redis 6.2/7.4/8.4 jobs and the paired benchmark
passed. Each server job executed 431 tests and 4859 assertions, PHPStan MAX,
coding style, coverage and mutation commands. Production source unchanged.

The 25 new cases cover exact immediate and delayed retry records, retained
raw bytes and counters, invalid settlement tuples, definitive replacement
refusal, close of an active delivery, full promotion batches, invalid deleted
IDs, malformed reservations, missing persisted fields, the maximum valid
counter sum and empty raw-header maps supplied by a custom codec. Public
publisher, receiver and delivery capabilities are exercised; the test
double models only the external common Redis execution seam.

| Metric | Previous | Current |
| --- | ---: | ---: |
| Tests | 406 | 431 |
| Assertions | 4753 | 4859 |
| PHP line coverage | 98.2% | 98.7% |
| Pest score | 86.38% | 88.06% |
| Strict detected / generated | 85.75% (1228/1432) | 87.57% (1254/1432) |
| Untested | 124 | 104 |
| Uncovered | 71 | 67 |
| Timeout | 9 | 7 |

The existing real delayed-receive integration test now allows a one-second
wait for a 100 ms delayed publication, rather than five seconds. The
assertion still requires the actual message and its confirmed settlement;
the test does not assert an exact scheduler latency. This makes the
MinToMax and RemoveEarlyReturn polling mutants fail before the mutation
runner's five-second timeout. The profile now places the two at about
1.19–1.22 seconds; seven other mutants still reach about five seconds.
No runner timeout or exclusion policy changed.

The strict 90% target remains open: 35 additional detections would suffice
with the unchanged denominator (1289 of 1432). The remaining seven timeout
outcomes are not counted as detections. InMemory pagination, fractional
backoff and JSON scan behavior require further review. The paired benchmarks
for Lock and Rate Limiter also passed in their respective unification branches;
their detailed evidence is recorded in those repositories. No main merge or
release performed.

### Exact settlement acknowledgements and bounded resource contracts — 2026-12-12

Two further reply-classification gaps were found. The consumer cleanup script
may safely return only the integer 0: either no consumer was removed, or
an empty consumer was removed without discarding pending work. Previously,
other replies were silently accepted. Also, a malformed replacement refusal
with trailing or non-list data could be classified as NotApplied and leave
the delivery active, without a confirmed no-effect outcome.

[RED 48977611789](https://github.com/componenta/queue/actions/runs/48977611789)
at 9c63b5b: all seven new tests failed on the old behavior on all three
Redis versions; 431 earlier tests passed. Implementation 4c6c0fa passed 438
tests but PHPStan reported a redundant list check against the interface
PHPDoc. The runtime reply check was extracted to a mixed-valued boundary,
without changing the assertions or analysis level.
[GREEN 48977913357](https://github.com/componenta/queue/actions/runs/48977913357)
at 14b81c7: all four jobs passed, including 438 tests and 4889 assertions
per server job. Unexpected cleanup outcomes are indeterminate; the local
receiver remains closed and repeated close does not replay cleanup. Only
the exact ordered [2, string] refusal tuple preserves an active
caller-owned delivery. No stored message format or Lua source changed.

[Expanded audit 48978243237](https://github.com/componenta/queue/actions/runs/48978243237)
at ce574ae: 4/4 jobs passed, 452 tests and 4931 assertions per server job.
Fourteen additional cases cover early wire-budget rejection without
allocating an oversized JSON envelope, exact minimal envelopes, polling
when I/O consumes the budget, confirmed delivery during a positive wait,
automatic settlement terminal outcomes, acknowledgement metadata,
the InMemory candidate budget and injected-clock behavior. Resource
checks preallocate their bounded inputs and warm the rejection path before
measuring transient allocation. No new application data limit is imposed.

| Metric | Prior | Current |
| --- | ---: | ---: |
| Tests | 431 | 452 |
| Assertions | 4859 | 4931 |
| Line coverage | 98.7% | 98.9% |
| Pest score | 88.06% | 89.00% |
| Strict detected / generated | 87.57% (1254/1432) | 88.51% (1279/1445) |
| Untested | 104 | 93 |
| Uncovered | 67 | 66 |
| Timeouts | 7 | 7 |

The final profile again shows seven approximately five-second slowest
mutants: two in InMemory failure-page iteration, two in the JSON string
scan, and three in fractional backoff exponentiation. Source inspection
identifies progress/termination changes; the native profile does not
independently label every timeout, so these remain diagnostic evidence,
not confirmed detections. No timeout threshold or mutant exclusion was
changed. The strict 90% target remains open: 1301 detections are required,
22 more with the current denominator. The remaining equivalent and
unreachable candidates need contract-based review, not assertions about
private implementation details.

The paired migration benchmark job passed; no production optimization was
made in this slice. Comparative performance work is still open for Lock
and Queue. The unification branch only was changed; no main merge or
release performed.

## Shared keyspace optimization integration — 2026-12-12

Both CI dependency fixtures now pin `componenta/redis` at `5b6419b56e24c0f20a1b9b9a358cb052ba431882` on its unification branch. The shared immutable keyspace computes its prefix once. Queue source, stored key bytes, Streams/settlement behavior and production Composer constraints are unchanged. Queue constructs its stored keys at initialization, so this change does not by itself imply faster publish/receive/ack operations.

Local candidate acceptance at consumer `4797c5d`: PHP 8.5.13, Predis 3.8.0 and disposable Redis 7.4.2; 452 tests / 4,931 assertions, no skips, PHPStan MAX, style, basic example and platform requirements passed. Every installed Redis source file matched the candidate by SHA-256, including RedisKeyspace `3583f87d162d9fcda627659bd6f2802a9e0b486bd117c31abc89cba5568f7c07`. Redis 6.2/8.4 and consumer mutation acceptance remain in existing CI; the shared package's own mutation score is not a Queue score. No main merge or release.

## Public regression gaps and mutation selection — 2026-12-12

The published dependency integration at `b7da8c71af5983c724f9099b82f1e53441ec7408`
passed [all four CI jobs](https://github.com/componenta/queue/actions/runs/48980149591).
Review of its remaining mutations identified two useful public regression
scenarios in `RedisDeliveryContractTest.php`:

- A persisted `delivery_offset=-1` is invalid even when the native reservation
  count of 2 would produce a positive total. Receiving must raise
  `IndeterminateOperationException`, expose no delivery and terminate the session.
- A short positive wait on an idle transport returns `null`; the same receiver
  can subsequently receive the exact binary message and acknowledge it.
  The external Redis fixture permits repeated idle polls. The assertion does
  not depend on elapsed time or a fixed number of polling iterations.

These are test-only additions. The current implementation already satisfies
both contracts: the targeted baseline passed two tests / seven assertions.
The complete local acceptance passed 454 tests / 4,938 assertions with no
skips, PHPStan MAX, coding style, platform requirements and the basic example
on PHP 8.5.13, Predis 3.8.0 and disposable Redis 7.4.2. The installed shared
Redis source still matches the exact `5b6419b` candidate by SHA-256.

Separate sensitivity runs used Pest's own stream override with scratch copies
of the production files. Source hashes were unchanged before and after each
run. They confirmed the intended public failures for all three targeted
mutations, rather than treating an arbitrary nonzero process exit as evidence:

| Original CI mutant | Change | Failure observed through the public receiver |
| --- | --- | --- |
| `55efb78733b50380` | Counter rejection `||` to `&&` | The required indeterminate exception is absent for the negative offset |
| `b5531c7a1aa2064b` | Counter lower bound `< 0` to `< -1` | The required indeterminate exception is absent for the negative offset |
| `4a899babe77819d0` | Remove the integer cast before sleeping | A valid idle receive raises `TypeError` instead of returning `null` |

### Declaration mutations require separate interpretation

The baseline's 66 `UNCOVERED` entries comprise 60 constant/property initializers
and six default arguments declared in interfaces. They are distinct from the
93 mutations that actually ran and survived. In the installed Pest 4.7.8 /
mutation plugin 4.0.1, [the test selector](https://github.com/pestphp/pest-plugin-mutate/blob/d9b32b60b2385e1688a68cc227594738ec26d96c/src/MutationTest.php)
returns `Uncovered` without starting a mutant when its source lines have no
test mapping. [Pest's documentation](https://pestphp.com/docs/mutation-testing#pest-mutate-ignore)
also describes non-executable declaration lines as always uncovered.

An independent replay checked 12 of these skipped mutations against existing
public tests: two Worker initial-state flags, the InMemory candidate budget
changed from 64 to 63/65, the codec depth changed from 3 to 2, and removal of
each of the seven permitted envelope fields. All 12 were detected. Their
unchanged baseline groups passed 11 tests / 68 assertions; the failures were
the expected public state/decoding errors or candidate-budget assertions.
The tested source and existing assertions were not rewritten for this result.

This diagnostic does not establish that all 66 skipped mutations are detected,
and it is not added to the official mutation numerator. No declarations were
moved into constructors, no exclusions or dependencies changed, and no timeout
was reclassified as a detection. Reviewed survivors also include equivalent
representations and repeated validation; no claim that every survivor is
equivalent is made. The PHP Pro, PHP Pest Testing, bundled TDD and Design
Software Interfaces workflows were applied; the five locked TDD files passed
the offline integrity check. Ordinary independent review found no blocker in
the two added scenarios.

## Preserve shared Redis pre-dispatch refusal — 2026-12-12

Both shared Redis execution interfaces guarantee that `InvalidArgumentException`
is raised before dispatch. Queue's direct publication, settlement and cleanup
boundaries caught it as an arbitrary transport failure, incorrectly reporting
`OperationOutcome::Indeterminate`. In a caller-owned delivery, a refused
settlement also invalidated the delivery and receiver despite guaranteed
non-execution.

The three direct execution catch blocks in the Redis Store now translate this
declared failure exactly like `RedisNotExecutedException`: `TransportException`,
`OperationOutcome::NotApplied`, and the original cause. Existing local
duration/message validation retains its own behavior. Broader receive and
snapshot failure handling is unchanged because reservation may already have
occurred before those failures.

Seven public regressions cover immediate/delayed publication; acknowledgement,
immediate/delayed retry and failure capture; and consumer cleanup. They assert
the classified outcome and original cause outside callbacks. Publication and
caller-owned settlement perform no automatic repeat and allow a subsequent
explicit attempt. A failed cleanup still leaves the receiver closed and is
not replayed by another close.

| Local evidence | Result |
| --- | --- |
| RED on the preceding production source | 7 failed, 114 passed / 407 assertions; every failure was Indeterminate instead of NotApplied |
| GREEN after exactly three catch corrections | 121 passed / 440 assertions; both test-file hashes unchanged between RED and GREEN |
| Complete suite with disposable Redis 7.4.2 | 461 passed / 4,990 assertions, no skips |
| PHPStan MAX, style, platform requirements, basic example | Passed |

Runtime: PHP 8.5.13, Predis 3.8.0 and the unchanged exact shared Redis source
at `5b6419b`. The transport double remains only at the approved external
Redis execution boundary; the script bridge, Queue and delivery are real.
Lua, stored fields and wire formats are unchanged. Published correction
`45d537112c3ea83456f5c5c1dff564295457ac37` passed
[all four CI jobs](https://github.com/componenta/queue/actions/runs/48986217036),
including Redis 6.2/7.4/8.4 and the paired migration benchmark. Each server
job passed 461 tests / 4,990 assertions with 99.0% line coverage. Mutation
results remain 1,282 detected, 90 untested, 66 uncovered and seven timeouts
out of 1,445: strict detected/generated is 88.72%; Pest's 89.20% includes
the timeouts. The strict 90% target remains open, requiring 19 additional
detections at this denominator. No exclusions, runner timeouts or quality
thresholds were changed.

### Independent time-contract check

A separate deterministic public-API check on preceding revision `2bcf491`
used 1,238 timestamp/delay inputs and 4,870 publish/retry/renew/redrive
scenarios. A Python arbitrary-precision integer oracle computed seconds and
microseconds independently of Queue. Cases include negative Unix epochs,
the 1970 transition, native integer boundaries, values around plus/minus
2^53 and one-microsecond-before/exact-deadline observations. All results
matched. The 244 overflowing transitions were rejected while preserving
active or recoverable state. This supplementary check found no new temporal
regression and does not change the official mutation score; no private
state inspection or replacement of owned modules was used.

## Bounded mapped-header reuse — 2026-12-12

Profiling identified repeated construction and validation of the identical
transport `content-type` Headers in `JsonMessageCodec::encode()`. Encoding now
lazily shares one function-local, final readonly Headers value. The cache holds
only that fixed string map: no message, codec, limits, callback or application
context. It has a fixed size in a long-running worker. Its initialization stays
after the existing body and application-header checks; raw-header and wire
budgets are still evaluated on every call against that codec's limits.

The final initializer uses `static $rawHeaders = null` followed by an
`instanceof Headers` initialization branch. The shorter direct-static prototype
passed runtime tests, but the project's unchanged PHPStan MAX configuration
reported an implicit mixed type. The final control flow establishes the real
type without assertions, inline type overrides, suppressions or analysis
configuration changes. The prototype's measurements are identified separately
below; they are not measurements of the final source.

One public regression uses literal expected JSON and header values across
multiple messages, a reused codec, a clone, a restored codec and independent
header/wire limits. The same final assertions passed on the preceding source
and candidate: 86 codec tests / 849 assertions. This is a behavior-preserving
optimization with GREEN baseline evidence, not a claimed bug-fix RED.

The codec's instance properties and native snapshot representation are
preserved. Sharing changes the identity of mapped Headers between results;
fresh identity is not a public promise. Native serialization of an arbitrary
larger object graph containing several RawMessages may encode shared references
differently. Compatibility claims here concern JSON wire bytes, header values,
codec snapshots and public behavior, not arbitrary serialized object graphs.

`benchmarks/compare-codec-headers.py` accepts explicit `--php`, `--baseline`,
`--candidate` and `--output` paths. It alternates separate PHP processes, records
source/runtime identities and all raw samples, and checks a complete envelope
against an independent native-JSON byte oracle. Its fresh-codec profile starts
after the fixed value has been initialized and is not a cold-process benchmark.

Baseline is `45d537112c3ea83456f5c5c1dff564295457ac37`; its codec SHA-256 is
`7990f9208afcfd5520f6ffc632f33daeab0acb6081ab7a568eb1639bb6e63aae`.
Final candidate codec SHA-256 is
`5e8dacde3c8e3c08a864d7d516b0a0c89f2a4b3e99b2705825357eaab82009b0`.
Timing runs use PHP 8.5.13 CLI with CLI OPcache disabled. Independent lifecycle
checks on this exact candidate passed reuse, cloning, native round trips and
encoding/decoding from the preceding source's snapshot. The serialized codec
remains byte-identical at 253 bytes in that fixture.

Equal warmed batches of 10,000 retained values were measured with
`memory_get_usage(false)`, after equal warmup and cycle collection:

| Retained batch | Baseline | Final candidate | Difference per entry |
| --- | ---: | ---: | ---: |
| 10,000 codecs | 826,296 B | 826,296 B | 0 B |
| 10,000 mapped RawMessages | 11,786,296 B | 7,466,296 B | -432 B |

The single fixed Headers is initialized before measurement. These are batch
allocation deltas in this runtime, not absolute object sizes, RSS savings or
a claim that all queued messages remain in PHP memory.

Final-source timing: five alternating process pairs, five samples per process,
1,000 warmup operations; 20,000 encodes per sample for 256 B and 3,000 for
64 KiB. Ratios divide each candidate process's median by its paired baseline's
median; values below one favor the candidate.

| Final-source profile | Median paired ratio | Range across pairs |
| --- | ---: | ---: |
| Reused codec, 256 B | 0.8968 | 0.7215–1.1130 |
| Reused codec, 64 KiB | 0.9499 | 0.7685–1.3857 |
| Fresh codec after shared-value warmup, 256 B | 0.9471 | 0.5441–1.5542 |

Every profile crosses one, so this series does not establish a stable latency
percentage. The bounded retained-allocation reduction is the accepted benefit.
All exact-byte, mapped-header, source-hash and paired-runtime checks passed.

Earlier direct-static prototype `8236797ffed4b86ab1c100f20f3e703b4811ca18ebd9e21c86bc4e99bc738da1`
showed paired encode medians 0.7833/1.0076/0.7541 for those profiles; a noisier
repeat gave 0.7844/1.2569/0.7680. Its first-call cold-process ratio was 1.0612
over 25 pairs. Both series were retained, including the apparent slowdowns;
the initial small-message result is not a final-source speedup claim.

The prototype was also measured against the same preceding Queue source using
real Redis publish/receive/decode/ack round trips. Five pairs of 300 samples
gave median mean-latency ratios 0.9425 (256 B) and 1.3216 (64 KiB). A separate
quiet-window check of nine pairs of 1,000 samples verified the loaded codec's
file and SHA-256, then gave 0.9376 and 0.9959. The original 64 KiB slowdown did
not reproduce. Both publish and unchanged consume phases varied substantially;
the specific cause of this nonstationarity is not established. These 42,000
measured round trips preserved messages and settlement invariants, but do not
prove either an end-to-end speedup or a stable regression.

A final-source round-trip run used the same Redis 7.4.2 instance, Predis 3.8.0,
50 warmup deliveries and five alternating pairs of 500 samples per payload.
Only the codec source differed from `45d5371`; loaded source identity and
SHA-256 were checked. All 10,000 measured round trips preserved exact messages,
delivery counters, acknowledgement and empty final pending/work state.

| Final-source round trips | Median paired mean-latency ratio | Pair range | Median PHP process CPU ratio |
| --- | ---: | ---: | ---: |
| 256 B | 0.9086 | 0.3202–1.2626 | 1.0635 |
| 64 KiB | 1.0517 | 0.4885–2.2975 | 1.1567 |

Process CPU includes startup and warmup. These noisy results establish neither
a Queue latency nor a CPU improvement; the allocation result is not promoted
into either claim. No further repetitions were selected for a favorable score.

Reproduce the codec-only comparison from the repository with its reviewed
dependencies installed:

```bash
git show 45d537112c3ea83456f5c5c1dff564295457ac37:src/Codec/JsonMessageCodec.php > /tmp/queue-codec-baseline.php
python3 benchmarks/compare-codec-headers.py --php php --baseline /tmp/queue-codec-baseline.php --output /tmp/queue-codec-comparison.json
```

Complete local acceptance on the exact final source passed 462 tests / 5,005
assertions with no skips, PHPStan MAX, coding style, platform requirements and
the basic example. Every installed shared Redis source file still matches the
reviewed `5b6419b` source by SHA-256. Independent source/interface review found
no blocker. The new optimization's CI and mutation results must be attached to
its own published revision; earlier mutation numbers above are not relabeled.
Only the unification branch is changed; no main merge or release.

Published optimization `6e4f3169ad567775ddfcd07919aa7e6054f9d2d5` passed
[all four CI jobs](https://github.com/componenta/queue/actions/runs/48988366743).
The Redis 6.2/7.4/8.4 jobs each passed 462 tests / 5,005 assertions and 99.0%
line coverage. Its full mutation profile generated 1,449 mutants: 1,285 detected,
91 untested, 66 uncovered and seven timeouts. Strict detected/generated is
88.68%; Pest displays 89.16% because it includes timeouts. At that denominator,
the strict 90% target requires 1,305 detections, twenty more than observed.

## Public mutation follow-up and complete survivor review — 2026-12-12

All 91 UNTESTED entries from the preceding exact revision were reviewed against
the supported public contracts. The complete ID/path/operator registry and
per-entry reasoning are in
[redis-integration-mutations.json](evidence/redis-integration-mutations.json).
The 66 uncovered and seven timeout entries remain separate; no entry is
excluded from the official denominator by this review.

Two existing public scenarios were strengthened without changing production
source. Automatic failure capture now checks that the original external Redis
Throwable is the direct previous cause, as promised by the error contract.
The zero-interval exponential-backoff scenario now includes fractional
multipliers and large valid ordinals. Its independent oracle is zero delay and
one jitter call with `[0, 0]`; a temporary error handler verifies that this valid
input emits no PHP diagnostic. The handler is restored in `finally` before any
assertion, including when the operation throws.

| Targeted evidence | Current source | Exact scratch mutation |
| --- | --- | --- |
| Original cause, `635e6d6aeb7c33ad` | 3 cases / 13 assertions pass | 1 failure, 2 pass; failure is the expected original-object identity assertion |
| Zero fractional backoff, `e2d54ced03907d27` | Complete backoff file: 45 cases / 2,832 assertions pass | Four selected zero-interval cases: 2 fail, 2 pass; expected NAN-to-integer diagnostic becomes ErrorException |

Test hashes remained unchanged between each baseline and replay. Production
hashes remained unchanged throughout. These are passing baseline tests with
observed mutant sensitivity, not a claimed historical production RED/GREEN.
The replay evidence is not added manually to the official mutation numerator.
Independent review found no blocker in either scenario or in restoration of
Pest's error handler.

| Review category | Entries | Meaning and evidence limit |
| --- | ---: | --- |
| Public tests strengthened | 2 | Expected failures observed on the two exact scratch mutants |
| Public contract or reachable-state invariant | 58 | Source/specification reasoning explains the allowed result; scoped to supported public paths, not arbitrary internal state |
| Opaque identity/key parameters | 8 | Exact random byte lengths or prefixes are not promised; changed entropy is not mathematically equivalent |
| Timing proof open | 13 | Default wait, remaining-budget arithmetic, pacing or boundary rounding; current executor seam cannot deterministically control native time/sleep |
| Finite arithmetic oracle only | 4 | Existing independent 4,870-scenario check is useful evidence, not proof over the whole numeric domain |
| Resource proof open | 3 | Final malformed-input rejection does not establish the pre-materialization resource bound |
| Allocation-only difference | 2 | Same public values with different allocation behavior; functional assertions do not measure that benefit |
| Complexity-only difference | 1 | Pagination break-to-continue preserves returned values but scans the remaining store |
| **Total** | **91** | Every original UNTESTED ID appears exactly once |

The timing entries are not declared equivalent: examples change a zero default
wait to one millisecond, add a sleep after I/O consumes the budget, or remove
pacing. No flaky elapsed-time gate or private clock replacement was introduced
to inflate the score. Resource entries likewise retain a proof gap rather than
receiving another assertion of an already checked final exception. The current
guards and pagination break are intact; this review found no new production
defect in those paths.

Complete local acceptance on the unchanged source passed **465 tests / 5,012
assertions**, no skips, PHPStan MAX, style, platform requirements and the basic
example, using PHP 8.5.13 and disposable Redis 7.4.2. All 20 installed shared
Redis PHP source files still match the reviewed pin by SHA-256. No runner,
threshold, exclusion, production dependency or public signature changed. The
new revision's complete CI mutation result must be evaluated separately from
these focused replays.

## Shared monotonic waiting for Redis receivers — 2026-12-12

The preceding revision `3a1bbec2d8860d7d7372b4fc5e39c2d84f4f1f67` passed
[all four CI jobs](https://github.com/componenta/queue/actions/runs/48994644011).
Its complete mutation profile detected 1,287 of 1,449 mutants (strict 88.82%),
with 89 untested, 66 uncovered and seven timeouts. That result belongs to the
preceding source; the historical 91-entry registry above is not relabeled.

Redis receivers now compose the existing Componenta Clock capabilities instead
of directly owning native elapsed-time and sleep calls. The optional parameters
on `RedisQueue::receiver()` accept `MonotonicClockInterface` and `SleeperInterface`,
with `MonotonicClock` and `NativeSleeper` defaults. Existing no-argument factory
calls and `ReceiverInterface` remain valid. No Queue-specific clock, sleeper or
deadline contract is introduced.

Each positive receive creates a local `Deadline` before polling. Time spent in
I/O consumes the budget; an expired empty poll cannot start another poll or an
extra wait. Zero wait remains one bounded poll without timing-provider access.
An already started poll may acquire a delivery after the budget: that delivery
is returned immediately without another clock read or sleep. Redis server time
continues to govern storage eligibility, ownership and settlement.

A local timing failure propagates the same original Throwable outside the
Redis outcome-classification boundary. It does not by itself close an idle
receiver or reclassify confirmed Redis maintenance as indeterminate. An explicit
later zero-wait operation remains possible. Worker's existing cleanup before
propagating an infrastructure error is unchanged. Clock and sleeper are retained
for the receiver session; a fresh Deadline is created inside each positive call.
The existing duration range and bounded, upward microsecond rounding remain;
this integration does not promise a fixed polling period or a latency speedup.

### Dependency acceptance

The production manifest now requires `componenta/clock:^2.1`. The development
fixture uses exact source `3b99b84b23201e592960ef852da3a824b3e8703f`, and all
29 installed Clock PHP source files match it. The ten source files in the
deadline/monotonic/sleeper dependency closure are unchanged from the previously
reviewed Clock pin `728700c39c9524abb3e13b954aab1b21bdd35151`.
The selected Clock revision passed its
[Quality workflow](https://github.com/componenta/clock/actions/runs/48666670704).
Both Queue CI profiles check the exact checkout and installed Clock source,
alongside the unchanged shared Redis pin
`5b6419b56e24c0f20a1b9b9a358cb052ba431882` (20 matching PHP source files).

Clock introduces an `ext-mbstring` platform requirement for the entire Queue
installation. Local acceptance used its installed Symfony polyfill; CI installs
the native extension. Redis 1.0 and Clock 2.1 remain provisional unpublished
dependencies, so a stable Queue release still requires compatible published
versions. Path repositories and fixture versions are confined to development
and CI; they are not added to the production manifest.

### Test-first evidence and public acceptance

The original contract file passed 82 cases / 339 assertions. Two capability
changes were implemented as separate test-first slices. Each RED was the intended
public result mismatch: the preceding factory ignored the positional timing
provider and returned instead of propagating its original exception.

| Slice | Observed RED | Unchanged assertions after implementation |
| --- | --- | --- |
| Clock failure before Redis I/O | 1 failed / 1 assertion | 1 passed / 5 assertions |
| Sleep failure after an empty poll | 1 failed / 1 assertion | Both timing-failure cases passed / 10 assertions |

The first slice changed Clock/Deadline composition while retaining native sleep;
the second connected the shared sleeper. Test-file SHA-256 stayed unchanged
through each RED/GREEN pair: `2eaa38cf2233ac0a91a8372193658c07246c3c1c92cb091dd1cc7531d17228ba`
for Clock, then `f87caaf3743a7ed3fe9575d7b034f1c21293ab006b611c811632dd21cb86fda4`
for both cases. Original full-suite acceptance (465 / 5,012) was also rechecked
after the first targeted RED on the exact preceding source and test file; it is
not presented as an earlier run.

Subsequent test-only strengthening used real `ManualMonotonicClock` and
`ManualSleeper` for I/O exhausting the budget, removing the former real-time
pause. A delivery confirmed after the deadline still returns and settles when
further timing access would fail. Another case verifies that a later positive
call samples the clock before new Redis I/O, preserves its error, and allows
explicit zero-wait recovery. That last case does not independently prove a full
second successful budget; fresh Deadline creation is confirmed by source review.
These supplemental cases were already GREEN and are not claimed as bug-fix RED.

| Final local acceptance | Result |
| --- | --- |
| Complete Queue suite, disposable Redis 7.4.2 | 468 passed / 5,030 assertions, no skips |
| Complete Redis delivery contract file | 85 passed / 357 assertions |
| PHPStan MAX | Passed without suppressions |
| Coding style | No changes required in 107 files |
| Composer manifest and installed platform requirements | Passed |
| Basic example | Message handled and acknowledged |

Runtime was PHP 8.5.13, Pest 4.7.8, PHPUnit 12.5.33 and Predis 3.8.0. The final
test-file SHA-256 is `0d9754ff266e8e556e6b3c8c37bf5a5772b862e6278b75120b368ad7a90ab85c`.
Receiver and factory source SHA-256 are respectively
`c8476d829b316d739c80d0ea49ec09e0d1d95662f8f8b3fde20fc6475ec32593` and
`b2d365eb5141ca1a5c697be2414d45ae550a497e0e06c13eed540e94982b4430`.

PHP Pro 1.1.3, Pest Testing 1.4.5 and Design Software Interfaces 1.1.1 guided
this slice. All five bundled original TDD files matched the lock at
`f72828b1963140a33111a18bb3c4c64ebac305bc`. Independent ordinary reviews of the
production/API/dependency changes and final public test diff found no blocker;
no external code-review skill certification is claimed. Tests use external
Redis/time boundaries without replacing owned Queue/Clock modules, inspecting
private state or asserting a mandatory 20 ms sleep schedule.

The new source's complete CI mutation result remains a separate acceptance
step. Extracting timing into Clock changes the Queue mutation scope, so a score
comparison must retain the exact numerator and denominator for each revision.
No survivor exclusion, timeout credit, threshold or runner change is used to
raise that score. Only the unification branch is changed; no main merge or release.

## Positive receive-pause bounds — 2026-12-12

Clock integration `60658b0e84f2af34e64aaaa84ee2c160094ec937` passed
[all four CI jobs](https://github.com/componenta/queue/actions/runs/49028004168).
Each Redis 6.2/7.4/8.4 job passed 468 tests / 5,030 assertions with no skips and
99.0% line coverage. Full mutation scope was 1,287 detected, 82 untested,
66 uncovered and seven timeouts out of 1,442: strict 89.25%, versus Pest's
89.74% including timeouts. The preceding 1,287/1,449 result has a different
source scope; extracting timing responsibilities did not itself add detections.
The paired migration benchmark also passed without establishing a stable
latency improvement.

This test-only follow-up exercises the now-public timing capabilities with
literal remaining budgets of 499 ns and 1,000 ns after empty Redis I/O. Any
requested positive integer pause must fit the remaining budget rounded to
whole microseconds, so in these two cases its upper bound is exactly 1 µs.
The external Sleeper recorder delegates to the real `ManualSleeper` and
`ManualMonotonicClock`. A subsequent ready delivery permits explicit zero-wait
recovery and settlement. Assertions run after cleanup, outside the external
callbacks. No number of sleeps/polls, fixed 20 ms period or mandatory full
waiting duration is asserted.

Independent review rejected an initially passing stricter prototype. Its
1,001 ns → exactly 2 µs row would reject a permitted shorter polling policy;
its check of every call also prohibited the shared Sleeper's valid zero no-op.
The accepted oracle instead considers only positive requests for the two
sub-microsecond/exact-microsecond boundaries. Empty positive requests and
zero no-ops remain valid. Expectations were corrected to match the public
contract while production was already GREEN; this is not a bug-fix RED/GREEN.

The pre-change contract file passed 85 tests / 357 assertions. The accepted
targeted cases pass 2 / 4, and the complete file passes 87 / 361. Final test
SHA-256 is `75f56878983e1a34c78283cb066c3ca6861816b074f5581349400bf560e2ac62`.
Receiver/factory sources and all dependencies are unchanged from `60658b0`.
The revised oracle does not establish that `ceil → floor`, `ceil → round` or
the divisor `1000 → 1001` is an externally distinguishable contract violation;
those entries must not be reclassified as detected or proved equivalent by
this test.

| Isolated sensitivity/control variant | Observed result with the same final test bytes |
| --- | --- |
| `a3cffd33b7ac6576`, division replaced with multiplication | Both rows fail the intended assertion: requested 20,000 µs instead of the permitted 1 µs |
| `b09c5278f37b782f`, divisor 1000 replaced with 999 | Exact-microsecond row fails: requested 2 µs instead of 1 µs; the other row passes |
| Extra zero no-op before the positive sleep | Both rows pass, 4 assertions |
| Shorter internal pacing cap of 1 µs | Both rows pass, 4 assertions |

The two fault variants reproduce the exact operator changes in the preceding
full CI log. Each was run separately with a 20-second process limit; none timed
out and no runner error was mistaken for a detection. The Receiver was restored
byte-for-byte after every variant and in final cleanup. Its source hash and the
test hash were checked throughout. Allowed controls verify that the new oracle
accepts those alternatives; they are not mutation detections or a proof over all
possible implementations. Focused replay results are not added manually to the
official full-run numerator.

After restoration, the complete `composer check` passed on PHP 8.5.13 and
disposable Redis 7.4.2: **470 tests / 5,034 assertions**, no skips, PHPStan MAX
without errors and zero style changes required in 107 files. No production,
dependency, runner or threshold change accompanies this test-only slice. Its
published CI and full mutation result must be evaluated on the new revision.

## Immutable date snapshots — 2026-12-13

The preceding test-only revision `ff86deec8d762bd5b178a27f4d8061429f54351d`
passed [all four CI jobs](https://github.com/componenta/queue/actions/runs/49029932324):
470 tests / 5,034 assertions, no skips and 99.0% line coverage on each Redis
6.2/7.4/8.4 profile. Its complete mutation result was 1,289 detected out of
1,442 generated, with 80 untested, 66 uncovered and seven timeouts. Strict
detected/generated was 89.39%; Pest's 89.88% includes the timeouts.

The next public-contract review found one shared snapshot defect in
`DeliveryMetadata`, `LeaseSnapshot` and `FailureSummary`. Construction copied
incoming dates, but a public read returned the retained native
`DateTimeImmutable` object. Reinitializing that returned object changed the
supposedly immutable owner's timestamp. The Redis delivery test observed both
a retained metadata value and a later `DeliveryInterface::metadata()` read;
acknowledgement and receiver cleanup completed before its assertions.

The repair keeps the existing constructor parameter names, order, types and
validation, and the typed public date property names. Each date has private
readonly backing state and a virtual get-only property returning a native
copy. Other fields remain individually readonly; unknown or inaccessible
writes are rejected. No new value interface, transport wrapper or duplicated
adapter implementation is introduced. This fixes the shared value boundary
used by Redis and the other Queue implementations.

PHP [does not allow readonly property hooks](https://www.php.net/manual/en/language.oop5.property-hooks.php), so these three classes
are now final classes with readonly stored state rather than readonly classes.
Public reads preserve the instant, microseconds and timezone. They allocate a
date copy; this correctness repair is not presented as a speed optimization.
Native serialization uses a different internal field layout. The supported
new-object round trip is checked separately; no old native payload compatibility
or versioned native persistence format is claimed. Raw private-state inspection
is outside the public accessor contract. Message codec and Redis wire formats,
settlement authority and dependency requirements are unchanged.

### Sequential TDD evidence

The unchanged starting source first passed the full local suite, 470 / 5,034,
and the Redis delivery contract file, 87 / 361. Each following regression was
added and run before changing its corresponding production value class.

| Public regression | Intended RED | Same assertions after the minimal repair |
| --- | --- | --- |
| Redis delivery's held and repeated metadata reads | 1 failed / 1 assertion: retained timestamp changed | 1 passed / 2 assertions |
| Lease expiry retains precision and named timezone | 1 failed / 1 assertion: expiry changed | 1 passed / 2 assertions |
| Failure summary retains precision and named timezone | 1 failed / 1 assertion: failure timestamp changed | 1 passed / 2 assertions |

The failures were value mismatches, not exceptions from the date constructor,
test infrastructure, acknowledgement or cleanup. Assertions were not relaxed
after RED. The same test-file SHA-256 was retained within each pair:

- Redis delivery: `2578a7f6211c352520ffcd026ef1244fe87bb6b3c7d0416c7054b7c4510f568b`.
- Lease value slice: `a9370ba2414dea93d5e4b88e6bb2a9d0337b8b83155a30dd261d5308efaacb0d`.
- Failure value slice: `a9bc60c3020bb786bede8b8bc20bd5a1978a64f98e13564e987ad790a53cd900`.

After all three repairs, the full suite passed 473 tests / 5,040 assertions.
Supplemental compatibility checks are separate from these genuine RED/GREEN
pairs; already-passing characterization is not counted as another bug fix.

Twelve additional dataset cases, all GREEN on their first run, cover the three
values without duplicating transport scenarios. Ordinary clone and same-version
native serialization round trips retain all public data and date isolation;
public PHP enumeration and decoded JSON retain the field names and values.
Writes to the date, other readonly fields and a dynamic property, plus date
`unset`, are rejected without changing the snapshot. Replacement values have
valid types, so a type error cannot stand in for proof of readonly behavior.
Constructor reentry permits either an Error or a successful no-op and checks
only that the original public snapshot remains intact. No fixed reentry-error
policy, object identity, field ordering, private representation or serialized
bytes are asserted.

These controls added 63 assertions: the complete pre-refactor suite passed
485 / 5,103. The three identical write guards were then consolidated into the
internal `RejectsPropertyWrites` trait. With the tests unchanged, the combined
value and Redis delivery contract files passed 115 / 481 after that refactor.

### Final local acceptance

| Check on the final source and unchanged tests | Result |
| --- | --- |
| Complete `composer check`, disposable Redis 7.4.2 | 485 passed / 5,103 assertions, no skips; PHPStan MAX without errors |
| Coding style | No changes required in 108 files |
| Separate complete PCOV run | 485 / 5,103; 99.0% total line coverage |
| All four changed production files | 100% line coverage each |
| Manifest, installed platform, basic example | Passed |
| Installed source fixture identities | Redis 20/20 files and Clock 29/29 files match their exact CI pins |

All 104 source, test and configuration hashes stayed unchanged throughout
final acceptance. Final test-file SHA-256 values are
`2578a7f6211c352520ffcd026ef1244fe87bb6b3c7d0416c7054b7c4510f568b`
for the Redis delivery file and
`9cb4d1447aea93595dd8c77cb52a695b8cf7cef1ffcb7497e3a3c6b750b09c40`
for the value contract file. Runtime was PHP 8.5.13 (the restored December 10
build, not an assertion of binary identity with earlier sessions), Pest 4.7.8,
PHPUnit 12.5.33, PCOV 1.0.12 and Predis 3.8.0. Native mbstring and ctype were
loaded even though Composer's platform report also lists their polyfill
providers. The exact Redis and Clock dependency pins are unchanged.

PHP Pro 1.1.3, Pest Testing 1.4.5 and Design Software Interfaces 1.1.1 guided
the repair. All five bundled original TDD files matched the lock at
`f72828b1963140a33111a18bb3c4c64ebac305bc` before new tests were written.
Independent ordinary reviews of the production design, final tests and report
found no blocker; no external review-skill certification is claimed.

The published full mutation result must be assessed against this new production
scope. The preceding revision's nine-detection gap cannot be carried forward
without the new denominator. No exclusions, timeout credit, score thresholds,
runner changes or exact error-text assertions were introduced. Only the Queue
unification branch changes; no main merge or release is part of this repair.

## Active delivery cleanup failures — 2026-12-13

The preceding `ebf632f9e38987617b632d82513f777d4ee36309` passed
[CI 49100127929](https://github.com/componenta/queue/actions/runs/49100127929),
all four jobs: each Redis 6.2/7.4/8.4 profile passed 485 tests / 5,103
assertions and 99.0% line coverage. Its complete mutation scope was 1,289
detected, 92 untested, 66 uncovered and seven timeouts out of 1,454; strict
88.65%, versus Pest's 89.13% including timeouts. The new twelve survivors
relative to its parent concern diagnostic concatenation in the immutable-value
write guard. They remain in the denominator.

This test-only follow-up closes a distinct lifecycle gap. Existing cases
covered idle-session cleanup failure and successful cleanup of an active
delivery separately. The specification requires revoking a local active
delivery before fallible cleanup, even when cleanup fails. One new test uses
two external RedisExecutor failures: a proven pre-dispatch rejection and an
indeterminate outcome. It verifies the public exception class, outcome and
original cause, then checks that acknowledge, valid retry, failure capture and
receive are rejected without further I/O **before** any second close call.
Only afterwards does it check repeated close. Requests are compared with the
snapshot after the first failed close, without requiring a fixed overall
reservation/maintenance call count. Best-effort cleanup cannot replace a
primary test failure.

| Local check | Observed result |
| --- | --- |
| Unchanged delivery contract file | 88 passed / 363 assertions |
| New two-row case, first execution | 2 passed / 18 assertions |
| Complete delivery contract file | 90 passed / 381 assertions |
| Complete `composer check` | 487 passed / 5,121 assertions, no skips; PHPStan MAX passed |
| Coding style | No changes required in 108 files |

The new case was GREEN on the existing implementation. It is not a historical
production bug fix or a fabricated RED/GREEN sequence. Independent ordinary
review confirmed the public oracle, its position before repeated close and
the following isolated sensitivity check.

A scratch copy of Receiver moved only active-delivery invalidation after the
fallible consumer cleanup. The closed-session and cleanup-attempt guards
remained before cleanup. A separate bootstrap selected that source copy;
tracked production source and test bytes were never changed for the probe.

| Same-test-byte sensitivity run | Observed result |
| --- | --- |
| Four preceding idle-failure/active-success cases on the faulty ordering | 4 passed / 24 assertions |
| New two-row case on the faulty ordering | 2 failed / 8 assertions |
| New two-row case on the original source | 2 passed / 18 assertions |

Both fault cases fail at the first disposition: acknowledge attempts more
external Redis work and produces an indeterminate transport error instead of
the required local DeliveryStateException. The fault run stops there; it does
not independently demonstrate sensitivity of each later retry/fail assertion.
This is an isolated source-ordering counterexample, not a generated Pest mutant
or manual credit in the official mutation numerator. The case establishes local
lifecycle/error behavior through the external executor seam, not a new proof of
server-side pending-entry retention during a real network failure.

Final delivery-test SHA-256 is
`ecee774c4629e9ef72546ea13c002d9186a96e3a70355145140e8f0ce8fff89d`;
Receiver remains
`c8476d829b316d739c80d0ea49ec09e0d1d95662f8f8b3fde20fc6475ec32593`.
All 102 source/test/manifest/XML hashes stayed unchanged during final local
acceptance on PHP 8.5.13 and disposable Redis 7.4.2. The original TDD snapshot
again verified all five files at `f72828b1963140a33111a18bb3c4c64ebac305bc`.
Production `src` tree remains `1c97d8bf258ffcc7fda8b938f15b6107c3054396`;
dependencies, thresholds and workflows are unchanged. The new published CI
must be read separately before assigning any mutation improvement to this test.

## Input dates and live failure-page continuation — 2026-12-13

The preceding test-only revision
`0b0de047d07d1e3f545dd52065716d7923944d7b` passed
[CI 49103369121](https://github.com/componenta/queue/actions/runs/49103369121):
all four jobs, including Redis 6.2/7.4/8.4 and the paired migration benchmark.
Each core profile passed 487 tests / 5,121 assertions with no skips, PHPStan
MAX, coding style and 99.0% PHP line coverage. Its full mutation result stayed
at 1,289 detected, 92 untested, 66 uncovered and seven timeouts out of 1,454.
All untested/uncovered IDs and shown changes matched its parent. Strict 88.65%
credits no timeouts; the 90% target remains twenty detections away at that
denominator.

### Isolation of original date inputs

One test uses the existing dataset of DeliveryMetadata::receivedAt,
LeaseSnapshot::expiresAt and FailureSummary::failedAt. After constructing a
real value, the caller reinitializes the original native DateTimeImmutable
with a different date and UTC timezone. Reading the public value must still
produce the independent literal
`2026-11-27T12:34:56.123456+01:00 Europe/Berlin`. This observes the original
instant, microsecond precision, offset and timezone without requiring object
identity, a private field or a particular copying mechanism.

The preceding test changed a DateTimeImmutable subclass's extra property;
the outgoing-date tests changed returned date objects. Neither established
isolation from reinitialization of the original native input. The existing
production implementation already preserves that boundary.

| Date-value check | Result |
| --- | --- |
| Unchanged value-contract file | 27 passed / 118 assertions |
| New dataset, first execution | 3 passed / 3 assertions |
| Final value-contract file | 30 passed / 121 assertions |

An isolated sensitivity control replaced only the input-copy assignment in
scratch copies of the three value classes with retention of the input object.
Output getters remained unchanged. With the final test bytes, all 27 preceding
cases still passed and all three new cases failed on the public date literal:
2030 UTC was observed instead of the original 2026 Berlin snapshot. The same
final test bytes passed on the actual source. Tracked production was never
edited for the control.

### Live filtered continuation after status changes

The new scenario uses the public InMemoryQueue publisher, receiver and failure
store. It creates failures A, B, C and D through successive publication,
receipt and failure operations. The first Pending page returns A. Before
continuing, the caller discards both the already returned A and the not-yet-
returned B and confirms their statuses through find(). Continuing from the
original cursor must return C and D in stable storage order.

Failure IDs are obtained from public summaries and used unchanged; expected
logical message IDs are test-owned literals. The cursor is neither inspected
nor reconstructed. Removing A from the filter exercises a change behind the
continuation position; removing B exercises a change ahead. This follows the
specification's live keyset semantics rather than introducing a repeatable
snapshot or an additional FIFO transport guarantee. Discard changes eligibility
and status; this scenario does not physically delete retained history.

Independent review removed a draft assertion requiring nextCursor to be null
after the full final page. The specification does not require exact lookahead
at that boundary; the existing portable contract requires null only on a
partial final page. The accepted test checks C,D without adding an exhaustion
policy. Historical draft evidence remains separate from the final test hash.

| InMemory check | Result |
| --- | --- |
| Unchanged integration file | 41 passed / 177 assertions |
| Original draft, already GREEN | 1 passed / 11 assertions |
| Final narrowed case | 1 passed / 10 assertions |
| Final integration file | 42 passed / 187 assertions |

A scratch-only Store control returned an empty continuation when the cursor's
anchor no longer matched the current status filter. The two preceding scoped
and sparse-filter pagination cases still passed (12 assertions). The final new
case failed on C,D versus an empty result (10 assertions) and passed on the
real source with unchanged test bytes. This control demonstrates the new
oracle's sensitivity to an invalid anchor-status dependency.

RedisQueue has publisher/receiver capabilities and retains failures in a Redis
stream; it does not expose FailedMessageStoreInterface. This new pagination
check therefore verifies InMemoryQueue, not a Redis failure-store API or
PostgreSQL runtime. All four new cases were GREEN on the existing implementation.
The two isolated controls are not historical production RED, generated Pest
mutations, or manual detection credit.

### Local acceptance and current survivor review

Complete composer check passed **491 tests / 5,134 assertions**, no skips,
PHPStan MAX and coding style (zero changes in 108 files). Runtime was PHP
8.5.13, Pest 4.7.8, PHPUnit 12.5.33 and owned loopback Redis 7.4.2. All 102
source/test/manifest/XML hashes stayed unchanged during this final gate.
Final ValueContractsTest SHA256 is
`538f59f834f12a3c659c36fdef4564a43a450c662ee32e8341caa0cd8fd9aa77`;
InMemoryQueueTest is
`884c383b0ec30bf9bc9b64f9133741043816a053e5a475f5722c6b3b2efeba33`.
Production `src` tree remains
`1c97d8bf258ffcc7fda8b938f15b6107c3054396`.

The [dated survivor inventory](evidence/redis-integration-mutations-2026-12-13.json)
records all 92 exact UNTESTED IDs, paths, operators and patch/context from the
cited parent CI. Read-only review found no additional supported public test
candidate beyond these two characterizations. Seventeen entries remain open:
ten timing variants, three native date-reconstruction checks, two backoff
numeric casts and two early JSON materialization guards. Fifty were not
promoted after source/contract review, 24 retain earlier dispositions without
new execution, and one concerns immutable-header allocation. None is newly
declared detected or removed from the denominator. This is not a formal
equivalence proof; the older 91-entry inventory remains historical evidence
for its own revision. The new published full CI result remains a separate gate.

PHP Pro 1.1.3, Pest Testing 1.4.5, Design Software Interfaces 1.1.1 and the
verified original TDD snapshot guided the work. All five locked original files
matched; independent ordinary reviews covered both final public oracles and
the control evidence. No external review-skill certification is claimed.
Production, dependencies, thresholds and workflows are unchanged. Work remains
on refactor/unify-redis-delivery; no main merge or release was performed.

## Backoff numeric-cast source review — 2026-12-13

This documentation-only follow-up reviews two remaining RemoveDoubleCast
records against Queue revision
`c7473c5bc059a83b6fedd09d2883d0b17ece3f9e`. Both casts remain in production;
the source tree stays `1c97d8bf258ffcc7fda8b938f15b6107c3054396`. No test,
mutation replay, fault control or benchmark was executed for this follow-up.

The [Queue specification](specification.md) defines non-negative initial and
maximum delays, a finite multiplier of at least one, capped native
floating-point exponentiation by squaring for fractional multipliers, and full
jitter within the resulting integer interval. The review follows that existing
contract without adding a Retry boundary or an exact internal representation
requirement.

### Initial interval conversion: 12d659d368a06911

This variant removes `(float)` from the assignment of initial to interval.
The preceding early returns leave only retryOrdinal >= 2 and
`1 <= initial < maximum <= PHP_INT_MAX`. Therefore exponent = retryOrdinal - 1
is a positive integer. Repeated integer halving must reach a set bit, and the
loop must execute interval *= factor at least once before comparing interval
or reaching the final return. No public observer receives interval before that
multiplication. Factor is a float initially and remains one after squaring.

In the official
[PHP 8.5.13 Zend operators](https://github.com/php/php-src/blob/php-8.5.13/Zend/zend_operators.c),
mul_function_fast converts the integer operand of int-times-double to double
before the same multiplication used for double-times-double. The corresponding
[VM handlers](https://github.com/php/php-src/blob/php-8.5.13/Zend/zend_vm_def.h)
use the same conversion; ZEND_ASSIGN_OP dispatches compound assignment to the
binary operation. Removing this cast consequently moves the required
conversion to the first multiplication. Rounding of a large initial integer
above 2^53 occurs in both variants before multiplication, so it does not
provide a distinguishing public result here.

### Integer-bound conversion: 63885d0141a8af7d

This variant removes `(float)` from PHP_INT_MAX in the first saturation guard.
Interval is already a float at that comparison. PHP 8.5.13's zend_compare and
ZEND_IS_SMALLER_OR_EQUAL paths convert an integer operand to double for a mixed
float/integer comparison. On the reviewed 64-bit binary64 model, both the
explicit and implicit conversions turn `2^63 - 1` into the same double `2^63`.
Both versions therefore take the same guard at equality and at positive INF,
before the later cast to int.

Initial is positive on this path and factor starts finite and at least one;
their products stay positive or reach INF. Zero was returned before this loop,
so zero-times-INF cannot introduce a NAN case here. The saturation guard itself
continues to protect the native integer boundary; this review only concerns
the explicit conversion of its bound.

### Disposition and evidence limits

The [dated inventory](evidence/redis-integration-mutations-2026-12-13.json)
now classifies exactly these two records as not_promoted_source_review. Its
follow_up_review preserves the preceding published inventory URL, SHA256 and
status counts, plus the separate reasoning and limits for each ID. All 92
original entries, IDs, patch/context and raw-log provenance are unchanged.
The earlier 91-entry inventory is untouched. The preceding section's 17-open
assessment describes that earlier review; the updated counts are:

| Review disposition | Before this follow-up | After this follow-up |
| --- | --- | --- |
| Not promoted after source review | 50 | 52 |
| Open, not proved | 17 | 15 |
| Prior disposition, not newly executed | 24 | 24 |
| Allocation-only difference | 1 | 1 |

The fifteen open records now comprise ten timing variants, three native date
reconstruction variants and two early JSON materialization guards. These counts
describe review work, not detected mutants. The cast analysis is limited to
the reviewed Queue path and PHP 8.5.13 / 64-bit binary64 numeric model; it does
not certify every future PHP release, JIT or nonstandard floating-point
environment. No runtime or performance evidence was added, and no removal of
the casts is proposed: the numeric conversion is still required, so moving
it into a mixed-type operation alone does not demonstrate reduced cost.

The latest complete acceptance remains revision `c7473c5b` in
[CI 49108794010](https://github.com/componenta/queue/actions/runs/49108794010):
all four jobs passed on the first attempt. Each Redis 6.2/7.4/8.4 profile
reported 491 tests / 5,134 assertions and 99.0% line coverage. The official
mutation result stays 1,289 detected, 92 UNTESTED, 66 UNCOVERED and seven
timeouts out of 1,454. Strict detection stays 88.6519945%, with twenty further
detections required for 90% at this denominator. No manual credit, exclusion,
timeout credit or threshold change follows from this source review.
## Native time reconstruction and idle clock failures — 2026-12-13

This test-only follow-up starts from `c363bf32070e6eb1369b4964cd8dd036e7aaf772`.
It adds six native-date cases through InMemoryQueue and two clock-failure cases
through RedisQueue::receiver(). Production source remains at tree
`1c97d8bf258ffcc7fda8b938f15b6107c3054396`; dependencies, workflow, runtime
thresholds and public interfaces are unchanged.

### Native reconstruction without silent timestamp loss

The reviewed PHP 8.5.13 implementation has a concrete native boundary:
calendar year -9999999 equals
[`TIMELIB_UNSET`](https://github.com/php/php-src/blob/php-8.5.13/ext/date/lib/timelib.h#L382).
Integer
[`DateTimeImmutable::createFromTimestamp()`](https://github.com/php/php-src/blob/php-8.5.13/ext/date/php_date.c#L2825)
and native interface cloning preserve that instant without parsing a date
string. The formatted `U.u` path reconstructs its calendar fields, then
[`timelib_fill_holes()`](https://github.com/php/php-src/blob/php-8.5.13/ext/date/lib/parse_date.re#L2722)
treats that year as absent. The resulting object can have different seconds
while retaining the requested microseconds. Queue's existing Time guard
already rejects that loss; this is regression coverage, not a production fix.

The fixture starts at the native integer timestamp `-315631655596801` and
requests 1000 ms, whose exact target is `-315631655596800`. The target epoch
was independently derived as -3,653,144,162 Gregorian days times 86,400
seconds. It is not created by the affected string parser. The existing
FrozenClock is only the external PSR clock boundary; the queue, codec, dates,
delivery and lease implementations are real.

`tests/Integration/InMemory/NativeTimeReconstructionTest.php` checks:

- Publication either preserves exact eligibility and raw bytes, or rejects
  without retaining the ID: another payload under that ID remains publishable.
- Retry either preserves exact eligibility and raw bytes, or leaves the active
  delivery usable for retry(0). The accepted successor has retryCount 1 and
  deliveryCount 2, so the rejected attempt is not silently counted.
- Renewal either returns the exact requested public expiry, or preserves the
  original 500 ms lease. Another receiver cannot reclaim one microsecond before
  the applicable expiry; the original delivery loses authority at that expiry,
  and its unchanged work remains recoverable afterward.

Successful publication/retry paths also remain unavailable one microsecond
before their target. An ordinary epoch-crossing control requires success for
each operation, so the alternative success branches cannot disappear behind
unconditional rejection. The sentinel case permits a future implementation
that represents the instant exactly; it does not make the present parser
limitation a permanent Queue input restriction. Only the tested operation's
UnsupportedFeatureException selects the rejection branch. Other exceptions
and later failures cannot masquerade as an allowed refusal.

The native fixture requires 64-bit PHP integers. Its platform guard does not
skip any case in the actual 64-bit acceptance run. No 32-bit result is claimed.
The source analysis identifies existing mutation IDs `a432e8df49377ba4` and
`548775c3ea9f8ce5` as timestamp-only-loss candidates; actual detection must come
from the normal exact-commit CI. The `0c3b8609ff1f8850` false-result variant is
not distinguished by this native-object case.

### Clock failure after already confirmed idle work

The Redis cases cover a clock source failing after an empty Redis poll and
after a successfully completed positive pause. Their executor remains idle
throughout the first receive and exposes ready replies only after it ends.
The real ManualMonotonicClock also progresses independently of positive sleep,
so permissible zero pauses and extra idle polls do not stall the fixture.

If the external clock actually throws, the caller must observe that same
Throwable. A permitted early null remains valid when that read was never
attempted. An explicit receive(0) on the same receiver then obtains and settles
the available delivery. The test specifies no sleep duration, sleep count,
poll count or Queue object identity. These cases are separate from the ten
open timing-mutation entries and receive no assumed mutation credit.

### Verification and limits

Each new scenario was executed against unchanged production as it was added.
The final local suite with a disposable Redis 7.4.2 passed **499 cases / 5,203
assertions**, including eight added cases and no skipped cases on PHP 8.5.13
64-bit. PHPStan MAX reported no errors, strict Composer validation passed,
and the final style check proposed zero changes in 109 files. Inputs remained
byte-identical throughout their acceptance commands.

Ordinary independent reviews tightened the fixtures to preserve permitted
early returns and future exact native reconstruction. PHP Pro, Pest Testing,
the verified original TDD snapshot and Design Software Interfaces were applied.
These are GREEN characterizations of existing behavior; no historical RED,
new production defect, local mutation replay or official detection increase
is claimed here. The preceding official mutation result remains anchored to
its earlier CI; the next exact-commit push run determines any changed counts.

## Native-boundary CI and plain JSON member decoding — 2026-12-13

The preceding test-only revision
[`8d3e47107d9eb47199419914ed79d1c7cf51edc8`](https://github.com/componenta/queue/commit/8d3e47107d9eb47199419914ed79d1c7cf51edc8)
passed all four jobs in
[CI 49118166165](https://github.com/componenta/queue/actions/runs/49118166165),
push attempt one. Redis 6.2.24, 7.4.12 and 8.4.10 on PHP 8.5.13 each reported
499 cases / 5,203 assertions, zero skips, 99.1% line coverage, PHPStan without
errors and zero style changes in 109 files. The normal migration benchmark
also passed; it does not establish a performance change for that test-only
revision.

| Official mutation result | Before `8d3e471` | At `8d3e471` |
| --- | ---: | ---: |
| Generated | 1,454 | 1,454 |
| Detected | 1,289 | 1,291 |
| UNTESTED | 92 | 90 |
| UNCOVERED | 66 | 66 |
| Timeout | 7 | 7 |
| Strict detected/generated | 88.6519945% | 88.7895461% |

Complete explicit UNTESTED sets differ only by `a432e8df49377ba4` and
`548775c3ea9f8ce5`. The third native false-result variant remains explicitly
UNTESTED. The compact reporter does not print individual TESTED or TIMEOUT
verdicts. The two detections are therefore qualified inferences from the full
ID-set reconciliation, unchanged generated source, aggregate counts and the
reviewed profile/timeout behavior, rather than fabricated per-ID TESTED lines.
The profile inference assumes ordinary wall-clock progression and supplies
no assertion-level mutation failure. No manual credit, local mutation replay
or exclusion was added.

The [dated inventory](evidence/redis-integration-mutations-2026-12-13.json)
preserves its original source, raw-log provenance, 92 entries and snapshot
official counts. Its new native-boundary follow-up anchors the later results
to the exact revision above. The review now has 52 source-review dispositions,
24 prior dispositions, 13 open entries, one allocation-only difference and
two qualified inferred detections. The thirteen open entries are ten timing,
one native false-result and two codec preallocation cases. At the `8d3e471`
denominator, eighteen further detections would be needed for strict 90%.

### Private decoder optimization

After the existing whole-document json_validate check, the member-name scan
now records whether each string contains an escape. A plain name uses the
bytes between its validated quotes directly. Escaped names still use the same
native json_decode operation, flags and depth. The marker resets for every
string, including values, so an escaped value cannot affect the following
member name.

Root/header name validation, decoded duplicate detection, decoded header-name
budgets, object/array guards and the point of whole-envelope materialization
retain their previous order. Encode and public signatures are unchanged.
The complete production change is confined to JsonMessageCodec.php, whose
measured final SHA256 is
`e2a40087990897998b3d0878b9e6f39b3bd2852ee93ae4d2c0af1e54f54352f1`.

The existing codec suite first passed 86 cases / 849 assertions against the
exact candidate snapshot. After transfer to the production path, the complete
suite passed 499 cases / 5,203 assertions using an owned disposable Redis 7.4.2.
PHPStan MAX reported no errors. The final style gate found zero changes in
110 files, including the new benchmark worker. No production fix or new codec
behavior test was invented to manufacture a RED/GREEN history.

The [reproduction method](../benchmarks/codec-member-decode.md) and
[complete paired timing projection](evidence/codec-member-decode-comparison-2026-12-13.json)
retain two comparisons, each with nine alternating pairs in four bounded valid
profiles, 72 fresh PHP processes and 216 timed batches. The second comparison
was required after the repository style gate expanded only the benchmark
closure's use list. Protocol, fixtures, timer and candidate were unchanged;
the first result is retained rather than discarded. The final run measures
the exact publishable source and benchmark files.

| Final warm decode profile | Median paired candidate/baseline | Range | Faster pairs |
| --- | ---: | ---: | ---: |
| 256-byte body, 3 plain headers | 0.92982 | 0.88331–1.01470 | 6/9 |
| 256-byte body, 3 escaped header/root names | 0.98792 | 0.85875–1.06071 | 6/9 |
| 256-byte body, 32 plain headers | 0.88468 | 0.79686–0.97799 | 9/9 |
| 65,536-byte body, 3 plain headers | 0.96901 | 0.73744–1.20437 | 5/9 |

These are medians of paired ratios, not ratios of separate timing medians.
All nine plain 32-header pairs improved in both comparisons. The small
three-header profile also has a favorable median, with individual contrary
pairs. No stable improvement is claimed for escaped names or large bodies.
Host scheduling, CPU scaling and temperature were not controlled; there is
no confidence interval, speed gate, memory, cold-start or Redis/network
latency claim. Existing correctness tests and ordinary independent source,
fixture and numeric-result reviews supply separate evidence; the benchmark
is not a general parser-equivalence proof.

Both codec preallocation records remain open. The next normal exact-candidate
CI determines the new source's own generated/detected counts; the earlier
`8d3e471` counts above are not silently attributed to this source revision.

## Retry response-loss and delayed-refusal recovery — 2026-12-13

The preceding codec revision b9fcc767839ca35075a28cace9126d86871d1eaa passed
all four jobs in [CI 49119993153](https://github.com/componenta/queue/actions/runs/49119993153).
Each Redis 6.2.24, 7.4.12 and 8.4.10 profile reported 499 cases / 5,203
assertions, 99.1% line coverage and 1,301 detected / 1,465 generated mutations.
The strict score is 88.8054608%, with 91 UNTESTED, 66 UNCOVERED and seven
timeouts. Its [central checkpoint](https://github.com/componenta/redis/blob/4f0c9395fda6cee4350c021c65e17c5da55488e4/docs/evidence/queue-codec-ci-2026-12-13.json)
preserves the source change, codec-ID mappings and qualified correspondences.
These are the preceding exact revision's results, not a result inferred for
the following test additions.

Two further public integration cases exercise retry recovery on an owned
loopback Redis. The existing external wrapper delegates the complete real
command, then simulates loss of its reply. After an accepted retry(0), the
original caller receives Indeterminate, its receiver is closed, and a new
receiver retrieves and acknowledges the successor. This verifies recovery
when a replacement message was actually created; the earlier lost-ACK case
only exercised removal of the source work. It does not reproduce a network
failure or promise global exactly-once delivery.

The second case uses the existing real-server wrong-type destination fixture
at the delayed key. Redis refuses the delayed retry's ZADD, the public outcome
is NotApplied, and the same original delivery remains usable. After removing
the fixture obstruction, its retry(0) succeeds. Both cases verify raw body and
headers, retryCount=1, deliveryCount=2, successor acknowledgement and a following
idle poll. The rejected attempt does not add a scheduled retry. No diagnostic
wording, private method sequence or internal object-identity assertion is used.

The existing RedisQueueTest baseline passed 11 cases / 121 assertions. The
lost-reply case then passed 1 / 12, followed by the refusal case at 1 / 11;
the final integration file passed 13 / 144. All four runs used independent
owned Redis 7.4.2 instances with PHP 8.5.13, Pest 4.7.8 and PHPUnit 12.5.33,
with no errors, failures or skipped cases. Both new cases were GREEN on the
existing production implementation; no historical RED or production fix is
claimed. The test-file SHA256 is
2669eb73218777b78d39de855e916c38940fdacfa88272c22fdce814ddc87308.

Final local acceptance passed 501 cases / 5,226 assertions, PHPStan MAX,
strict Composer validation and zero style changes in all 110 files. Tracked
inputs stayed unchanged during these gates. Only this record and the existing
integration test file change. Source remains at tree
fd316a894bd64759fa3aea33f9257d96dd9aaa3d; Lua, dependencies, configuration,
runner gates and public contracts are unchanged. The ordinary candidate CI
must supply its own coverage and mutation results; no local mutation replay
or manual detection credit was used.

Read-only review of the prior 66 UNCOVERED records found declarations:
31 Store constants, two Redis Receiver defaults, nine codec constants, six
interface default arguments, sixteen InMemory constants/defaults and two
Worker flags. Their count alone does not establish 66 missing executable
behavior branches. The new cases strengthen public SETTLE recovery evidence
without an advance claim about any mutation ID. The ten open timing records
also remain open after review: existing early-return and bounded-wait contracts
do not justify adding a minimum wait, fixed cadence or provider-call count.
The two preallocation entries remain outside this slice.

PHP Pro, Pest Testing, the verified original TDD snapshot and Design Software
Interfaces guided the contract and fixture review. All work remains on
refactor/unify-redis-delivery, without a main merge or release.
