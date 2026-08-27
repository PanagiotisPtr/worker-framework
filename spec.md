# Distributed worker framework — implementation specification

## 1. Scope and guarantees

This is a DynamoDB-authoritative, at-least-once worker framework. DynamoDB is
the only authority for task state and execution ownership. DynamoDB Streams,
SQS Standard, the scheduler GSI, and reconcilers are deliberately allowed to
be duplicate and eventually consistent.

Under the assumptions in [§13](#13-assumptions-and-liveness-boundary), the
protocol guarantees:

1. A task has at most one *current* owner epoch.
2. A worker from an older epoch cannot make an authoritative DynamoDB update.
3. `SUCCEEDED` state and result are immutable. `FAILED` is terminal to the
   execution protocol and can leave that state only through the explicit,
   administrative recycle operation in §8.
4. A task made runnable by creation, retry, or lease expiry is eventually
   published to SQS, unless it has already changed state.
5. A task is never made runnable before its retry deadline.

This does **not** promise exactly-once execution. Computation and external
effects are at-least-once. An external effect is correct only if its target
implements the idempotency/fencing contract in §10.

## 2. Terms

`controlNow` is the time supplied by the framework's control-plane clock. All
workers, stream consumers, and reconcilers use that source; they do not use
independent local clocks. The formal model treats it as a monotonic global
clock. A production alternative with bounded clock skew is specified in §12.

`scheduleVersion` is a strictly increasing per-task generation. Every write
that creates, changes, or removes the scheduler descriptor increments it. It
prevents a delayed dispatcher from deleting a descriptor installed by a newer
claim, heartbeat, retry, or terminal transition.

`accepted publish` means SQS `SendMessage` returned success. It is not a
worker claim and never changes task state.

## 3. Authoritative task item

The following fields are stored in the DynamoDB task table. Names beginning
with `scheduler` form the sparse scheduler GSI descriptor.

```text
Task {
  taskId: string                         // primary key

  state: PENDING | RUNNING | RETRY_WAIT | SUCCEEDED | FAILED
  executionEpoch: non-negative integer   // fencing token; monotonically rises
  attempt: non-negative integer          // rises on every successful claim
  createdAt?: timestamp                  // when THIS lifecycle began; reset by recycle.
                                         // Optional: records written before it existed have
                                         // none, and they must still decode. Absent means the
                                         // job contributes no TaskLatencyMilliseconds.
  failureCount: non-negative integer     // retryable application failures only
  recoveryCount: non-negative integer    // expired-lease claims only
  maxFailures: positive integer

  ownerId?: string
  leaseExpiresAt?: timestamp
  nextAttemptAt?: timestamp              // only in RETRY_WAIT
  checkpoint?: CheckpointPointer         // retained through failure/recycle
  result?: Result
  lastError?: Error

  schedulerReason?: DISPATCH_WATCHDOG | RETRY | LEASE_EXPIRY
  schedulerAt?: timestamp                // next time reconciler may publish
  schedulerShard?: integer                // hash(taskId) mod N
  scheduleVersion: non-negative integer
}
```

The scheduler GSI is sparse:

```text
PK = schedulerShard
SK = schedulerAt
```

`schedulerAt` is only a publication/reconciliation timer. It is **not** retry
eligibility. `nextAttemptAt` is the only retry eligibility field. This split
is essential: a reconciler may move `schedulerAt` into the future to obtain a
dispatch lease without delaying an already-due retry.

The descriptor may be absent after an accepted SQS publish. This keeps normal
SQS backlog out of the GSI. Its absence means that the queue/DLQ delivery
contract in §13 is now responsible for the ready-work notification.

## 4. State and descriptor invariants

Every mutation is one DynamoDB `UpdateItem` or `TransactWriteItems` operation
on the task item. No read-modify-write sequence may change an authoritative
field.

| State | Required fields | Scheduler descriptor when present |
| --- | --- | --- |
| `PENDING` | `executionEpoch`, counters | `DISPATCH_WATCHDOG`; no retry or lease fields |
| `RUNNING` | `ownerId`, `leaseExpiresAt` | `LEASE_EXPIRY` |
| `RETRY_WAIT` | `nextAttemptAt`; no owner or lease | `RETRY` |
| `SUCCEEDED` | `result`; no owner, lease, retry, checkpoint, or scheduler fields | forbidden |
| `FAILED` | `lastError`; optional checkpoint; no owner, lease, retry, or scheduler fields | forbidden |

A recycled `PENDING` task and a `FAILED` task may retain `checkpoint` and
`lastError`. A newly created `PENDING` task has neither. `SUCCEEDED` removes
both because it can never be resumed.

When present, `schedulerShard = hash(taskId) mod N`. The stock implementation
identifies its stable algorithm as `code-point-fnv1a32-v1`. Use the configured
shard count; changing either the algorithm or `N` requires a separate migration
plan because it changes every query partition.

## 5. Creation and normal dispatch

Create the task with a conditional put (`attribute_not_exists(taskId)`):

```text
state = PENDING; executionEpoch = 0; attempt = 0
failureCount = 0; recoveryCount = 0; scheduleVersion = 1
schedulerReason = DISPATCH_WATCHDOG
schedulerAt = controlNow + dispatchWatchdogTimeout
schedulerShard = hash(taskId) mod N
```

The DynamoDB Stream INSERT consumer publishes `{ taskId }` to SQS. It is
idempotent and may publish more than once. The consumer needs `NEW_IMAGE` and
must decode the same task-document codec as the repository; it dispatches only
an INSERT whose image is `PENDING` with a `DISPATCH_WATCHDOG` descriptor.

The consumer may use `SendMessageBatch` for up to ten task IDs. It must inspect
the per-entry result: an accepted entry may be cleaned up, a failed or unknown
entry must remain eligible for Stream retry/reconciliation. A transport-level
failure leaves the entire source group unacknowledged. SQS success is durable
even if subsequent cleanup fails; the descriptor then remains as the intended
reconciler safety net.

After an accepted publish it may remove the watchdog descriptor **only** with
this conditional update:

```text
ConditionExpression:
  state = PENDING
  AND schedulerReason = DISPATCH_WATCHDOG
  AND scheduleVersion = :streamImageScheduleVersion

UpdateExpression:
  REMOVE schedulerReason, schedulerAt, schedulerShard
  SET scheduleVersion = :streamImageScheduleVersion + 1
```

Do not issue an unconditional cleanup. If a worker claimed the task in the
interval between publish and cleanup, that claim changed `state` and
`scheduleVersion`; this cleanup then fails and cannot remove its lease timer.
If the stream consumer crashes before a successful publish, the watchdog stays
in the GSI and the reconciler repairs it.

For Lambda, enable `ReportBatchItemFailures` on the DynamoDB Stream event
source mapping and return the source record's sequence number for every entry
whose SQS publication was not accepted. Lambda may retry records after the
lowest reported sequence, including entries that were already accepted; this is
another permitted source of duplicate notifications. A bounded retry policy
must have an on-failure destination and alerting, but can safely discard a
Stream record after that policy because its unremoved watchdog is still due for
reconciliation.

## 6. SQS and worker claim

SQS Standard is a ready-work notification only. Its message body is:

```json
{"taskId":"..."}
```

Workers long-poll, read the task item consistently if needed, and make exactly
one conditional claim. The condition is one of:

```text
(state = PENDING)
OR (state = RETRY_WAIT AND nextAttemptAt <= controlNow)
OR (state = RUNNING AND leaseExpiresAt <= controlNow
    AND recoveryCount < maxRecoveries)
```

The successful claim atomically performs:

```text
state = RUNNING
ownerId = workerId
executionEpoch = executionEpoch + 1
attempt = attempt + 1
leaseExpiresAt = controlNow + leaseDuration
REMOVE nextAttemptAt
SET schedulerReason = LEASE_EXPIRY
SET schedulerAt = leaseExpiresAt
SET schedulerShard = hash(taskId) mod N
SET scheduleVersion = scheduleVersion + 1
ADD recoveryCount :one                 // only for the expired-RUNNING branch
```

If an expired `RUNNING` task already has
`recoveryCount >= maxRecoveries`, the notification instead conditionally
transitions it to `FAILED`, stores `RECOVERY_LIMIT_REACHED`, preserves its
checkpoint, removes lease/retry/scheduler fields, increments
`scheduleVersion`, and is then acknowledged without invoking application code.

Delete the SQS receipt only after either a successful claim or a definitive
failed claim. A failed claim never changes counters. A worker may delete a
failed-claim message only after observing one of the following authoritative
conditions:

- terminal task;
- `RUNNING` with an unexpired lease;
- `RETRY_WAIT` before `nextAttemptAt` (its retry descriptor must still exist);
- an equivalent later state that is not claimable.

For the stock adapter, an apparently active `RUNNING` task must also retain its
`LEASE_EXPIRY` descriptor before the current notification is acknowledged. If
a bounded-skew observer sees a descriptorless `RUNNING` or `RETRY_WAIT` task
before its local safe cutoff, the claim is indeterminate and the notification
must be retried. It may be the only durable wake-up after accepted dispatch
cleanup.

SQS visibility timeouts are not leases. A worker deletes the receipt just
after the DynamoDB claim and before long-running execution.

## 7. Fenced execution, heartbeat, checkpoint, and completion

The epoch returned by a successful claim is the worker's `myEpoch`. Every
authoritative worker mutation, including a checkpoint pointer, progress,
result, failure, and mutable external pointer, requires:

```text
state = RUNNING AND executionEpoch = :myEpoch AND ownerId = :workerId
AND leaseExpiresAt > :controlNow
```

This lease-validity predicate is required for **every** worker mutation, not
only heartbeats. A worker whose local time has reached its lease expiry must
stop; it may not complete, fail, checkpoint, or invoke a mutable external
pointer. A heartbeat is attempted only while `controlNow < leaseExpiresAt`.
It performs the above condition and:

```text
leaseExpiresAt = controlNow + leaseDuration
schedulerReason = LEASE_EXPIRY
schedulerAt = leaseExpiresAt
schedulerShard = hash(taskId) mod N
scheduleVersion = scheduleVersion + 1
```

On a conditional failure, the worker must stop producing authoritative effects
and discard its local result. It may still release local resources.

Small checkpoints are stored in DynamoDB under the same condition. Large
checkpoints are immutable objects named at least by `(taskId, epoch,
checkpointId)`, followed by a conditional update of the DynamoDB pointer. An
unreferenced immutable object from a lost race is harmless and may be garbage
collected later.

Success is one conditional update using the same epoch/owner condition:

```text
state = SUCCEEDED; result = :result
REMOVE ownerId, leaseExpiresAt, nextAttemptAt
REMOVE schedulerReason, schedulerAt, schedulerShard
SET scheduleVersion = scheduleVersion + 1
```

No worker, scheduler, or dispatcher transition may leave `SUCCEEDED` or
`FAILED`. The separate administrative recycle below is the only `FAILED`
exception.

## 8. Failure and retry

For a retryable application failure, first evaluate the existing
`failureCount` in the conditional update or transaction. If the increment
reaches `maxFailures`, transition to `FAILED`, remove all lease/retry/scheduler
fields, store `lastError`, and increment `scheduleVersion`.

Otherwise atomically do:

```text
state = RETRY_WAIT
failureCount = failureCount + 1
lastError = :error
nextAttemptAt = controlNow + fullJitterBackoff(failureCount + 1)
REMOVE ownerId, leaseExpiresAt
SET schedulerReason = RETRY
SET schedulerAt = nextAttemptAt
SET schedulerShard = hash(taskId) mod N
SET scheduleVersion = scheduleVersion + 1
```

`fullJitterBackoff(k)` is uniformly random in
`[0, min(maxDelay, baseDelay * 2^k)]`. `failureCount`, `attempt`, SQS receive
count, and `recoveryCount` must never be conflated. Apply an independent
`maxRecoveries`, `maxTaskAge`, or `maxTotalExecutionTime` policy to prevent
infinite crash recovery.

A non-retryable failure conditionally changes `RUNNING` to `FAILED` using the
epoch/owner condition and removes all lease/retry/scheduler fields. Every
transition to `FAILED`, including recovery exhaustion, retains the last valid
checkpoint so an administrator can resume it later.

### Administrative recycling of failed work

Recycling is a control-plane action, never an automatic worker transition. It
uses one conditional `UpdateItem` guarded by `state = FAILED` and the expected
`taskType`:

```text
state = PENDING
failureCount = 0
recoveryCount = 0
schedulerReason = DISPATCH_WATCHDOG
schedulerAt = controlNow + dispatchWatchdogTimeout
schedulerShard = hash(taskId) mod N
scheduleVersion = scheduleVersion + 1
createdAt = now
REMOVE ownerId, leaseExpiresAt, nextAttemptAt, result
PRESERVE checkpoint, lastError, attempt, executionEpoch, maxFailures
```

Only one concurrent recycler can win because the first update changes the
state to `PENDING`. The next worker claim increments `executionEpoch`, so a
worker from the failed lifecycle remains fenced. After the update, the admin
path publishes with the normal accepted-send/exact-cleanup protocol. If the
process or SQS call fails, the newly installed watchdog remains for the
reconciler. Resetting both budgets gives the recycled lifecycle a fresh
application-failure and crash-recovery allowance while preserving cumulative
`attempt` and epoch history.

## 9. Reconciler and dispatch lease

Reconcilers query every shard, with pagination, using:

```text
schedulerShard = shard AND schedulerAt <= controlNow
```

They never scan the base table, scan the GSI, or query all `PENDING` tasks.
The query result is only a hint. For each result, first atomically acquire a
short dispatch lease by checking the exact descriptor observed from DynamoDB.
The framework uses one of three branch-specific condition expressions; the
symbolic values below are substituted by the data actually read, not compared
to one another inside DynamoDB:

```text
Common ConditionExpression (all branches):
  state = :observedState
  AND schedulerReason = :observedReason
  AND scheduleVersion = :observedVersion
  AND schedulerAt = :observedSchedulerAt
  AND schedulerAt <= :controlNow

DISPATCH_WATCHDOG additional condition:
  state = PENDING AND schedulerReason = DISPATCH_WATCHDOG

RETRY additional condition:
  state = RETRY_WAIT AND schedulerReason = RETRY
  AND nextAttemptAt = :observedNextAttemptAt
  AND nextAttemptAt <= :controlNow

LEASE_EXPIRY additional condition:
  state = RUNNING AND schedulerReason = LEASE_EXPIRY
  AND executionEpoch = :observedEpoch
  AND leaseExpiresAt = :observedLeaseExpiresAt
  AND leaseExpiresAt <= :controlNow

Common UpdateExpression:
  SET schedulerAt = :controlNowPlusDispatchLease,
      scheduleVersion = scheduleVersion + 1
```

The common portion plus the selected branch makes stale GSI rows and delayed
reconcilers no-ops.

If this conditional update succeeds, send `{taskId}` to SQS. If the send fails
or the process crashes before success, the future `schedulerAt` becomes due at
the end of `dispatchLeaseDuration` and another reconciler retries.

After an accepted send, the dispatcher must attempt to remove the descriptor
with an exact compare-and-remove. The condition includes the state, reason,
`executionEpoch` where applicable, and the **new** schedule version installed
by the dispatch-lease update. It then removes all three scheduler fields and
increments `scheduleVersion`. If it fails, do nothing: a newer transition owns
the descriptor. This is the only valid cleanup rule.

The simple rule is therefore:

> Every dispatcher records the generation it is cleaning up. It may clean up
> only that generation, never “the task’s scheduler fields”.

Multiple reconcilers require no leader election. Conditional acquisition
serializes their dispatch leases; duplicate sends caused by a process crash or
slow send remain safe.

## 10. External-effect contract

Epoch fencing in DynamoDB alone cannot fence an arbitrary side effect such as
a payment or email. Each task type must declare one of these contracts before
it is admitted to the framework:

1. **Idempotent operation:** the target accepts a stable task-specific
   idempotency key and repeated calls have the same logical effect.
2. **Fenced mutable register/pointer:** the target stores `highestEpoch` and
   atomically rejects requests with an epoch lower than that value; a repeated
   request with the same `(taskId, epoch, operationId)` is idempotent.
3. **Transactional outbox:** the epoch-fenced DynamoDB transition records an
   outbox event, and a dedicated publisher supplies an idempotency key to the
   target.

The system cannot guarantee that no epoch-1 effect occurs just before an
epoch-2 recovery claim. It guarantees that an epoch-1 worker cannot perform a
new *authoritative framework mutation* after epoch 2 is claimed. Effects that
need a single logical winner must use (2) or (3), or be designed to tolerate
at-least-once execution.

## 11. Operational requirements

- Use strongly consistent `GetItem` only when a worker needs to explain a
  conditional-claim failure; all authority remains in the conditional write.
- Paginate every GSI query and maintain per-shard fairness so an old page does
  not starve later due items. Process pages with bounded concurrency.
- Give the source queue a retention period that exceeds the documented maximum
  control-plane/worker outage. Configure a DLQ with a generous receive count.
  A DLQ redriver must redrive the unchanged `{taskId}` message; it does not
  edit task state.
- Alert on source-message age approaching retention, DLQ arrivals, conditional
  failure anomalies, reconcilers missing their per-shard SLO, and tasks over
  recovery/age limits.
- `N`, lease duration, heartbeat interval, dispatch lease, watchdog timeout,
  SQS retention, and recovery bounds are configuration with load-tested
  defaults. A dispatch lease must be longer than the maximum normal
  `SendMessage` retry window.
- IAM must prevent workers from issuing unfenced task updates. Prefer a small
  framework-owned data-access layer rather than exposing arbitrary update
  expressions to task code.
- Grant the recycle operation only to a separate administrative role. The
  stock task-specific AWS runtime assumes a dedicated task table/GSI/stream per
  task type; a shared heterogeneous table requires a registry codec and query
  routing that can safely decode every projected item.

## 12. Clock and expiry policy

The reference protocol uses a control-plane time source. The stock production
configuration uses host clocks with a required maximum absolute skew
`clockSkewAllowanceMs = epsilon`: it treats work as eligible at
`localNow - epsilon`, rejects worker writes at `localNow + epsilon`, and aborts
the handler by `leaseExpiresAt - epsilon`. Increase every
lease by at least `2 * epsilon + networkBudget`, and have reconcilers claim
only after `leaseExpiresAt + epsilon <= localNow`. Workers must stop attempting
heartbeats/effects by `leaseExpiresAt - epsilon`. Epoch fencing remains the
safety boundary; this padding preserves a practical lease-recovery margin.

Use `<=` consistently for expiry in both claim and reconciliation. The
`leaseExpiresAt > :controlNow` predicate rejects every late worker mutation;
an expired owner cannot resurrect its lease merely because no recovery claim
happened yet.

## 13. Assumptions and liveness boundary

Safety does not rely on Streams, SQS, GSI freshness, or one reconciler. The
following assumptions are required only for eventual-progress claims:

1. DynamoDB conditional writes on one item are serializable and durable.
2. The stream consumer is eventually retried, or the watchdog reconciler runs
   fairly for every shard.
3. A successful SQS send remains available until a worker receives it or the
   DLQ redriver returns it; messages are not silently discarded at retention.
4. At least one worker able to process the task eventually runs, and task code
   either completes, reaches a bounded failure policy, or is bounded by an
   explicit task-age/recovery policy.
5. The control-plane clock and scheduler cadence eventually advance.

Without these assumptions no distributed design can prove eventual completion:
for example, a queue may expire every message while all workers and
reconcilers are permanently offline. The formal model in
[`formal/WorkerFramework.tla`](formal/WorkerFramework.tla) makes these
assumptions explicit and model-checks finite protocol instances.

## 14. Non-negotiable anti-patterns

- Do not scan the base task table or all `PENDING` tasks for work.
- Do not use SQS visibility or receive count as a task lease/retry counter.
- Do not store mutable state in SQS.
- Do not make an unfenced worker write.
- Do not clear scheduler fields without matching `scheduleVersion` and state.
- Do not use `schedulerAt` as the retry eligibility timestamp.
- Do not rely on exactly-once SQS delivery, one stream delivery, one
  reconciler, or fresh GSI reads.
- Do not change `FAILED` back to runnable state with an ad-hoc write; use the
  conditional recycle operation so the checkpoint and scheduler generation
  remain safe.
