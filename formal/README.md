# TLA+ verification

## Contents

- `WorkerFramework.tla` is an executable, finite-instance TLA+ model of the
  protocol in [../spec.md](../spec.md).
- `WorkerFrameworkSafety.cfg` exhaustively checks safety in the fault model.
- `WorkerFrameworkStress.cfg` is a larger safety configuration.
- `WorkerFrameworkProgress.cfg` checks eventual success in the reliable,
  fair-progress model.

The model intentionally has one task and two workers. Safety is compositional
per `taskId`: every authoritative DynamoDB condition and update in the
implementation touches one task item, while SQS messages carry only a task ID.
Adding other task IDs is therefore an interleaving of independent copies of
this model. The model abstracts SQS receipt handles as a bounded count of
notifications because duplicate ordering is irrelevant after the conditional
claim.

## Model correspondence

| Implementation concept | TLA+ representation |
| --- | --- |
| DynamoDB task item | `state`, `epoch`, ownership, timer, counter, and scheduler variables |
| Conditional claim | `Claim(w)` |
| Stream publish (including a partial SQS batch result) | `StartStreamDispatch`, `PublishDispatch`, then `CleanupDispatch` per task |
| Reconciler dispatch lease | `StartReconcilerDispatch` |
| Send failure/crash before accepted send | `DropDispatch` |
| Crash after an accepted send but before cleanup | `AbandonCleanup` |
| SQS duplicates | `DuplicateDelivery` |
| Epoch-fenced worker writes | `Heartbeat`, `Checkpoint`, `CommitExternal`, completion, and failure actions |
| Scheduler generation | `scheduleVersion` plus the expected fields in `dispatch` |
| GSI staleness | a dispatcher may retain an old expected descriptor; `Matches` rejects it |
| Expired-owner recovery | `Tick`, reconciler publish, then a later `Claim(w)` |
| Exhausted crash-recovery budget | `ExhaustRecovery` |
| Checkpoint-preserving admin recycle | `RecycleFailed` followed by normal dispatch actions |

The bounded model uses a small horizon and bounded counters only to make
exhaustive checking finite. It includes up to two workers, duplicate SQS
notifications, several epoch changes, send loss before and after acceptance,
a claim between accepted send and cleanup, stale dispatcher cleanup, bounded
crash recovery, and repeated administrative recycling. The unbounded
production protocol uses the same transition guards without the bounds.

The implementation batches Stream notifications only as a transport
optimization: each `SendMessageBatch` entry is independently classified as
accepted or unaccepted before its matching cleanup is attempted. The model's
per-task stream actions therefore cover both a one-message dispatch and every
entry of a partial batch response; a whole-batch retry is represented by
`DuplicateDelivery` after an accepted dispatch or `DropDispatch` before one.
Accepted SQS publication and descriptor cleanup are deliberately separate
actions; this is what makes the dangerous claim-between-send-and-cleanup race
part of the explored graph rather than an atomicity assumption.

## Checked safety claims

TLC exhaustively checks these state invariants under `SafetySpec`, which
includes message duplication, dispatcher loss before accepted send, stale
dispatcher cleanup, heartbeats, retries, terminal failures, and recovery
claims.

| Invariant | Meaning |
| --- | --- |
| `TypeOK` | All values and bounded recovery counters stay within their protocol domains; the sparse descriptor is present iff its timer is present. |
| `StateShape` | Each state has only its permitted owner, lease, retry, and scheduler fields; terminal tasks have no scheduler descriptor. |
| `AtMostOneCurrentOwner` | At most one executing worker has the current epoch. Older workers may remain locally executing, but are stale. |
| `TerminalResultIsCurrent` | A successful result belongs to the terminal task epoch. |
| `StaleWorkersAreFenced` | For every worker with a lower epoch, no fenced mutation action is enabled. |
| `ExpiredWorkersAreFenced` | Even the current epoch cannot mutate after its lease deadline. |
| `DispatchLifecycle` | An accepted-send flag exists only while its exact dispatcher generation is retained. |

The following action lemmas are encoded directly in the transition guards:

1. **Monotonic epoch.** Only `Claim` changes `epoch`, and it sets
   `epoch' = epoch + 1`.
2. **Versioned scheduler mutation.** Every action that changes
   `schedReason` or `schedAt` also increments `scheduleVersion`. A
   dispatcher cleanup calls `Matches(dispatch)`, including its expected
   version and epoch, before it can clear a descriptor.
3. **No early retry.** `Claim`'s retry branch guards on `nextAt <= now`,
   not `schedAt`. `StartReconcilerDispatch` may move `schedAt` without
   touching `nextAt`.
4. **Controlled terminal behavior.** `SUCCEEDED` is immutable. The only action
   that can leave `FAILED` is `RecycleFailed`, which retains the checkpoint and
   epoch/attempt history, resets both budgets, and versions a new watchdog.
   `RecyclePreservesCheckpointAndHistory` checks those fields explicitly.
5. **Safe notification disposal.** A not-yet-due `RUNNING` or `RETRY_WAIT`
   notification can be discarded only while its recovery descriptor exists;
   descriptorless work retains the queue notification until it becomes due.
6. **Fencing.** Every worker-owned mutation action is guarded by
   `LeaseCurrent(w)`, which requires `workerEpoch[w] = epoch`, `RUNNING`,
   the matching owner, and an unexpired lease.

Together, (1), serializable conditional claim, and (5) establish that an
epoch-`e` worker cannot commit authoritative DynamoDB state once a claim
advanced the task to epoch `e+1`. Lemma (2) is the proof obligation that
eliminates the original delayed-cleanup race. Lemma (3) eliminates the
original retry dispatch-lease deadlock.

## Liveness claim and assumptions

`ProgressSpec` removes injected send loss and application failure and adds
weak fairness for stream dispatch, reconciler dispatch, successful SQS publish,
clock progress, claim, and completion. TLC checks:

```tla
EventuallySucceeds == <>(state = Succeeded)
```

This is deliberately conditional. It is the model form of the production
assumptions in §13 of the implementation spec: durable accepted SQS messages
(or DLQ redrive), a running worker, fair reconcilers/stream consumption, clock
progress, and non-permanent task execution. Arbitrary permanent outages,
unbounded crashes, or an external target that does not honor idempotency cannot
imply eventual completion and are not hidden by the proof.

## Reproducing the checks

Install/download `tla2tools.jar` and set `TLA2TOOLS_JAR` to its absolute
path. From this directory:

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkSafety.cfg -workers 2 WorkerFramework.tla

java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkProgress.cfg -workers 2 WorkerFramework.tla

java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkStress.cfg -workers 2 WorkerFramework.tla
```

The checked configuration is intentionally committed rather than relying on
Toolbox state. A passing run ends with `Model checking completed. No error has
been found.`

The last verification run with TLC 2.19 completed without errors:

| Configuration | Distinct states | Maximum depth |
| --- | ---: | ---: |
| `WorkerFrameworkSafety.cfg` | 1,433,998 | 24 |
| `WorkerFrameworkStress.cfg` | 7,999,911 | 26 |
| `WorkerFrameworkProgress.cfg` | 1,310 | 17 |

`./check.sh` runs all three configurations. To run only the larger fault model:

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -config WorkerFrameworkStress.cfg -workers 2 WorkerFramework.tla
```

## Proof boundary

TLC is an exhaustive proof for the configured finite state space, not a
substitute for an unbounded theorem prover proof over arbitrary numbers of
tasks, workers, timestamps, and counter values. The model plus the
per-task/conditional-write decomposition above gives the precise proof
obligations for the unbounded implementation. Before changing the data model
or update conditions, update this TLA+ model and re-run all configurations.
