------------------------------- MODULE WorkerFramework -------------------------------
(*
A bounded, executable model of the protocol in ../spec.md.

One task is sufficient to explore the critical races:
  - a stream/reconciler publish followed by a delayed cleanup,
  - retry scheduling while schedulerAt is moved for dispatch coordination,
  - an expired owner and a newer claimant,
  - duplicate queue deliveries.

The real protocol has arbitrarily many independent task items. Per-item
conditional writes make the safety argument compositional: operations on a
different taskId neither inspect nor modify this task's variables.
*)
EXTENDS Naturals, Integers, FiniteSets, TLC

CONSTANTS Workers,
          MaxTime,
          MaxTimestamp,
          MaxEpoch,
          MaxFailures,
          MaxRecoveries,
          MaxQueue,
          MaxGeneration,
          WatchdogDelay,
          RetryDelay,
          LeaseDuration,
          DispatchLeaseDuration

ASSUME /\ Workers # {}
       /\ MaxTime >= 2
       /\ MaxTimestamp >= MaxTime + LeaseDuration + RetryDelay + DispatchLeaseDuration
       /\ MaxTimestamp >= MaxTime + WatchdogDelay
       /\ MaxEpoch >= 2
       /\ MaxFailures >= 1
       /\ MaxRecoveries >= 1
       /\ MaxQueue >= 2
       /\ MaxGeneration >= 8
       /\ WatchdogDelay >= 1
       /\ WatchdogDelay <= MaxTimestamp
       /\ RetryDelay >= 1
       /\ LeaseDuration >= 1
       /\ DispatchLeaseDuration >= 1

Pending   == "PENDING"
Running   == "RUNNING"
RetryWait == "RETRY_WAIT"
Succeeded == "SUCCEEDED"
Failed    == "FAILED"

States == {Pending, Running, RetryWait, Succeeded, Failed}
TerminalStates == {Succeeded, Failed}

Watchdog == "DISPATCH_WATCHDOG"
Retry    == "RETRY"
Lease    == "LEASE_EXPIRY"
Reasons == {Watchdog, Retry, Lease}

Idle      == "IDLE"
Executing == "EXECUTING"
Modes == {Idle, Executing}

StreamDispatch      == "STREAM"
ReconcilerDispatch  == "RECONCILER"
DispatchKinds == {StreamDispatch, ReconcilerDispatch}

Nil == "NIL"
NoTime == -1
NoEpoch == -1

Timestamps == NoTime..MaxTimestamp
Epochs == 0..MaxEpoch
Generations == 0..MaxGeneration

NoDispatch ==
  [ kind            |-> Nil,
    expectedState   |-> Nil,
    expectedReason  |-> Nil,
    expectedAt      |-> NoTime,
    expectedVersion |-> NoEpoch,
    expectedEpoch   |-> NoEpoch ]

DispatchType ==
  [ kind            : DispatchKinds \cup {Nil},
    expectedState   : States \cup {Nil},
    expectedReason  : Reasons \cup {Nil},
    expectedAt      : Timestamps,
    expectedVersion : NoEpoch..MaxGeneration,
    expectedEpoch   : NoEpoch..MaxEpoch ]

VARIABLES now,
          state,
          epoch,
          owner,
          leaseAt,
          nextAt,
          failures,
          attempts,
          recoveries,
          schedReason,
          schedAt,
          scheduleVersion,
          queue,
          streamPending,
          dispatch,
          dispatchAccepted,
          workerMode,
          workerEpoch,
          checkpointEpoch,
          externalEpoch,
          resultEpoch

vars == << now,
           state,
           epoch,
           owner,
           leaseAt,
           nextAt,
           failures,
           attempts,
           recoveries,
           schedReason,
           schedAt,
           scheduleVersion,
           queue,
           streamPending,
           dispatch,
           dispatchAccepted,
           workerMode,
           workerEpoch,
           checkpointEpoch,
           externalEpoch,
           resultEpoch >>

Terminal == state \in TerminalStates

Claimable ==
  \/ state = Pending
  \/ /\ state = RetryWait
     /\ nextAt <= now
  \/ /\ state = Running
     /\ leaseAt <= now
     /\ recoveries < MaxRecoveries

RecoveryExhausted ==
  /\ state = Running
  /\ leaseAt <= now
  /\ recoveries >= MaxRecoveries

DefinitiveNotClaimable ==
  \/ state \in TerminalStates
  \/ /\ state = RetryWait
     /\ nextAt > now
     /\ schedReason = Retry
  \/ /\ state = Running
     /\ leaseAt > now
     /\ schedReason = Lease

SchedulerEligible ==
  \/ /\ schedReason = Watchdog
     /\ state = Pending
  \/ /\ schedReason = Retry
     /\ state = RetryWait
     /\ nextAt <= now
  \/ /\ schedReason = Lease
     /\ state = Running
     /\ leaseAt <= now

Current(w) ==
  /\ workerMode[w] = Executing
  /\ workerEpoch[w] = epoch
  /\ state = Running
  /\ owner = w

LeaseCurrent(w) ==
  /\ Current(w)
  /\ now < leaseAt

Stale(w) ==
  /\ workerMode[w] = Executing
  /\ workerEpoch[w] < epoch

NewDispatch(kind, version, expectedAt) ==
  [ kind            |-> kind,
    expectedState   |-> state,
    expectedReason  |-> schedReason,
    expectedAt      |-> expectedAt,
    expectedVersion |-> version,
    expectedEpoch   |-> epoch ]

Matches(d) ==
  /\ state = d.expectedState
  /\ schedReason = d.expectedReason
  /\ scheduleVersion = d.expectedVersion
  /\ epoch = d.expectedEpoch
  /\ schedAt = d.expectedAt

CanClearDispatch ==
  /\ dispatch.expectedReason # Nil
  /\ Matches(dispatch)

Init ==
  /\ now = 0
  /\ state = Pending
  /\ epoch = 0
  /\ owner = Nil
  /\ leaseAt = NoTime
  /\ nextAt = NoTime
  /\ failures = 0
  /\ attempts = 0
  /\ recoveries = 0
  /\ schedReason = Watchdog
  /\ schedAt = WatchdogDelay
  /\ scheduleVersion = 1
  /\ queue = 0
  /\ streamPending = TRUE
  /\ dispatch = NoDispatch
  /\ dispatchAccepted = FALSE
  /\ workerMode = [w \in Workers |-> Idle]
  /\ workerEpoch = [w \in Workers |-> NoEpoch]
  /\ checkpointEpoch = NoEpoch
  /\ externalEpoch = NoEpoch
  /\ resultEpoch = NoEpoch

(*
A stream record begins a publish attempt. It remembers the exact descriptor
generation that it is later permitted to clean up. It does not mutate the task.
*)
StartStreamDispatch ==
  /\ streamPending
  /\ dispatch.kind = Nil
  /\ state = Pending
  /\ dispatch' = NewDispatch(StreamDispatch, scheduleVersion, schedAt)
  /\ dispatchAccepted' = FALSE
  /\ streamPending' = FALSE
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, queue, workerMode, workerEpoch,
                   checkpointEpoch, externalEpoch, resultEpoch >>

(*
A reconciler atomically acquires a dispatch lease before it calls SQS.
schedulerAt may move into the future, but Retry claims consult nextAt instead.
*)
StartReconcilerDispatch ==
  /\ dispatch.kind = Nil
  /\ schedReason # Nil
  /\ schedAt <= now
  /\ SchedulerEligible
  /\ scheduleVersion < MaxGeneration
  /\ dispatch' = NewDispatch(
       ReconcilerDispatch,
       scheduleVersion + 1,
       now + DispatchLeaseDuration)
  /\ dispatchAccepted' = FALSE
  /\ schedAt' = now + DispatchLeaseDuration
  /\ scheduleVersion' = scheduleVersion + 1
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, queue, streamPending,
                   workerMode, workerEpoch, checkpointEpoch, externalEpoch,
                   resultEpoch >>

(*
This is a successful, durable SendMessage. Cleanup is deliberately a separate
action so Claim can occur after queue acceptance and before compare-and-remove.
*)
PublishDispatch ==
  /\ dispatch.kind # Nil
  /\ ~dispatchAccepted
  /\ queue < MaxQueue
  /\ queue' = queue + 1
  /\ dispatchAccepted' = TRUE
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, streamPending, dispatch, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

CleanupDispatch ==
  /\ dispatch.kind # Nil
  /\ dispatchAccepted
  /\ CanClearDispatch => scheduleVersion < MaxGeneration
  /\ dispatch' = NoDispatch
  /\ dispatchAccepted' = FALSE
  /\ schedReason' = IF CanClearDispatch THEN Nil ELSE schedReason
  /\ schedAt' = IF CanClearDispatch THEN NoTime ELSE schedAt
  /\ scheduleVersion' =
       IF CanClearDispatch THEN scheduleVersion + 1 ELSE scheduleVersion
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, queue, streamPending, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

(*
A dispatcher can crash or lose its SendMessage attempt before an accepted send.
The task descriptor remains; after a reconciler lease expires it is due again.
*)
DropDispatch ==
  /\ dispatch.kind # Nil
  /\ ~dispatchAccepted
  /\ dispatch' = NoDispatch
  /\ dispatchAccepted' = FALSE
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, queue, streamPending, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

(* An accepted send is durable even if its dispatcher crashes before cleanup. *)
AbandonCleanup ==
  /\ dispatch.kind # Nil
  /\ dispatchAccepted
  /\ dispatch' = NoDispatch
  /\ dispatchAccepted' = FALSE
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, queue, streamPending, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

(*
At-least-once SQS delivery: an extant message may be duplicated. The model
counts notifications because their order and receipt handles are irrelevant to
the task's DynamoDB authority.
*)
DuplicateDelivery ==
  /\ queue > 0
  /\ queue < MaxQueue
  /\ queue' = queue + 1
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, streamPending, dispatch, dispatchAccepted, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

(*
The conditional DynamoDB claim and DeleteMessage are represented by one action.
A failed claim uses DiscardMessage and never changes task counters.
*)
Claim(w) ==
  /\ w \in Workers
  /\ workerMode[w] = Idle
  /\ queue > 0
  /\ Claimable
  /\ epoch < MaxEpoch
  /\ scheduleVersion < MaxGeneration
  /\ state' = Running
  /\ epoch' = epoch + 1
  /\ owner' = w
  /\ leaseAt' = now + LeaseDuration
  /\ nextAt' = NoTime
  /\ attempts' = attempts + 1
  /\ recoveries' = IF state = Running THEN recoveries + 1 ELSE recoveries
  /\ schedReason' = Lease
  /\ schedAt' = now + LeaseDuration
  /\ scheduleVersion' = scheduleVersion + 1
  /\ queue' = queue - 1
  /\ workerMode' = [workerMode EXCEPT ![w] = Executing]
  /\ workerEpoch' = [workerEpoch EXCEPT ![w] = epoch + 1]
  /\ UNCHANGED << now, failures, streamPending, dispatch, dispatchAccepted, checkpointEpoch,
                   externalEpoch, resultEpoch >>

DiscardMessage ==
  /\ queue > 0
  /\ DefinitiveNotClaimable
  /\ queue' = queue - 1
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, streamPending, dispatch, dispatchAccepted, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

ExhaustRecovery ==
  /\ queue > 0
  /\ RecoveryExhausted
  /\ scheduleVersion < MaxGeneration
  /\ state' = Failed
  /\ owner' = Nil
  /\ leaseAt' = NoTime
  /\ nextAt' = NoTime
  /\ schedReason' = Nil
  /\ schedAt' = NoTime
  /\ scheduleVersion' = scheduleVersion + 1
  /\ queue' = queue - 1
  /\ UNCHANGED << now, epoch, failures, attempts, recoveries, streamPending,
                   dispatch, dispatchAccepted, workerMode, workerEpoch,
                   checkpointEpoch, externalEpoch, resultEpoch >>

(*
FAILED is closed to the execution protocol. An explicit administrative recycle
is the sole exception: it preserves checkpointEpoch and execution history,
resets the two independent failure budgets, and installs a fresh watchdog
generation. Publication remains a separate, crashable action.
*)
RecycleFailed ==
  /\ state = Failed
  /\ scheduleVersion < MaxGeneration
  /\ state' = Pending
  /\ failures' = 0
  /\ recoveries' = 0
  /\ schedReason' = Watchdog
  /\ schedAt' = now + WatchdogDelay
  /\ scheduleVersion' = scheduleVersion + 1
  /\ streamPending' = TRUE
  /\ UNCHANGED << now, epoch, owner, leaseAt, nextAt, attempts, queue,
                   dispatch, dispatchAccepted, workerMode, workerEpoch,
                   checkpointEpoch, externalEpoch, resultEpoch >>

Heartbeat(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ scheduleVersion < MaxGeneration
  /\ leaseAt' = now + LeaseDuration
  /\ schedReason' = Lease
  /\ schedAt' = now + LeaseDuration
  /\ scheduleVersion' = scheduleVersion + 1
  /\ UNCHANGED << now, state, epoch, owner, nextAt, failures, attempts,
                   recoveries, queue, streamPending, dispatch, dispatchAccepted, workerMode,
                   workerEpoch, checkpointEpoch, externalEpoch, resultEpoch >>

Checkpoint(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ checkpointEpoch' = epoch
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, queue, streamPending, dispatch, dispatchAccepted,
                   workerMode, workerEpoch, externalEpoch, resultEpoch >>

CommitExternal(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ externalEpoch < epoch
  /\ externalEpoch' = epoch
  /\ UNCHANGED << now, state, epoch, owner, leaseAt, nextAt, failures,
                   attempts, recoveries, schedReason, schedAt,
                   scheduleVersion, queue, streamPending, dispatch, dispatchAccepted,
                   workerMode, workerEpoch, checkpointEpoch, resultEpoch >>

Complete(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ scheduleVersion < MaxGeneration
  /\ state' = Succeeded
  /\ owner' = Nil
  /\ leaseAt' = NoTime
  /\ nextAt' = NoTime
  /\ schedReason' = Nil
  /\ schedAt' = NoTime
  /\ scheduleVersion' = scheduleVersion + 1
  /\ resultEpoch' = epoch
  /\ workerMode' = [workerMode EXCEPT ![w] = Idle]
  /\ UNCHANGED << now, epoch, failures, attempts, recoveries, queue,
                   streamPending, dispatch, dispatchAccepted, workerEpoch, checkpointEpoch,
                   externalEpoch >>

RetryableFailure(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ failures + 1 < MaxFailures
  /\ now + RetryDelay <= MaxTime
  /\ scheduleVersion < MaxGeneration
  /\ state' = RetryWait
  /\ owner' = Nil
  /\ leaseAt' = NoTime
  /\ nextAt' = now + RetryDelay
  /\ failures' = failures + 1
  /\ schedReason' = Retry
  /\ schedAt' = now + RetryDelay
  /\ scheduleVersion' = scheduleVersion + 1
  /\ workerMode' = [workerMode EXCEPT ![w] = Idle]
  /\ UNCHANGED << now, epoch, attempts, recoveries, queue, streamPending,
                   dispatch, dispatchAccepted, workerEpoch, checkpointEpoch, externalEpoch,
                   resultEpoch >>

TerminalFailure(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ failures + 1 >= MaxFailures
  /\ scheduleVersion < MaxGeneration
  /\ state' = Failed
  /\ owner' = Nil
  /\ leaseAt' = NoTime
  /\ nextAt' = NoTime
  /\ failures' = failures + 1
  /\ schedReason' = Nil
  /\ schedAt' = NoTime
  /\ scheduleVersion' = scheduleVersion + 1
  /\ workerMode' = [workerMode EXCEPT ![w] = Idle]
  /\ UNCHANGED << now, epoch, attempts, recoveries, queue, streamPending,
                   dispatch, dispatchAccepted, workerEpoch, checkpointEpoch, externalEpoch,
                   resultEpoch >>

NonRetryableFailure(w) ==
  /\ w \in Workers
  /\ LeaseCurrent(w)
  /\ scheduleVersion < MaxGeneration
  /\ state' = Failed
  /\ owner' = Nil
  /\ leaseAt' = NoTime
  /\ nextAt' = NoTime
  /\ schedReason' = Nil
  /\ schedAt' = NoTime
  /\ scheduleVersion' = scheduleVersion + 1
  /\ workerMode' = [workerMode EXCEPT ![w] = Idle]
  /\ UNCHANGED << now, epoch, failures, attempts, recoveries, queue,
                   streamPending, dispatch, dispatchAccepted, workerEpoch, checkpointEpoch,
                   externalEpoch, resultEpoch >>

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED << state, epoch, owner, leaseAt, nextAt, failures, attempts,
                   recoveries, schedReason, schedAt, scheduleVersion, queue,
                   streamPending, dispatch, dispatchAccepted, workerMode, workerEpoch,
                   checkpointEpoch, externalEpoch, resultEpoch >>

Next ==
  \/ StartStreamDispatch
  \/ StartReconcilerDispatch
  \/ PublishDispatch
  \/ CleanupDispatch
  \/ DropDispatch
  \/ AbandonCleanup
  \/ DuplicateDelivery
  \/ DiscardMessage
  \/ ExhaustRecovery
  \/ RecycleFailed
  \/ Tick
  \/ \E w \in Workers :
       \/ Claim(w)
       \/ Heartbeat(w)
       \/ Checkpoint(w)
       \/ CommitExternal(w)
       \/ Complete(w)
       \/ RetryableFailure(w)
       \/ TerminalFailure(w)
       \/ NonRetryableFailure(w)

(*
For the liveness model we assume no SendMessage loss after an accepted
attempt and task code completes rather than injecting an application failure.
The full Next relation above remains the safety model.
*)
ProgressNext ==
  \/ StartStreamDispatch
  \/ StartReconcilerDispatch
  \/ PublishDispatch
  \/ CleanupDispatch
  \/ DuplicateDelivery
  \/ DiscardMessage
  \/ Tick
  \/ \E w \in Workers :
       \/ Claim(w)
       \/ Complete(w)

SafetySpec == Init /\ [][Next]_vars

ProgressSpec ==
  /\ Init
  /\ [][ProgressNext]_vars
  /\ WF_vars(StartStreamDispatch)
  /\ WF_vars(StartReconcilerDispatch)
  /\ WF_vars(PublishDispatch)
  /\ WF_vars(CleanupDispatch)
  /\ WF_vars(Tick)
  /\ \A w \in Workers :
       /\ WF_vars(Claim(w))
       /\ WF_vars(Complete(w))

TypeOK ==
  /\ now \in 0..MaxTime
  /\ state \in States
  /\ epoch \in Epochs
  /\ owner \in Workers \cup {Nil}
  /\ leaseAt \in Timestamps
  /\ nextAt \in Timestamps
  /\ failures \in Nat
  /\ attempts \in Nat
  /\ recoveries \in Nat
  /\ recoveries <= MaxRecoveries
  /\ schedReason \in Reasons \cup {Nil}
  /\ schedAt \in Timestamps
  /\ scheduleVersion \in Generations
  /\ queue \in 0..MaxQueue
  /\ streamPending \in BOOLEAN
  /\ dispatch \in DispatchType
  /\ dispatchAccepted \in BOOLEAN
  /\ workerMode \in [Workers -> Modes]
  /\ workerEpoch \in [Workers -> NoEpoch..MaxEpoch]
  /\ checkpointEpoch \in NoEpoch..MaxEpoch
  /\ externalEpoch \in NoEpoch..MaxEpoch
  /\ resultEpoch \in NoEpoch..MaxEpoch
  /\ (schedReason = Nil) = (schedAt = NoTime)

DispatchLifecycle ==
  /\ dispatchAccepted => dispatch.kind # Nil
  /\ dispatch.kind = Nil => ~dispatchAccepted

StateShape ==
  /\ state = Pending =>
       /\ owner = Nil
       /\ leaseAt = NoTime
       /\ nextAt = NoTime
       /\ schedReason \in {Watchdog, Nil}
  /\ state = Running =>
       /\ owner \in Workers
       /\ leaseAt \in 0..MaxTimestamp
       /\ nextAt = NoTime
       /\ schedReason \in {Lease, Nil}
  /\ state = RetryWait =>
       /\ owner = Nil
       /\ leaseAt = NoTime
       /\ nextAt \in 0..MaxTimestamp
       /\ schedReason \in {Retry, Nil}
  /\ Terminal =>
       /\ owner = Nil
       /\ leaseAt = NoTime
       /\ nextAt = NoTime
       /\ schedReason = Nil
       /\ schedAt = NoTime

AtMostOneCurrentOwner ==
  Cardinality({w \in Workers : Current(w)}) <= 1

TerminalResultIsCurrent ==
  state = Succeeded => resultEpoch = epoch

StaleWorkersAreFenced ==
  \A w \in Workers :
    Stale(w) =>
      /\ ~ENABLED Heartbeat(w)
      /\ ~ENABLED Checkpoint(w)
      /\ ~ENABLED CommitExternal(w)
      /\ ~ENABLED Complete(w)
      /\ ~ENABLED RetryableFailure(w)
      /\ ~ENABLED TerminalFailure(w)
      /\ ~ENABLED NonRetryableFailure(w)

ExpiredWorkersAreFenced ==
  \A w \in Workers :
    /\ workerMode[w] = Executing
    /\ workerEpoch[w] = epoch
    /\ state = Running
    /\ now >= leaseAt
    => /\ ~ENABLED Heartbeat(w)
       /\ ~ENABLED Checkpoint(w)
       /\ ~ENABLED CommitExternal(w)
       /\ ~ENABLED Complete(w)
       /\ ~ENABLED RetryableFailure(w)
       /\ ~ENABLED TerminalFailure(w)
       /\ ~ENABLED NonRetryableFailure(w)

SchedulerChangesAreVersioned ==
  [][(schedReason # schedReason' \/ schedAt # schedAt') =>
      scheduleVersion' > scheduleVersion]_vars

EpochIsMonotonic == [][epoch' >= epoch]_vars

NoEarlyRetryClaim ==
  [][\A w \in Workers :
       (Claim(w) /\ state = RetryWait) => nextAt <= now]_vars

SucceededIsImmutable ==
  [][state = Succeeded =>
       /\ state' = Succeeded
       /\ epoch' = epoch
       /\ resultEpoch' = resultEpoch
       /\ schedReason' = Nil
       /\ schedAt' = NoTime]_vars

FailedExitIsAdministrativeRecycle ==
  [][(state = Failed /\ state' # Failed) => RecycleFailed]_vars

RecyclePreservesCheckpointAndHistory ==
  [][RecycleFailed =>
       /\ checkpointEpoch' = checkpointEpoch
       /\ epoch' = epoch
       /\ attempts' = attempts
       /\ failures' = 0
       /\ recoveries' = 0
       /\ schedReason' = Watchdog
       /\ scheduleVersion' = scheduleVersion + 1]_vars

EventuallySucceeds == <>(state = Succeeded)

=============================================================================
