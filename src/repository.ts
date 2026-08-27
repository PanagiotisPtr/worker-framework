import type {
  ClaimedTask,
  ExecutionEpoch,
  FailedTask,
  FencedWriteResult,
  HeartbeatResult,
  RunningTask,
  ScheduleVersion,
  SchedulerReason,
  SchedulerShard,
  Task,
  TaskError,
  TaskId,
  TaskState,
  Timestamp,
} from "./contracts.js";

/** The current notification is still needed for liveness and must be retried. */
export class IndeterminateClaimError extends Error {
  public constructor(taskId: TaskId) {
    super(`Claim for ${taskId} cannot yet be acknowledged safely`);
    this.name = "IndeterminateClaimError";
  }
}

export interface CreateTaskResult<P, R, C> {
  readonly kind: "created" | "exists";
  readonly task: Task<P, R, C>;
}

export interface ClaimInput {
  /** Latest deadline that is safe to treat as due after applying clock-skew padding. */
  readonly eligibilityCutoff?: Timestamp;
  readonly leaseDurationMs: number;
  readonly maxRecoveries: number;
  readonly now: Timestamp;
  readonly schedulerShard: import("./contracts.js").SchedulerShard;
  readonly taskId: TaskId;
  readonly workerId: import("./contracts.js").WorkerId;
}

export interface Claimed<P, C> {
  readonly kind: "claimed";
  readonly source: "expired-lease" | "pending" | "retry";
  readonly task: ClaimedTask<P, C>;
}

export interface RecoveryLimitReached<P, C> {
  readonly kind: "recovery-limit-reached";
  readonly task: FailedTask<P, C>;
}

export interface NotClaimable<P, R, C> {
  readonly kind: "not-claimable";
  readonly reason: "lease-active" | "missing" | "retry-not-due" | "terminal";
  readonly task: Task<P, R, C> | undefined;
}

export type ClaimResult<P, R, C> =
  | Claimed<P, C>
  | NotClaimable<P, R, C>
  | RecoveryLimitReached<P, C>;

export interface FencedCommand {
  readonly epoch: ExecutionEpoch;
  readonly now: Timestamp;
  /** Lease must remain valid beyond this skew-padded worker cutoff. */
  readonly leaseValidityCutoff?: Timestamp;
  readonly taskId: TaskId;
  readonly workerId: import("./contracts.js").WorkerId;
}

export interface CheckpointCommand<C> extends FencedCommand {
  readonly checkpoint: C;
}

export interface HeartbeatCommand extends FencedCommand {
  readonly leaseDurationMs: number;
  readonly schedulerShard: SchedulerShard;
}

export interface CompleteCommand<R> extends FencedCommand {
  readonly result: R;
}

export interface FailCommand extends FencedCommand {
  readonly error: TaskError;
  readonly retryDelayMs: number;
  readonly retryable: boolean;
  readonly schedulerShard?: SchedulerShard;
}

export type FailResult<P, R, C> =
  | { readonly kind: "failed"; readonly task: FailedTask<P, C> }
  | { readonly kind: "retry-scheduled"; readonly task: Task<P, R, C> }
  | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined };

export interface SchedulerCandidate<P, R, C> {
  readonly scheduler: import("./contracts.js").SchedulerDescriptor;
  readonly task: Task<P, R, C>;
}

export interface DueQuery {
  readonly limit: number;
  readonly now: Timestamp;
  readonly shard: SchedulerShard;
}

export interface RecycleFailedCommand {
  readonly dispatchWatchdogTimeoutMs: number;
  readonly now: Timestamp;
  readonly schedulerShard: SchedulerShard;
  readonly taskId: TaskId;
  readonly taskType: import("./contracts.js").TaskType;
}

export type RecycleFailedResult<P, R, C> =
  | { readonly kind: "recycled"; readonly task: import("./contracts.js").PendingTask<P, C> }
  | { readonly kind: "not-recycled" };

/**
 * An operator stopping a task.
 *
 * `reason` is required, and required for a reason: a cancelled task found months later has to say
 * why somebody stopped it, and the alternative is a terminal record indistinguishable from a bug.
 */
/**
 * A worker retiring its own task because the work no longer has a subject.
 *
 * FENCED, unlike `CancelTaskCommand`. That one is an operator acting from outside and deliberately
 * ignores ownership; this one is the holder of the lease speaking, so it carries the same guard as
 * `complete` — a worker whose lease has moved on must not be able to retire a task somebody else
 * is now running.
 */
export interface AbandonTaskCommand extends FencedCommand {
  /** Why there was nothing to do. Stored as the cancellation reason. */
  readonly reason: string;
}

export interface CancelTaskCommand {
  readonly now: Timestamp;
  readonly reason: string;
  readonly taskId: TaskId;
  readonly taskType: import("./contracts.js").TaskType;
}

/**
 * `not-cancelled` covers three things a caller wants to tell apart from a fault: no such task, a
 * task of another type, and a task that has already reached a terminal state. `state` says which,
 * where it can be known, so a CLI can print "already SUCCEEDED" rather than a bare refusal.
 */
export type CancelTaskResult<P, R, C> =
  | { readonly kind: "cancelled"; readonly task: import("./contracts.js").CancelledTask<P, C> }
  | { readonly kind: "not-cancelled"; readonly state?: TaskState };

export interface DispatchLease {
  readonly expectedAt: Timestamp;
  readonly expectedEpoch: ExecutionEpoch;
  readonly expectedReason: SchedulerReason;
  readonly expectedState: TaskState;
  readonly expectedShard: SchedulerShard;
  readonly expectedVersion: ScheduleVersion;
  readonly taskId: TaskId;
}

export interface DispatchLeaseAcquireInput<P, R, C> {
  readonly candidate: SchedulerCandidate<P, R, C>;
  readonly dispatchLeaseDurationMs: number;
  /** Latest deadline that is safe to treat as due after applying clock-skew padding. */
  readonly eligibilityCutoff?: Timestamp;
  readonly now: Timestamp;
}

export type DispatchLeaseResult<P, R, C> =
  | { readonly kind: "acquired"; readonly lease: DispatchLease; readonly task: Task<P, R, C> }
  | { readonly kind: "not-acquired" };

export type SchedulerCleanupResult<P, R, C> =
  | { readonly cleared: false }
  | { readonly cleared: true; readonly task: Task<P, R, C> };

export interface TaskRepository<P, R, C> {
  readonly acquireDispatchLease: (
    input: DispatchLeaseAcquireInput<P, R, C>,
  ) => Promise<DispatchLeaseResult<P, R, C>>;
  readonly checkpoint: (input: CheckpointCommand<C>) => Promise<FencedWriteResult<P, C, R>>;
  readonly claim: (input: ClaimInput) => Promise<ClaimResult<P, R, C>>;
  readonly clearSchedulerDescriptor: (
    input: DispatchLease,
  ) => Promise<SchedulerCleanupResult<P, R, C>>;
  readonly complete: (
    input: CompleteCommand<R>,
  ) => Promise<
    | { readonly kind: "applied"; readonly task: import("./contracts.js").SucceededTask<P, R> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  >;
  readonly create: (
    task: import("./contracts.js").PendingTask<P, C>,
  ) => Promise<CreateTaskResult<P, R, C>>;
  readonly fail: (input: FailCommand) => Promise<FailResult<P, R, C>>;
  readonly get: (taskId: TaskId) => Promise<Task<P, R, C> | undefined>;
  readonly heartbeat: (
    input: HeartbeatCommand,
  ) => Promise<HeartbeatResult<P, C, R>>;
  readonly listDue: (query: DueQuery) => AsyncIterable<SchedulerCandidate<P, R, C>>;
  readonly recycleFailed: (
    input: RecycleFailedCommand,
  ) => Promise<RecycleFailedResult<P, R, C>>;

  /**
   * Stops a task an operator no longer wants run.
   *
   * Refuses a task that has already reached a terminal state: cancelling something that has
   * SUCCEEDED would rewrite history, and cancelling something already FAILED or CANCELLED changes
   * nothing while looking like it did.
   *
   * A RUNNING task IS cancellable, and the execution epoch is advanced when it is. That is what
   * makes it safe: the worker still holding the task is fenced on its epoch, so its next
   * checkpoint, heartbeat or completion is refused and it stops rather than writing over the
   * cancellation. Without the bump an operator's cancel would be silently undone by whichever
   * worker happened to finish afterwards.
   */
  readonly abandon: (
    command: AbandonTaskCommand,
  ) => Promise<
    | { readonly kind: "applied"; readonly task: import("./contracts.js").CancelledTask<P, C> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  >;

  readonly cancel: (
    input: CancelTaskCommand,
  ) => Promise<CancelTaskResult<P, R, C>>;
}
