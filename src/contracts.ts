export type JsonPrimitive = boolean | null | number | string;
export type JsonArray = readonly JsonValue[];
export interface JsonObject {
  readonly [key: string]: JsonValue;
}
export type JsonValue = JsonArray | JsonObject | JsonPrimitive;

declare const brand: unique symbol;
export type Brand<T, Name extends string> = T & { readonly [brand]: Name };

function requireNonEmptyString<Name extends string>(
  value: string,
  name: Name,
): Brand<string, Name> {
  if (value.trim().length === 0) {
    throw new TypeError(`${name} must be a non-empty string`);
  }

  return value as Brand<string, Name>;
}

function requireSafeNonNegativeInteger<Name extends string>(
  value: number,
  name: Name,
): Brand<number, Name> {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${name} must be a safe non-negative integer`);
  }

  return value as Brand<number, Name>;
}

export type TaskId = Brand<string, "TaskId">;
export type TaskType = Brand<string, "TaskType">;
export type WorkerId = Brand<string, "WorkerId">;
export type QueueReceipt = Brand<string, "QueueReceipt">;
export type ExecutionEpoch = Brand<number, "ExecutionEpoch">;
export type ScheduleVersion = Brand<number, "ScheduleVersion">;
export type SchedulerShard = Brand<number, "SchedulerShard">;
export type Timestamp = Brand<number, "Timestamp">;

export const taskId = (value: string): TaskId => requireNonEmptyString(value, "TaskId");
export const taskType = (value: string): TaskType => requireNonEmptyString(value, "TaskType");
export const workerId = (value: string): WorkerId => requireNonEmptyString(value, "WorkerId");
export const queueReceipt = (value: string): QueueReceipt =>
  requireNonEmptyString(value, "QueueReceipt");
export const executionEpoch = (value: number): ExecutionEpoch =>
  requireSafeNonNegativeInteger(value, "ExecutionEpoch");
export const scheduleVersion = (value: number): ScheduleVersion =>
  requireSafeNonNegativeInteger(value, "ScheduleVersion");
export const schedulerShard = (value: number): SchedulerShard =>
  requireSafeNonNegativeInteger(value, "SchedulerShard");
export const timestamp = (value: number): Timestamp =>
  requireSafeNonNegativeInteger(value, "Timestamp");

export const timestampValue = (value: Timestamp): number => value;
export const epochValue = (value: ExecutionEpoch): number => value;
export const versionValue = (value: ScheduleVersion): number => value;

export function addMilliseconds(start: Timestamp, durationMs: number): Timestamp {
  if (!Number.isSafeInteger(durationMs) || durationMs < 0) {
    throw new TypeError("durationMs must be a safe non-negative integer");
  }

  return timestamp(timestampValue(start) + durationMs);
}

export interface DecodeSuccess<T> {
  readonly ok: true;
  readonly value: T;
}

export interface DecodeFailure {
  readonly ok: false;
  readonly error: string;
}

export type DecodeResult<T> = DecodeFailure | DecodeSuccess<T>;

export interface Codec<T> {
  readonly decode: (value: JsonValue) => DecodeResult<T>;
  readonly encode: (value: T) => JsonValue;
}

export interface TaskError {
  readonly code: string;
  readonly details?: JsonObject;
  readonly message: string;
}

/**
 * `CANCELLED` is terminal and is NOT a failure.
 *
 * The distinction is the whole reason it exists. An operator who stops a task — work that was
 * queued by mistake, a job for a customer who has gone, a backlog being drained by hand — needs it
 * to stop being run, and needs it not to look like a fault: a service's parked-task alarm counts
 * FAILED, so cancelling into FAILED would page whoever is on call for a decision they just made
 * deliberately.
 *
 * It is also not `SUCCEEDED`, which would claim the work was done.
 */
export type TaskState =
  | "CANCELLED"
  | "FAILED"
  | "PENDING"
  | "RETRY_WAIT"
  | "RUNNING"
  | "SUCCEEDED";
export type SchedulerReason = "DISPATCH_WATCHDOG" | "LEASE_EXPIRY" | "RETRY";

export interface SchedulerDescriptor {
  readonly at: Timestamp;
  readonly reason: SchedulerReason;
  readonly shard: SchedulerShard;
}

export interface BaseTask<P> {
  readonly attempt: number;
  /**
   * When the task was first created.
   *
   * OPTIONAL, and it has to stay optional. Every task record written before this field existed
   * has no value for it, and a required field would make the codec reject those records outright
   * — turning a metrics improvement into an outage on every queue with a task already in it.
   *
   * Absent means "created before the framework recorded this", and the only consequence is that
   * the job contributes no `TaskLatencyMilliseconds`. It is never inferred: guessing a creation
   * time from the current clock would report a multi-hour job as instantaneous and quietly
   * flatter the very SLO this exists to measure.
   */
  readonly createdAt?: Timestamp;
  readonly executionEpoch: ExecutionEpoch;
  readonly failureCount: number;
  readonly maxFailures: number;
  readonly payload: P;
  readonly recoveryCount: number;
  readonly scheduleVersion: ScheduleVersion;
  readonly taskId: TaskId;
  readonly taskType: TaskType;
}

export interface PendingTask<P, C = never> extends BaseTask<P> {
  /** Present only when an administrator recycled a failed task. */
  readonly checkpoint?: C;
  /** Retained across administrative recycling for diagnostics. */
  readonly lastError?: TaskError;
  readonly scheduler?: SchedulerDescriptor;
  readonly state: "PENDING";
}

export interface RunningTask<P, C> extends BaseTask<P> {
  readonly checkpoint?: C;
  readonly lastError?: TaskError;
  readonly leaseExpiresAt: Timestamp;
  readonly ownerId: WorkerId;
  readonly scheduler?: SchedulerDescriptor;
  readonly state: "RUNNING";
}

export interface RetryWaitingTask<P, C> extends BaseTask<P> {
  readonly checkpoint?: C;
  readonly lastError: TaskError;
  readonly nextAttemptAt: Timestamp;
  readonly scheduler?: SchedulerDescriptor;
  readonly state: "RETRY_WAIT";
}

export interface SucceededTask<P, R> extends BaseTask<P> {
  readonly result: R;
  readonly state: "SUCCEEDED";
}

export interface FailedTask<P, C = never> extends BaseTask<P> {
  readonly checkpoint?: C;
  readonly lastError: TaskError;
  readonly state: "FAILED";
}

/**
 * A task an operator stopped.
 *
 * The checkpoint is kept, like a failed task's, because cancelling is a decision that can be
 * regretted: what was banked is what a recycle would resume from. `cancelledReason` is free text
 * the operator supplied, so a task found months later says who stopped it and why rather than
 * only that somebody did.
 */
export interface CancelledTask<P, C = never> extends BaseTask<P> {
  readonly checkpoint?: C;
  readonly lastError?: TaskError;
  readonly cancelledReason: string;
  readonly state: "CANCELLED";
}

export type Task<P, R, C> =
  | CancelledTask<P, C>
  | FailedTask<P, C>
  | PendingTask<P, C>
  | RetryWaitingTask<P, C>
  | RunningTask<P, C>
  | SucceededTask<P, R>;

export interface ClaimedTask<P, C> extends RunningTask<P, C> {
  readonly scheduler: SchedulerDescriptor;
}

export interface TaskOutcomeSuccess<R> {
  readonly kind: "succeeded";
  readonly result: R;
}

export interface TaskOutcomeRetry {
  readonly error: TaskError;
  readonly kind: "retry";
}

export interface TaskOutcomeFailure {
  readonly error: TaskError;
  readonly kind: "failed";
}

/**
 * The work's SUBJECT no longer exists, so there is nothing left to do.
 *
 * This is not a failure and must not be counted as one. A poster whose clip was deleted, a purge
 * whose bytes are already gone, a transcode whose source has been destroyed — in each case nothing
 * went wrong, and there is no attempt that could go better. Reported as `retry` it burns the whole
 * retry budget re-proving the same absence; reported as `failed` it parks with an error that reads
 * like a fault and trips every alarm that counts failures.
 *
 * It lands the task in `CANCELLED`, which already means "terminal, deliberately, and not a
 * failure" — the same state an operator's cancel produces, reached by the task itself.
 */
export interface TaskOutcomeAbandoned {
  readonly kind: "abandoned";
  /** Why there was nothing to do. Stored as the cancellation reason. */
  readonly reason: string;
}

export type TaskOutcome<R> =
  | TaskOutcomeAbandoned
  | TaskOutcomeFailure
  | TaskOutcomeRetry
  | TaskOutcomeSuccess<R>;

export interface TaskDefinition<P, R, C> {
  readonly checkpointCodec?: Codec<C>;
  readonly handler: TaskHandler<P, R, C>;
  readonly payloadCodec: Codec<P>;
  readonly resultCodec: Codec<R>;
  readonly taskType: TaskType;
}

export interface ExecutionContext<P, C, R = unknown> {
  readonly abortSignal: AbortSignal;
  readonly checkpoint: (value: C) => Promise<FencedWriteResult<P, C, R>>;
  readonly fencing: Readonly<{
    readonly epoch: ExecutionEpoch;
    readonly idempotencyKey: string;
    readonly taskId: TaskId;
  }>;
  readonly heartbeat: () => Promise<HeartbeatResult<P, C, R>>;
  readonly task: ClaimedTask<P, C>;
}

export type TaskHandler<P, R, C> = (
  context: ExecutionContext<P, C, R>,
) => Promise<TaskOutcome<R>>;

export interface FencedWriteApplied<P, C> {
  readonly kind: "applied";
  readonly task: RunningTask<P, C>;
}

export interface FencedWriteRejected<P, R, C> {
  readonly kind: "rejected";
  readonly task: Task<P, R, C> | undefined;
}

export type FencedWriteResult<P, C, R = unknown> =
  | FencedWriteApplied<P, C>
  | FencedWriteRejected<P, R, C>;

export type HeartbeatResult<P, C, R = unknown> = FencedWriteResult<P, C, R>;

export function hasScheduler<P, R, C>(
  task: Task<P, R, C>,
): task is Task<P, R, C> & { readonly scheduler: SchedulerDescriptor } {
  return "scheduler" in task && task.scheduler !== undefined;
}

export function isTerminal<P, R, C>(
  task: Task<P, R, C>,
): task is CancelledTask<P, C> | FailedTask<P, C> | SucceededTask<P, R> {
  return task.state === "FAILED" || task.state === "SUCCEEDED" || task.state === "CANCELLED";
}

export function normalizeThrownError(error: unknown): TaskError {
  if (error instanceof Error) {
    return {
      code: "UNHANDLED_EXCEPTION",
      message: error.message,
    };
  }

  return {
    code: "UNHANDLED_THROW",
    message: typeof error === "string" ? error : "Task handler threw a non-Error value",
  };
}
