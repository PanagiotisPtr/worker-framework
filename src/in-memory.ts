import { addMilliseconds, epochValue, executionEpoch, hasScheduler, isTerminal, scheduleVersion, timestampValue, type BaseTask, type CancelledTask, type ClaimedTask, type FailedTask, type FencedWriteResult, type PendingTask, type RetryWaitingTask, type RunningTask, type ScheduleVersion, type SchedulerDescriptor, type SucceededTask, type Task, type TaskError, type TaskId, type Timestamp } from "./contracts.js";
import { IndeterminateClaimError } from "./repository.js";
import type {
  AbandonTaskCommand,
  CancelTaskCommand,
  CancelTaskResult,
  CheckpointCommand,
  Claimed,
  ClaimInput,
  ClaimResult,
  CompleteCommand,
  CreateTaskResult,
  DispatchLease,
  DispatchLeaseAcquireInput,
  DispatchLeaseResult,
  DueQuery,
  FailCommand,
  FailResult,
  FencedCommand,
  HeartbeatCommand,
  RecycleFailedCommand,
  RecycleFailedResult,
  SchedulerCandidate,
  SchedulerCleanupResult,
  TaskRepository,
} from "./repository.js";

type SchedulableTask<P, R, C> = PendingTask<P, C> | RetryWaitingTask<P, C> | RunningTask<P, C>;

function nextVersion(value: ScheduleVersion): ScheduleVersion {
  return scheduleVersion(Number(value) + 1);
}

function baseOf<P, R, C>(task: Task<P, R, C>): BaseTask<P> {
  return {
    attempt: task.attempt,
    // Carried through every transition. This list is explicit, so a field that is not named here
    // is silently dropped the first time a task is claimed — which is how `createdAt` came to be
    // present on creation and absent by the time anything wanted to measure with it.
    ...(task.createdAt === undefined ? {} : { createdAt: task.createdAt }),
    executionEpoch: task.executionEpoch,
    failureCount: task.failureCount,
    maxFailures: task.maxFailures,
    payload: task.payload,
    recoveryCount: task.recoveryCount,
    scheduleVersion: task.scheduleVersion,
    taskId: task.taskId,
    taskType: task.taskType,
  };
}

function checkpointOf<P, R, C>(task: SchedulableTask<P, R, C>): C | undefined {
  return task.checkpoint;
}

function lastErrorOf<P, R, C>(task: SchedulableTask<P, R, C>): TaskError | undefined {
  return task.lastError;
}

function scheduleFor(
  taskId: TaskId,
  reason: SchedulerDescriptor["reason"],
  at: Timestamp,
  shard: SchedulerDescriptor["shard"],
): SchedulerDescriptor {
  return { at, reason, shard };
}

function withScheduler<P, C>(
  task: PendingTask<P, C>,
  scheduler: SchedulerDescriptor,
): PendingTask<P, C>;
function withScheduler<P, C>(
  task: RetryWaitingTask<P, C>,
  scheduler: SchedulerDescriptor,
): RetryWaitingTask<P, C>;
function withScheduler<P, C>(
  task: RunningTask<P, C>,
  scheduler: SchedulerDescriptor,
): RunningTask<P, C>;
function withScheduler<P, R, C>(
  task: SchedulableTask<P, R, C>,
  scheduler: SchedulerDescriptor,
): SchedulableTask<P, R, C>;
function withScheduler<P, R, C>(
  task: SchedulableTask<P, R, C>,
  scheduler: SchedulerDescriptor,
): SchedulableTask<P, R, C> {
  const scheduleVersion = nextVersion(task.scheduleVersion);

  switch (task.state) {
    case "PENDING":
      return { ...task, scheduleVersion, scheduler };
    case "RETRY_WAIT":
      return { ...task, scheduleVersion, scheduler };
    case "RUNNING":
      return { ...task, scheduleVersion, scheduler };
  }
}

function withoutScheduler<P, C>(task: PendingTask<P, C>): PendingTask<P, C>;
function withoutScheduler<P, C>(
  task: RetryWaitingTask<P, C>,
): RetryWaitingTask<P, C>;
function withoutScheduler<P, C>(task: RunningTask<P, C>): RunningTask<P, C>;
function withoutScheduler<P, R, C>(
  task: SchedulableTask<P, R, C>,
): SchedulableTask<P, R, C>;
function withoutScheduler<P, R, C>(
  task: SchedulableTask<P, R, C>,
): SchedulableTask<P, R, C> {
  const scheduleVersion = nextVersion(task.scheduleVersion);

  switch (task.state) {
    case "PENDING": {
      const { scheduler: _scheduler, ...rest } = task;
      return { ...rest, scheduleVersion };
    }
    case "RETRY_WAIT": {
      const { scheduler: _scheduler, ...rest } = task;
      return { ...rest, scheduleVersion };
    }
    case "RUNNING": {
      const { scheduler: _scheduler, ...rest } = task;
      return { ...rest, scheduleVersion };
    }
  }
}

function isFenced<P, R, C>(
  task: Task<P, R, C> | undefined,
  command: FencedCommand,
): task is RunningTask<P, C> {
  return (
    task?.state === "RUNNING" &&
    task.ownerId === command.workerId &&
    task.executionEpoch === command.epoch &&
    timestampValue(command.leaseValidityCutoff ?? command.now) <
      timestampValue(task.leaseExpiresAt)
  );
}

function isSchedulable<P, R, C>(
  task: Task<P, R, C>,
): task is SchedulableTask<P, R, C> {
  return task.state === "PENDING" || task.state === "RETRY_WAIT" || task.state === "RUNNING";
}

export class InMemoryTaskRepository<P, R, C> implements TaskRepository<P, R, C> {
  private readonly tasks = new Map<TaskId, Task<P, R, C>>();

  public constructor(initialTasks: readonly Task<P, R, C>[] = []) {
    for (const task of initialTasks) {
      this.tasks.set(task.taskId, task);
    }
  }

  public async acquireDispatchLease(
    input: DispatchLeaseAcquireInput<P, R, C>,
  ): Promise<DispatchLeaseResult<P, R, C>> {
    const task = this.tasks.get(input.candidate.task.taskId);
    if (
      task === undefined ||
      !isSchedulable(task) ||
      !hasScheduler(task) ||
      task.state !== input.candidate.task.state ||
      task.executionEpoch !== input.candidate.task.executionEpoch ||
      task.scheduleVersion !== input.candidate.task.scheduleVersion ||
      task.scheduler.reason !== input.candidate.scheduler.reason ||
      task.scheduler.at !== input.candidate.scheduler.at ||
      task.scheduler.shard !== input.candidate.scheduler.shard ||
      timestampValue(task.scheduler.at) >
        timestampValue(input.eligibilityCutoff ?? input.now) ||
      !this.isSchedulerEligible(task, input.eligibilityCutoff ?? input.now)
    ) {
      return { kind: "not-acquired" };
    }

    const leasedScheduler = scheduleFor(
      task.taskId,
      task.scheduler.reason,
      addMilliseconds(input.now, input.dispatchLeaseDurationMs),
      task.scheduler.shard,
    );
    const updated = withScheduler(task, leasedScheduler);
    this.tasks.set(updated.taskId, updated);

    return {
      kind: "acquired",
      lease: {
        expectedAt: leasedScheduler.at,
        expectedEpoch: updated.executionEpoch,
        expectedReason: task.scheduler.reason,
        expectedState: updated.state,
        expectedShard: leasedScheduler.shard,
        expectedVersion: updated.scheduleVersion,
        taskId: updated.taskId,
      },
      task: updated,
    };
  }

  public async checkpoint(
    input: CheckpointCommand<C>,
  ): Promise<FencedWriteResult<P, C, R>> {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input)) {
      return { kind: "rejected", task: current };
    }

    const updated: RunningTask<P, C> = {
      ...current,
      checkpoint: input.checkpoint,
    };
    this.tasks.set(updated.taskId, updated);
    return { kind: "applied", task: updated };
  }

  public async claim(input: ClaimInput): Promise<ClaimResult<P, R, C>> {
    const maxRecoveries = input.maxRecoveries;
    if (!Number.isSafeInteger(maxRecoveries) || maxRecoveries <= 0) {
      throw new TypeError("ClaimInput.maxRecoveries must be a positive safe integer");
    }
    const current = this.tasks.get(input.taskId);
    if (current === undefined) {
      return { kind: "not-claimable", reason: "missing", task: undefined };
    }

    switch (current.state) {
      case "PENDING":
        return this.claimTask(current, input, "pending");
      case "RETRY_WAIT":
        if (
          timestampValue(current.nextAttemptAt) >
          timestampValue(input.eligibilityCutoff ?? input.now)
        ) {
          if (!hasScheduler(current) || current.scheduler.reason !== "RETRY") {
            throw new IndeterminateClaimError(input.taskId);
          }
          return { kind: "not-claimable", reason: "retry-not-due", task: current };
        }
        return this.claimTask(current, input, "retry");
      case "RUNNING":
        if (
          timestampValue(current.leaseExpiresAt) >
          timestampValue(input.eligibilityCutoff ?? input.now)
        ) {
          if (!hasScheduler(current) || current.scheduler.reason !== "LEASE_EXPIRY") {
            throw new IndeterminateClaimError(input.taskId);
          }
          return { kind: "not-claimable", reason: "lease-active", task: current };
        }
        if (current.recoveryCount >= maxRecoveries) {
          const failed: FailedTask<P, C> = {
            ...baseOf(current),
            ...(current.checkpoint === undefined ? {} : { checkpoint: current.checkpoint }),
            failureCount: current.failureCount,
            lastError: {
              code: "RECOVERY_LIMIT_REACHED",
              message: `Task exceeded its recovery limit of ${maxRecoveries}`,
            },
            scheduleVersion: nextVersion(current.scheduleVersion),
            state: "FAILED",
          };
          this.tasks.set(failed.taskId, failed);
          return { kind: "recovery-limit-reached", task: failed };
        }
        return this.claimTask(current, input, "expired-lease");
      case "CANCELLED":
      case "FAILED":
      case "SUCCEEDED":
        return { kind: "not-claimable", reason: "terminal", task: current };
    }
  }

  public async clearSchedulerDescriptor(
    input: DispatchLease,
  ): Promise<SchedulerCleanupResult<P, R, C>> {
    const current = this.tasks.get(input.taskId);
    if (
      current === undefined ||
      !isSchedulable(current) ||
      !hasScheduler(current) ||
      current.state !== input.expectedState ||
      current.executionEpoch !== input.expectedEpoch ||
      current.scheduleVersion !== input.expectedVersion ||
      current.scheduler.reason !== input.expectedReason ||
      current.scheduler.at !== input.expectedAt ||
      current.scheduler.shard !== input.expectedShard
    ) {
      return { cleared: false };
    }

    const updated = withoutScheduler(current);
    this.tasks.set(updated.taskId, updated);
    return { cleared: true, task: updated };
  }

  public async complete(
    input: CompleteCommand<R>,
  ): Promise<
    | { readonly kind: "applied"; readonly task: SucceededTask<P, R> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  > {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input)) {
      return { kind: "rejected", task: current };
    }

    const completed: SucceededTask<P, R> = {
      ...baseOf(current),
      result: input.result,
      scheduleVersion: nextVersion(current.scheduleVersion),
      state: "SUCCEEDED",
    };
    this.tasks.set(completed.taskId, completed);
    return { kind: "applied", task: completed };
  }

  public async create(task: PendingTask<P, C>): Promise<CreateTaskResult<P, R, C>> {
    const existing = this.tasks.get(task.taskId);
    if (existing !== undefined) {
      return { kind: "exists", task: existing };
    }

    this.tasks.set(task.taskId, task);
    return { kind: "created", task };
  }

  public async fail(input: FailCommand): Promise<FailResult<P, R, C>> {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input)) {
      return { kind: "rejected", task: current };
    }

    const failureCount = current.failureCount + (input.retryable ? 1 : 0);
    if (input.retryable && failureCount < current.maxFailures) {
      const shard = input.schedulerShard ?? current.scheduler?.shard;
      if (shard === undefined) {
        throw new Error("A retry transition requires a scheduler shard");
      }
      const nextAttemptAt = addMilliseconds(input.now, input.retryDelayMs);
      const retry: RetryWaitingTask<P, C> = {
        ...baseOf(current),
        ...(current.checkpoint === undefined ? {} : { checkpoint: current.checkpoint }),
        failureCount,
        lastError: input.error,
        nextAttemptAt,
        scheduleVersion: nextVersion(current.scheduleVersion),
        scheduler: scheduleFor(
          current.taskId,
          "RETRY",
          nextAttemptAt,
          shard,
        ),
        state: "RETRY_WAIT",
      };
      this.tasks.set(retry.taskId, retry);
      return { kind: "retry-scheduled", task: retry };
    }

    const failed: FailedTask<P, C> = {
      ...baseOf(current),
      ...(current.checkpoint === undefined ? {} : { checkpoint: current.checkpoint }),
      failureCount,
      lastError: input.error,
      scheduleVersion: nextVersion(current.scheduleVersion),
      state: "FAILED",
    };
    this.tasks.set(failed.taskId, failed);
    return { kind: "failed", task: failed };
  }

  public async get(taskId: TaskId): Promise<Task<P, R, C> | undefined> {
    return this.tasks.get(taskId);
  }

  public async heartbeat(
    input: HeartbeatCommand,
  ): Promise<FencedWriteResult<P, C, R>> {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input)) {
      return { kind: "rejected", task: current };
    }

    const updated: RunningTask<P, C> = withScheduler(
      {
        ...current,
        leaseExpiresAt: addMilliseconds(input.now, input.leaseDurationMs),
      },
      scheduleFor(
        current.taskId,
        "LEASE_EXPIRY",
        addMilliseconds(input.now, input.leaseDurationMs),
        input.schedulerShard,
      ),
    );
    this.tasks.set(updated.taskId, updated);
    return { kind: "applied", task: updated };
  }

  public async *listDue(
    query: DueQuery,
  ): AsyncIterable<SchedulerCandidate<P, R, C>> {
    if (!Number.isSafeInteger(query.limit) || query.limit <= 0) {
      throw new TypeError("DueQuery.limit must be a positive safe integer");
    }

    const due = [...this.tasks.values()]
      .filter(
        (task): task is Task<P, R, C> & { readonly scheduler: SchedulerDescriptor } =>
          hasScheduler(task) &&
          task.scheduler.shard === query.shard &&
          timestampValue(task.scheduler.at) <= timestampValue(query.now),
      )
      .sort((left, right) => timestampValue(left.scheduler.at) - timestampValue(right.scheduler.at))
      .slice(0, query.limit);

    for (const task of due) {
      yield { scheduler: task.scheduler, task };
    }
  }

  /**
   * The in-memory mirror of the fenced abandon.
   *
   * Same guard as `complete` — the caller must still hold the lease it claimed with. Unlike
   * `cancel`, the epoch does NOT move: cancel is an outsider fencing whoever holds the task, and
   * abandon IS that holder, already fenced by `isFenced`. Bumping here would be fencing itself.
   */
  public async abandon(
    input: AbandonTaskCommand,
  ): Promise<
    | { readonly kind: "applied"; readonly task: CancelledTask<P, C> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  > {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input)) {
      return { kind: "rejected", task: current };
    }

    const abandoned: CancelledTask<P, C> = {
      ...baseOf(current),
      ...("checkpoint" in current && current.checkpoint !== undefined
        ? { checkpoint: current.checkpoint }
        : {}),
      ...("lastError" in current && current.lastError !== undefined
        ? { lastError: current.lastError }
        : {}),
      cancelledReason: input.reason,
      scheduleVersion: nextVersion(current.scheduleVersion),
      state: "CANCELLED",
    };

    this.tasks.set(abandoned.taskId, abandoned);
    return { kind: "applied", task: abandoned };
  }

  public async cancel(input: CancelTaskCommand): Promise<CancelTaskResult<P, R, C>> {
    const current = this.tasks.get(input.taskId);
    if (current === undefined || current.taskType !== input.taskType) {
      return { kind: "not-cancelled" };
    }

    if (isTerminal(current)) {
      // Cancelling something already terminal changes nothing while looking like it did.
      return { kind: "not-cancelled", state: current.state };
    }

    const cancelled: CancelledTask<P, C> = {
      ...baseOf(current),
      ...("checkpoint" in current && current.checkpoint !== undefined
        ? { checkpoint: current.checkpoint }
        : {}),
      ...("lastError" in current && current.lastError !== undefined
        ? { lastError: current.lastError }
        : {}),
      cancelledReason: input.reason,
      // The epoch moves even in memory, so that the fencing this relies on is exercised by the
      // tests rather than only asserted about DynamoDB.
      executionEpoch: executionEpoch(epochValue(current.executionEpoch) + 1),
      scheduleVersion: nextVersion(current.scheduleVersion),
      state: "CANCELLED",
    };

    this.tasks.set(cancelled.taskId, cancelled);
    return { kind: "cancelled", task: cancelled };
  }

  public async recycleFailed(
    input: RecycleFailedCommand,
  ): Promise<RecycleFailedResult<P, R, C>> {
    const current = this.tasks.get(input.taskId);
    if (current === undefined) {
      return { kind: "not-recycled" };
    }
    if (current.state !== "FAILED" || current.taskType !== input.taskType) {
      return { kind: "not-recycled" };
    }

    const recycled: PendingTask<P, C> = {
      ...baseOf(current),
      ...(current.checkpoint === undefined ? {} : { checkpoint: current.checkpoint }),
      // Reset with the rest of the lifecycle. See the note in the Dynamo repository: keeping the
      // original would make a recycled task's latency include every hour it spent FAILED waiting
      // for somebody to look at it.
      createdAt: input.now,
      failureCount: 0,
      lastError: current.lastError,
      recoveryCount: 0,
      scheduleVersion: nextVersion(current.scheduleVersion),
      scheduler: scheduleFor(
        current.taskId,
        "DISPATCH_WATCHDOG",
        addMilliseconds(input.now, input.dispatchWatchdogTimeoutMs),
        input.schedulerShard,
      ),
      state: "PENDING",
    };
    this.tasks.set(recycled.taskId, recycled);
    return { kind: "recycled", task: recycled };
  }

  private claimTask(
    current: PendingTask<P, C> | RetryWaitingTask<P, C> | RunningTask<P, C>,
    input: ClaimInput,
    source: "expired-lease" | "pending" | "retry",
  ): Claimed<P, C> {
    const nextExecutionEpoch = executionEpoch(epochValue(current.executionEpoch) + 1);
    const checkpoint = checkpointOf(current);
    const previousLastError = lastErrorOf(current);
    const scheduler = scheduleFor(
      current.taskId,
      "LEASE_EXPIRY",
      addMilliseconds(input.now, input.leaseDurationMs),
      input.schedulerShard,
    );
    const running: ClaimedTask<P, C> = {
      ...baseOf(current),
      ...(checkpoint === undefined ? {} : { checkpoint }),
      ...(previousLastError === undefined ? {} : { lastError: previousLastError }),
      attempt: current.attempt + 1,
      executionEpoch: nextExecutionEpoch,
      leaseExpiresAt: addMilliseconds(input.now, input.leaseDurationMs),
      ownerId: input.workerId,
      recoveryCount: current.recoveryCount + (source === "expired-lease" ? 1 : 0),
      scheduleVersion: nextVersion(current.scheduleVersion),
      scheduler,
      state: "RUNNING",
    };
    this.tasks.set(running.taskId, running);
    return { kind: "claimed", source, task: running };
  }

  private isSchedulerEligible(
    task: SchedulableTask<P, R, C> & { readonly scheduler: SchedulerDescriptor },
    now: Timestamp,
  ): boolean {
    switch (task.scheduler.reason) {
      case "DISPATCH_WATCHDOG":
        return task.state === "PENDING";
      case "RETRY":
        return task.state === "RETRY_WAIT" && timestampValue(task.nextAttemptAt) <= timestampValue(now);
      case "LEASE_EXPIRY":
        return task.state === "RUNNING" && timestampValue(task.leaseExpiresAt) <= timestampValue(now);
    }
  }
}
