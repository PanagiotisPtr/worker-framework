import { addMilliseconds, epochValue, executionEpoch, hasScheduler, scheduleVersion, timestampValue, type BaseTask, type ClaimedTask, type FailedTask, type FencedWriteResult, type PendingTask, type RetryWaitingTask, type RunningTask, type ScheduleVersion, type SchedulerDescriptor, type SucceededTask, type Task, type TaskId, type Timestamp } from "./contracts.js";
import type {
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
  SchedulerCandidate,
  SchedulerCleanupResult,
  TaskRepository,
} from "./repository.js";

type SchedulableTask<P, R, C> = PendingTask<P> | RetryWaitingTask<P, C> | RunningTask<P, C>;

function nextVersion(value: ScheduleVersion): ScheduleVersion {
  return scheduleVersion(Number(value) + 1);
}

function baseOf<P, R, C>(task: Task<P, R, C>): BaseTask<P> {
  return {
    attempt: task.attempt,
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

function checkpointOf<P, R, C>(task: Task<P, R, C>): C | undefined {
  if (task.state === "RUNNING" || task.state === "RETRY_WAIT") {
    return task.checkpoint;
  }

  return undefined;
}

function scheduleFor(
  taskId: TaskId,
  reason: SchedulerDescriptor["reason"],
  at: Timestamp,
  shard: SchedulerDescriptor["shard"],
): SchedulerDescriptor {
  return { at, reason, shard };
}

function withScheduler<P>(
  task: PendingTask<P>,
  scheduler: SchedulerDescriptor,
): PendingTask<P>;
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

function withoutScheduler<P>(task: PendingTask<P>): PendingTask<P>;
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
    timestampValue(command.now) < timestampValue(task.leaseExpiresAt)
  );
}

function isSchedulable<P, R, C>(
  task: Task<P, R, C>,
): task is SchedulableTask<P, R, C> {
  return task.state === "PENDING" || task.state === "RETRY_WAIT" || task.state === "RUNNING";
}

function toClaimed<P, C>(task: RunningTask<P, C>): ClaimedTask<P, C> {
  if (task.scheduler === undefined) {
    throw new Error("Running task must have a lease-expiry scheduler descriptor");
  }

  return task as ClaimedTask<P, C>;
}

export class InMemoryTaskRepository<P, R, C> implements TaskRepository<P, R, C> {
  private readonly tasks = new Map<TaskId, Task<P, R, C>>();

  public constructor(initialTasks: readonly Task<P, R, C>[] = []) {
    for (const task of initialTasks) {
      this.tasks.set(task.taskId, task);
    }
  }

  public async acquireDispatchLease(
    input: DispatchLeaseAcquireInput,
  ): Promise<DispatchLeaseResult> {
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
      timestampValue(task.scheduler.at) > timestampValue(input.now) ||
      !this.isSchedulerEligible(task, input.now)
    ) {
      return { kind: "not-acquired" };
    }

    const updated = withScheduler(
      task,
      scheduleFor(
        task.taskId,
        task.scheduler.reason,
        addMilliseconds(input.now, input.dispatchLeaseDurationMs),
        task.scheduler.shard,
      ),
    );
    this.tasks.set(updated.taskId, updated);

    return {
      kind: "acquired",
      lease: {
        expectedEpoch: updated.executionEpoch,
        expectedReason: updated.scheduler?.reason ?? task.scheduler.reason,
        expectedState: updated.state,
        expectedVersion: updated.scheduleVersion,
        taskId: updated.taskId,
      },
    };
  }

  public async checkpoint(
    input: CheckpointCommand<C>,
  ): Promise<FencedWriteResult<P, C, R>> {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input) || current.scheduler === undefined) {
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
    const current = this.tasks.get(input.taskId);
    if (current === undefined) {
      return { kind: "not-claimable", reason: "missing", task: undefined };
    }

    switch (current.state) {
      case "PENDING":
        return this.claimTask(current, input, "pending");
      case "RETRY_WAIT":
        if (timestampValue(current.nextAttemptAt) > timestampValue(input.now)) {
          return { kind: "not-claimable", reason: "retry-not-due", task: current };
        }
        return this.claimTask(current, input, "retry");
      case "RUNNING":
        if (timestampValue(current.leaseExpiresAt) > timestampValue(input.now)) {
          return { kind: "not-claimable", reason: "lease-active", task: current };
        }
        return this.claimTask(current, input, "expired-lease");
      case "FAILED":
      case "SUCCEEDED":
        return { kind: "not-claimable", reason: "terminal", task: current };
    }
  }

  public async clearSchedulerDescriptor(
    input: DispatchLease,
  ): Promise<SchedulerCleanupResult> {
    const current = this.tasks.get(input.taskId);
    if (
      current === undefined ||
      !isSchedulable(current) ||
      !hasScheduler(current) ||
      current.state !== input.expectedState ||
      current.executionEpoch !== input.expectedEpoch ||
      current.scheduleVersion !== input.expectedVersion ||
      current.scheduler.reason !== input.expectedReason
    ) {
      return { cleared: false };
    }

    const updated = withoutScheduler(current);
    this.tasks.set(updated.taskId, updated);
    return { cleared: true };
  }

  public async complete(
    input: CompleteCommand<R>,
  ): Promise<
    | { readonly kind: "applied"; readonly task: SucceededTask<P, R> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  > {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input) || current.scheduler === undefined) {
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

  public async create(task: PendingTask<P>): Promise<CreateTaskResult<P, R, C>> {
    const existing = this.tasks.get(task.taskId);
    if (existing !== undefined) {
      return { kind: "exists", task: existing };
    }

    this.tasks.set(task.taskId, task);
    return { kind: "created", task };
  }

  public async fail(input: FailCommand): Promise<FailResult<P, R, C>> {
    const current = this.tasks.get(input.taskId);
    if (!isFenced(current, input) || current.scheduler === undefined) {
      return { kind: "rejected", task: current };
    }

    const failureCount = current.failureCount + 1;
    if (input.retryable && failureCount < current.maxFailures) {
      const nextAttemptAt = addMilliseconds(input.now, input.retryDelayMs);
      const retry: RetryWaitingTask<P, C> = {
        ...baseOf(current),
        ...(current.checkpoint === undefined ? {} : { checkpoint: current.checkpoint }),
        failureCount,
        nextAttemptAt,
        scheduleVersion: nextVersion(current.scheduleVersion),
        scheduler: scheduleFor(
          current.taskId,
          "RETRY",
          nextAttemptAt,
          current.scheduler.shard,
        ),
        state: "RETRY_WAIT",
      };
      this.tasks.set(retry.taskId, retry);
      return { kind: "retry-scheduled", task: retry };
    }

    const failed: FailedTask<P> = {
      ...baseOf(current),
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
    if (!isFenced(current, input) || current.scheduler === undefined) {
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
        current.scheduler.shard,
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

  private claimTask(
    current: PendingTask<P> | RetryWaitingTask<P, C> | RunningTask<P, C>,
    input: ClaimInput,
    source: "expired-lease" | "pending" | "retry",
  ): Claimed<P, C> {
    const previousScheduler = current.scheduler;

    const nextExecutionEpoch = executionEpoch(epochValue(current.executionEpoch) + 1);
    const checkpoint = checkpointOf(current);
    const running: RunningTask<P, C> = {
      ...baseOf(current),
      ...(checkpoint === undefined ? {} : { checkpoint }),
      attempt: current.attempt + 1,
      executionEpoch: nextExecutionEpoch,
      leaseExpiresAt: addMilliseconds(input.now, input.leaseDurationMs),
      ownerId: input.workerId,
      recoveryCount: current.recoveryCount + (source === "expired-lease" ? 1 : 0),
      scheduleVersion: nextVersion(current.scheduleVersion),
      scheduler: scheduleFor(
        current.taskId,
        "LEASE_EXPIRY",
        addMilliseconds(input.now, input.leaseDurationMs),
        previousScheduler?.shard ?? input.schedulerShard,
      ),
      state: "RUNNING",
    };
    this.tasks.set(running.taskId, running);
    return { kind: "claimed", source, task: toClaimed(running) };
  }

  private isSchedulerEligible(task: Task<P, R, C>, now: Timestamp): boolean {
    if (!hasScheduler(task)) {
      return false;
    }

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
