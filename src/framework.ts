import {
  addMilliseconds,
  executionEpoch,
  normalizeThrownError,
  scheduleVersion,
  schedulerShard,
  timestamp,
  timestampValue,
  type ClaimedTask,
  type ExecutionContext,
  type PendingTask,
  type TaskDefinition,
  type TaskId,
  type TaskOutcome,
  type Timestamp,
  type WorkerId,
} from "./contracts.js";
import {
  calculateRetryDelayMs,
  schedulerShardFor,
  type Clock,
  type IdGenerator,
  type RandomSource,
  type WorkerFrameworkConfiguration,
} from "./config.js";
import type { MetricSink } from "./metrics.js";
import type { BatchWorkQueue, ReceivedWorkMessage, WorkQueue } from "./queue.js";
import type {
  CancelTaskResult,
  ClaimResult,
  DispatchLease,
  NotClaimable,
  SchedulerCandidate,
  TaskRepository,
} from "./repository.js";

export type FrameworkMetricName =
  | "ConditionalClaimRejected"
  | "DispatchCleanupFailed"
  | "DispatchAbandoned"
  | "DispatchFailed"
  | "DispatchPublished"
  | "LeaseLost"
  | "TaskCreated"
  | "TaskFailed"
  | "TaskCancelled"
  | "TaskRecycled"
  | "TaskRetryScheduled"
  | "TaskAbandoned"
  | "TaskSucceeded"
  /**
   * How long one ATTEMPT's handler ran, in milliseconds.
   *
   * Emitted for every attempt that reached a decision, whatever that decision was, with an
   * `Outcome` dimension. A retry that took four minutes to fail is exactly as interesting as a
   * success that took four minutes, and averaging only the successes hides the case where a
   * handler is slow BECAUSE it is about to give up.
   */
  | "TaskExecutionMilliseconds"
  /**
   * How long the whole job took, from the moment it was created to the moment it stopped, in
   * milliseconds.
   *
   * This is the number an SLO is written against, and it is not the one above. Execution
   * duration answers "is the handler slow"; this answers "how long did the person waiting
   * actually wait", and the difference between them is queue time plus every retry's backoff. A
   * transcode that fails twice and succeeds on the third attempt might run for three minutes and
   * take twenty.
   *
   * Emitted once per job, on the attempt that ends it. Absent for tasks created before the
   * framework recorded a creation time — see `createdAt`, which is optional for exactly that
   * reason.
   */
  | "TaskLatencyMilliseconds";

/**
 * Every `Outcome` this framework itself sets on a duration.
 *
 * Kept as data rather than inferred from the union, because the point is to survive a value the
 * type system did not stop — see `emitDuration`. Adding a new outcome means adding it here, which
 * is the intended amount of friction for something that costs money per distinct value.
 */
const KNOWN_OUTCOMES = new Set<string>([
  "abandoned",
  "failed",
  "lease-lost",
  "other",
  "retry",
  "succeeded",
]);

export interface FrameworkDependencies<P, R, C> {
  readonly clock: Clock;
  readonly configuration: WorkerFrameworkConfiguration;
  readonly idGenerator: IdGenerator;
  readonly metrics: MetricSink;
  readonly random: RandomSource;
  readonly repository: TaskRepository<P, R, C>;
  readonly taskDefinition: TaskDefinition<P, R, C>;
  readonly workerId: WorkerId;
  readonly workQueue: WorkQueue;
}

export interface CreateTaskRequest<P> {
  readonly payload: P;
  readonly taskId?: TaskId;
}

export interface InitialPublishResult {
  readonly cleanupApplied: boolean;
  readonly published: boolean;
}

/** The result for the task at the matching index of publishInitialBatch(). */
export interface InitialBatchPublishResult extends InitialPublishResult {
  readonly taskId: TaskId;
}

export interface EnqueueTaskResult<P, C = never> extends InitialPublishResult {
  readonly created: boolean;
  readonly task: PendingTask<P, C>;
}

export type RecycleFailedTaskResult<P, C> =
  | { readonly kind: "not-recycled" }
  | (InitialPublishResult & {
      readonly kind: "recycled";
      readonly task: PendingTask<P, C>;
    });

export interface ReconcileReport {
  /** Tasks given up on because the queue refused them for longer than the dispatch budget. */
  readonly abandoned: number;
  readonly acquired: number;
  readonly cleanupApplied: number;
  readonly notAcquired: number;
  readonly publishFailures: number;
  readonly published: number;
}

interface MutableReconcileReport {
  abandoned: number;
  acquired: number;
  cleanupApplied: number;
  notAcquired: number;
  publishFailures: number;
  published: number;
}

export type WorkerRunResult =
  | { readonly kind: "claim-not-available"; readonly reason: NotClaimable<unknown, unknown, unknown>["reason"] }
  | { readonly kind: "queue-delete-failed" }
  | { readonly kind: "lease-lost" }
  | { readonly kind: "succeeded" }
  | { readonly kind: "retry-scheduled" }
  | { readonly kind: "abandoned" }
  | { readonly kind: "failed" };

function cleanupFor<P>(
  task: PendingTask<P, unknown>,
): DispatchLease {
  if (task.scheduler === undefined || task.scheduler.reason !== "DISPATCH_WATCHDOG") {
    throw new TypeError("Initial publish requires a pending task watchdog descriptor");
  }

  return {
    expectedAt: task.scheduler.at,
    expectedEpoch: task.executionEpoch,
    expectedReason: task.scheduler.reason,
    expectedState: task.state,
    expectedShard: task.scheduler.shard,
    expectedVersion: task.scheduleVersion,
    taskId: task.taskId,
  };
}

function hasBatchPublishing(queue: WorkQueue): queue is BatchWorkQueue {
  return "publishBatch" in queue && typeof queue.publishBatch === "function";
}

export class WorkerFramework<P, R, C> {
  private readonly dimensions: Readonly<Record<string, string>>;

  public constructor(private readonly dependencies: FrameworkDependencies<P, R, C>) {
    if (dependencies.configuration.taskType !== dependencies.taskDefinition.taskType) {
      throw new TypeError("configuration.taskType must equal taskDefinition.taskType");
    }

    this.dimensions = { TaskType: String(dependencies.configuration.taskType) };
  }

  public async createTask(request: CreateTaskRequest<P>): Promise<PendingTask<P, C>> {
    return (await this.createOrGetTask(request)).task;
  }

  /**
   * Persists and publishes a task as one convenience operation.  A duplicate
   * task that was already published has no scheduler descriptor and is left
   * alone; a duplicate with its watchdog still present is safely republished.
   */
  public async enqueueTask(request: CreateTaskRequest<P>): Promise<EnqueueTaskResult<P, C>> {
    const created = await this.createOrGetTask(request);
    if (created.task.scheduler === undefined) {
      return {
        cleanupApplied: false,
        created: created.created,
        published: false,
        task: created.task,
      };
    }

    const publication = await this.publishInitial(created.task);
    return { ...publication, created: created.created, task: created.task };
  }

  /** Executes a task without acknowledging a queue message.  This is the
   * correct entry point for runtimes, such as Lambda event-source mappings,
   * that own acknowledgement outside the framework. */
  public async executeTask(taskId: TaskId): Promise<WorkerRunResult> {
    const claim = await this.claimTask(taskId);
    if (claim.kind === "not-claimable") {
      await this.emit("ConditionalClaimRejected", { Reason: claim.reason });
      return { kind: "claim-not-available", reason: claim.reason };
    }
    if (claim.kind === "recovery-limit-reached") {
      await this.emit("TaskFailed");
      // Terminal, so it gets a latency like any other ending. These are also, by construction,
      // the SLOWEST jobs in the system — reaching the recovery limit means the lease expired this
      // many times — so leaving them out would make the histogram omit its own worst tail and put
      // `SUM(TaskFailed)` permanently at odds with the latency sample count.
      await this.emitJobLatency(claim.task, "failed");
      return { kind: "failed" };
    }
    return this.executeClaim(claim.task);
  }

  private async createOrGetTask(
    request: CreateTaskRequest<P>,
  ): Promise<{ readonly created: boolean; readonly task: PendingTask<P, C> }> {
    const now = this.dependencies.clock.now();
    const taskId = request.taskId ?? this.dependencies.idGenerator.nextTaskId();
    const task: PendingTask<P, C> = {
      attempt: 0,
      createdAt: now,
      executionEpoch: executionEpoch(0),
      failureCount: 0,
      maxFailures: this.dependencies.configuration.maxFailures,
      payload: request.payload,
      recoveryCount: 0,
      scheduleVersion: scheduleVersion(1),
      scheduler: {
        at: addMilliseconds(
          now,
          this.dependencies.configuration.dispatchWatchdogTimeoutMs,
        ),
        reason: "DISPATCH_WATCHDOG",
        shard: schedulerShardFor(
          taskId,
          this.dependencies.configuration.schedulerShardCount,
        ),
      },
      state: "PENDING",
      taskId,
      taskType: this.dependencies.configuration.taskType,
    };
    const result = await this.dependencies.repository.create(task);

    if (result.kind === "created") {
      await this.emit("TaskCreated");
    }

    if (result.task.state !== "PENDING") {
      throw new Error("A duplicate task ID belongs to a non-pending task");
    }

    return { created: result.kind === "created", task: result.task };
  }

  public async publishInitial(task: PendingTask<P, C>): Promise<InitialPublishResult> {
    const cleanup = cleanupFor(task);

    try {
      await this.dependencies.workQueue.publish({ taskId: task.taskId });
    } catch (error) {
      await this.emit("DispatchFailed");
      throw error;
    }

    return this.cleanupPublishedInitial(cleanup);
  }

  /**
   * Publishes several freshly-created tasks efficiently when the configured
   * queue supports per-entry batch outcomes.  A queue acceptance is durable
   * success even if watchdog cleanup later fails: the sparse scheduler GSI
   * deliberately remains as a fenced recovery mechanism.
   */
  public async publishInitialBatch(
    tasks: readonly PendingTask<P, C>[],
  ): Promise<readonly InitialBatchPublishResult[]> {
    if (tasks.length === 0) {
      return [];
    }

    const entries = tasks.map((task) => ({ cleanup: cleanupFor(task), task }));
    if (!hasBatchPublishing(this.dependencies.workQueue)) {
      return Promise.all(
        entries.map(async ({ cleanup, task }) => {
          try {
            await this.dependencies.workQueue.publish({ taskId: task.taskId });
          } catch {
            await this.emit("DispatchFailed");
            return { cleanupApplied: false, published: false, taskId: task.taskId };
          }
          return this.withTaskId(task.taskId, this.cleanupPublishedInitial(cleanup));
        }),
      );
    }

    const outcomes = await this.dependencies.workQueue.publishBatch(
      entries.map(({ task }) => ({ taskId: task.taskId })),
    );
    if (outcomes.length !== tasks.length) {
      throw new Error("batch queue returned an outcome count different from its request");
    }

    return Promise.all(
      entries.map(async ({ cleanup, task }, index) => {
        const outcome = outcomes[index];
        if (outcome?.kind === "failed") {
          await this.emit("DispatchFailed");
          return { cleanupApplied: false, published: false, taskId: task.taskId };
        }
        if (outcome?.kind !== "published") {
          throw new Error("batch queue returned an invalid publication outcome");
        }
        return this.withTaskId(task.taskId, this.cleanupPublishedInitial(cleanup));
      }),
    );
  }

  private async withTaskId(
    taskId: TaskId,
    publication: Promise<InitialPublishResult>,
  ): Promise<InitialBatchPublishResult> {
    return { ...(await publication), taskId };
  }

  private async cleanupPublishedInitial(cleanup: DispatchLease): Promise<InitialPublishResult> {
    let cleanupApplied = false;
    try {
      const result = await this.dependencies.repository.clearSchedulerDescriptor(cleanup);
      cleanupApplied = result.cleared;
    } catch {
      await this.emit("DispatchCleanupFailed");
    }
    await this.emit("DispatchPublished");
    return { cleanupApplied, published: true };
  }

  /**
   * Explicit administrative lifecycle action: stop a task an operator no longer wants run.
   *
   * Terminal, and deliberately NOT a failure. A service's parked-task alarm counts FAILED, so
   * cancelling into that state would page whoever is on call about a decision an operator had just
   * made on purpose. It is not SUCCEEDED either, which would claim the work was done.
   *
   * Nothing is published: the point is that nothing runs this again.
   */
  public async cancelTask(
    taskId: TaskId,
    reason: string,
  ): Promise<CancelTaskResult<P, R, C>> {
    if (reason.trim().length === 0) {
      throw new TypeError("cancelTask requires a reason");
    }

    const cancelled = await this.dependencies.repository.cancel({
      now: this.dependencies.clock.now(),
      reason,
      taskId,
      taskType: this.dependencies.configuration.taskType,
    });

    if (cancelled.kind === "cancelled") {
      await this.emit("TaskCancelled");
    }

    return cancelled;
  }

  /**
   * Explicit administrative lifecycle action. It atomically resets only a
   * FAILED task, preserves its checkpoint, installs a new watchdog generation,
   * and then uses the normal safe publication/cleanup path.
   */
  public async recycleFailedTask(taskId: TaskId): Promise<RecycleFailedTaskResult<P, C>> {
    const now = this.dependencies.clock.now();
    const recycled = await this.dependencies.repository.recycleFailed({
      dispatchWatchdogTimeoutMs:
        this.dependencies.configuration.dispatchWatchdogTimeoutMs,
      now,
      schedulerShard: schedulerShardFor(
        taskId,
        this.dependencies.configuration.schedulerShardCount,
      ),
      taskId,
      taskType: this.dependencies.configuration.taskType,
    });
    if (recycled.kind === "not-recycled") {
      return recycled;
    }

    await this.emit("TaskRecycled");
    return {
      ...(await this.publishInitial(recycled.task)),
      kind: "recycled",
      task: recycled.task,
    };
  }

  public async reconcileOnce(limitPerShard = 100): Promise<ReconcileReport> {
    if (!Number.isSafeInteger(limitPerShard) || limitPerShard <= 0) {
      throw new TypeError("limitPerShard must be a positive safe integer");
    }

    const report = {
      acquired: 0,
      cleanupApplied: 0,
      notAcquired: 0,
      abandoned: 0,
      publishFailures: 0,
      published: 0,
    };
    const now = this.dependencies.clock.now();
    const dueCutoff = this.eligibilityCutoff(now);

    for (let shard = 0; shard < this.dependencies.configuration.schedulerShardCount; shard += 1) {
      for await (const candidate of this.dependencies.repository.listDue({
        limit: limitPerShard,
        now: dueCutoff,
        shard: schedulerShard(shard),
      })) {
        await this.reconcileCandidate(candidate, now, dueCutoff, report);
      }
    }

    return report;
  }

  public async runMessage(message: ReceivedWorkMessage): Promise<WorkerRunResult> {
    const claim = await this.claimTask(message.taskId);

    if (claim.kind === "not-claimable") {
      await this.deleteMessage(message);
      await this.emit("ConditionalClaimRejected", { Reason: claim.reason });
      return { kind: "claim-not-available", reason: claim.reason };
    }

    if (claim.kind === "recovery-limit-reached") {
      await this.deleteMessage(message);
      await this.emit("TaskFailed");
      await this.emitJobLatency(claim.task, "failed");
      return { kind: "failed" };
    }

    try {
      await this.dependencies.workQueue.delete(message.receipt);
    } catch {
      return { kind: "queue-delete-failed" };
    }

    return this.executeClaim(claim.task);
  }

  private async claimTask(taskId: TaskId): Promise<ClaimResult<P, R, C>> {
    const now = this.dependencies.clock.now();
    return this.dependencies.repository.claim({
      eligibilityCutoff: this.eligibilityCutoff(now),
      leaseDurationMs: this.dependencies.configuration.leaseDurationMs,
      maxRecoveries: this.dependencies.configuration.maxRecoveries,
      now,
      schedulerShard: schedulerShardFor(
        taskId,
        this.dependencies.configuration.schedulerShardCount,
      ),
      taskId,
      workerId: this.dependencies.workerId,
    });
  }

  private async deleteMessage(message: ReceivedWorkMessage): Promise<void> {
    await this.dependencies.workQueue.delete(message.receipt);
  }

  private async emit(
    name: FrameworkMetricName,
    extraDimensions: Readonly<Record<string, string>> = {},
  ): Promise<void> {
    try {
      await this.dependencies.metrics.emit({
        dimensions: { ...this.dimensions, ...extraDimensions },
        name,
        unit: "Count",
        value: 1,
      });
    } catch {
      // Metrics are observational and must never compromise task correctness.
    }
  }

  /**
   * Records a duration in milliseconds.
   *
   * Separate from `emit` because that one hard-codes `Count` and a value of 1, which is right for
   * every counter here and wrong for every measurement. Folding them together would mean a
   * counter call that forgot its value silently recording a duration of 1ms.
   *
   * Swallows its own failures for the same reason `emit` does: a metrics backend having a bad
   * afternoon must not be able to fail a task that has already done its work.
   */
  /**
   * Records how long a whole job took, on the attempt that ends it.
   *
   * Terminal outcomes ONLY — succeeded, failed, abandoned, and a retry that exhausted its budget.
   * NOT cancelled: `cancelTask` is an operator withdrawing work that was never going to run, and
   * timing how long it sat there before somebody changed their mind would mix a human's decision
   * into a measurement of the system. A retry is not the end of a
   * job, and counting one would report the job as finishing every time it fails, filling the
   * SLO's histogram with short times that no caller ever experienced. The job that retried for
   * twenty minutes should appear once, at twenty minutes.
   *
   * Silent when the task carries no `createdAt` — see the field, which is optional so that records
   * written before it existed still decode. A missing datapoint is the honest answer; the
   * alternative is inventing one from the current clock and reporting a long job as instant.
   */
  private async emitJobLatency(
    task: { readonly createdAt?: Timestamp },
    outcomeName: string,
  ): Promise<void> {
    if (task.createdAt === undefined) {
      return;
    }

    const elapsed = Number(this.dependencies.clock.now()) - Number(task.createdAt);
    await this.emitDuration("TaskLatencyMilliseconds", Math.max(0, elapsed), {
      Outcome: outcomeName,
    });
  }

  private async emitDuration(
    name: FrameworkMetricName,
    milliseconds: number,
    extraDimensions: Readonly<Record<string, string>> = {},
  ): Promise<void> {
    /**
     * The dimension VALUES are bounded here, not just the names.
     *
     * `Outcome` comes from `outcome.kind`, which TypeScript says is a closed union and JavaScript
     * does not. A consumer written in JS, or one that widened the type with a cast, can return
     * `{ kind: `failed-${videoId}` }` — and CloudWatch bills per unique dimension combination, so
     * that is one billed metric per video id from a library nobody audits. Unknown values are
     * folded into `other` rather than dropped: the datapoint is still true, and a spike in
     * `other` is a signal that somebody is returning something this framework does not define.
     */
    const outcome = extraDimensions.Outcome;
    const dimensions =
      outcome === undefined || KNOWN_OUTCOMES.has(outcome)
        ? extraDimensions
        : { ...extraDimensions, Outcome: "other" };

    try {
      await this.dependencies.metrics.emit({
        dimensions: { ...this.dimensions, ...dimensions },
        name,
        unit: "Milliseconds",
        value: milliseconds,
      });
    } catch {
      // Metrics are observational and must never compromise task correctness.
    }
  }

  private async executeClaim(task: ClaimedTask<P, C>): Promise<WorkerRunResult> {
    const abortController = new AbortController();
    let cancelLeaseDeadline = this.armLeaseDeadline(abortController, task.leaseExpiresAt);
    const context: ExecutionContext<P, C, R> = {
      abortSignal: abortController.signal,
      checkpoint: async (checkpoint) => {
        const now = this.dependencies.clock.now();
        const result = await this.dependencies.repository.checkpoint({
          checkpoint,
          epoch: task.executionEpoch,
          leaseValidityCutoff: this.leaseValidityCutoff(now),
          now,
          taskId: task.taskId,
          workerId: task.ownerId,
        });
        if (result.kind === "rejected") {
          abortController.abort();
          await this.emit("LeaseLost");
        } else {
          cancelLeaseDeadline();
          cancelLeaseDeadline = this.armLeaseDeadline(
            abortController,
            result.task.leaseExpiresAt,
          );
        }
        return result;
      },
      fencing: {
        epoch: task.executionEpoch,
        idempotencyKey: `${task.taskId}:${task.executionEpoch}`,
        taskId: task.taskId,
      },
      heartbeat: async () => {
        const now = this.dependencies.clock.now();
        const result = await this.dependencies.repository.heartbeat({
          epoch: task.executionEpoch,
          leaseDurationMs: this.dependencies.configuration.leaseDurationMs,
          leaseValidityCutoff: this.leaseValidityCutoff(now),
          now,
          schedulerShard: schedulerShardFor(
            task.taskId,
            this.dependencies.configuration.schedulerShardCount,
          ),
          taskId: task.taskId,
          workerId: task.ownerId,
        });
        if (result.kind === "rejected") {
          abortController.abort();
          await this.emit("LeaseLost");
        } else {
          cancelLeaseDeadline();
          cancelLeaseDeadline = this.armLeaseDeadline(
            abortController,
            result.task.leaseExpiresAt,
          );
        }
        return result;
      },
      task,
    };

    /**
     * Timed around the HANDLER only, and started after the claim.
     *
     * The claim is a conditional write that can lose a race, and a lost race is not the handler
     * being slow. Including it would put database contention into a number people read as "how
     * long does my job take", which is the reading this metric exists to make possible.
     */
    const startedAt = this.dependencies.clock.now();

    let outcome: TaskOutcome<R>;
    try {
      outcome = await this.dependencies.taskDefinition.handler(context);
    } catch (error) {
      outcome = { error: normalizeThrownError(error), kind: "retry" };
    } finally {
      cancelLeaseDeadline();
    }

    const executionMs = Math.max(0, Number(this.dependencies.clock.now()) - Number(startedAt));

    if (abortController.signal.aborted) {
      /**
       * A lost lease is still time the handler spent, and it is the single most useful duration
       * on the board: a worker that keeps losing its lease is usually a worker running longer
       * than the lease allows, and this is the number that says so.
       */
      await this.emitDuration("TaskExecutionMilliseconds", executionMs, {
        Outcome: "lease-lost",
      });
      return { kind: "lease-lost" };
    }

    await this.emitDuration("TaskExecutionMilliseconds", executionMs, {
      Outcome: outcome.kind,
    });

    return this.persistOutcome(task, outcome);
  }

  private async persistOutcome(
    task: ClaimedTask<P, C>,
    outcome: TaskOutcome<R>,
  ): Promise<WorkerRunResult> {
    const command = {
      epoch: task.executionEpoch,
      ...this.fencedTimes(),
      taskId: task.taskId,
      workerId: task.ownerId,
    };

    switch (outcome.kind) {
      case "succeeded": {
        const result = await this.dependencies.repository.complete({
          ...command,
          result: outcome.result,
        });
        if (result.kind === "rejected") {
          await this.emit("LeaseLost");
          return { kind: "lease-lost" };
        }
        await this.emit("TaskSucceeded");
        await this.emitJobLatency(task, "succeeded");
        return { kind: "succeeded" };
      }
      /**
       * Nothing to do, so nothing failed.
       *
       * Counted as its own thing rather than folded into TaskFailed: an alarm that watches
       * failures should not fire because a clip was deleted while its poster was queued, and an
       * operator reading the board should be able to tell "this broke" from "this became moot".
       */
      case "abandoned": {
        const result = await this.dependencies.repository.abandon({
          ...command,
          reason: outcome.reason,
        });
        if (result.kind === "rejected") {
          await this.emit("LeaseLost");
          return { kind: "lease-lost" };
        }
        await this.emit("TaskAbandoned");
        await this.emitJobLatency(task, "abandoned");
        return { kind: "abandoned" };
      }
      case "failed": {
        const result = await this.dependencies.repository.fail({
          ...command,
          error: outcome.error,
          retryDelayMs: 0,
          retryable: false,
          schedulerShard: task.scheduler.shard,
        });
        if (result.kind === "rejected") {
          await this.emit("LeaseLost");
          return { kind: "lease-lost" };
        }
        await this.emit("TaskFailed");
        await this.emitJobLatency(task, "failed");
        return { kind: "failed" };
      }
      case "retry": {
        const delay = calculateRetryDelayMs(
          task.failureCount + 1,
          this.dependencies.configuration,
          this.dependencies.random,
        );
        const result = await this.dependencies.repository.fail({
          ...command,
          error: outcome.error,
          retryDelayMs: delay,
          retryable: true,
          schedulerShard: task.scheduler.shard,
        });
        if (result.kind === "rejected") {
          await this.emit("LeaseLost");
          return { kind: "lease-lost" };
        }
        if (result.kind === "failed") {
          // Retries exhausted. This is the end of the job, so it is a terminal latency even
          // though the outcome that produced it asked for another attempt.
          await this.emit("TaskFailed");
          await this.emitJobLatency(task, "failed");
          return { kind: "failed" };
        }
        await this.emit("TaskRetryScheduled");
        return { kind: "retry-scheduled" };
      }
    }
  }

  private async reconcileCandidate(
    candidate: SchedulerCandidate<P, R, C>,
    now: Timestamp,
    dueCutoff: Timestamp,
    report: MutableReconcileReport,
  ): Promise<void> {
    const acquired = await this.dependencies.repository.acquireDispatchLease({
      candidate,
      dispatchLeaseDurationMs: this.dependencies.configuration.dispatchLeaseDurationMs,
      eligibilityCutoff: dueCutoff,
      now,
    });
    if (acquired.kind === "not-acquired") {
      report.notAcquired += 1;
      return;
    }

    report.acquired += 1;
    try {
      await this.dependencies.workQueue.publish({ taskId: acquired.lease.taskId });
    } catch {
      report.publishFailures += 1;
      await this.emit("DispatchFailed");
      await this.abandonUndispatchable(candidate, now, report);
      return;
    }

    report.published += 1;
    const cleared = await this.dependencies.repository.clearSchedulerDescriptor(
      acquired.lease,
    );
    if (cleared.cleared) {
      report.cleanupApplied += 1;
    }
    await this.emit("DispatchPublished");
  }

  /**
   * Gives up on a task that cannot be handed to the queue.
   *
   * Dispatch failures were bounded by nothing. The descriptor is left where it is, so it becomes
   * due again on the next pass, and the next — neither `maxFailures` nor `maxRecoveries` applies,
   * because no handler ever claimed it. A denied `sqs:SendMessage`, a deleted queue, a mistyped
   * URL or a KMS policy error billed a query, an update and a failed publish on every schedule,
   * forever (embedded-video#8).
   *
   * CANCELLED rather than FAILED. Failure is a statement about the work — this task's handler
   * never ran, and its payload may be perfectly good; what is broken is the transport, which is
   * the operator's problem and not this task's. Cancelling also stops it being retried by a
   * recycle, which failure would invite and which would fail in exactly the same way.
   *
   * `DispatchAbandoned` is emitted so this is alarmable. It should be rare enough that any of it
   * is worth a look: it means work was thrown away because the queue could not be reached for
   * hours, and the tasks behind it are gone.
   */
  private async abandonUndispatchable(
    candidate: SchedulerCandidate<P, R, C>,
    now: Timestamp,
    report: MutableReconcileReport,
  ): Promise<void> {
    const createdAt = candidate.task.createdAt;

    // No age, so no budget. These records predate `createdAt`, and discarding work for being old
    // enough to lack a timestamp would turn a cost control into an outage.
    if (createdAt === undefined) {
      return;
    }

    const age = timestampValue(now) - timestampValue(createdAt);
    if (age < this.dependencies.configuration.maxDispatchAgeMs) {
      return;
    }

    const cancelled = await this.dependencies.repository.cancel({
      now,
      reason:
        `undispatchable for ${Math.round(age / 1000)}s: the work queue refused every publish. ` +
        "Cancelled rather than retried forever; see DispatchAbandoned.",
      taskId: candidate.task.taskId,
      taskType: candidate.task.taskType,
    });

    if (cancelled.kind === "cancelled") {
      report.abandoned += 1;
      await this.emit("DispatchAbandoned");
    }
  }

  private eligibilityCutoff(now: Timestamp): Timestamp {
    return timestamp(
      Math.max(
        0,
        timestampValue(now) - this.dependencies.configuration.clockSkewAllowanceMs,
      ),
    );
  }

  private leaseValidityCutoff(now: Timestamp): Timestamp {
    return addMilliseconds(now, this.dependencies.configuration.clockSkewAllowanceMs);
  }

  private fencedTimes(): {
    readonly leaseValidityCutoff: Timestamp;
    readonly now: Timestamp;
  } {
    const now = this.dependencies.clock.now();
    return { leaseValidityCutoff: this.leaseValidityCutoff(now), now };
  }

  private armLeaseDeadline(
    abortController: AbortController,
    leaseExpiresAt: Timestamp,
  ): () => void {
    const delay =
      timestampValue(leaseExpiresAt) -
      this.dependencies.configuration.clockSkewAllowanceMs -
      timestampValue(this.dependencies.clock.now());
    if (delay <= 0) {
      abortController.abort();
      void this.emit("LeaseLost");
      return () => undefined;
    }

    const timer = setTimeout(() => {
      abortController.abort();
      void this.emit("LeaseLost");
    }, delay);
    timer.unref();
    return () => clearTimeout(timer);
  }
}
