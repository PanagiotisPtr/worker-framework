import { describe, expect, it, vi } from "vitest";

import {
  createWorkerFrameworkConfiguration,
  executionEpoch,
  hasScheduler,
  InMemoryTaskRepository,
  noopMetricSink,
  scheduleVersion,
  schedulerShard,
  taskId,
  taskType,
  timestamp,
  workerId,
  WorkerFramework,
  type Clock,
  type ClaimInput,
  type BatchPublishOutcome,
  type BatchWorkQueue,
  type CompleteCommand,
  type DispatchLeaseAcquireInput,
  type DispatchLeaseResult,
  type FailCommand,
  type FencedWriteResult,
  type HeartbeatCommand,
  type IdGenerator,
  type MetricEvent,
  type MetricSink,
  type PendingTask,
  type RandomSource,
  type ReceivedWorkMessage,
  type TaskDefinition,
  type WorkQueue,
} from "../src/index.js";

type Payload = { readonly value: string };
type Result = { readonly value: string };
type Checkpoint = { readonly step: number };

class MutableClock implements Clock {
  public current = timestamp(0);

  public readonly now = (): ReturnType<typeof timestamp> => this.current;
}

class RecordingQueue implements WorkQueue {
  public readonly deleted: ReceivedWorkMessage["receipt"][] = [];
  public readonly published: string[] = [];
  public deleteFailure = false;
  public publishFailure = false;

  public readonly delete = async (receipt: ReceivedWorkMessage["receipt"]): Promise<void> => {
    if (this.deleteFailure) {
      throw new Error("delete failed");
    }
    this.deleted.push(receipt);
  };

  public readonly publish = async ({ taskId: nextTaskId }: { readonly taskId: ReturnType<typeof taskId> }): Promise<void> => {
    if (this.publishFailure) {
      throw new Error("publish failed");
    }
    this.published.push(String(nextTaskId));
  };

  public async *receive(): AsyncIterable<ReceivedWorkMessage> {
    return;
  }
}

class BatchRecordingQueue extends RecordingQueue implements BatchWorkQueue {
  public batchFailure = false;
  public batchOutcomes: readonly BatchPublishOutcome[] = [];
  public readonly batches: string[][] = [];

  public readonly publishBatch = async (
    notifications: readonly { readonly taskId: ReturnType<typeof taskId> }[],
  ): Promise<readonly BatchPublishOutcome[]> => {
    if (this.batchFailure) {
      throw new Error("batch publish failed");
    }
    this.batches.push(notifications.map((notification) => String(notification.taskId)));
    return this.batchOutcomes.length === 0
      ? notifications.map(() => ({ kind: "published" as const }))
      : this.batchOutcomes;
  };
}

class RecordingMetrics implements MetricSink {
  public closed = false;
  public events: MetricEvent[] = [];
  public failure = false;

  public readonly close = async (): Promise<void> => {
    this.closed = true;
  };

  public readonly emit = async (event: MetricEvent): Promise<void> => {
    if (this.failure) {
      throw new Error("metric failure");
    }
    this.events.push(event);
  };

  public readonly flush = async (): Promise<void> => undefined;
}

class CompletionRejectingRepository extends InMemoryTaskRepository<
  Payload,
  Result,
  Checkpoint
> {
  public override async complete(input: CompleteCommand<Result>) {
    return { kind: "rejected" as const, task: await this.get(input.taskId) };
  }
}

class ContextWriteRejectingRepository extends InMemoryTaskRepository<
  Payload,
  Result,
  Checkpoint
> {
  public override async checkpoint(input: import("../src/index.js").CheckpointCommand<Checkpoint>): Promise<FencedWriteResult<Payload, Checkpoint, Result>> {
    return { kind: "rejected", task: await this.get(input.taskId) };
  }

  public override async heartbeat(input: HeartbeatCommand): Promise<FencedWriteResult<Payload, Checkpoint, Result>> {
    return { kind: "rejected", task: await this.get(input.taskId) };
  }
}

class OutcomeRejectingRepository extends InMemoryTaskRepository<Payload, Result, Checkpoint> {
  public override async fail(input: FailCommand) {
    return { kind: "rejected" as const, task: await this.get(input.taskId) };
  }
}

class NotAcquiringRepository extends InMemoryTaskRepository<Payload, Result, Checkpoint> {
  public override async acquireDispatchLease(
    _input: DispatchLeaseAcquireInput<Payload, Result, Checkpoint>,
  ): Promise<DispatchLeaseResult<Payload, Result, Checkpoint>> {
    return { kind: "not-acquired" };
  }
}

class CleanupFailingRepository extends InMemoryTaskRepository<Payload, Result, Checkpoint> {
  public override async clearSchedulerDescriptor(
    _input: import("../src/index.js").DispatchLease,
  ): Promise<import("../src/index.js").SchedulerCleanupResult<Payload, Result, Checkpoint>> {
    throw new Error("cleanup unavailable");
  }
}

class PostClaimHookRepository extends InMemoryTaskRepository<Payload, Result, Checkpoint> {
  public afterClaim: () => void = () => undefined;

  public override async claim(input: ClaimInput) {
    const result = await super.claim(input);
    this.afterClaim();
    return result;
  }
}

const configuration = createWorkerFrameworkConfiguration({
  clockSkewAllowanceMs: 0,
  dispatchLeaseDurationMs: 5,
  dispatchWatchdogTimeoutMs: 5,
  leaseDurationMs: 10,
  maxFailures: 2,
  maxRecoveries: 2,
  maxRetryDelayMs: 100,
  queueUrl: "https://sqs.example.test/queue",
  retryBaseDelayMs: 10,
  schedulerIndexName: "scheduler",
  schedulerShardCount: 1,
  tableName: "tasks",
  taskType: "email",
});

const idGenerator: IdGenerator = {
  nextTaskId: () => taskId("generated-task"),
};
const random: RandomSource = { next: () => 0 };

function definition(
  handler: TaskDefinition<Payload, Result, Checkpoint>["handler"],
): TaskDefinition<Payload, Result, Checkpoint> {
  return {
    handler,
    payloadCodec: {
      decode: () => ({ ok: false, error: "not used" }),
      encode: () => ({ value: "encoded" }),
    },
    resultCodec: {
      decode: () => ({ ok: false, error: "not used" }),
      encode: () => ({ value: "encoded" }),
    },
    taskType: taskType("email"),
  };
}

function framework(
  handler: TaskDefinition<Payload, Result, Checkpoint>["handler"],
  dependencies: Partial<{
    readonly metrics: MetricSink;
    readonly queue: RecordingQueue;
    readonly repository: InMemoryTaskRepository<Payload, Result, Checkpoint>;
  }> = {},
): {
  readonly clock: MutableClock;
  readonly metrics: MetricSink;
  readonly queue: RecordingQueue;
  readonly repository: InMemoryTaskRepository<Payload, Result, Checkpoint>;
  readonly service: WorkerFramework<Payload, Result, Checkpoint>;
} {
  const clock = new MutableClock();
  const repository =
    dependencies.repository ?? new InMemoryTaskRepository<Payload, Result, Checkpoint>();
  const queue = dependencies.queue ?? new RecordingQueue();
  const metrics = dependencies.metrics ?? new RecordingMetrics();
  return {
    clock,
    metrics,
    queue,
    repository,
    service: new WorkerFramework({
      clock,
      configuration,
      idGenerator,
      metrics,
      random,
      repository,
      taskDefinition: definition(handler),
      workQueue: queue,
      workerId: workerId("worker"),
    }),
  };
}

const message = (id = "generated-task"): ReceivedWorkMessage => ({
  receipt: "receipt" as ReceivedWorkMessage["receipt"],
  taskId: taskId(id),
});

describe("WorkerFramework", () => {
  it("creates and initially publishes a task with safe conditional cleanup", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const created = await subject.service.createTask({ payload: { value: "work" } });
    expect(created.scheduler?.reason).toBe("DISPATCH_WATCHDOG");
    const published = await subject.service.publishInitial(created);
    expect(published).toEqual({ cleanupApplied: true, published: true });
    expect(subject.queue.published).toEqual(["generated-task"]);
    const stored = await subject.repository.get(created.taskId);
    expect(stored === undefined ? undefined : hasScheduler(stored)).toBe(false);
  });

  it("enqueues safely in one call and keeps duplicate publication idempotent", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const first = await subject.service.enqueueTask({ payload: { value: "work" } });
    expect(first).toMatchObject({
      cleanupApplied: true,
      created: true,
      published: true,
    });
    expect(subject.queue.published).toEqual(["generated-task"]);

    const duplicate = await subject.service.enqueueTask({ payload: { value: "work" } });
    expect(duplicate).toMatchObject({
      cleanupApplied: false,
      created: false,
      published: false,
    });
    expect(subject.queue.published).toEqual(["generated-task"]);

    const unpublished = await subject.service.createTask({
      payload: { value: "unpublished" },
      taskId: taskId("unpublished"),
    });
    const republished = await subject.service.enqueueTask({
      payload: { value: "unpublished" },
      taskId: unpublished.taskId,
    });
    expect(republished).toMatchObject({ created: false, published: true });
    expect(subject.queue.published).toEqual(["generated-task", "unpublished"]);
  });

  it("does not let metric errors or publisher failures violate task state", async () => {
    const queue = new RecordingQueue();
    queue.publishFailure = true;
    const metrics = new RecordingMetrics();
    metrics.failure = true;
    const subject = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { metrics, queue },
    );
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await expect(subject.service.publishInitial(created)).rejects.toThrow("publish failed");
    const stored = await subject.repository.get(created.taskId);
    expect(stored === undefined ? undefined : hasScheduler(stored)).toBe(true);
  });

  it("batch-publishes initial tasks with per-entry outcomes and watchdog recovery", async () => {
    const queue = new BatchRecordingQueue();
    const subject = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { queue },
    );
    await expect(subject.service.publishInitialBatch([])).resolves.toEqual([]);

    const first = await subject.service.createTask({ payload: { value: "one" }, taskId: taskId("one") });
    const second = await subject.service.createTask({ payload: { value: "two" }, taskId: taskId("two") });
    queue.batchOutcomes = [{ kind: "published" }, { kind: "failed" }];
    await expect(subject.service.publishInitialBatch([first, second])).resolves.toEqual([
      { cleanupApplied: true, published: true, taskId: taskId("one") },
      { cleanupApplied: false, published: false, taskId: taskId("two") },
    ]);
    expect(queue.batches).toEqual([["one", "two"]]);
    expect(hasScheduler((await subject.repository.get(taskId("one")))!)).toBe(false);
    expect(hasScheduler((await subject.repository.get(taskId("two")))!)).toBe(true);

    queue.batchOutcomes = [{ kind: "published" }];
    await expect(subject.service.publishInitialBatch([second, second])).rejects.toThrow("outcome count");

    queue.batchOutcomes = [{ kind: "not-a-result" }, { kind: "published" }] as unknown as readonly BatchPublishOutcome[];
    await expect(subject.service.publishInitialBatch([second, second])).rejects.toThrow("invalid publication");

    queue.batchFailure = true;
    await expect(subject.service.publishInitialBatch([second])).rejects.toThrow("batch publish failed");

    const fallback = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const fallbackTask = await fallback.service.createTask({ payload: { value: "fallback" } });
    await expect(fallback.service.publishInitialBatch([fallbackTask])).resolves.toEqual([
      { cleanupApplied: true, published: true, taskId: fallbackTask.taskId },
    ]);
    const failedFallback = await fallback.service.createTask({
      payload: { value: "failed" },
      taskId: taskId("failed-fallback"),
    });
    fallback.queue.publishFailure = true;
    await expect(fallback.service.publishInitialBatch([failedFallback])).resolves.toEqual([
      { cleanupApplied: false, published: false, taskId: failedFallback.taskId },
    ]);

    const cleanupFailure = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { repository: new CleanupFailingRepository() },
    );
    const cleanupTask = await cleanupFailure.service.createTask({ payload: { value: "cleanup" } });
    await expect(cleanupFailure.service.publishInitial(cleanupTask)).resolves.toEqual({
      cleanupApplied: false,
      published: true,
    });
    expect((cleanupFailure.metrics as RecordingMetrics).events.map((event) => event.name)).toContain(
      "DispatchCleanupFailed",
    );
  });

  it("reconciles due descriptors across shards and handles publish failures", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    await subject.service.createTask({ payload: { value: "work" } });
    subject.clock.current = timestamp(5);
    expect(await subject.service.reconcileOnce()).toEqual({
      abandoned: 0,
      acquired: 1,
      cleanupApplied: 1,
      notAcquired: 0,
      publishFailures: 0,
      published: 1,
    });

    const failingQueue = new RecordingQueue();
    failingQueue.publishFailure = true;
    const failing = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { queue: failingQueue },
    );
    await failing.service.createTask({ payload: { value: "work" } });
    failing.clock.current = timestamp(5);
    expect(await failing.service.reconcileOnce()).toMatchObject({
      acquired: 1,
      publishFailures: 1,
      published: 0,
    });
    await expect(failing.service.reconcileOnce(0)).rejects.toThrow(TypeError);
  });

  it("runs successful handlers and exposes fenced checkpoint/heartbeat helpers", async () => {
    const subject = framework(async (context) => {
      expect((await context.checkpoint({ step: 1 })).kind).toBe("applied");
      expect((await context.heartbeat()).kind).toBe("applied");
      return { kind: "succeeded", result: { value: context.task.payload.value } };
    });
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);
    expect(await subject.service.runMessage(message())).toEqual({ kind: "succeeded" });
    expect((await subject.repository.get(taskId("generated-task")))?.state).toBe("SUCCEEDED");
  });

  it("aborts at the lease deadline and re-arms the deadline after a heartbeat", async () => {
    vi.useFakeTimers();
    try {
      let context: Parameters<TaskDefinition<Payload, Result, Checkpoint>["handler"]>[0] | undefined;
      let release: (() => void) | undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const subject = framework(async (nextContext) => {
        context = nextContext;
        await gate;
        return { kind: "succeeded", result: { value: "done" } };
      });
      const created = await subject.service.createTask({ payload: { value: "work" } });
      await subject.service.publishInitial(created);

      const execution = subject.service.runMessage(message());
      await vi.advanceTimersByTimeAsync(0);
      expect(context).toBeDefined();

      subject.clock.current = timestamp(5);
      await vi.advanceTimersByTimeAsync(5);
      expect((await context!.heartbeat()).kind).toBe("applied");

      subject.clock.current = timestamp(11);
      await vi.advanceTimersByTimeAsync(6);
      expect(context!.abortSignal.aborted).toBe(false);

      subject.clock.current = timestamp(15);
      await vi.advanceTimersByTimeAsync(4);
      expect(context!.abortSignal.aborted).toBe(true);
      release!();
      await expect(execution).resolves.toEqual({ kind: "lease-lost" });
    } finally {
      vi.useRealTimers();
    }
  });

  it("starts an already-expired claim with an aborted signal", async () => {
    const repository = new PostClaimHookRepository();
    let handlerSawAbort = false;
    const subject = framework(
      async (context) => {
        handlerSawAbort = context.abortSignal.aborted;
        return { kind: "succeeded", result: { value: "done" } };
      },
      { repository },
    );
    repository.afterClaim = () => {
      subject.clock.current = timestamp(configuration.leaseDurationMs);
    };
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);

    await expect(subject.service.runMessage(message())).resolves.toEqual({ kind: "lease-lost" });
    expect(handlerSawAbort).toBe(true);
  });

  it("executes a claimed task without owning queue acknowledgement", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);

    await expect(subject.service.executeTask(created.taskId)).resolves.toEqual({ kind: "succeeded" });
    expect(subject.queue.deleted).toEqual([]);
    await expect(subject.service.executeTask(created.taskId)).resolves.toEqual({
      kind: "claim-not-available",
      reason: "terminal",
    });
  });

  it("deletes messages for non-claimable work and reports deletion failure after a claim", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);
    await subject.service.runMessage(message());
    expect(await subject.service.runMessage(message())).toEqual({
      kind: "claim-not-available",
      reason: "terminal",
    });

    const queue = new RecordingQueue();
    queue.deleteFailure = true;
    const blocked = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { queue },
    );
    const blockedTask = await blocked.service.createTask({ payload: { value: "work" } });
    await expect(blocked.service.runMessage(message(String(blockedTask.taskId)))).resolves.toEqual({
      kind: "queue-delete-failed",
    });
  });

  it("persists retryable, non-retryable, thrown, and lease-lost outcomes", async () => {
    const retry = framework(async () => ({
      error: { code: "retry", message: "retry" },
      kind: "retry",
    }));
    const retryTask = await retry.service.createTask({ payload: { value: "work" } });
    await retry.service.publishInitial(retryTask);
    expect(await retry.service.runMessage(message())).toEqual({ kind: "retry-scheduled" });
    retry.clock.current = timestamp(10);
    expect(await retry.service.runMessage(message())).toEqual({ kind: "failed" });

    const failure = framework(async () => ({
      error: { code: "failed", message: "failed" },
      kind: "failed",
    }));
    const failureTask = await failure.service.createTask({ payload: { value: "work" } });
    await failure.service.publishInitial(failureTask);
    expect(await failure.service.runMessage(message())).toEqual({ kind: "failed" });

    const thrown = framework(async () => {
      throw new Error("handler boom");
    });
    const thrownTask = await thrown.service.createTask({ payload: { value: "work" } });
    await thrown.service.publishInitial(thrownTask);
    expect(await thrown.service.runMessage(message())).toEqual({ kind: "retry-scheduled" });

    const staleRepository = new CompletionRejectingRepository();
    const staleWorker = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { repository: staleRepository },
    );
    const staleTask = await staleWorker.service.createTask({ payload: { value: "work" } });
    await staleWorker.service.publishInitial(staleTask);
    expect(await staleWorker.service.runMessage(message())).toEqual({
      kind: "lease-lost",
    });
  });

  it("recycles FAILED work through the admin path and resumes its checkpoint", async () => {
    let calls = 0;
    const subject = framework(async (context) => {
      calls += 1;
      if (calls === 1) {
        expect((await context.checkpoint({ step: 7 })).kind).toBe("applied");
        return {
          error: { code: "MANUAL_REVIEW", message: "operator must recycle" },
          kind: "failed",
        };
      }
      expect(context.task.checkpoint).toEqual({ step: 7 });
      expect(context.task.failureCount).toBe(0);
      expect(context.task.recoveryCount).toBe(0);
      return { kind: "succeeded", result: { value: "resumed" } };
    });
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);
    await expect(subject.service.runMessage(message())).resolves.toEqual({ kind: "failed" });
    await expect(subject.repository.get(created.taskId)).resolves.toMatchObject({
      checkpoint: { step: 7 },
      state: "FAILED",
    });

    await expect(subject.service.recycleFailedTask(created.taskId)).resolves.toMatchObject({
      cleanupApplied: true,
      kind: "recycled",
      published: true,
      task: { checkpoint: { step: 7 }, state: "PENDING" },
    });
    await expect(subject.service.runMessage(message())).resolves.toEqual({ kind: "succeeded" });
    await expect(subject.service.recycleFailedTask(created.taskId)).resolves.toEqual({
      kind: "not-recycled",
    });
    expect(calls).toBe(2);
    expect((subject.metrics as RecordingMetrics).events.map((event) => event.name)).toContain(
      "TaskRecycled",
    );
  });

  it("terminates exhausted crash recovery without running application code", async () => {
    let handlerCalls = 0;
    const expired = {
      attempt: 3,
      executionEpoch: executionEpoch(3),
      failureCount: 0,
      leaseExpiresAt: timestamp(0),
      maxFailures: 2,
      ownerId: workerId("old-worker"),
      payload: { value: "work" },
      recoveryCount: 2,
      scheduleVersion: scheduleVersion(4),
      scheduler: {
        at: timestamp(0),
        reason: "LEASE_EXPIRY" as const,
        shard: schedulerShard(0),
      },
      state: "RUNNING" as const,
      taskId: taskId("generated-task"),
      taskType: taskType("email"),
    };
    const direct = framework(
      async () => {
        handlerCalls += 1;
        return { kind: "succeeded", result: { value: "done" } };
      },
      { repository: new InMemoryTaskRepository([expired]) },
    );
    await expect(direct.service.executeTask(expired.taskId)).resolves.toEqual({ kind: "failed" });

    const polled = framework(
      async () => {
        handlerCalls += 1;
        return { kind: "succeeded", result: { value: "done" } };
      },
      { repository: new InMemoryTaskRepository([expired]) },
    );
    await expect(polled.service.runMessage(message())).resolves.toEqual({ kind: "failed" });
    expect(polled.queue.deleted).toEqual(["receipt"]);
    expect(handlerCalls).toBe(0);
  });

  it("rejects mismatched task types and duplicate IDs that no longer identify pending work", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([
      {
        attempt: 1,
        executionEpoch: executionEpoch(1),
        failureCount: 0,
        maxFailures: 2,
        payload: { value: "work" },
        recoveryCount: 0,
        result: { value: "done" },
        scheduleVersion: scheduleVersion(2),
        state: "SUCCEEDED",
        taskId: taskId("generated-task"),
        taskType: taskType("email"),
      },
    ]);
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      repository,
    });
    await expect(subject.service.createTask({ payload: { value: "work" } })).rejects.toThrow(
      "non-pending",
    );

    expect(
      () =>
        new WorkerFramework({
          clock: { now: () => timestamp(0) },
          configuration,
          idGenerator,
          metrics: noopMetricSink,
          random,
          repository: new InMemoryTaskRepository<Payload, Result, Checkpoint>(),
          taskDefinition: { ...definition(async () => ({ kind: "succeeded", result: { value: "x" } })), taskType: taskType("other") },
          workQueue: new RecordingQueue(),
          workerId: workerId("worker"),
        }),
    ).toThrow("configuration.taskType");
  });

  it("treats rejected context writes and rejected outcome writes as lease loss", async () => {
    let checkpointAborted = false;
    const checkpoint = framework(
      async (context) => {
        expect((await context.checkpoint({ step: 1 })).kind).toBe("rejected");
        checkpointAborted = context.abortSignal.aborted;
        return { kind: "succeeded", result: { value: "done" } };
      },
      { repository: new ContextWriteRejectingRepository() },
    );
    const checkpointTask = await checkpoint.service.createTask({ payload: { value: "work" } });
    await checkpoint.service.publishInitial(checkpointTask);
    await expect(checkpoint.service.runMessage(message())).resolves.toEqual({ kind: "lease-lost" });
    expect(checkpointAborted).toBe(true);

    let heartbeatAborted = false;
    const heartbeat = framework(
      async (context) => {
        expect((await context.heartbeat()).kind).toBe("rejected");
        heartbeatAborted = context.abortSignal.aborted;
        return { kind: "succeeded", result: { value: "done" } };
      },
      { repository: new ContextWriteRejectingRepository() },
    );
    const heartbeatTask = await heartbeat.service.createTask({ payload: { value: "work" } });
    await heartbeat.service.publishInitial(heartbeatTask);
    await expect(heartbeat.service.runMessage(message())).resolves.toEqual({ kind: "lease-lost" });
    expect(heartbeatAborted).toBe(true);

    const rejectedFailure = framework(
      async () => ({ error: { code: "no", message: "no" }, kind: "failed" }),
      { repository: new OutcomeRejectingRepository() },
    );
    const failureTask = await rejectedFailure.service.createTask({ payload: { value: "work" } });
    await rejectedFailure.service.publishInitial(failureTask);
    await expect(rejectedFailure.service.runMessage(message())).resolves.toEqual({ kind: "lease-lost" });

    const rejectedRetry = framework(
      async () => ({ error: { code: "no", message: "no" }, kind: "retry" }),
      { repository: new OutcomeRejectingRepository() },
    );
    const retryTask = await rejectedRetry.service.createTask({ payload: { value: "work" } });
    await rejectedRetry.service.publishInitial(retryTask);
    await expect(rejectedRetry.service.runMessage(message())).resolves.toEqual({ kind: "lease-lost" });
  });

  it("reports scheduler candidates that another reconciler has already leased", async () => {
    const subject = framework(
      async () => ({ kind: "succeeded", result: { value: "done" } }),
      { repository: new NotAcquiringRepository() },
    );
    await subject.service.createTask({ payload: { value: "work" } });
    subject.clock.current = timestamp(5);
    await expect(subject.service.reconcileOnce()).resolves.toMatchObject({
      acquired: 0,
      notAcquired: 1,
      published: 0,
    });
  });

  it("rejects an initial publication without its watchdog descriptor", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const created = await subject.service.createTask({ payload: { value: "work" } });
    const { scheduler: _scheduler, ...withoutScheduler } = created;
    await expect(subject.service.publishInitial(withoutScheduler)).rejects.toThrow("watchdog");
  });
});

describe("cancelling", () => {
  it("stops a task terminally, counts it apart from a failure, and keeps the checkpoint", async () => {
    const subject = framework(async (context) => {
      expect((await context.checkpoint({ step: 3 })).kind).toBe("applied");
      return { kind: "succeeded", result: { value: "done" } };
    });

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);

    const cancelled = await subject.service.cancelTask(created.taskId, "queued by mistake");

    expect(cancelled).toMatchObject({
      kind: "cancelled",
      task: { state: "CANCELLED", cancelledReason: "queued by mistake" },
    });

    // Counted as its own thing. A service's parked-task alarm counts FAILED, so cancelling into
    // that state would page whoever is on call about a decision an operator just made on purpose.
    const events = (subject.metrics as RecordingMetrics).events.map((event) => event.name);
    expect(events).toContain("TaskCancelled");
    expect(events).not.toContain("TaskFailed");

    // Nothing runs it again — the message that was already on the queue finds it terminal.
    await expect(subject.service.runMessage(message())).resolves.not.toEqual({ kind: "succeeded" });
  });

  it("refuses a task that has already finished, and says so rather than throwing", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);
    await expect(subject.service.runMessage(message())).resolves.toEqual({ kind: "succeeded" });

    await expect(subject.service.cancelTask(created.taskId, "too late")).resolves.toEqual({
      kind: "not-cancelled",
      state: "SUCCEEDED",
    });
  });

  it("requires a reason", async () => {
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }));
    const created = await subject.service.createTask({ payload: { value: "work" } });

    // A cancelled task found months later has to say why somebody stopped it.
    await expect(subject.service.cancelTask(created.taskId, "   ")).rejects.toThrow("reason");
  });
});

describe("abandoning", () => {
  /**
   * The case this exists for: the work's SUBJECT is gone. A poster whose clip was deleted, a
   * transcode whose source was destroyed. Nothing went wrong and no attempt could go better.
   */
  it("retires the task into CANCELLED and does not count it as a failure", async () => {
    const subject = framework(async () => ({
      kind: "abandoned",
      reason: "source object no longer exists",
    }));

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);

    await expect(subject.service.runMessage(message())).resolves.toEqual({ kind: "abandoned" });

    const stored = await subject.repository.get(created.taskId);
    expect(stored).toMatchObject({
      state: "CANCELLED",
      cancelledReason: "source object no longer exists",
    });

    // The whole point. Reported as `failed` this would park with an error that reads like a fault
    // and trip every alarm that counts failures — for a clip somebody deleted on purpose.
    const events = (subject.metrics as RecordingMetrics).events.map((event) => event.name);
    expect(events).toContain("TaskAbandoned");
    expect(events).not.toContain("TaskFailed");
  });

  it("spends no retries, because there is no attempt that could go better", async () => {
    let attempts = 0;
    const subject = framework(async () => {
      attempts += 1;
      return { kind: "abandoned", reason: "gone" };
    });

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);
    await subject.service.runMessage(message());

    // Reported as `retry` this would re-prove the same absence until the budget ran out — eight
    // ffmpeg invocations for a poster, twenty-five for a transcode.
    expect(attempts).toBe(1);
    await expect(subject.service.runMessage(message())).resolves.not.toEqual({ kind: "abandoned" });
  });

  it("keeps the checkpoint, so the decision can be undone", async () => {
    const subject = framework(async (context) => {
      expect((await context.checkpoint({ step: 3 })).kind).toBe("applied");
      return { kind: "abandoned", reason: "gone" };
    });

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);
    await subject.service.runMessage(message());

    expect(await subject.repository.get(created.taskId)).toMatchObject({
      checkpoint: { step: 3 },
      state: "CANCELLED",
    });
  });

  it("is refused when the lease has moved on, rather than retiring another worker's task", async () => {
    const subject = framework(async (context) => {
      // Somebody else takes the task over mid-flight; this worker's write must not land.
      await subject.repository.cancel({
        now: context.task.leaseExpiresAt,
        reason: "taken over",
        taskId: context.task.taskId,
        taskType: context.task.taskType,
      });
      return { kind: "abandoned", reason: "gone" };
    });

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.publishInitial(created);

    await expect(subject.service.runMessage(message())).resolves.toEqual({ kind: "lease-lost" });
  });
});

/**
 * Latency metrics.
 *
 * Issue #10 asked for "how long a job takes to run", to write SLOs against. That is two numbers,
 * not one, and conflating them is the mistake these tests exist to prevent: execution duration
 * says whether the HANDLER is slow, while job latency says how long the person waiting actually
 * waited. The difference between them is queue time plus every retry's backoff.
 */
describe("latency metrics", () => {
  const durations = (metrics: RecordingMetrics, name: string): MetricEvent[] =>
    metrics.events.filter((event) => event.name === name);

  it("records how long the handler ran, tagged with what it decided", async () => {
    const metrics = new RecordingMetrics();
    const subject = framework(
      async () => {
        // The handler takes time. Without advancing the clock every duration here is zero, and a
        // test that only counts events passes just as happily against an implementation that
        // records nothing but zeroes.
        subject.clock.current = timestamp(Number(subject.clock.current) + 4);
        return { kind: "succeeded", result: { value: "done" } };
      },
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.executeTask(created.taskId);

    const execution = durations(metrics, "TaskExecutionMilliseconds");
    expect(execution).toHaveLength(1);
    expect(execution[0]?.unit).toBe("Milliseconds");
    expect(execution[0]?.dimensions?.Outcome).toBe("succeeded");
    expect(execution[0]?.value).toBe(4);
  });

  /**
   * The claim the whole feature rests on: latency is bigger than execution, and the difference is
   * the wait.
   *
   * A test that asserts only shape cannot tell these two numbers apart, which is the one mistake
   * this feature can make that nobody would notice — the chart would look plausible and the SLO
   * would be written against the wrong quantity.
   */
  it("counts the waiting as well as the running", async () => {
    const metrics = new RecordingMetrics();
    const subject = framework(
      async () => {
        subject.clock.current = timestamp(Number(subject.clock.current) + 3);
        return { kind: "succeeded", result: { value: "done" } };
      },
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });

    // Time sitting in the queue before anything picked it up. Small numbers because the test
    // lease is 10ms — a handler that outruns its lease loses it, and this test is about the
    // arithmetic rather than about fencing.
    subject.clock.current = timestamp(Number(subject.clock.current) + 5);
    await subject.service.executeTask(created.taskId);

    const latency = durations(metrics, "TaskLatencyMilliseconds");
    const execution = durations(metrics, "TaskExecutionMilliseconds");

    expect(execution[0]?.value).toBe(3);
    // 5ms queued + 3ms running. NOT 3 — that is what a metric measuring the wrong thing reports,
    // and the two are indistinguishable to any assertion that only counts events.
    expect(latency[0]?.value).toBe(8);
    expect(latency[0]?.unit).toBe("Milliseconds");
    expect(latency[0]?.dimensions?.Outcome).toBe("succeeded");
  });

  /**
   * The distinction the whole feature rests on.
   *
   * A retry is not the end of a job. Emitting job latency on one would report the job as
   * finishing every time it fails, filling an SLO's histogram with short times nobody
   * experienced — and the job that eventually took twenty minutes would never appear at twenty
   * minutes at all.
   */
  it("does not report a job as finished when it is only retrying", async () => {
    const metrics = new RecordingMetrics();
    const subject = framework(
      async () => ({ error: { code: "retry", message: "not yet" }, kind: "retry" }),
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.executeTask(created.taskId);

    expect(durations(metrics, "TaskLatencyMilliseconds")).toHaveLength(0);
    // The attempt still took time, and that is still worth knowing.
    expect(durations(metrics, "TaskExecutionMilliseconds")).toHaveLength(1);
    expect(
      durations(metrics, "TaskExecutionMilliseconds")[0]?.dimensions?.Outcome,
    ).toBe("retry");
  });

  it("reports latency for a job that ends in failure, not only success", async () => {
    const metrics = new RecordingMetrics();
    const subject = framework(
      async () => ({ error: { code: "failed", message: "broken" }, kind: "failed" }),
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.executeTask(created.taskId);

    const latency = durations(metrics, "TaskLatencyMilliseconds");
    expect(latency).toHaveLength(1);
    expect(latency[0]?.dimensions?.Outcome).toBe("failed");
  });

  it("reports latency for an abandoned job", async () => {
    const metrics = new RecordingMetrics();
    const subject = framework(
      async () => ({ kind: "abandoned", reason: "the subject is gone" }),
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.executeTask(created.taskId);

    expect(durations(metrics, "TaskLatencyMilliseconds")[0]?.dimensions?.Outcome).toBe(
      "abandoned",
    );
  });

  /**
   * A task written before the framework recorded a creation time.
   *
   * It must still run, and it must contribute no latency datapoint. The alternative — inferring a
   * creation time from the clock — would report a job that had been queued for hours as having
   * taken no time at all, and would flatter precisely the SLO this metric exists to measure.
   */
  it("stays silent about a job whose creation time was never recorded", async () => {
    const metrics = new RecordingMetrics();

    // A task shaped the way every record in a running queue was shaped before this field existed:
    // no `createdAt` at all. It has to run exactly as it always did.
    const legacy = {
      attempt: 0,
      executionEpoch: executionEpoch(0),
      failureCount: 0,
      maxFailures: 2,
      payload: { value: "work" },
      recoveryCount: 0,
      scheduleVersion: scheduleVersion(1),
      scheduler: {
        at: timestamp(0),
        reason: "DISPATCH_WATCHDOG" as const,
        shard: schedulerShard(0),
      },
      state: "PENDING" as const,
      taskId: taskId("legacy-task"),
      taskType: taskType("email"),
    };

    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      metrics,
      repository: new InMemoryTaskRepository([legacy]),
    });

    await expect(subject.service.executeTask(legacy.taskId)).resolves.toEqual({
      kind: "succeeded",
    });

    expect(durations(metrics, "TaskLatencyMilliseconds")).toHaveLength(0);
    // The attempt itself is still timed — a missing creation time says nothing about this run.
    expect(durations(metrics, "TaskExecutionMilliseconds")).toHaveLength(1);
  });

  /**
   * A recycled job measures from the recycle, not from the original creation.
   *
   * Found by adversarial review. A task keeps its row when an operator recycles it, so without
   * resetting the field the second lifecycle's latency includes every hour the task spent FAILED
   * waiting for a human to look at it. An operator clearing a backlog of week-old failures on a
   * Monday would land a week-long sample per task into the series an SLO is written against — the
   * SLO would then fire on the operator's action rather than on anything the system did.
   */
  it("measures a recycled job from the recycle, not from the original creation", async () => {
    const metrics = new RecordingMetrics();
    let shouldFail = true;
    const subject = framework(
      async () =>
        shouldFail
          ? { error: { code: "failed", message: "broken" }, kind: "failed" }
          : { kind: "succeeded", result: { value: "done" } },
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.executeTask(created.taskId);

    // The task now sits FAILED for a long time, as one does while waiting for an operator.
    subject.clock.current = timestamp(Number(subject.clock.current) + 604_800_000);

    shouldFail = false;
    await subject.service.recycleFailedTask(created.taskId);
    await subject.service.executeTask(created.taskId);

    const latencies = durations(metrics, "TaskLatencyMilliseconds");
    expect(latencies).toHaveLength(2);

    const recycledLatency = Number(latencies[1]?.value);
    expect(recycledLatency).toBeLessThan(1_000);
    // Emphatically not the week. That is the number this test exists to keep out of the histogram.
    expect(recycledLatency).toBeLessThan(604_800_000);
  });

  /**
   * The slowest jobs in the system, which were the ones being left out.
   *
   * Reaching the recovery limit means the lease expired this many times, so these are by
   * construction the longest-running work there is. Omitting them made the histogram miss its own
   * worst tail, and left `SUM(TaskFailed)` permanently disagreeing with the latency sample count —
   * which is the first sanity check anybody builds a dashboard with.
   */
  it("reports latency for a job that gave up after too many recoveries", async () => {
    const metrics = new RecordingMetrics();
    const expired = {
      attempt: 3,
      createdAt: timestamp(0),
      executionEpoch: executionEpoch(3),
      failureCount: 0,
      leaseExpiresAt: timestamp(0),
      maxFailures: 2,
      ownerId: workerId("old-worker"),
      payload: { value: "work" },
      recoveryCount: 5,
      scheduleVersion: scheduleVersion(4),
      scheduler: {
        at: timestamp(0),
        reason: "LEASE_EXPIRY" as const,
        shard: schedulerShard(0),
      },
      state: "RUNNING" as const,
      taskId: taskId("generated-task"),
      taskType: taskType("email"),
    };

    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      metrics,
      repository: new InMemoryTaskRepository([expired]),
    });

    subject.clock.current = timestamp(60_000);
    await expect(subject.service.executeTask(expired.taskId)).resolves.toEqual({ kind: "failed" });

    const latency = durations(metrics, "TaskLatencyMilliseconds");
    expect(latency).toHaveLength(1);
    expect(latency[0]?.dimensions?.Outcome).toBe("failed");
    expect(latency[0]?.value).toBe(60_000);
  });

  it("never lets a failing metrics sink break a task that already did its work", async () => {
    const metrics = new RecordingMetrics();
    metrics.failure = true;
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      metrics,
    });

    const created = await subject.service.createTask({ payload: { value: "work" } });
    const result = await subject.service.executeTask(created.taskId);

    expect(result.kind).toBe("succeeded");
  });
});

/**
 * The dimension values, which cost money.
 *
 * `Outcome` is derived from `outcome.kind`. TypeScript calls that a closed union; JavaScript does
 * not, and CloudWatch bills per unique dimension combination — so a consumer returning a kind
 * built from a video id would create one billed metric per video. The framework folds anything it
 * does not define into `other`.
 */
describe("duration dimension values", () => {
  it("folds an outcome it does not recognise into 'other' rather than billing for it", async () => {
    const metrics = new RecordingMetrics();
    const subject = framework(
      // The shape a JS consumer, or an `as any`, can produce.
      async () => ({ kind: `failed-vid_${"9".repeat(6)}` }) as never,
      { metrics },
    );

    const created = await subject.service.createTask({ payload: { value: "work" } });
    await subject.service.executeTask(created.taskId);

    const outcomes = metrics.events
      .filter((event) => event.name === "TaskExecutionMilliseconds")
      .map((event) => event.dimensions?.Outcome);

    expect(outcomes).toEqual(["other"]);
  });
});

/**
 * A queue that never accepts anything.
 *
 * Reported as a billing finding (embedded-video#8): a dispatch failure incremented a metric and
 * left the descriptor where it was, so it became due again on the next pass and the next. Neither
 * `maxFailures` nor `maxRecoveries` applied, because no handler ever claimed the task — so a
 * denied `sqs:SendMessage`, a deleted queue or a mistyped URL billed a query, an update and a
 * failed publish on every schedule, for as long as the account existed.
 */
describe("undispatchable work", () => {
  const brokenQueue = () => {
    const queue = new RecordingQueue();
    queue.publishFailure = true;
    return queue;
  };

  it("keeps trying while the failure could still be temporary", async () => {
    const queue = brokenQueue();
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      queue,
    });

    await subject.service.createTask({ payload: { value: "work" } });

    // A minute in. A queue outage, a throttle or a deploy window all look like this, and throwing
    // the work away because the first publish failed would lose tasks over a blip.
    subject.clock.current = timestamp(60_000);
    const report = await subject.service.reconcileOnce();

    expect(report.publishFailures).toBe(1);
    expect(report.abandoned).toBe(0);
  });

  it("gives up once the queue has refused for longer than the budget", async () => {
    const queue = brokenQueue();
    const metrics = new RecordingMetrics();
    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      metrics,
      queue,
    });

    const created = await subject.service.createTask({ payload: { value: "work" } });

    // Past the six-hour default. At this point the queue is not coming back on its own.
    subject.clock.current = timestamp(7 * 60 * 60 * 1000);
    const report = await subject.service.reconcileOnce();

    expect(report.abandoned).toBe(1);
    expect(metrics.events.map((event) => event.name)).toContain("DispatchAbandoned");

    // And the point of all of it: the task is terminal, so the next pass has nothing to do.
    const stored = await subject.repository.get(created.taskId);
    expect(stored?.state).toBe("CANCELLED");

    const second = await subject.service.reconcileOnce();
    expect(second.acquired).toBe(0);
    expect(second.publishFailures).toBe(0);
  });

  /**
   * A task written before `createdAt` existed has no age, so no budget applies to it. Discarding
   * work for being old enough to lack a timestamp would turn a cost control into an outage.
   */
  it("never discards a task whose age it cannot know", async () => {
    const queue = brokenQueue();
    const legacy = {
      attempt: 0,
      executionEpoch: executionEpoch(0),
      failureCount: 0,
      maxFailures: 2,
      payload: { value: "work" },
      recoveryCount: 0,
      scheduleVersion: scheduleVersion(1),
      scheduler: {
        at: timestamp(0),
        reason: "DISPATCH_WATCHDOG" as const,
        shard: schedulerShard(0),
      },
      state: "PENDING" as const,
      taskId: taskId("legacy-task"),
      taskType: taskType("email"),
    };

    const subject = framework(async () => ({ kind: "succeeded", result: { value: "done" } }), {
      queue,
      repository: new InMemoryTaskRepository([legacy]),
    });

    subject.clock.current = timestamp(30 * 24 * 60 * 60 * 1000);
    const report = await subject.service.reconcileOnce();

    expect(report.publishFailures).toBe(1);
    expect(report.abandoned).toBe(0);
  });
});
