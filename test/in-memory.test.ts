import { describe, expect, it } from "vitest";

import {
  executionEpoch,
  IndeterminateClaimError,
  InMemoryTaskRepository,
  scheduleVersion,
  schedulerShard,
  taskId,
  taskType,
  timestamp,
  workerId,
  type PendingTask,
  type RunningTask,
  type Task,
} from "../src/index.js";

type Payload = { readonly recipient: string };
type Result = { readonly delivered: true };
type Checkpoint = { readonly cursor: number };

const task = (id = "task-1", at = 10): PendingTask<Payload> => ({
  attempt: 0,
  executionEpoch: executionEpoch(0),
  failureCount: 0,
  maxFailures: 2,
  payload: { recipient: "recipient@example.test" },
  recoveryCount: 0,
  scheduleVersion: scheduleVersion(1),
  scheduler: {
    at: timestamp(at),
    reason: "DISPATCH_WATCHDOG",
    shard: schedulerShard(0),
  },
  state: "PENDING",
  taskId: taskId(id),
  taskType: taskType("email"),
});

const claim = {
  leaseDurationMs: 100,
  maxRecoveries: 2,
  now: timestamp(10),
  schedulerShard: schedulerShard(0),
  taskId: taskId("task-1"),
  workerId: workerId("worker-1"),
};

function runningTaskWithoutScheduler(
  value: RunningTask<Payload, Checkpoint>,
): RunningTask<Payload, Checkpoint> {
  const { scheduler: _scheduler, ...rest } = value;
  return rest;
}

describe("InMemoryTaskRepository", () => {
  it("creates idempotently and claims a fresh task even after dispatch cleanup", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    const created = await repository.create(task());
    expect(created.kind).toBe("created");
    expect((await repository.create(task())).kind).toBe("exists");

    const cleanup = await repository.clearSchedulerDescriptor({
      expectedAt: timestamp(10),
      expectedEpoch: executionEpoch(0),
      expectedReason: "DISPATCH_WATCHDOG",
      expectedState: "PENDING",
      expectedShard: schedulerShard(0),
      expectedVersion: scheduleVersion(1),
      taskId: taskId("task-1"),
    });
    expect(cleanup).toMatchObject({ cleared: true });

    const result = await repository.claim(claim);
    expect(result).toMatchObject({ kind: "claimed", source: "pending" });
    if (result.kind === "claimed") {
      expect(result.task.scheduler.reason).toBe("LEASE_EXPIRY");
      expect(result.task.attempt).toBe(1);
      expect(result.task.executionEpoch).toBe(executionEpoch(1));
    }
  });

  it("returns each not-claimable reason", async () => {
    const missing = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    await expect(missing.claim(claim)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "missing",
    });

    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const first = await repository.claim(claim);
    expect(first.kind).toBe("claimed");
    await expect(repository.claim(claim)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "lease-active",
    });

    if (first.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await repository.fail({
      epoch: first.task.executionEpoch,
      error: { code: "RETRY", message: "retry" },
      now: timestamp(11),
      retryDelayMs: 20,
      retryable: true,
      taskId: first.task.taskId,
      workerId: first.task.ownerId,
    });
    await expect(
      repository.claim({ ...claim, now: timestamp(12) }),
    ).resolves.toMatchObject({ kind: "not-claimable", reason: "retry-not-due" });

    const retryClaim = await repository.claim({ ...claim, now: timestamp(31) });
    expect(retryClaim).toMatchObject({ kind: "claimed", source: "retry" });
    if (retryClaim.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await repository.complete({
      epoch: retryClaim.task.executionEpoch,
      now: timestamp(32),
      result: { delivered: true },
      taskId: retryClaim.task.taskId,
      workerId: retryClaim.task.ownerId,
    });
    await expect(repository.claim({ ...claim, now: timestamp(33) })).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });
  });

  it("does not acknowledge descriptorless work until the local cutoff is due", async () => {
    const source = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const claimed = await source.claim(claim);
    if (claimed.kind !== "claimed") {
      throw new Error("test setup failed");
    }

    const activeWithoutDescriptor = runningTaskWithoutScheduler(claimed.task);
    await expect(
      new InMemoryTaskRepository<Payload, Result, Checkpoint>([
        activeWithoutDescriptor,
      ]).claim({ ...claim, now: timestamp(11) }),
    ).rejects.toBeInstanceOf(IndeterminateClaimError);

    const retry = await source.fail({
      epoch: claimed.task.executionEpoch,
      error: { code: "RETRY", message: "retry" },
      now: timestamp(11),
      retryDelayMs: 20,
      retryable: true,
      schedulerShard: schedulerShard(0),
      taskId: claimed.task.taskId,
      workerId: claimed.task.ownerId,
    });
    if (retry.kind !== "retry-scheduled" || retry.task.state !== "RETRY_WAIT") {
      throw new Error("test setup failed");
    }
    const { scheduler: _scheduler, ...retryWithoutDescriptor } = retry.task;
    const descriptorless = new InMemoryTaskRepository<Payload, Result, Checkpoint>([
      retryWithoutDescriptor,
    ]);
    await expect(
      descriptorless.claim({ ...claim, now: timestamp(12) }),
    ).rejects.toBeInstanceOf(IndeterminateClaimError);
    await expect(
      descriptorless.claim({ ...claim, now: timestamp(31) }),
    ).resolves.toMatchObject({ kind: "claimed", source: "retry" });
  });

  it("recycles only FAILED tasks while preserving their checkpoint", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await repository.checkpoint({
      checkpoint: { cursor: 7 },
      epoch: claimed.task.executionEpoch,
      now: timestamp(11),
      taskId: claimed.task.taskId,
      workerId: claimed.task.ownerId,
    });
    await repository.fail({
      epoch: claimed.task.executionEpoch,
      error: { code: "FAILED", message: "operator can retry" },
      now: timestamp(11),
      retryDelayMs: 0,
      retryable: false,
      taskId: claimed.task.taskId,
      workerId: claimed.task.ownerId,
    });

    const command = {
      dispatchWatchdogTimeoutMs: 10,
      now: timestamp(20),
      schedulerShard: schedulerShard(0),
      taskId: claimed.task.taskId,
      taskType: taskType("email"),
    };
    await expect(repository.recycleFailed(command)).resolves.toMatchObject({
      kind: "recycled",
      task: {
        checkpoint: { cursor: 7 },
        failureCount: 0,
        lastError: { code: "FAILED" },
        recoveryCount: 0,
        scheduler: { at: timestamp(30), reason: "DISPATCH_WATCHDOG" },
        state: "PENDING",
      },
    });
    await expect(repository.recycleFailed(command)).resolves.toEqual({ kind: "not-recycled" });
    await expect(
      repository.recycleFailed({ ...command, taskId: taskId("missing") }),
    ).resolves.toEqual({ kind: "not-recycled" });

    const { scheduler: _scheduler, ...failedBase } = task("without-checkpoint");
    const withoutCheckpoint = new InMemoryTaskRepository<Payload, Result, Checkpoint>([
      {
        ...failedBase,
        lastError: { code: "FAILED", message: "no checkpoint" },
        state: "FAILED",
      },
    ]);
    await expect(
      withoutCheckpoint.recycleFailed({
        ...command,
        taskId: taskId("without-checkpoint"),
      }),
    ).resolves.toMatchObject({ kind: "recycled", task: { state: "PENDING" } });

    await expect(repository.claim({ ...claim, now: timestamp(30) })).resolves.toMatchObject({
      kind: "claimed",
      task: { checkpoint: { cursor: 7 }, failureCount: 0, recoveryCount: 0 },
    });
  });

  it("fences heartbeat, checkpoints, completion, and failure after expiry", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") {
      throw new Error("test setup failed");
    }

    await expect(
      repository.checkpoint({
        checkpoint: { cursor: 1 },
        epoch: claimed.task.executionEpoch,
        now: timestamp(20),
        taskId: claimed.task.taskId,
        workerId: claimed.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "applied" });
    await expect(
      repository.heartbeat({
        epoch: claimed.task.executionEpoch,
        leaseDurationMs: 100,
        now: timestamp(20),
        schedulerShard: schedulerShard(0),
        taskId: claimed.task.taskId,
        workerId: claimed.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "applied" });
    await expect(
      repository.complete({
        epoch: executionEpoch(99),
        now: timestamp(20),
        result: { delivered: true },
        taskId: claimed.task.taskId,
        workerId: claimed.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "rejected" });

    const current = await repository.get(claimed.task.taskId);
    expect(current?.state).toBe("RUNNING");
    if (current?.state !== "RUNNING") {
      throw new Error("test setup failed");
    }
    await expect(
      repository.fail({
        epoch: current.executionEpoch,
        error: { code: "late", message: "late" },
        now: current.leaseExpiresAt,
        retryDelayMs: 0,
        retryable: false,
        taskId: current.taskId,
        workerId: current.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "rejected" });
  });

  it("recovers an expired lease and preserves the checkpoint", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await repository.checkpoint({
      checkpoint: { cursor: 8 },
      epoch: claimed.task.executionEpoch,
      now: timestamp(11),
      taskId: claimed.task.taskId,
      workerId: claimed.task.ownerId,
    });
    const recovered = await repository.claim({
      ...claim,
      now: timestamp(110),
      workerId: workerId("worker-2"),
    });
    expect(recovered).toMatchObject({
      kind: "claimed",
      source: "expired-lease",
      task: {
        checkpoint: { cursor: 8 },
        executionEpoch: executionEpoch(2),
        recoveryCount: 1,
      },
    });
    if (recovered.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await expect(
      repository.fail({
        epoch: recovered.task.executionEpoch,
        error: { code: "retry", message: "retry" },
        now: timestamp(111),
        retryDelayMs: 1,
        retryable: true,
        taskId: recovered.task.taskId,
        workerId: recovered.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "retry-scheduled", task: { checkpoint: { cursor: 8 } } });
  });

  it("enforces recovery bounds and requires a shard when reinstalling a missing descriptor", async () => {
    await expect(
      new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]).claim({
        ...claim,
        maxRecoveries: 0,
      }),
    ).rejects.toThrow("maxRecoveries");

    const bounded = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const first = await bounded.claim({ ...claim, maxRecoveries: 1 });
    if (first.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    const recovered = await bounded.claim({
      ...claim,
      maxRecoveries: 1,
      now: timestamp(110),
      workerId: workerId("worker-2"),
    });
    if (recovered.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await bounded.checkpoint({
      checkpoint: { cursor: 9 },
      epoch: recovered.task.executionEpoch,
      now: timestamp(111),
      taskId: recovered.task.taskId,
      workerId: recovered.task.ownerId,
    });
    await expect(
      bounded.claim({
        ...claim,
        maxRecoveries: 1,
        now: timestamp(210),
        workerId: workerId("worker-3"),
      }),
    ).resolves.toMatchObject({
      kind: "recovery-limit-reached",
      task: {
        checkpoint: { cursor: 9 },
        lastError: { code: "RECOVERY_LIMIT_REACHED" },
      },
    });

    const withoutDescriptor = { ...runningTaskWithoutScheduler(recovered.task) };
    const descriptorless = new InMemoryTaskRepository<Payload, Result, Checkpoint>([
      withoutDescriptor,
    ]);
    await expect(
      descriptorless.heartbeat({
        epoch: withoutDescriptor.executionEpoch,
        leaseDurationMs: 10,
        now: timestamp(111),
        schedulerShard: schedulerShard(0),
        taskId: withoutDescriptor.taskId,
        workerId: withoutDescriptor.ownerId,
      }),
    ).resolves.toMatchObject({
      kind: "applied",
      task: { scheduler: { reason: "LEASE_EXPIRY", shard: schedulerShard(0) } },
    });
    const missingRetryShard = new InMemoryTaskRepository<Payload, Result, Checkpoint>([
      withoutDescriptor,
    ]);
    await expect(
      missingRetryShard.fail({
        epoch: withoutDescriptor.executionEpoch,
        error: { code: "RETRY", message: "retry" },
        now: timestamp(111),
        retryDelayMs: 1,
        retryable: true,
        taskId: withoutDescriptor.taskId,
        workerId: withoutDescriptor.ownerId,
      }),
    ).rejects.toThrow("scheduler shard");
  });

  it("schedules retry or terminal failure according to maxFailures", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const first = await repository.claim(claim);
    if (first.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    const retried = await repository.fail({
      epoch: first.task.executionEpoch,
      error: { code: "transient", message: "transient" },
      now: timestamp(11),
      retryDelayMs: 5,
      retryable: true,
      taskId: first.task.taskId,
      workerId: first.task.ownerId,
    });
    expect(retried).toMatchObject({ kind: "retry-scheduled", task: { state: "RETRY_WAIT" } });

    const second = await repository.claim({ ...claim, now: timestamp(16) });
    if (second.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await expect(
      repository.fail({
        epoch: second.task.executionEpoch,
        error: { code: "again", message: "again" },
        now: timestamp(17),
        retryDelayMs: 5,
        retryable: true,
        taskId: second.task.taskId,
        workerId: second.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "failed", task: { state: "FAILED" } });
    await expect(repository.claim({ ...claim, now: timestamp(18) })).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });
  });

  it("queries due work, atomically leases dispatch, and prevents stale cleanup", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([
      task("task-1", 1),
      task("task-2", 1),
      task("other-shard", 1),
    ]);
    const due: Task<Payload, Result, Checkpoint>[] = [];
    for await (const candidate of repository.listDue({
      limit: 2,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      due.push(candidate.task);
    }
    expect(due).toHaveLength(2);

    const candidates = [];
    for await (const candidate of repository.listDue({
      limit: 1,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      candidates.push(candidate);
    }
    const candidate = candidates[0];
    if (candidate === undefined) {
      throw new Error("test setup failed");
    }
    const acquired = await repository.acquireDispatchLease({
      candidate,
      dispatchLeaseDurationMs: 10,
      now: timestamp(1),
    });
    expect(acquired.kind).toBe("acquired");
    if (acquired.kind !== "acquired") {
      throw new Error("test setup failed");
    }
    expect(await repository.clearSchedulerDescriptor(acquired.lease)).toMatchObject({ cleared: true });
    expect(await repository.clearSchedulerDescriptor(acquired.lease)).toEqual({ cleared: false });

    await expect(
      repository.acquireDispatchLease({
        candidate,
        dispatchLeaseDurationMs: 10,
        now: timestamp(1),
      }),
    ).resolves.toEqual({ kind: "not-acquired" });

    await expect(
      (async () => {
        for await (const _candidate of repository.listDue({
          limit: 0,
          now: timestamp(1),
          shard: schedulerShard(0),
        })) {
          // no-op
        }
      })(),
    ).rejects.toThrow(TypeError);
  });

  it("leases every scheduler reason and rejects stale fenced writes", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const firstClaim = await repository.claim(claim);
    if (firstClaim.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await expect(
      repository.checkpoint({
        checkpoint: { cursor: 2 },
        epoch: executionEpoch(999),
        now: timestamp(11),
        taskId: firstClaim.task.taskId,
        workerId: firstClaim.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "rejected" });
    await expect(
      repository.heartbeat({
        epoch: executionEpoch(999),
        leaseDurationMs: 1,
        now: timestamp(11),
        schedulerShard: schedulerShard(0),
        taskId: firstClaim.task.taskId,
        workerId: firstClaim.task.ownerId,
      }),
    ).resolves.toMatchObject({ kind: "rejected" });

    const runningCandidates = [];
    for await (const candidate of repository.listDue({
      limit: 1,
      now: timestamp(110),
      shard: schedulerShard(0),
    })) {
      runningCandidates.push(candidate);
    }
    const runningCandidate = runningCandidates[0];
    if (runningCandidate === undefined) {
      throw new Error("test setup failed");
    }
    const runningLease = await repository.acquireDispatchLease({
      candidate: runningCandidate,
      dispatchLeaseDurationMs: 5,
      now: timestamp(110),
    });
    expect(runningLease.kind).toBe("acquired");
    if (runningLease.kind === "acquired") {
      expect(await repository.clearSchedulerDescriptor(runningLease.lease)).toMatchObject({ cleared: true });
    }

    const retried = await repository.fail({
      epoch: executionEpoch(2),
      error: { code: "retry", message: "retry" },
      now: timestamp(111),
      retryDelayMs: 1,
      retryable: true,
      taskId: taskId("task-1"),
      workerId: workerId("worker-1"),
    });
    // The dispatch lease is independent from execution fencing: this stale worker cannot fail.
    expect(retried.kind).toBe("rejected");

    const retryRepository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task("retry")]);
    const retryClaim = await retryRepository.claim({ ...claim, taskId: taskId("retry") });
    if (retryClaim.kind !== "claimed") {
      throw new Error("test setup failed");
    }
    await retryRepository.fail({
      epoch: retryClaim.task.executionEpoch,
      error: { code: "retry", message: "retry" },
      now: timestamp(11),
      retryDelayMs: 1,
      retryable: true,
      taskId: retryClaim.task.taskId,
      workerId: retryClaim.task.ownerId,
    });
    const retryCandidates = [];
    for await (const candidate of retryRepository.listDue({
      limit: 1,
      now: timestamp(12),
      shard: schedulerShard(0),
    })) {
      retryCandidates.push(candidate);
    }
    const retryCandidate = retryCandidates[0];
    if (retryCandidate === undefined) {
      throw new Error("test setup failed");
    }
    const retryLease = await retryRepository.acquireDispatchLease({
      candidate: retryCandidate,
      dispatchLeaseDurationMs: 5,
      now: timestamp(12),
    });
    expect(retryLease.kind).toBe("acquired");
    if (retryLease.kind === "acquired") {
      expect(await retryRepository.clearSchedulerDescriptor(retryLease.lease)).toMatchObject({ cleared: true });
    }
  });
});

describe("InMemoryTaskRepository cancellation", () => {
  const cancelInput = {
    now: timestamp(50),
    reason: "queued by mistake",
    taskId: taskId("task-1"),
    taskType: taskType("email"),
  };

  it("stops a pending task and keeps why", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    await repository.create(task());

    const cancelled = await repository.cancel(cancelInput);

    expect(cancelled).toMatchObject({
      kind: "cancelled",
      task: { state: "CANCELLED", cancelledReason: "queued by mistake" },
    });

    // Terminal: nothing claims it again. That is the whole point — an operator said stop.
    expect(await repository.claim(claim)).toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });
  });

  it("fences the worker still holding a running task", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    await repository.create(task());
    const claimed = await repository.claim(claim);
    expect(claimed.kind).toBe("claimed");

    const before = claimed.kind === "claimed" ? claimed.task.executionEpoch : executionEpoch(0);
    const cancelled = await repository.cancel(cancelInput);

    expect(cancelled.kind).toBe("cancelled");

    // The epoch moves, which is what makes cancelling a RUNNING task safe: the worker's next
    // fenced write is refused, so it stops instead of writing its own outcome over the
    // cancellation.
    if (cancelled.kind === "cancelled") {
      expect(Number(cancelled.task.executionEpoch)).toBeGreaterThan(Number(before));
    }
  });

  it("keeps the checkpoint, because cancelling can be regretted", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    await repository.create(task());
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") throw new Error("expected a claim");

    const written = await repository.checkpoint({
      checkpoint: { cursor: 7 },
      epoch: claimed.task.executionEpoch,
      now: timestamp(20),
      taskId: taskId("task-1"),
      workerId: workerId("worker-1"),
    });
    expect(written.kind).toBe("applied");

    const cancelled = await repository.cancel(cancelInput);

    expect(cancelled).toMatchObject({ kind: "cancelled", task: { checkpoint: { cursor: 7 } } });
  });

  it("refuses a task that is already terminal, and says which state", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    await repository.create(task());
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") throw new Error("expected a claim");

    const done = await repository.complete({
      epoch: claimed.task.executionEpoch,
      now: timestamp(30),
      result: { delivered: true },
      taskId: taskId("task-1"),
      workerId: workerId("worker-1"),
    });
    expect(done.kind).toBe("applied");

    // Cancelling something that has already succeeded would rewrite history.
    expect(await repository.cancel(cancelInput)).toEqual({
      kind: "not-cancelled",
      state: "SUCCEEDED",
    });
  });

  it("refuses a task that does not exist, or belongs to another type", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();

    expect(await repository.cancel(cancelInput)).toEqual({ kind: "not-cancelled" });

    await repository.create(task());
    expect(
      await repository.cancel({ ...cancelInput, taskType: taskType("sms") }),
    ).toEqual({ kind: "not-cancelled" });
  });
});

describe("InMemoryTaskRepository cancels waiting work", () => {
  it("keeps the error a retrying task was carrying", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    await repository.create(task());
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") throw new Error("expected a claim");

    await repository.fail({
      epoch: claimed.task.executionEpoch,
      error: { code: "TRANSIENT", message: "the provider was down" },
      now: timestamp(20),
      retryDelayMs: 1_000,
      retryable: true,
      schedulerShard: schedulerShard(0),
      taskId: taskId("task-1"),
      workerId: workerId("worker-1"),
    });

    const cancelled = await repository.cancel({
      now: timestamp(50),
      reason: "the provider is not coming back",
      taskId: taskId("task-1"),
      taskType: taskType("email"),
    });

    // Why it was retrying is worth keeping: an operator reading this months later wants both the
    // fault that put it there and the decision that stopped it.
    expect(cancelled).toMatchObject({
      kind: "cancelled",
      task: {
        cancelledReason: "the provider is not coming back",
        lastError: { code: "TRANSIENT" },
        state: "CANCELLED",
      },
    });
  });
});

describe("InMemoryTaskRepository abandonment", () => {
  /**
   * A task that failed once, was retried, and only then discovered its subject was gone. The
   * error from the earlier attempt is worth keeping — it is the record of what was tried before
   * anyone worked out there was nothing to try.
   */
  it("retires a task into CANCELLED, keeping its checkpoint and its earlier error", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const first = await repository.claim(claim);
    if (first.kind !== "claimed") {
      throw new Error("test setup failed");
    }

    await repository.checkpoint({
      checkpoint: { cursor: 7 },
      epoch: first.task.executionEpoch,
      now: timestamp(11),
      taskId: first.task.taskId,
      workerId: first.task.ownerId,
    });

    await repository.fail({
      epoch: first.task.executionEpoch,
      error: { code: "READ_FAILED", message: "could not read the source" },
      now: timestamp(11),
      retryDelayMs: 0,
      retryable: true,
      schedulerShard: schedulerShard(0),
      taskId: first.task.taskId,
      workerId: first.task.ownerId,
    });

    const second = await repository.claim({ ...claim, now: timestamp(40) });
    if (second.kind !== "claimed") {
      throw new Error("test setup failed");
    }

    await expect(
      repository.abandon({
        epoch: second.task.executionEpoch,
        now: timestamp(41),
        reason: "source object no longer exists",
        taskId: second.task.taskId,
        workerId: second.task.ownerId,
      }),
    ).resolves.toMatchObject({
      kind: "applied",
      task: {
        cancelledReason: "source object no longer exists",
        checkpoint: { cursor: 7 },
        lastError: { code: "READ_FAILED" },
        state: "CANCELLED",
      },
    });
  });

  it("refuses to retire a task the caller no longer holds", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>([task()]);
    const claimed = await repository.claim(claim);
    if (claimed.kind !== "claimed") {
      throw new Error("test setup failed");
    }

    await expect(
      repository.abandon({
        epoch: claimed.task.executionEpoch,
        now: timestamp(11),
        reason: "gone",
        taskId: claimed.task.taskId,
        workerId: workerId("someone-else"),
      }),
    ).resolves.toMatchObject({ kind: "rejected" });
  });
});
