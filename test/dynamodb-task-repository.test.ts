import {
  GetCommand,
  PutCommand,
  QueryCommand,
  UpdateCommand,
  type GetCommandOutput,
  type PutCommandOutput,
  type QueryCommandOutput,
  type UpdateCommandOutput,
} from "@aws-sdk/lib-dynamodb";
import { describe, expect, it } from "vitest";

import {
  DynamoDbTaskRepository,
  executionEpoch,
  hasScheduler,
  isTerminal,
  IndeterminateClaimConflictError,
  scheduleVersion,
  schedulerShard,
  taskId,
  taskType,
  timestamp,
  workerId,
  type DispatchLease,
  type DynamoDbDocumentClient,
  type DynamoTaskDocumentCodec,
  type FailedTask,
  type PendingTask,
  type RetryWaitingTask,
  type RunningTask,
  type Task,
} from "../src/index.js";

type Payload = { readonly value: string };
type Result = { readonly value: string };
type Checkpoint = { readonly step: number };

const pending = (id = "task", at = 1): PendingTask<Payload> => ({
  attempt: 0,
  executionEpoch: executionEpoch(0),
  failureCount: 0,
  maxFailures: 2,
  payload: { value: "work" },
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

const running = (
  id = "task",
  leaseExpiresAt = 10,
  recoveryCount = 0,
  version = 2,
): RunningTask<Payload, Checkpoint> => ({
  ...pending(id),
  attempt: 1,
  executionEpoch: executionEpoch(1),
  leaseExpiresAt: timestamp(leaseExpiresAt),
  ownerId: workerId("worker"),
  recoveryCount,
  scheduleVersion: scheduleVersion(version),
  scheduler: {
    at: timestamp(leaseExpiresAt),
    reason: "LEASE_EXPIRY",
    shard: schedulerShard(0),
  },
  state: "RUNNING",
});

const retryWaiting = (id = "task", nextAttemptAt = 5): RetryWaitingTask<Payload, Checkpoint> => ({
  ...pending(id),
  attempt: 1,
  executionEpoch: executionEpoch(1),
  failureCount: 1,
  lastError: { code: "RETRY", message: "retry" },
  nextAttemptAt: timestamp(nextAttemptAt),
  scheduleVersion: scheduleVersion(3),
  scheduler: {
    at: timestamp(nextAttemptAt),
    reason: "RETRY",
    shard: schedulerShard(0),
  },
  state: "RETRY_WAIT",
});

function succeeded(id = "task"): Task<Payload, Result, Checkpoint> {
  const { scheduler: _scheduler, ...base } = pending(id);
  return {
    ...base,
    attempt: 1,
    executionEpoch: executionEpoch(1),
    result: { value: "done" },
    scheduleVersion: scheduleVersion(3),
    state: "SUCCEEDED",
  };
}

function cancelled(id = "task"): Task<Payload, Result, Checkpoint> {
  const { scheduler: _scheduler, ...base } = pending(id);
  return {
    ...base,
    attempt: 1,
    cancelledReason: "queued by mistake",
    checkpoint: { step: 7 },
    executionEpoch: executionEpoch(2),
    scheduleVersion: scheduleVersion(3),
    state: "CANCELLED",
  };
}

function failed(id = "task", failureCount = 0): FailedTask<Payload, Checkpoint> {
  const { scheduler: _scheduler, ...base } = pending(id);
  return {
    ...base,
    attempt: 1,
    executionEpoch: executionEpoch(1),
    failureCount,
    lastError: { code: "FAILED", message: "failed" },
    scheduleVersion: scheduleVersion(3),
    state: "FAILED",
  };
}

const codec: DynamoTaskDocumentCodec<Payload, Result, Checkpoint> = {
  decode: (item) => item.task as Task<Payload, Result, Checkpoint>,
  encode: (task) => ({
    attempt: task.attempt,
    executionEpoch: Number(task.executionEpoch),
    failureCount: task.failureCount,
    maxFailures: task.maxFailures,
    recoveryCount: task.recoveryCount,
    scheduleVersion: Number(task.scheduleVersion),
    // `hasScheduler` rather than listing the terminal states: a state added later — CANCELLED was
    // — is terminal and carries no descriptor, and a hand-written list silently stops covering it.
    ...(isTerminal(task) || !hasScheduler(task)
      ? {}
      : {
          schedulerAt: Number(task.scheduler.at),
          schedulerReason: task.scheduler.reason,
          schedulerShard: Number(task.scheduler.shard),
        }),
    state: task.state,
    task,
    taskId: String(task.taskId),
  }),
  encodeCheckpoint: (checkpoint) => checkpoint,
  encodeResult: (result) => result,
  encodeTaskError: (error) => error,
};

type DynamoOutput =
  | Error
  | GetCommandOutput
  | PutCommandOutput
  | QueryCommandOutput
  | UpdateCommandOutput;
type DynamoCommand = GetCommand | PutCommand | QueryCommand | UpdateCommand;

class FakeDynamoClient implements DynamoDbDocumentClient {
  public readonly commands: DynamoCommand[] = [];
  public readonly responses: DynamoOutput[] = [];

  public async send(command: GetCommand): Promise<GetCommandOutput>;
  public async send(command: PutCommand): Promise<PutCommandOutput>;
  public async send(command: QueryCommand): Promise<QueryCommandOutput>;
  public async send(command: UpdateCommand): Promise<UpdateCommandOutput>;
  public async send(command: DynamoCommand): Promise<Exclude<DynamoOutput, Error>> {
    this.commands.push(command);
    const response = this.responses.shift() ?? { $metadata: {} };
    if (response instanceof Error) {
      throw response;
    }
    return response;
  }
}

function document(task: Task<Payload, Result, Checkpoint>): Record<string, unknown> {
  return codec.encode(task);
}

function getOutput(task: Task<Payload, Result, Checkpoint> | undefined): GetCommandOutput {
  return task === undefined
    ? { $metadata: {} }
    : { $metadata: {}, Item: document(task) };
}

function updateOutput(task: Task<Payload, Result, Checkpoint>): UpdateCommandOutput {
  return { $metadata: {}, Attributes: document(task) };
}

function conditionalFailure(): Error {
  const error = new Error("conditional");
  error.name = "ConditionalCheckFailedException";
  return error;
}

function repository(
  client = new FakeDynamoClient(),
  nextCodec = codec,
): {
  readonly client: FakeDynamoClient;
  readonly repository: DynamoDbTaskRepository<Payload, Result, Checkpoint>;
} {
  return {
    client,
    repository: new DynamoDbTaskRepository(client, nextCodec, {
      schedulerIndexName: "scheduler-index",
      tableName: "tasks",
    }),
  };
}

const claimInput = {
  leaseDurationMs: 10,
  maxRecoveries: 2,
  now: timestamp(1),
  schedulerShard: schedulerShard(0),
  taskId: taskId("task"),
  workerId: workerId("worker"),
};

const fencedCommand = {
  epoch: executionEpoch(1),
  now: timestamp(1),
  taskId: taskId("task"),
  workerId: workerId("worker"),
};

const watchdogCleanup: DispatchLease = {
  expectedAt: timestamp(1),
  expectedEpoch: executionEpoch(0),
  expectedReason: "DISPATCH_WATCHDOG",
  expectedShard: schedulerShard(0),
  expectedState: "PENDING",
  expectedVersion: scheduleVersion(1),
  taskId: taskId("task"),
};

describe("DynamoDbTaskRepository", () => {
  it("validates configuration, canonical documents, and strongly consistent reads", async () => {
    expect(
      () =>
        new DynamoDbTaskRepository(new FakeDynamoClient(), codec, {
          schedulerIndexName: "index",
          tableName: " ",
        }),
    ).toThrow(TypeError);
    expect(
      () =>
        new DynamoDbTaskRepository(new FakeDynamoClient(), codec, {
          schedulerIndexName: " ",
          tableName: "table",
        }),
    ).toThrow(TypeError);

    const subject = repository();
    subject.client.responses.push(getOutput(undefined), getOutput(pending()));
    await expect(subject.repository.get(taskId("none"))).resolves.toBeUndefined();
    await expect(subject.repository.get(taskId("task"))).resolves.toEqual(pending());
    expect((subject.client.commands[0] as GetCommand).input.ConsistentRead).toBe(true);

    const malformedCodec: DynamoTaskDocumentCodec<Payload, Result, Checkpoint> = {
      ...codec,
      encode: (task) => ({ task, taskId: String(task.taskId) }),
    };
    await expect(repository(new FakeDynamoClient(), malformedCodec).repository.create(pending()))
      .rejects.toThrow("canonical");
  });

  it("creates atomically and resolves create conflicts from the authoritative item", async () => {
    const success = repository();
    success.client.responses.push({ $metadata: {} });
    await expect(success.repository.create(pending())).resolves.toMatchObject({ kind: "created" });
    expect(success.client.commands[0]).toBeInstanceOf(PutCommand);
    expect((success.client.commands[0] as PutCommand).input.ConditionExpression).toContain(
      "attribute_not_exists",
    );

    const conflict = repository();
    conflict.client.responses.push(conditionalFailure(), getOutput(pending()));
    await expect(conflict.repository.create(pending())).resolves.toMatchObject({ kind: "exists" });

    const disappeared = repository();
    disappeared.client.responses.push(conditionalFailure(), getOutput(undefined));
    await expect(disappeared.repository.create(pending())).rejects.toThrow("disappeared");

    const unavailable = repository();
    unavailable.client.responses.push(new Error("unavailable"));
    await expect(unavailable.repository.create(pending())).rejects.toThrow("unavailable");
  });

  it("claims with one atomic UpdateItem and survives a concurrent watchdog cleanup", async () => {
    const subject = repository();
    const afterCleanupAndClaim = running("task", 11, 0, 3);
    subject.client.responses.push(getOutput(pending()), updateOutput(afterCleanupAndClaim));

    await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "claimed",
      source: "pending",
      task: { scheduleVersion: scheduleVersion(3) },
    });
    const update = subject.client.commands[1];
    expect(update).toBeInstanceOf(UpdateCommand);
    expect((update as UpdateCommand).input.UpdateExpression).toContain(
      "#version = #version + :one",
    );
    expect((update as UpdateCommand).input.ConditionExpression).toBe("#state = :pending");
    expect((update as UpdateCommand).input.ReturnValues).toBe("ALL_NEW");
    expect(subject.client.commands.some((command) => command instanceof PutCommand)).toBe(false);
  });

  it("never classifies a still-claimable conditional conflict as definitive", async () => {
    for (const current of [pending(), retryWaiting("task", 1), running("task", 1)]) {
      const subject = repository();
      subject.client.responses.push(getOutput(current), conditionalFailure(), getOutput(current));
      await expect(subject.repository.claim(claimInput)).rejects.toBeInstanceOf(
        IndeterminateClaimConflictError,
      );
    }

    const missing = repository();
    missing.client.responses.push(getOutput(undefined));
    await expect(missing.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "missing",
    });
    await expect(
      repository().repository.claim({ ...claimInput, maxRecoveries: 0 }),
    ).rejects.toThrow("maxRecoveries");
  });

  it("reports only authoritative not-claimable states after a conflict", async () => {
    const active = repository();
    active.client.responses.push(
      getOutput(pending()),
      conditionalFailure(),
      getOutput(running("task", 10)),
    );
    await expect(active.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "lease-active",
    });

    const futureRetry = repository();
    futureRetry.client.responses.push(getOutput(retryWaiting("task", 5)));
    await expect(futureRetry.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "retry-not-due",
    });

    const terminal = repository();
    terminal.client.responses.push(getOutput(succeeded()));
    await expect(terminal.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });
    const failedTerminal = repository();
    failedTerminal.client.responses.push(getOutput(failed()));
    await expect(failedTerminal.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });

    for (const descriptorless of [retryWaiting("task", 5), running("task", 5)]) {
      delete (descriptorless as { scheduler?: unknown }).scheduler;
      const subject = repository();
      subject.client.responses.push(getOutput(descriptorless));
      await expect(subject.repository.claim(claimInput)).rejects.toBeInstanceOf(
        IndeterminateClaimConflictError,
      );
    }

    const missingDescriptor = retryWaiting("task", 5);
    delete (missingDescriptor as { scheduler?: unknown }).scheduler;
    const indeterminateRetry = repository();
    indeterminateRetry.client.responses.push(
      getOutput(pending()),
      conditionalFailure(),
      getOutput(missingDescriptor),
    );
    await expect(indeterminateRetry.repository.claim(claimInput)).rejects.toBeInstanceOf(
      IndeterminateClaimConflictError,
    );
  });

  it("claims due retries and expired leases using skew-padded eligibility", async () => {
    const retry = repository();
    const retryRunning = { ...running(), lastError: { code: "RETRY", message: "retry" } };
    retry.client.responses.push(getOutput(retryWaiting("task", 5)), updateOutput(retryRunning));
    await expect(
      retry.repository.claim({ ...claimInput, eligibilityCutoff: timestamp(5), now: timestamp(6) }),
    ).resolves.toMatchObject({ kind: "claimed", source: "retry" });

    const recovery = repository();
    recovery.client.responses.push(
      getOutput(running("task", 5)),
      updateOutput(running("task", 16, 1, 3)),
    );
    await expect(
      recovery.repository.claim({ ...claimInput, eligibilityCutoff: timestamp(5), now: timestamp(6) }),
    ).resolves.toMatchObject({
      kind: "claimed",
      source: "expired-lease",
      task: { recoveryCount: 1 },
    });

    const activeByPadding = repository();
    activeByPadding.client.responses.push(getOutput(running("task", 5)));
    await expect(
      activeByPadding.repository.claim({
        ...claimInput,
        eligibilityCutoff: timestamp(4),
        now: timestamp(6),
      }),
    ).resolves.toMatchObject({ kind: "not-claimable", reason: "lease-active" });
  });

  it("terminates an expired task when its independent recovery budget is exhausted", async () => {
    const subject = repository();
    subject.client.responses.push(
      getOutput(running("task", 1, 2)),
      updateOutput({
        ...failed(),
        lastError: {
          code: "RECOVERY_LIMIT_REACHED",
          message: "Task exceeded its recovery limit of 2",
        },
      } as Task<Payload, Result, Checkpoint>),
    );
    await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "recovery-limit-reached",
      task: { lastError: { code: "RECOVERY_LIMIT_REACHED" }, state: "FAILED" },
    });

    const raced = repository();
    raced.client.responses.push(
      getOutput(running("task", 1, 2)),
      conditionalFailure(),
      getOutput(running("task", 10, 2)),
    );
    await expect(raced.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "lease-active",
    });
  });

  it("writes checkpoints without replacing the item and fences worker mutations at the padded cutoff", async () => {
    const checkpointed = { ...running(), checkpoint: { step: 1 } };
    const subject = repository();
    subject.client.responses.push(updateOutput(checkpointed));
    await expect(
      subject.repository.checkpoint({
        ...fencedCommand,
        checkpoint: { step: 1 },
        leaseValidityCutoff: timestamp(2),
      }),
    ).resolves.toMatchObject({ kind: "applied", task: { checkpoint: { step: 1 } } });
    const update = subject.client.commands[0] as UpdateCommand;
    expect(update.input.UpdateExpression).toBe("SET #checkpoint = :checkpoint");
    expect(update.input.ConditionExpression).toContain("#lease > :leaseCutoff");

    const rejected = repository();
    rejected.client.responses.push(conditionalFailure(), getOutput(succeeded()));
    await expect(
      rejected.repository.checkpoint({ ...fencedCommand, checkpoint: { step: 2 } }),
    ).resolves.toMatchObject({ kind: "rejected", task: { state: "SUCCEEDED" } });

    const undefinedCheckpoint = repository(new FakeDynamoClient(), {
      ...codec,
      encodeCheckpoint: () => undefined,
    });
    await expect(
      undefinedCheckpoint.repository.checkpoint({
        ...fencedCommand,
        checkpoint: { step: 3 },
      }),
    ).rejects.toThrow("must not encode undefined");
  });

  it("heartbeats and completes with targeted atomic updates", async () => {
    const heartbeat = repository();
    heartbeat.client.responses.push(updateOutput(running("task", 11, 0, 3)));
    await expect(
      heartbeat.repository.heartbeat({
        ...fencedCommand,
        leaseDurationMs: 10,
        schedulerShard: schedulerShard(0),
      }),
    ).resolves.toMatchObject({ kind: "applied", task: { leaseExpiresAt: timestamp(11) } });
    expect((heartbeat.client.commands[0] as UpdateCommand).input.UpdateExpression).toContain(
      "#version = #version + :one",
    );

    const completed = repository();
    completed.client.responses.push(updateOutput(succeeded()));
    await expect(
      completed.repository.complete({ ...fencedCommand, result: { value: "done" } }),
    ).resolves.toMatchObject({ kind: "applied", task: { state: "SUCCEEDED" } });
    expect((completed.client.commands[0] as UpdateCommand).input.UpdateExpression).toContain(
      "REMOVE #owner, #lease",
    );

    const rejected = repository();
    rejected.client.responses.push(conditionalFailure(), getOutput(running()));
    await expect(
      rejected.repository.heartbeat({
        ...fencedCommand,
        leaseDurationMs: 10,
        schedulerShard: schedulerShard(0),
      }),
    ).resolves.toMatchObject({ kind: "rejected" });
  });

  it("stores lastError and increments failureCount only for retryable failures", async () => {
    const retry = repository();
    retry.client.responses.push(getOutput(running()), updateOutput(retryWaiting()));
    await expect(
      retry.repository.fail({
        ...fencedCommand,
        error: { code: "RETRY", message: "retry" },
        retryDelayMs: 4,
        retryable: true,
        schedulerShard: schedulerShard(0),
      }),
    ).resolves.toMatchObject({
      kind: "retry-scheduled",
      task: { failureCount: 1, lastError: { code: "RETRY" } },
    });
    expect((retry.client.commands[1] as UpdateCommand).input.UpdateExpression).toContain(
      "#failureCount = #failureCount + :one",
    );

    const retryLimit = repository();
    const oneFailure = { ...running(), failureCount: 1 };
    retryLimit.client.responses.push(getOutput(oneFailure), updateOutput(failed("task", 2)));
    await expect(
      retryLimit.repository.fail({
        ...fencedCommand,
        error: { code: "RETRY", message: "retry" },
        retryDelayMs: 0,
        retryable: true,
      }),
    ).resolves.toMatchObject({ kind: "failed", task: { failureCount: 2 } });

    const permanent = repository();
    permanent.client.responses.push(getOutput(oneFailure), updateOutput(failed("task", 1)));
    await expect(
      permanent.repository.fail({
        ...fencedCommand,
        error: { code: "PERMANENT", message: "permanent" },
        retryDelayMs: 0,
        retryable: false,
      }),
    ).resolves.toMatchObject({ kind: "failed", task: { failureCount: 1 } });
    expect((permanent.client.commands[1] as UpdateCommand).input.UpdateExpression).not.toContain(
      "#failureCount = #failureCount + :one",
    );
    expect((permanent.client.commands[1] as UpdateCommand).input.UpdateExpression).not.toContain(
      "#checkpoint",
    );
  });

  it("rejects failed worker updates after an authoritative conflict", async () => {
    for (const operation of ["complete", "fail"] as const) {
      const subject = repository();
      subject.client.responses.push(
        ...(operation === "fail" ? [getOutput(running())] : []),
        conditionalFailure(),
        getOutput(succeeded()),
      );
      if (operation === "complete") {
        await expect(
          subject.repository.complete({ ...fencedCommand, result: { value: "done" } }),
        ).resolves.toMatchObject({ kind: "rejected", task: { state: "SUCCEEDED" } });
      } else {
        await expect(
          subject.repository.fail({
            ...fencedCommand,
            error: { code: "x", message: "x" },
            retryDelayMs: 0,
            retryable: false,
          }),
        ).resolves.toMatchObject({ kind: "rejected", task: { state: "SUCCEEDED" } });
      }
    }

    const missing = repository();
    missing.client.responses.push(getOutput(undefined));
    await expect(
      missing.repository.fail({
        ...fencedCommand,
        error: { code: "x", message: "x" },
        retryDelayMs: 0,
        retryable: false,
      }),
    ).resolves.toEqual({ kind: "rejected", task: undefined });

    const overflow = repository();
    overflow.client.responses.push(
      getOutput({ ...running(), failureCount: Number.MAX_SAFE_INTEGER }),
    );
    await expect(
      overflow.repository.fail({
        ...fencedCommand,
        error: { code: "x", message: "x" },
        retryDelayMs: 0,
        retryable: true,
      }),
    ).rejects.toThrow("safe integer");

    const noScheduler = { ...running() };
    delete (noScheduler as { scheduler?: unknown }).scheduler;
    const missingShard = repository();
    missingShard.client.responses.push(getOutput(noScheduler));
    await expect(
      missingShard.repository.fail({
        ...fencedCommand,
        error: { code: "x", message: "x" },
        retryDelayMs: 1,
        retryable: true,
      }),
    ).rejects.toThrow("scheduler shard");

    const invalidResult = repository();
    invalidResult.client.responses.push(getOutput(running()), updateOutput(succeeded()));
    await expect(
      invalidResult.repository.fail({
        ...fencedCommand,
        error: { code: "x", message: "x" },
        retryDelayMs: 1,
        retryable: true,
      }),
    ).rejects.toThrow("invalid task state");
  });

  it("acquires every branch-specific dispatch lease with exact observed fields", async () => {
    const cases: readonly (
      | PendingTask<Payload>
      | RetryWaitingTask<Payload, Checkpoint>
      | RunningTask<Payload, Checkpoint>
    )[] = [
      pending(),
      retryWaiting("task", 1),
      running("task", 1),
    ];
    for (const candidateTask of cases) {
      if (!candidateTask.scheduler) {
        throw new Error("test setup failed");
      }
      const leased = {
        ...candidateTask,
        scheduleVersion: scheduleVersion(Number(candidateTask.scheduleVersion) + 1),
        scheduler: { ...candidateTask.scheduler, at: timestamp(6) },
      } as Task<Payload, Result, Checkpoint>;
      const subject = repository();
      subject.client.responses.push(updateOutput(leased));
      await expect(
        subject.repository.acquireDispatchLease({
          candidate: { scheduler: candidateTask.scheduler, task: candidateTask },
          dispatchLeaseDurationMs: 5,
          now: timestamp(1),
        }),
      ).resolves.toMatchObject({
        kind: "acquired",
        lease: { expectedAt: timestamp(6), expectedShard: schedulerShard(0) },
      });
      const update = subject.client.commands[0] as UpdateCommand;
      expect(update.input.ConditionExpression).toContain("#schedulerAt = :schedulerAt");
    }
  });

  it("rejects stale or ineligible dispatch candidates without mutation", async () => {
    const noScheduler = { ...pending() };
    delete (noScheduler as { scheduler?: unknown }).scheduler;
    const mismatched = pending();
    const candidates = [
      {
        scheduler: pending().scheduler!,
        task: noScheduler,
      },
      {
        scheduler: { ...mismatched.scheduler!, shard: schedulerShard(1) },
        task: mismatched,
      },
      {
        scheduler: pending("task", 2).scheduler!,
        task: pending("task", 2),
      },
      {
        scheduler: { ...pending().scheduler!, reason: "RETRY" as const },
        task: { ...pending(), scheduler: { ...pending().scheduler!, reason: "RETRY" as const } },
      },
      {
        scheduler: { ...retryWaiting("task", 1).scheduler!, reason: "DISPATCH_WATCHDOG" as const },
        task: {
          ...retryWaiting("task", 1),
          scheduler: {
            ...retryWaiting("task", 1).scheduler!,
            reason: "DISPATCH_WATCHDOG" as const,
          },
        },
      },
      {
        scheduler: { ...pending().scheduler!, reason: "LEASE_EXPIRY" as const },
        task: { ...pending(), scheduler: { ...pending().scheduler!, reason: "LEASE_EXPIRY" as const } },
      },
      {
        scheduler: { ...running("task", 2).scheduler!, at: timestamp(1) },
        task: {
          ...running("task", 2),
          scheduler: { ...running("task", 2).scheduler!, at: timestamp(1) },
        },
      },
    ];
    for (const candidate of candidates) {
      const subject = repository();
      await expect(
        subject.repository.acquireDispatchLease({
          candidate,
          dispatchLeaseDurationMs: 5,
          now: timestamp(1),
        }),
      ).resolves.toEqual({ kind: "not-acquired" });
      expect(subject.client.commands).toEqual([]);
    }

    const conflict = repository();
    conflict.client.responses.push(conditionalFailure());
    await expect(
      conflict.repository.acquireDispatchLease({
        candidate: { scheduler: pending().scheduler!, task: pending() },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).resolves.toEqual({ kind: "not-acquired" });

    const invalidLeaseResult = repository();
    const cleared = { ...pending(), scheduleVersion: scheduleVersion(2) };
    delete (cleared as { scheduler?: unknown }).scheduler;
    invalidLeaseResult.client.responses.push(updateOutput(cleared));
    await expect(
      invalidLeaseResult.repository.acquireDispatchLease({
        candidate: { scheduler: pending().scheduler!, task: pending() },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).rejects.toThrow("without a scheduler");
  });

  it("clears only the exact scheduler generation with one compare-and-remove", async () => {
    const clearedTask = { ...pending(), scheduleVersion: scheduleVersion(2) };
    delete (clearedTask as { scheduler?: unknown }).scheduler;
    const success = repository();
    success.client.responses.push(updateOutput(clearedTask));
    await expect(success.repository.clearSchedulerDescriptor(watchdogCleanup)).resolves.toMatchObject({
      cleared: true,
    });
    const update = success.client.commands[0] as UpdateCommand;
    expect(update.input.ConditionExpression).toContain("#schedulerAt = :schedulerAt");
    expect(update.input.UpdateExpression).toContain("REMOVE #schedulerReason");

    const stale = repository();
    stale.client.responses.push(conditionalFailure());
    await expect(stale.repository.clearSchedulerDescriptor(watchdogCleanup)).resolves.toEqual({
      cleared: false,
    });
  });

  it("paginates bounded due queries and ignores stale terminal projections", async () => {
    const subject = repository();
    subject.client.responses.push(
      {
        $metadata: {},
        Items: [document(pending("first")), document(succeeded("terminal"))],
        LastEvaluatedKey: { taskId: "next" },
      },
      { $metadata: {}, Items: [document(pending("second"))] },
    );
    const results = [];
    for await (const candidate of subject.repository.listDue({
      limit: 2,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      results.push(candidate.task.taskId);
    }
    expect(results).toEqual([taskId("first"), taskId("second")]);
    expect(subject.client.commands).toHaveLength(2);
    expect((subject.client.commands[0] as QueryCommand).input.IndexName).toBe("scheduler-index");

    const empty = repository();
    empty.client.responses.push({ $metadata: {} });
    const noResults = [];
    for await (const candidate of empty.repository.listDue({
      limit: 1,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      noResults.push(candidate);
    }
    expect(noResults).toEqual([]);

    await expect(
      (async () => {
        for await (const _candidate of subject.repository.listDue({
          limit: 0,
          now: timestamp(1),
          shard: schedulerShard(0),
        })) {
          // Iteration triggers validation.
        }
      })(),
    ).rejects.toThrow("DueQuery.limit");
  });

  it("atomically recycles only FAILED tasks and leaves checkpoint data untouched", async () => {
    const failedWithCheckpoint = { ...failed(), checkpoint: { step: 7 } };
    const recycled = {
      ...pending("task", 11),
      attempt: failedWithCheckpoint.attempt,
      checkpoint: failedWithCheckpoint.checkpoint,
      executionEpoch: failedWithCheckpoint.executionEpoch,
      failureCount: 0,
      lastError: failedWithCheckpoint.lastError,
      recoveryCount: 0,
      scheduleVersion: scheduleVersion(4),
    };
    const subject = repository();
    subject.client.responses.push(updateOutput(recycled));
    await expect(
      subject.repository.recycleFailed({
        dispatchWatchdogTimeoutMs: 10,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("task"),
        taskType: taskType("email"),
      }),
    ).resolves.toMatchObject({
      kind: "recycled",
      task: { checkpoint: { step: 7 }, state: "PENDING" },
    });
    const update = subject.client.commands[0] as UpdateCommand;
    expect(update.input.ConditionExpression).toBe("#state = :failed AND #taskType = :taskType");
    expect(update.input.UpdateExpression).toContain("#version = #version + :one");
    expect(update.input.UpdateExpression).not.toContain("#checkpoint");

    const conflict = repository();
    conflict.client.responses.push(conditionalFailure());
    await expect(
      conflict.repository.recycleFailed({
        dispatchWatchdogTimeoutMs: 10,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("task"),
        taskType: taskType("email"),
      }),
    ).resolves.toEqual({ kind: "not-recycled" });

    const invalid = repository();
    invalid.client.responses.push(updateOutput(succeeded()));
    await expect(
      invalid.repository.recycleFailed({
        dispatchWatchdogTimeoutMs: 10,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("task"),
        taskType: taskType("email"),
      }),
    ).rejects.toThrow("invalid PENDING");
  });

  it("fails closed on unavailable or malformed UpdateItem responses", async () => {
    const unavailable = repository();
    unavailable.client.responses.push(getOutput(pending()), new Error("unavailable"));
    await expect(unavailable.repository.claim(claimInput)).rejects.toThrow("unavailable");

    const missingAttributes = repository();
    missingAttributes.client.responses.push(getOutput(pending()), { $metadata: {} });
    await expect(missingAttributes.repository.claim(claimInput)).rejects.toThrow("ALL_NEW");

    const invalidClaim = repository();
    invalidClaim.client.responses.push(getOutput(pending()), updateOutput(succeeded()));
    await expect(invalidClaim.repository.claim(claimInput)).rejects.toThrow("invalid RUNNING");
  });

  it("covers definitive post-conflict explanations and invalid recovery results", async () => {
    const postConflictStates = [
      undefined,
      succeeded(),
      failed(),
      retryWaiting("task", 5),
    ] as const;
    for (const current of postConflictStates) {
      const subject = repository();
      subject.client.responses.push(getOutput(pending()), conditionalFailure(), getOutput(current));
      if (current === undefined) {
        await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
          kind: "not-claimable",
          reason: "missing",
        });
      } else if (current.state === "RETRY_WAIT") {
        await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
          kind: "not-claimable",
          reason: "retry-not-due",
        });
      } else {
        await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
          kind: "not-claimable",
          reason: "terminal",
        });
      }
    }

    const wrongRetryDescriptor = {
      ...retryWaiting("task", 5),
      scheduler: {
        ...retryWaiting("task", 5).scheduler!,
        reason: "LEASE_EXPIRY" as const,
      },
    };
    const indeterminate = repository();
    indeterminate.client.responses.push(
      getOutput(pending()),
      conditionalFailure(),
      getOutput(wrongRetryDescriptor),
    );
    await expect(indeterminate.repository.claim(claimInput)).rejects.toBeInstanceOf(
      IndeterminateClaimConflictError,
    );

    const runningWithoutDescriptor = { ...running("task", 5) };
    delete (runningWithoutDescriptor as { scheduler?: unknown }).scheduler;
    const indeterminateRunning = repository();
    indeterminateRunning.client.responses.push(
      getOutput(pending()),
      conditionalFailure(),
      getOutput(runningWithoutDescriptor),
    );
    await expect(indeterminateRunning.repository.claim(claimInput)).rejects.toBeInstanceOf(
      IndeterminateClaimConflictError,
    );

    const invalidRecovery = repository();
    invalidRecovery.client.responses.push(
      getOutput(running("task", 1, 2)),
      updateOutput(succeeded()),
    );
    await expect(invalidRecovery.repository.claim(claimInput)).rejects.toThrow(
      "Recovery-limit update",
    );
  });
});

describe("DynamoDbTaskRepository cancellation", () => {
  const input = {
    now: timestamp(50),
    reason: "queued by mistake",
    taskId: taskId("task"),
    taskType: taskType("email"),
  };

  it("stops a task, bumps the epoch and clears the scheduler descriptor", async () => {
    const subject = repository();
    subject.client.responses.push(updateOutput(cancelled()));

    await expect(subject.repository.cancel(input)).resolves.toMatchObject({
      kind: "cancelled",
      task: { state: "CANCELLED", cancelledReason: "queued by mistake", checkpoint: { step: 7 } },
    });

    const update = subject.client.commands[0] as UpdateCommand;

    // Refuses anything already terminal: cancelling a SUCCEEDED task would rewrite history, and
    // cancelling one already FAILED or CANCELLED changes nothing while looking like it did.
    expect(update.input.ConditionExpression).toContain("#state <> :succeeded");
    expect(update.input.ConditionExpression).toContain("#state <> :failed");
    expect(update.input.ConditionExpression).toContain("#state <> :cancelled");

    // THE line that makes cancelling a RUNNING task safe: the worker holding it is fenced on the
    // epoch, so its next write is refused rather than overwriting the cancellation.
    expect(update.input.UpdateExpression).toContain("#epoch = #epoch + :one");

    // A terminal task must not sit in a shard the reconciler sweeps.
    expect(update.input.UpdateExpression).toContain("#schedulerShard");
    expect(update.input.UpdateExpression).toContain("REMOVE");
  });

  it("says which terminal state refused it, so an operator is told something useful", async () => {
    const subject = repository();
    subject.client.responses.push(conditionalFailure());
    subject.client.responses.push(getOutput(succeeded()));

    await expect(subject.repository.cancel(input)).resolves.toEqual({
      kind: "not-cancelled",
      state: "SUCCEEDED",
    });
  });

  it("reports a task that is not there at all, without a state", async () => {
    const subject = repository();
    subject.client.responses.push(conditionalFailure());
    subject.client.responses.push(getOutput(undefined));

    await expect(subject.repository.cancel(input)).resolves.toEqual({ kind: "not-cancelled" });
  });

  it("refuses to believe an update that came back in another state", async () => {
    const subject = repository();
    subject.client.responses.push(updateOutput(succeeded()));

    await expect(subject.repository.cancel(input)).rejects.toThrow("not CANCELLED");
  });
});

describe("a cancelled task is not work", () => {
  const claimInput = {
    leaseDurationMs: 10,
    maxRecoveries: 2,
    now: timestamp(1),
    schedulerShard: schedulerShard(0),
    taskId: taskId("task"),
    workerId: workerId("worker"),
  };

  it("is refused a claim, exactly as a failed one is", async () => {
    const subject = repository();
    subject.client.responses.push(getOutput(cancelled()));

    await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });
  });

  it("is still refused when it is discovered only after a claim conflict", async () => {
    // The read said something claimable, the conditional write disagreed, and the read-back finds
    // that an operator cancelled it in between. That is not an indeterminate conflict to throw
    // about — it is a decision somebody made.
    const subject = repository();
    subject.client.responses.push(getOutput(pending()));
    subject.client.responses.push(conditionalFailure());
    subject.client.responses.push(getOutput(cancelled()));

    await expect(subject.repository.claim(claimInput)).resolves.toMatchObject({
      kind: "not-claimable",
      reason: "terminal",
    });
  });
});

describe("DynamoDbTaskRepository abandonment", () => {
  /**
   * Abandoning is what a worker does when the work has no subject left — the clip was deleted, the
   * bytes are already gone. It is terminal and it is NOT a failure, so it lands in CANCELLED.
   */
  it("retires the task into CANCELLED, fenced on the lease it holds", async () => {
    const subject = repository();
    subject.client.responses.push(updateOutput(cancelled()));

    await expect(
      subject.repository.abandon({ ...fencedCommand, reason: "source object no longer exists" }),
    ).resolves.toMatchObject({ kind: "applied", task: { state: "CANCELLED" } });

    const command = (subject.client.commands[0] as UpdateCommand).input;

    // The same fence `complete` carries: a worker whose lease has moved on must not retire a task
    // another worker is now running.
    expect(command.ConditionExpression).toContain("#owner = :owner");
    expect(command.ConditionExpression).toContain("#epoch = :epoch");

    // A CANCELLED record may not carry a scheduler descriptor — the codec refuses to decode one
    // that does, and the reconciler must not keep finding work that is over.
    expect(command.UpdateExpression).toContain("REMOVE #owner, #lease");
    expect(command.UpdateExpression).toContain("#schedulerShard");
    expect(command.ExpressionAttributeValues?.[":reason"]).toBe("source object no longer exists");
  });

  it("keeps the checkpoint, because abandoning can be regretted", async () => {
    const subject = repository();
    subject.client.responses.push(updateOutput(cancelled()));

    await subject.repository.abandon({ ...fencedCommand, reason: "gone" });

    // What was banked is what a recycle would resume from, exactly as an operator's cancel keeps it.
    expect((subject.client.commands[0] as UpdateCommand).input.UpdateExpression).not.toContain(
      "#checkpoint",
    );
  });

  it("is rejected when the lease has moved on, and says what the task is now", async () => {
    const subject = repository();
    subject.client.responses.push(conditionalFailure(), getOutput(running()));

    await expect(
      subject.repository.abandon({ ...fencedCommand, reason: "gone" }),
    ).resolves.toMatchObject({ kind: "rejected", task: { state: "RUNNING" } });
  });

  it("is rejected when the update returns a task in some other state", async () => {
    const subject = repository();
    subject.client.responses.push(updateOutput(running()));

    await expect(
      subject.repository.abandon({ ...fencedCommand, reason: "gone" }),
    ).resolves.toMatchObject({ kind: "rejected" });
  });
});
