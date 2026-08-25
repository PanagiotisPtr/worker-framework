import {
  GetCommand,
  PutCommand,
  QueryCommand,
  type GetCommandOutput,
  type PutCommandOutput,
  type QueryCommandOutput,
} from "@aws-sdk/lib-dynamodb";
import { describe, expect, it } from "vitest";

import {
  DynamoDbTaskRepository,
  executionEpoch,
  scheduleVersion,
  schedulerShard,
  taskId,
  taskType,
  timestamp,
  workerId,
  type DynamoDbDocumentClient,
  type DynamoTaskDocumentCodec,
  type PendingTask,
  type RunningTask,
  type Task,
} from "../src/index.js";

type Payload = { readonly value: string };
type Result = { readonly value: string };
type Checkpoint = { readonly step: number };

function succeeded(id = "task"): Task<Payload, Result, Checkpoint> {
  const { scheduler: _scheduler, ...base } = pending(id);
  return { ...base, result: { value: "done" }, state: "SUCCEEDED" };
}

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

const running = (id = "task", leaseExpiresAt = 10): RunningTask<Payload, Checkpoint> => ({
  ...pending(id),
  attempt: 1,
  executionEpoch: executionEpoch(1),
  leaseExpiresAt: timestamp(leaseExpiresAt),
  ownerId: workerId("worker"),
  scheduleVersion: scheduleVersion(2),
  scheduler: {
    at: timestamp(leaseExpiresAt),
    reason: "LEASE_EXPIRY",
    shard: schedulerShard(0),
  },
  state: "RUNNING",
});

const command = {
  epoch: executionEpoch(1),
  now: timestamp(1),
  taskId: taskId("task"),
  workerId: workerId("worker"),
};

const codec: DynamoTaskDocumentCodec<Payload, Result, Checkpoint> = {
  decode: (item) => item.task as Task<Payload, Result, Checkpoint>,
  encode: (task) => ({
    task,
    taskId: String(task.taskId),
    ...(task.state === "FAILED" || task.state === "SUCCEEDED"
      ? {}
      : task.scheduler === undefined
        ? {}
        : {
            schedulerAt: Number(task.scheduler.at),
            schedulerReason: task.scheduler.reason,
            schedulerShard: Number(task.scheduler.shard),
          }),
  }),
};

class FakeDynamoClient implements DynamoDbDocumentClient {
  public readonly commands: Array<GetCommand | PutCommand | QueryCommand> = [];
  public readonly responses: Array<GetCommandOutput | PutCommandOutput | QueryCommandOutput | Error> = [];

  public async send(command: GetCommand): Promise<GetCommandOutput>;
  public async send(command: PutCommand): Promise<PutCommandOutput>;
  public async send(command: QueryCommand): Promise<QueryCommandOutput>;
  public async send(
    command: GetCommand | PutCommand | QueryCommand,
  ): Promise<GetCommandOutput | PutCommandOutput | QueryCommandOutput> {
    this.commands.push(command);
    const response = this.responses.shift() ?? { $metadata: {} };
    if (response instanceof Error) {
      throw response;
    }
    return response;
  }
}

function conditionalFailure(): Error {
  const error = new Error("conditional");
  error.name = "ConditionalCheckFailedException";
  return error;
}

function repository(
  client = new FakeDynamoClient(),
): { readonly client: FakeDynamoClient; readonly repository: DynamoDbTaskRepository<Payload, Result, Checkpoint> } {
  return {
    client,
    repository: new DynamoDbTaskRepository(client, codec, {
      schedulerIndexName: "scheduler-index",
      tableName: "tasks",
    }),
  };
}

describe("DynamoDbTaskRepository", () => {
  it("validates configuration and reads consistently", async () => {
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
    subject.client.responses.push({ $metadata: {} });
    await expect(subject.repository.get(taskId("none"))).resolves.toBeUndefined();
    expect((subject.client.commands[0] as GetCommand).input.ConsistentRead).toBe(true);

    await expect(
      subject.repository.claim({
        leaseDurationMs: 5,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("missing"),
        workerId: workerId("worker"),
      }),
    ).resolves.toMatchObject({ kind: "not-claimable", reason: "missing" });
  });

  it("creates atomically and resolves duplicate creation from the authoritative item", async () => {
    const success = repository();
    success.client.responses.push({ $metadata: {} });
    await expect(success.repository.create(pending())).resolves.toMatchObject({ kind: "created" });
    expect((success.client.commands[0] as PutCommand).input.ConditionExpression).toContain(
      "attribute_not_exists",
    );

    const conflict = repository();
    conflict.client.responses.push(conditionalFailure(), { $metadata: {}, Item: { task: pending() } });
    await expect(conflict.repository.create(pending())).resolves.toMatchObject({ kind: "exists" });

    const missingAfterConflict = repository();
    missingAfterConflict.client.responses.push(conditionalFailure(), { $metadata: {} });
    await expect(missingAfterConflict.repository.create(pending())).rejects.toThrow("disappeared");

    const unavailable = repository();
    unavailable.client.responses.push(new Error("unavailable"));
    await expect(unavailable.repository.create(pending())).rejects.toThrow("unavailable");
  });

  it("claims through a conditional full-item replacement and reports conflicts safely", async () => {
    const subject = repository();
    subject.client.responses.push({ $metadata: {}, Item: { task: pending() } }, { $metadata: {} });
    await expect(
      subject.repository.claim({
        leaseDurationMs: 10,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("task"),
        workerId: workerId("worker"),
      }),
    ).resolves.toMatchObject({ kind: "claimed", source: "pending" });
    expect((subject.client.commands[1] as PutCommand).input.ConditionExpression).toContain(
      "#version",
    );

    const conflicted = repository();
    const running: Task<Payload, Result, Checkpoint> = {
      ...pending(),
      executionEpoch: executionEpoch(1),
      leaseExpiresAt: timestamp(10),
      ownerId: workerId("other"),
      scheduleVersion: scheduleVersion(2),
      scheduler: {
        at: timestamp(10),
        reason: "LEASE_EXPIRY",
        shard: schedulerShard(0),
      },
      state: "RUNNING",
    };
    conflicted.client.responses.push(
      { $metadata: {}, Item: { task: pending() } },
      conditionalFailure(),
      { $metadata: {}, Item: { task: running } },
    );
    await expect(
      conflicted.repository.claim({
        leaseDurationMs: 10,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("task"),
        workerId: workerId("worker"),
      }),
    ).resolves.toMatchObject({ kind: "not-claimable", reason: "lease-active" });
  });

  it("mutates fenced execution state and rejects missing or conflicting updates", async () => {
    const current = pending();
    const claimedTask: Task<Payload, Result, Checkpoint> = {
      ...current,
      attempt: 1,
      executionEpoch: executionEpoch(1),
      leaseExpiresAt: timestamp(10),
      ownerId: workerId("worker"),
      scheduleVersion: scheduleVersion(2),
      scheduler: {
        at: timestamp(10),
        reason: "LEASE_EXPIRY",
        shard: schedulerShard(0),
      },
      state: "RUNNING",
    };
    const subject = repository();
    subject.client.responses.push(
      { $metadata: {}, Item: { task: claimedTask } },
      { $metadata: {} },
      { $metadata: {}, Item: { task: claimedTask } },
      { $metadata: {} },
      { $metadata: {}, Item: { task: claimedTask } },
      { $metadata: {} },
    );
    const command = {
      epoch: executionEpoch(1),
      now: timestamp(1),
      taskId: taskId("task"),
      workerId: workerId("worker"),
    };
    await expect(subject.repository.checkpoint({ ...command, checkpoint: { step: 1 } })).resolves.toMatchObject({
      kind: "applied",
    });
    await expect(subject.repository.heartbeat({ ...command, leaseDurationMs: 10 })).resolves.toMatchObject({
      kind: "applied",
    });
    await expect(subject.repository.complete({ ...command, result: { value: "done" } })).resolves.toMatchObject({
      kind: "applied",
    });

    const missing = repository();
    missing.client.responses.push({ $metadata: {} });
    await expect(
      missing.repository.fail({
        ...command,
        error: { code: "x", message: "x" },
        retryDelayMs: 1,
        retryable: true,
      }),
    ).resolves.toMatchObject({ kind: "rejected", task: undefined });
  });

  it("queries paginated due GSI entries and only yields scheduler descriptors", async () => {
    const subject = repository();
    subject.client.responses.push(
      {
        $metadata: {},
        Items: [
          { task: pending("first", 1) },
          { task: succeeded("terminal") },
        ],
        LastEvaluatedKey: { taskId: "next" },
      },
      { $metadata: {}, Items: [{ task: pending("second", 1) }] },
      { $metadata: {} },
    );
    const results = [];
    for await (const candidate of subject.repository.listDue({
      limit: 10,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      results.push(candidate);
    }
    expect(results).toHaveLength(2);
    expect(subject.client.commands).toHaveLength(2);
    expect((subject.client.commands[0] as QueryCommand).input.IndexName).toBe("scheduler-index");
    const empty = [];
    for await (const candidate of subject.repository.listDue({
      limit: 10,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      empty.push(candidate);
    }
    expect(empty).toEqual([]);

    const bounded = repository();
    bounded.client.responses.push({
      $metadata: {},
      Items: [
        { task: pending("one", 1) },
        { task: pending("two", 1) },
      ],
      LastEvaluatedKey: { taskId: "next" },
    });
    const one = [];
    for await (const candidate of bounded.repository.listDue({
      limit: 1,
      now: timestamp(1),
      shard: schedulerShard(0),
    })) {
      one.push(candidate);
    }
    expect(one).toHaveLength(1);
    expect(bounded.client.commands).toHaveLength(1);
    await expect(
      (async () => {
        for await (const _candidate of bounded.repository.listDue({
          limit: 0,
          now: timestamp(1),
          shard: schedulerShard(0),
        })) {
          // Iteration triggers validation.
        }
      })(),
    ).rejects.toThrow("DueQuery.limit");
  });

  it("leases dispatch descriptors only when the candidate is still current", async () => {
    const noScheduler = { ...pending() };
    delete (noScheduler as { scheduler?: unknown }).scheduler;
    const noSchedulerRepository = repository();
    await expect(
      noSchedulerRepository.repository.acquireDispatchLease({
        candidate: {
          scheduler: pending().scheduler as NonNullable<PendingTask<Payload>["scheduler"]>,
          task: noScheduler,
        },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).resolves.toEqual({ kind: "not-acquired" });

    const notDue = repository();
    const candidate = pending("task", 2);
    await expect(
      notDue.repository.acquireDispatchLease({
        candidate: { scheduler: candidate.scheduler as NonNullable<typeof candidate.scheduler>, task: candidate },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).resolves.toEqual({ kind: "not-acquired" });

    const persisted = repository();
    const due = pending();
    persisted.client.responses.push({ $metadata: {} });
    await expect(
      persisted.repository.acquireDispatchLease({
        candidate: { scheduler: due.scheduler as NonNullable<typeof due.scheduler>, task: due },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).resolves.toMatchObject({ kind: "acquired", task: { state: "PENDING" } });

    const conflict = repository();
    conflict.client.responses.push(conditionalFailure());
    await expect(
      conflict.repository.acquireDispatchLease({
        candidate: { scheduler: due.scheduler as NonNullable<typeof due.scheduler>, task: due },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).resolves.toEqual({ kind: "not-acquired" });

    const unavailable = repository();
    unavailable.client.responses.push(new Error("unavailable"));
    await expect(
      unavailable.repository.acquireDispatchLease({
        candidate: { scheduler: due.scheduler as NonNullable<typeof due.scheduler>, task: due },
        dispatchLeaseDurationMs: 5,
        now: timestamp(1),
      }),
    ).rejects.toThrow("unavailable");
  });

  it("conditionally clears scheduler descriptors without erasing newer state", async () => {
    const missing = repository();
    missing.client.responses.push({ $metadata: {} });
    await expect(
      missing.repository.clearSchedulerDescriptor({
        expectedEpoch: executionEpoch(0),
        expectedReason: "DISPATCH_WATCHDOG",
        expectedState: "PENDING",
        expectedVersion: scheduleVersion(1),
        taskId: taskId("task"),
      }),
    ).resolves.toEqual({ cleared: false });

    const stale = repository();
    stale.client.responses.push({ $metadata: {}, Item: { task: pending() } });
    await expect(
      stale.repository.clearSchedulerDescriptor({
        expectedEpoch: executionEpoch(0),
        expectedReason: "DISPATCH_WATCHDOG",
        expectedState: "PENDING",
        expectedVersion: scheduleVersion(99),
        taskId: taskId("task"),
      }),
    ).resolves.toEqual({ cleared: false });

    const success = repository();
    success.client.responses.push({ $metadata: {}, Item: { task: pending() } }, { $metadata: {} });
    await expect(
      success.repository.clearSchedulerDescriptor({
        expectedEpoch: executionEpoch(0),
        expectedReason: "DISPATCH_WATCHDOG",
        expectedState: "PENDING",
        expectedVersion: scheduleVersion(1),
        taskId: taskId("task"),
      }),
    ).resolves.toMatchObject({ cleared: true, task: { state: "PENDING" } });

    const conflict = repository();
    conflict.client.responses.push(
      { $metadata: {}, Item: { task: pending() } },
      conditionalFailure(),
    );
    await expect(
      conflict.repository.clearSchedulerDescriptor({
        expectedEpoch: executionEpoch(0),
        expectedReason: "DISPATCH_WATCHDOG",
        expectedState: "PENDING",
        expectedVersion: scheduleVersion(1),
        taskId: taskId("task"),
      }),
    ).resolves.toEqual({ cleared: false });
  });

  it("preserves fencing across every worker mutation and safely rejects races", async () => {
    const operations = [
      {
        invoke: (subject: DynamoDbTaskRepository<Payload, Result, Checkpoint>) =>
          subject.checkpoint({ ...command, checkpoint: { step: 1 } }),
        label: "checkpoint",
      },
      {
        invoke: (subject: DynamoDbTaskRepository<Payload, Result, Checkpoint>) =>
          subject.complete({ ...command, result: { value: "done" } }),
        label: "complete",
      },
      {
        invoke: (subject: DynamoDbTaskRepository<Payload, Result, Checkpoint>) =>
          subject.fail({
            ...command,
            error: { code: "retry", message: "retry" },
            retryDelayMs: 1,
            retryable: true,
          }),
        label: "fail",
      },
      {
        invoke: (subject: DynamoDbTaskRepository<Payload, Result, Checkpoint>) =>
          subject.heartbeat({ ...command, leaseDurationMs: 5 }),
        label: "heartbeat",
      },
    ];

    for (const operation of operations) {
      const missing = repository();
      missing.client.responses.push({ $metadata: {} });
      await expect(operation.invoke(missing.repository)).resolves.toMatchObject({
        kind: "rejected",
        task: undefined,
      });

      const nonRunning = repository();
      nonRunning.client.responses.push({ $metadata: {}, Item: { task: pending() } });
      await expect(operation.invoke(nonRunning.repository)).resolves.toMatchObject({
        kind: "rejected",
        task: { state: "PENDING" },
      });

      const staleFence = repository();
      staleFence.client.responses.push({ $metadata: {}, Item: { task: running() } });
      const staleCommand = operation.label === "checkpoint"
        ? (target: DynamoDbTaskRepository<Payload, Result, Checkpoint>) => target.checkpoint({ ...command, checkpoint: { step: 1 }, epoch: executionEpoch(2) })
        : operation.label === "complete"
          ? (target: DynamoDbTaskRepository<Payload, Result, Checkpoint>) => target.complete({ ...command, result: { value: "done" }, epoch: executionEpoch(2) })
          : operation.label === "fail"
            ? (target: DynamoDbTaskRepository<Payload, Result, Checkpoint>) => target.fail({ ...command, error: { code: "x", message: "x" }, epoch: executionEpoch(2), retryDelayMs: 1, retryable: true })
            : (target: DynamoDbTaskRepository<Payload, Result, Checkpoint>) => target.heartbeat({ ...command, epoch: executionEpoch(2), leaseDurationMs: 1 });
      await expect(staleCommand(staleFence.repository)).resolves.toMatchObject({ kind: "rejected" });

      const raced = repository();
      raced.client.responses.push(
        { $metadata: {}, Item: { task: running() } },
        conditionalFailure(),
        { $metadata: {}, Item: { task: running("task", 20) } },
      );
      await expect(operation.invoke(raced.repository)).resolves.toMatchObject({ kind: "rejected" });
    }

    const failed = repository();
    failed.client.responses.push({ $metadata: {}, Item: { task: running() } }, { $metadata: {} });
    await expect(
      failed.repository.fail({
        ...command,
        error: { code: "fatal", message: "fatal" },
        retryDelayMs: 0,
        retryable: false,
      }),
    ).resolves.toMatchObject({ kind: "failed" });
  });

  it("classifies claim conflicts from the latest authoritative record", async () => {
    const states: readonly [string, Task<Payload, Result, Checkpoint> | undefined, string][] = [
      ["missing", undefined, "missing"],
      ["terminal", succeeded(), "terminal"],
      [
        "failed",
        (() => {
          const { scheduler: _scheduler, ...base } = pending();
          return { ...base, lastError: { code: "x", message: "x" }, state: "FAILED" };
        })(),
        "terminal",
      ],
      ["pending", pending(), "lease-active"],
      [
        "retry-not-due",
        {
          ...pending(),
          nextAttemptAt: timestamp(10),
          scheduler: { at: timestamp(10), reason: "RETRY", shard: schedulerShard(0) },
          state: "RETRY_WAIT",
        },
        "retry-not-due",
      ],
      [
        "retry-now-owned",
        {
          ...pending(),
          nextAttemptAt: timestamp(1),
          scheduler: { at: timestamp(1), reason: "RETRY", shard: schedulerShard(0) },
          state: "RETRY_WAIT",
        },
        "lease-active",
      ],
      ["running", running(), "lease-active"],
    ];
    for (const [_name, current, reason] of states) {
      const subject = repository();
      subject.client.responses.push(
        { $metadata: {}, Item: { task: pending() } },
        conditionalFailure(),
        current === undefined ? { $metadata: {} } : { $metadata: {}, Item: { task: current } },
      );
      await expect(subject.repository.claim({
        leaseDurationMs: 5,
        now: timestamp(1),
        schedulerShard: schedulerShard(0),
        taskId: taskId("task"),
        workerId: workerId("worker"),
      })).resolves.toMatchObject({ kind: "not-claimable", reason });
    }

    const terminalBeforeWrite = repository();
    terminalBeforeWrite.client.responses.push({ $metadata: {}, Item: { task: succeeded() } });
    await expect(terminalBeforeWrite.repository.claim({
      leaseDurationMs: 5,
      now: timestamp(1),
      schedulerShard: schedulerShard(0),
      taskId: taskId("task"),
      workerId: workerId("worker"),
    })).resolves.toMatchObject({ kind: "not-claimable", reason: "terminal" });
  });
});
