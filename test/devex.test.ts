import { describe, expect, it } from "vitest";

import {
  createAwsWorkerRuntime,
  createDynamoTaskDocumentCodec,
  createLambdaEmfMetricSink,
  createLambdaSqsHandler,
  createScheduledReconcilerHandler,
  createWorkerFrameworkConfiguration,
  createWorkerRuntime,
  decodeWorkNotification,
  defineTask,
  executionEpoch,
  InMemoryTaskRepository,
  noopMetricSink,
  queueReceipt,
  scheduleVersion,
  schedulerShard,
  taskId,
  taskType,
  timestamp,
  workerId,
  type DynamoDbDocumentClient,
  type DynamoTaskDocumentCodec,
  type MetricLineWriter,
  type PendingTask,
  type SqsCommandClient,
  type Task,
  type WorkQueue,
} from "../src/index.js";

type Payload = { readonly value: string };
type Result = { readonly value: string };
type Checkpoint = { readonly cursor: number };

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

function objectString(value: import("../src/index.js").JsonValue, key: string): string | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return undefined;
  }
  const field = (value as import("../src/index.js").JsonObject)[key];
  return typeof field === "string" ? field : undefined;
}

function objectNumber(value: import("../src/index.js").JsonValue, key: string): number | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return undefined;
  }
  const field = (value as import("../src/index.js").JsonObject)[key];
  return typeof field === "number" ? field : undefined;
}

const payloadCodec = {
  decode: (value: import("../src/index.js").JsonValue) => {
    const decoded = objectString(value, "value");
    return decoded === undefined
      ? { error: "payload", ok: false as const }
      : { ok: true as const, value: { value: decoded } };
  },
  encode: (value: Payload) => ({ value: value.value }),
};

const resultCodec = {
  decode: (value: import("../src/index.js").JsonValue) => {
    const decoded = objectString(value, "value");
    return decoded === undefined
      ? { error: "result", ok: false as const }
      : { ok: true as const, value: { value: decoded } };
  },
  encode: (value: Result) => ({ value: value.value }),
};

const checkpointCodec = {
  decode: (value: import("../src/index.js").JsonValue) => {
    const decoded = objectNumber(value, "cursor");
    return decoded === undefined
      ? { error: "checkpoint", ok: false as const }
      : { ok: true as const, value: { cursor: decoded } };
  },
  encode: (value: Checkpoint) => ({ cursor: value.cursor }),
};

const definition = defineTask<Payload, Result, Checkpoint>({
  checkpoint: checkpointCodec,
  handler: async (context) => {
    if (context.task.checkpoint === undefined) {
      await context.checkpoint({ cursor: 1 });
    }
    return { kind: "succeeded", result: { value: context.task.payload.value } };
  },
  payload: payloadCodec,
  result: resultCodec,
  taskType: "email",
});

class RecordingQueue implements WorkQueue {
  public readonly deleted: string[] = [];
  public readonly published: string[] = [];

  public readonly delete = async (receipt: ReturnType<typeof queueReceipt>): Promise<void> => {
    this.deleted.push(String(receipt));
  };

  public readonly publish = async ({ taskId: nextTaskId }: { readonly taskId: ReturnType<typeof taskId> }): Promise<void> => {
    this.published.push(String(nextTaskId));
  };

  public async *receive(): AsyncIterable<never> {
    return;
  }
}

const pending = (id = "due"): PendingTask<Payload> => ({
  attempt: 0,
  executionEpoch: executionEpoch(0),
  failureCount: 0,
  maxFailures: 2,
  payload: { value: "due" },
  recoveryCount: 0,
  scheduleVersion: scheduleVersion(1),
  scheduler: {
    at: timestamp(0),
    reason: "DISPATCH_WATCHDOG",
    shard: schedulerShard(0),
  },
  state: "PENDING",
  taskId: taskId(id),
  taskType: taskType("email"),
});

describe("developer experience facades", () => {
  it("defines typed task contracts and rejects malformed definitions", () => {
    expect(definition).toMatchObject({
      checkpointCodec,
      payloadCodec,
      resultCodec,
      taskType: taskType("email"),
    });
    expect(
      defineTask({
        handler: async () => ({ kind: "succeeded" as const, result: { value: "done" } }),
        payload: payloadCodec,
        result: resultCodec,
        taskType: taskType("email"),
      }).checkpointCodec,
    ).toBeUndefined();
    expect(() =>
      defineTask({
        handler: "not-a-handler",
        payload: payloadCodec,
        result: resultCodec,
        taskType: "email",
      } as unknown as Parameters<typeof defineTask>[0]),
    ).toThrow("handler");
    for (const invalid of [
      { payload: {} },
      { result: {} },
      { checkpoint: {} },
    ]) {
      expect(() =>
        defineTask({
          ...invalid,
          handler: async () => ({ kind: "succeeded", result: { value: "done" } }),
          payload: invalid.payload === undefined ? payloadCodec : invalid.payload,
          result: invalid.result === undefined ? resultCodec : invalid.result,
          taskType: "email",
        } as unknown as Parameters<typeof defineTask>[0]),
      ).toThrow("codec");
    }
  });

  it("separates producer, directly-polled worker, Lambda worker, and reconciler roles", async () => {
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    const queue = new RecordingQueue();
    const runtime = createWorkerRuntime({
      clock: { now: () => timestamp(0) },
      configuration,
      idGenerator: { nextTaskId: () => taskId("generated") },
      metrics: noopMetricSink,
      random: { next: () => 0 },
      repository,
      task: definition,
      workerId: workerId("worker"),
      workQueue: queue,
    });

    const first = await runtime.client.enqueue({ value: "one" });
    expect(first).toMatchObject({ created: true, published: true });
    const duplicate = await runtime.client.enqueue({ value: "one" });
    expect(duplicate).toMatchObject({ created: false, published: false });
    expect(queue.published).toEqual(["generated"]);

    const streamTask = await runtime.client.create(
      { value: "stream" },
      { taskId: taskId("stream") },
    );
    expect(queue.published).toEqual(["generated"]);
    await expect(runtime.initialDispatcher.dispatch([streamTask])).resolves.toEqual([
      { cleanupApplied: true, published: true, taskId: taskId("stream") },
    ]);
    expect(queue.published).toEqual(["generated", "stream"]);
    await expect(runtime.client.create({ value: "stream-default" })).resolves.toMatchObject({
      state: "PENDING",
    });

    await expect(
      runtime.worker.processMessage({ receipt: queueReceipt("receipt"), taskId: taskId("generated") }),
    ).resolves.toEqual({ kind: "succeeded" });
    expect(queue.deleted).toEqual(["receipt"]);

    const lambdaTask = await runtime.client.enqueue({ value: "lambda" }, { taskId: taskId("lambda") });
    await expect(runtime.worker.executeTask(lambdaTask.task.taskId)).resolves.toEqual({
      kind: "succeeded",
    });
    expect(queue.deleted).toEqual(["receipt"]);

    const recoveryQueue = new RecordingQueue();
    const recoveryRuntime = createWorkerRuntime({
      configuration,
      repository: new InMemoryTaskRepository<Payload, Result, Checkpoint>([pending()]),
      task: definition,
      workerId: workerId("reconciler"),
      workQueue: recoveryQueue,
    });
    await expect(recoveryRuntime.reconciler.reconcileOnce(1)).resolves.toMatchObject({
      published: 1,
    });
    expect(recoveryQueue.published).toEqual(["due"]);

    const { scheduler: _scheduler, ...failedBase } = pending("admin-task");
    const adminQueue = new RecordingQueue();
    const adminRuntime = createWorkerRuntime({
      clock: { now: () => timestamp(0) },
      configuration,
      repository: new InMemoryTaskRepository<Payload, Result, Checkpoint>([
        {
          ...failedBase,
          checkpoint: { cursor: 4 },
          failureCount: 2,
          lastError: { code: "FAILED", message: "manual retry" },
          state: "FAILED",
        },
      ]),
      task: definition,
      workerId: workerId("admin"),
      workQueue: adminQueue,
    });
    await expect(adminRuntime.admin.recycleFailed(taskId("admin-task"))).resolves.toMatchObject({
      kind: "recycled",
      task: { checkpoint: { cursor: 4 }, state: "PENDING" },
    });
    expect(adminQueue.published).toEqual(["admin-task"]);

    // The other two things an operator needs from a runtime: look at a task, and stop one.
    await expect(adminRuntime.admin.get(taskId("admin-task"))).resolves.toMatchObject({
      state: "PENDING",
    });

    await expect(
      adminRuntime.admin.cancel(taskId("admin-task"), "customer left"),
    ).resolves.toMatchObject({
      kind: "cancelled",
      task: { cancelledReason: "customer left", state: "CANCELLED" },
    });

    // Nothing is published: the point of cancelling is that nothing runs it again.
    expect(adminQueue.published).toEqual(["admin-task"]);

    const defaultRuntime = createWorkerRuntime({
      configuration,
      repository: new InMemoryTaskRepository<Payload, Result, Checkpoint>(),
      task: definition,
      workerId: workerId("defaults"),
      workQueue: new RecordingQueue(),
    });
    await expect(defaultRuntime.client.enqueue({ value: "generated" })).resolves.toMatchObject({
      created: true,
    });
  });

  it("uses Lambda partial-batch semantics without explicit SQS deletion", async () => {
    const handled: string[] = [];
    const handler = createLambdaSqsHandler({
      executeTask: async (nextTaskId) => {
        handled.push(String(nextTaskId));
        if (nextTaskId === taskId("broken")) {
          throw new Error("repository unavailable");
        }
        return { kind: "succeeded" };
      },
    });
    await expect(
      handler({
        Records: [
          { body: JSON.stringify({ taskId: "one" }), messageId: "one" },
          { body: "invalid", messageId: "invalid" },
          { body: JSON.stringify({ taskId: "broken" }), messageId: "broken" },
          { body: JSON.stringify({ taskId: "two" }), messageId: "two" },
        ],
      }),
    ).resolves.toEqual({
      batchItemFailures: [{ itemIdentifier: "invalid" }, { itemIdentifier: "broken" }],
    });
    expect(handled).toEqual(["one", "broken", "two"]);

    const fifoHandled: string[] = [];
    const fifo = createLambdaSqsHandler(
      {
        executeTask: async (nextTaskId) => {
          fifoHandled.push(String(nextTaskId));
          throw new Error("failure");
        },
      },
      { fifo: true },
    );
    await expect(
      fifo({
        Records: [
          { body: JSON.stringify({ taskId: "one" }), messageId: "one" },
          { body: JSON.stringify({ taskId: "two" }), messageId: "two" },
        ],
      }),
    ).resolves.toEqual({
      batchItemFailures: [{ itemIdentifier: "one" }, { itemIdentifier: "two" }],
    });
    expect(fifoHandled).toEqual(["one"]);

    await expect(
      handler({ Records: [{ body: JSON.stringify({ taskId: "one" }), messageId: " " }] }),
    ).rejects.toThrow("messageId");
    await expect(
      handler({ Records: [undefined] as unknown as readonly import("../src/index.js").LambdaSqsRecord[] }),
    ).rejects.toThrow("record is missing");
  });

  it("creates bounded scheduled handlers and Lambda EMF metric sinks", async () => {
    const calls: number[] = [];
    const scheduled = createScheduledReconcilerHandler({
      reconcileOnce: async (limit) => {
        calls.push(limit ?? 100);
        return {
          acquired: 0,
          abandoned: 0,
          cleanupApplied: 0,
          notAcquired: 0,
          publishFailures: 0,
          published: 0,
        };
      },
    });
    await expect(scheduled()).resolves.toMatchObject({ published: 0 });
    expect(calls).toEqual([100]);
    expect(() => createScheduledReconcilerHandler({ reconcileOnce: async () => ({ abandoned: 0, acquired: 0, cleanupApplied: 0, notAcquired: 0, publishFailures: 0, published: 0 }) }, { limitPerShard: 0 })).toThrow("limitPerShard");

    const lines: string[] = [];
    const writer: MetricLineWriter = {
      write: (line) => {
        lines.push(line);
      },
    };
    const metrics = createLambdaEmfMetricSink(
      { clock: { now: () => timestamp(7) }, namespace: "WorkerFramework" },
      writer,
    );
    await metrics.emit({ name: "LambdaTask", value: 1 });
    await metrics.close();
    expect(JSON.parse(lines[0] ?? "")).toMatchObject({ LambdaTask: 1, _aws: { Timestamp: 7 } });
    await expect(metrics.emit({ name: "LambdaTask", value: 1 })).rejects.toThrow("closed");

    const defaultClockMetrics = createLambdaEmfMetricSink(
      { namespace: "WorkerFramework" },
      writer,
    );
    await defaultClockMetrics.emit({ name: "DefaultClock", value: 1 });
    await defaultClockMetrics.close();
  });

  it("wires the production AWS adapters through one factory", async () => {
    const dynamoResponses: unknown[] = [
      { $metadata: {} },
      { $metadata: {}, Item: { task: pending("aws") } },
      { $metadata: {} },
    ];
    const dynamo = {
      send: async (_command: unknown): Promise<unknown> => dynamoResponses.shift() ?? { $metadata: {} },
    } as DynamoDbDocumentClient;
    const sqs = {
      send: async (_command: unknown): Promise<unknown> => ({ $metadata: {} }),
    } as SqsCommandClient;
    const codec: DynamoTaskDocumentCodec<Payload, Result, Checkpoint> = {
      ...createDynamoTaskDocumentCodec(definition),
    };
    const runtime = createAwsWorkerRuntime({
      configuration,
      dynamoClient: dynamo,
      sqsClient: sqs,
      task: definition,
      taskDocumentCodec: codec,
      workerId: workerId("worker"),
    });
    await expect(runtime.client.enqueue({ value: "aws" })).resolves.toMatchObject({
      created: true,
      published: true,
    });
    expect(runtime.taskDocumentCodec).toBe(codec);

    expect(
      createAwsWorkerRuntime({
        clock: { now: () => timestamp(0) },
        configuration,
        dynamoClient: dynamo,
        idGenerator: { nextTaskId: () => taskId("injected") },
        metrics: noopMetricSink,
        random: { next: () => 0 },
        sqsClient: sqs,
        task: definition,
        taskDocumentCodec: codec,
        workerId: workerId("worker"),
      }),
    ).toBeDefined();

    expect(
      createAwsWorkerRuntime({
        configuration,
        dynamoClient: dynamo,
        sqsClient: sqs,
        task: definition,
        workerId: workerId("default-codec"),
      }),
    ).toBeDefined();
  });

  it("decodes the shared work-notification format consistently", () => {
    expect(decodeWorkNotification(JSON.stringify({ taskId: "task" }))).toBe(taskId("task"));
    expect(() => decodeWorkNotification(JSON.stringify({ taskId: "" }))).toThrow("invalid");
  });
});
