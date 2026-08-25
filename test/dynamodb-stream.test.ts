import { marshall } from "@aws-sdk/util-dynamodb";
import { SendMessageBatchCommand } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";

import {
  createLambdaDynamoDbStreamHandler,
  createWorkerFrameworkConfiguration,
  createWorkerRuntime,
  executionEpoch,
  hasScheduler,
  InMemoryTaskRepository,
  noopMetricSink,
  scheduleVersion,
  schedulerShard,
  SqsWorkQueue,
  taskId,
  taskType,
  timestamp,
  workerId,
  type DynamoTaskDocumentCodec,
  type InitialBatchPublishResult,
  type InitialTaskDispatcher,
  type PendingTask,
  type SqsCommandClient,
  type Task,
} from "../src/index.js";

type Payload = { readonly value: string };
type Result = { readonly value: string };
type Checkpoint = { readonly cursor: number };

function pending(id: string, withWatchdog = true): PendingTask<Payload> {
  return {
    attempt: 0,
    executionEpoch: executionEpoch(0),
    failureCount: 0,
    maxFailures: 2,
    payload: { value: id },
    recoveryCount: 0,
    scheduleVersion: scheduleVersion(1),
    ...(withWatchdog
      ? {
          scheduler: {
            at: timestamp(10),
            reason: "DISPATCH_WATCHDOG" as const,
            shard: schedulerShard(0),
          },
        }
      : {}),
    state: "PENDING",
    taskId: taskId(id),
    taskType: taskType("email"),
  };
}

const codec: DynamoTaskDocumentCodec<Payload, Result, Checkpoint> = {
  decode: (item) => {
    if (item.throw === true) {
      throw new Error("invalid task document");
    }
    return item.task as Task<Payload, Result, Checkpoint>;
  },
  encode: (task) => ({ task }),
  encodeCheckpoint: (checkpoint) => checkpoint,
  encodeResult: (result) => result,
  encodeTaskError: (error) => error,
};

function insert(sequence: string, task: Task<Payload, Result, Checkpoint>) {
  return {
    dynamodb: { NewImage: marshall({ task }), SequenceNumber: sequence },
    eventName: "INSERT",
  } as const;
}

function dispatcher(
  dispatch: InitialTaskDispatcher<Payload, Checkpoint>["dispatch"],
): InitialTaskDispatcher<Payload, Checkpoint> {
  return { dispatch };
}

function published(
  tasks: readonly PendingTask<Payload, Checkpoint>[],
): readonly InitialBatchPublishResult[] {
  return tasks.map((task) => ({ cleanupApplied: true, published: true, taskId: task.taskId }));
}

describe("Lambda DynamoDB Streams dispatcher", () => {
  it("connects a stream INSERT to the concrete SQS batch adapter and fenced cleanup", async () => {
    const commands: SendMessageBatchCommand[] = [];
    const sqs = {
      send: async (command: unknown): Promise<unknown> => {
        if (!(command instanceof SendMessageBatchCommand)) {
          throw new Error("unexpected SQS command");
        }
        commands.push(command);
        return {
          $metadata: {},
          Failed: [],
          Successful: (command.input.Entries ?? []).map((entry) => ({
            Id: entry.Id,
            MD5OfMessageBody: undefined,
            MessageId: undefined,
          })),
        };
      },
    } as SqsCommandClient;
    const repository = new InMemoryTaskRepository<Payload, Result, Checkpoint>();
    const runtime = createWorkerRuntime({
      clock: { now: () => timestamp(0) },
      configuration: createWorkerFrameworkConfiguration({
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
      }),
      idGenerator: { nextTaskId: () => taskId("created") },
      metrics: noopMetricSink,
      random: { next: () => 0 },
      repository,
      task: {
        handler: async () => ({ kind: "succeeded", result: { value: "done" } }),
        payloadCodec: { decode: () => ({ error: "not used", ok: false }), encode: (value: Payload) => value },
        resultCodec: { decode: () => ({ error: "not used", ok: false }), encode: (value: Result) => value },
        taskType: taskType("email"),
      },
      workerId: workerId("stream"),
      workQueue: new SqsWorkQueue(sqs, { queueUrl: "https://sqs.example.test/queue" }),
    });
    const task = await runtime.client.create({ value: "created" });
    const handler = createLambdaDynamoDbStreamHandler({
      dispatcher: runtime.initialDispatcher,
      taskDocumentCodec: codec,
    });

    await expect(handler({ Records: [insert("1", task)] })).resolves.toEqual({
      batchItemFailures: [],
    });
    expect(commands).toHaveLength(1);
    expect(commands[0]?.input.Entries).toMatchObject([
      { Id: "entry_0", MessageBody: '{"taskId":"created"}' },
    ]);
    expect(hasScheduler((await repository.get(task.taskId))!)).toBe(false);
  });

  it("dispatches only valid initial task inserts in SQS-sized batches", async () => {
    const batches: string[][] = [];
    const handler = createLambdaDynamoDbStreamHandler({
      dispatcher: dispatcher(async (tasks) => {
        batches.push(tasks.map((task) => String(task.taskId)));
        return published(tasks);
      }),
      taskDocumentCodec: codec,
    });

    const initial = Array.from({ length: 11 }, (_value, index) => pending(`task-${index}`));
    const succeeded: Task<Payload, Result, Checkpoint> = {
      ...pending("terminal", false),
      result: { value: "done" },
      state: "SUCCEEDED",
    };
    const result = await handler({
      Records: [
        ...initial.map((task, index) => insert(String(index + 1), task)),
        { dynamodb: { SequenceNumber: "12" }, eventName: "MODIFY" },
        insert("13", pending("no-watchdog", false)),
        insert("14", succeeded),
        {
          dynamodb: { NewImage: marshall({ throw: true }), SequenceNumber: "15" },
          eventName: "INSERT",
        },
        { dynamodb: { SequenceNumber: "16" }, eventName: "INSERT" },
      ],
    });

    expect(batches).toEqual([
      initial.slice(0, 10).map((task) => String(task.taskId)),
      initial.slice(10).map((task) => String(task.taskId)),
    ]);
    expect(result).toEqual({
      batchItemFailures: [{ itemIdentifier: "15" }, { itemIdentifier: "16" }],
    });
  });

  it("reports only unaccepted records and lets the stream retry dispatcher failures", async () => {
    const tasks = [pending("accepted"), pending("failed"), pending("wrong-id")];
    const partial = createLambdaDynamoDbStreamHandler({
      dispatcher: dispatcher(async (items) => [
        { cleanupApplied: true, published: true, taskId: items[0]!.taskId },
        { cleanupApplied: false, published: false, taskId: items[1]!.taskId },
        { cleanupApplied: true, published: true, taskId: taskId("different") },
      ]),
      taskDocumentCodec: codec,
    });
    await expect(
      partial({ Records: tasks.map((task, index) => insert(String(index + 1), task)) }),
    ).resolves.toEqual({
      batchItemFailures: [{ itemIdentifier: "2" }, { itemIdentifier: "3" }],
    });

    const shortResult = createLambdaDynamoDbStreamHandler({
      dispatcher: dispatcher(async () => []),
      taskDocumentCodec: codec,
    });
    await expect(shortResult({ Records: [insert("4", pending("short"))] })).resolves.toEqual({
      batchItemFailures: [{ itemIdentifier: "4" }],
    });

    const unavailable = createLambdaDynamoDbStreamHandler({
      dispatcher: dispatcher(async () => {
        throw new Error("SQS unavailable");
      }),
      taskDocumentCodec: codec,
    });
    await expect(
      unavailable({ Records: [insert("5", pending("one")), insert("6", pending("two"))] }),
    ).resolves.toEqual({
      batchItemFailures: [{ itemIdentifier: "5" }, { itemIdentifier: "6" }],
    });
  });

  it("fails closed when Lambda omits a usable stream sequence number", async () => {
    const handler = createLambdaDynamoDbStreamHandler({
      dispatcher: dispatcher(async (tasks) => published(tasks)),
      taskDocumentCodec: codec,
    });
    await expect(
      handler({ Records: [{ dynamodb: { SequenceNumber: " " }, eventName: "MODIFY" }] }),
    ).rejects.toThrow("sequence number");
    await expect(handler({ Records: [{}] })).rejects.toThrow("sequence number");
  });
});
