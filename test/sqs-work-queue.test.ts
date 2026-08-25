import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageBatchCommand,
  SendMessageCommand,
  type DeleteMessageCommandOutput,
  type ReceiveMessageCommandOutput,
  type SendMessageBatchCommandOutput,
  type SendMessageCommandOutput,
} from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";

import {
  queueReceipt,
  taskId,
  QueueMessageFormatError,
  SqsWorkQueue,
  type SqsCommandClient,
} from "../src/index.js";

class FakeSqsClient implements SqsCommandClient {
  public readonly commands: Array<
    DeleteMessageCommand | ReceiveMessageCommand | SendMessageBatchCommand | SendMessageCommand
  > = [];
  public batchOutput: SendMessageBatchCommandOutput | undefined;
  public receiveOutput: ReceiveMessageCommandOutput = { $metadata: {} };
  public sendFailure = false;

  public async send(command: DeleteMessageCommand): Promise<DeleteMessageCommandOutput>;
  public async send(command: SendMessageCommand): Promise<SendMessageCommandOutput>;
  public async send(command: SendMessageBatchCommand): Promise<SendMessageBatchCommandOutput>;
  public async send(
    command: ReceiveMessageCommand,
    _options?: { readonly abortSignal?: AbortSignal },
  ): Promise<ReceiveMessageCommandOutput>;
  public async send(
    command: DeleteMessageCommand | ReceiveMessageCommand | SendMessageBatchCommand | SendMessageCommand,
  ): Promise<
    | DeleteMessageCommandOutput
    | ReceiveMessageCommandOutput
    | SendMessageBatchCommandOutput
    | SendMessageCommandOutput
  > {
    if (this.sendFailure) {
      throw new Error("SQS unavailable");
    }
    this.commands.push(command);
    if (command instanceof ReceiveMessageCommand) {
      return this.receiveOutput;
    }
    if (command instanceof SendMessageBatchCommand) {
      return this.batchOutput ?? {
        $metadata: {},
        Failed: [],
        Successful: (command.input.Entries ?? []).map((entry) => ({
          Id: entry.Id,
          MD5OfMessageBody: undefined,
          MessageId: undefined,
        })),
      };
    }
    return { $metadata: {} };
  }
}

async function collect<T>(values: AsyncIterable<T>): Promise<T[]> {
  const items: T[] = [];
  for await (const value of values) {
    items.push(value);
  }
  return items;
}

describe("SqsWorkQueue", () => {
  it("publishes task-id-only notifications and deletes opaque receipts", async () => {
    const client = new FakeSqsClient();
    const queue = new SqsWorkQueue(client, { queueUrl: "https://sqs.example.test/queue" });

    await queue.publish({ taskId: taskId("task-1") });
    await queue.delete(queueReceipt("receipt-1"));

    const published = client.commands[0];
    const deleted = client.commands[1];
    expect(published).toBeInstanceOf(SendMessageCommand);
    expect((published as SendMessageCommand).input).toMatchObject({
      MessageBody: JSON.stringify({ taskId: "task-1" }),
      QueueUrl: "https://sqs.example.test/queue",
    });
    expect(deleted).toBeInstanceOf(DeleteMessageCommand);
    expect((deleted as DeleteMessageCommand).input.ReceiptHandle).toBe("receipt-1");
  });

  it("batches initial notifications and verifies every SQS per-entry outcome", async () => {
    const client = new FakeSqsClient();
    const queue = new SqsWorkQueue(client, { queueUrl: "https://sqs.example.test/queue" });
    client.batchOutput = {
      $metadata: {},
      Failed: [{ Code: undefined, Id: "entry_1", Message: undefined, SenderFault: undefined }],
      Successful: [
        { Id: "entry_0", MD5OfMessageBody: undefined, MessageId: undefined },
        { Id: "entry_2", MD5OfMessageBody: undefined, MessageId: undefined },
      ],
    };
    await expect(
      queue.publishBatch([
        { taskId: taskId("one") },
        { taskId: taskId("two") },
        { taskId: taskId("three") },
      ]),
    ).resolves.toEqual([{ kind: "published" }, { kind: "failed" }, { kind: "published" }]);
    const command = client.commands[0];
    expect(command).toBeInstanceOf(SendMessageBatchCommand);
    expect((command as SendMessageBatchCommand).input).toMatchObject({
      Entries: [
        { Id: "entry_0", MessageBody: '{"taskId":"one"}' },
        { Id: "entry_1", MessageBody: '{"taskId":"two"}' },
        { Id: "entry_2", MessageBody: '{"taskId":"three"}' },
      ],
      QueueUrl: "https://sqs.example.test/queue",
    });

    await expect(queue.publishBatch([])).rejects.toThrow("between 1 and 10");
    await expect(
      queue.publishBatch(Array.from({ length: 11 }, (_value, index) => ({ taskId: taskId(String(index)) }))),
    ).rejects.toThrow("between 1 and 10");
  });

  it("rejects malformed SQS batch responses instead of guessing a publish result", async () => {
    const invalidResponses: SendMessageBatchCommandOutput[] = [
      {
        $metadata: {},
        Failed: [],
        Successful: [{ Id: undefined, MD5OfMessageBody: undefined, MessageId: undefined }],
      },
      {
        $metadata: {},
        Failed: [],
        Successful: [{ Id: "other", MD5OfMessageBody: undefined, MessageId: undefined }],
      },
      {
        $metadata: {},
        Failed: [],
        Successful: [
          { Id: "entry_0", MD5OfMessageBody: undefined, MessageId: undefined },
          { Id: "entry_0", MD5OfMessageBody: undefined, MessageId: undefined },
        ],
      },
      {
        $metadata: {},
        Failed: [{ Code: undefined, Id: undefined, Message: undefined, SenderFault: undefined }],
        Successful: [],
      },
      {
        $metadata: {},
        Failed: [{ Code: undefined, Id: "other", Message: undefined, SenderFault: undefined }],
        Successful: [],
      },
      {
        $metadata: {},
        Failed: [
          { Code: undefined, Id: "entry_0", Message: undefined, SenderFault: undefined },
          { Code: undefined, Id: "entry_0", Message: undefined, SenderFault: undefined },
        ],
        Successful: [],
      },
      {
        $metadata: {},
        Failed: [],
        Successful: [],
      },
      {
        $metadata: {},
        Failed: [{ Code: undefined, Id: "entry_0", Message: undefined, SenderFault: undefined }],
        Successful: [{ Id: "entry_0", MD5OfMessageBody: undefined, MessageId: undefined }],
      },
    ];

    for (const batchOutput of invalidResponses) {
      const client = new FakeSqsClient();
      client.batchOutput = batchOutput;
      const queue = new SqsWorkQueue(client, { queueUrl: "queue-url" });
      await expect(queue.publishBatch([{ taskId: taskId("task") }])).rejects.toThrow();
    }

    const overlapping = new FakeSqsClient();
    overlapping.batchOutput = {
      $metadata: {},
      Failed: [{ Code: undefined, Id: "entry_0", Message: undefined, SenderFault: undefined }],
      Successful: [{ Id: "entry_0", MD5OfMessageBody: undefined, MessageId: undefined }],
    };
    await expect(
      new SqsWorkQueue(overlapping, { queueUrl: "queue-url" }).publishBatch([
        { taskId: taskId("one") },
        { taskId: taskId("two") },
      ]),
    ).rejects.toThrow("both successful and failed");

    const noSuccessfulList = new FakeSqsClient();
    noSuccessfulList.batchOutput = {
      $metadata: {},
      Failed: [{ Code: undefined, Id: "entry_0", Message: undefined, SenderFault: undefined }],
      Successful: undefined,
    };
    await expect(
      new SqsWorkQueue(noSuccessfulList, { queueUrl: "queue-url" }).publishBatch([
        { taskId: taskId("failed") },
      ]),
    ).resolves.toEqual([{ kind: "failed" }]);

    const noFailedList = new FakeSqsClient();
    noFailedList.batchOutput = {
      $metadata: {},
      Failed: undefined,
      Successful: [{ Id: "entry_0", MD5OfMessageBody: undefined, MessageId: undefined }],
    };
    await expect(
      new SqsWorkQueue(noFailedList, { queueUrl: "queue-url" }).publishBatch([
        { taskId: taskId("published") },
      ]),
    ).resolves.toEqual([{ kind: "published" }]);
  });

  it("receives and validates valid task notifications", async () => {
    const client = new FakeSqsClient();
    client.receiveOutput = {
      $metadata: {},
      Messages: [
        { Body: JSON.stringify({ taskId: "task-1" }), ReceiptHandle: "r1" },
        { Body: JSON.stringify({ taskId: "task-2" }), ReceiptHandle: "r2" },
      ],
    };
    const queue = new SqsWorkQueue(client, { queueUrl: "queue-url" });
    const controller = new AbortController();
    await expect(
      collect(
        queue.receive({
          abortSignal: controller.signal,
          maxMessages: 2,
          visibilityTimeoutSeconds: 10,
          waitTimeSeconds: 20,
        }),
      ),
    ).resolves.toEqual([
      { receipt: queueReceipt("r1"), taskId: taskId("task-1") },
      { receipt: queueReceipt("r2"), taskId: taskId("task-2") },
    ]);
    expect(client.commands[0]).toBeInstanceOf(ReceiveMessageCommand);

    client.receiveOutput = { $metadata: {} };
    await expect(
      collect(
        queue.receive({
          maxMessages: 1,
          visibilityTimeoutSeconds: 0,
          waitTimeSeconds: 0,
        }),
      ),
    ).resolves.toEqual([]);
  });

  it("does not silently accept malformed notifications", async () => {
    const client = new FakeSqsClient();
    const queue = new SqsWorkQueue(client, { queueUrl: "queue-url" });

    for (const message of [
      { ReceiptHandle: "r" },
      { Body: "not-json", ReceiptHandle: "r" },
      { Body: "[]", ReceiptHandle: "r" },
      { Body: "{}", ReceiptHandle: "r" },
      { Body: JSON.stringify({ taskId: 1 }), ReceiptHandle: "r" },
      { Body: JSON.stringify({ taskId: "task" }) },
    ]) {
      client.receiveOutput = { $metadata: {}, Messages: [message] };
      await expect(
        collect(
          queue.receive({
            maxMessages: 1,
            visibilityTimeoutSeconds: 0,
            waitTimeSeconds: 0,
          }),
        ),
      ).rejects.toBeInstanceOf(QueueMessageFormatError);
    }
  });

  it("validates queue and receive configuration and forwards SQS failures", async () => {
    expect(() => new SqsWorkQueue(new FakeSqsClient(), { queueUrl: " " })).toThrow(TypeError);
    const client = new FakeSqsClient();
    const queue = new SqsWorkQueue(client, { queueUrl: "queue-url" });
    for (const options of [
      { maxMessages: 0, visibilityTimeoutSeconds: 0, waitTimeSeconds: 0 },
      { maxMessages: 11, visibilityTimeoutSeconds: 0, waitTimeSeconds: 0 },
      { maxMessages: 1, visibilityTimeoutSeconds: -1, waitTimeSeconds: 0 },
      { maxMessages: 1, visibilityTimeoutSeconds: 43_201, waitTimeSeconds: 0 },
      { maxMessages: 1, visibilityTimeoutSeconds: 0, waitTimeSeconds: -1 },
      { maxMessages: 1, visibilityTimeoutSeconds: 0, waitTimeSeconds: 21 },
    ]) {
      await expect(collect(queue.receive(options))).rejects.toThrow(RangeError);
    }

    client.sendFailure = true;
    await expect(queue.publish({ taskId: taskId("task") })).rejects.toThrow("unavailable");
    await expect(queue.delete(queueReceipt("receipt"))).rejects.toThrow("unavailable");
  });
});
