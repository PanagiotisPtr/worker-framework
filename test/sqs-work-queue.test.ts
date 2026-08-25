import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type DeleteMessageCommandOutput,
  type ReceiveMessageCommandOutput,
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
    DeleteMessageCommand | ReceiveMessageCommand | SendMessageCommand
  > = [];
  public receiveOutput: ReceiveMessageCommandOutput = { $metadata: {} };
  public sendFailure = false;

  public async send(command: DeleteMessageCommand): Promise<DeleteMessageCommandOutput>;
  public async send(command: SendMessageCommand): Promise<SendMessageCommandOutput>;
  public async send(
    command: ReceiveMessageCommand,
    _options?: { readonly abortSignal?: AbortSignal },
  ): Promise<ReceiveMessageCommandOutput>;
  public async send(
    command: DeleteMessageCommand | ReceiveMessageCommand | SendMessageCommand,
  ): Promise<DeleteMessageCommandOutput | ReceiveMessageCommandOutput | SendMessageCommandOutput> {
    if (this.sendFailure) {
      throw new Error("SQS unavailable");
    }
    this.commands.push(command);
    if (command instanceof ReceiveMessageCommand) {
      return this.receiveOutput;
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
