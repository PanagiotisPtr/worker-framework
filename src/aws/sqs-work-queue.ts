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

import { queueReceipt, type QueueReceipt } from "../contracts.js";
import {
  decodeWorkNotification,
  WorkNotificationFormatError,
  type BatchPublishOutcome,
  type BatchWorkQueue,
  type ReceiveOptions,
  type ReceivedWorkMessage,
  type WorkNotification,
} from "../queue.js";

export interface SqsCommandClient {
  readonly send: {
    (command: DeleteMessageCommand): Promise<DeleteMessageCommandOutput>;
    (command: ReceiveMessageCommand, options?: { readonly abortSignal?: AbortSignal }): Promise<ReceiveMessageCommandOutput>;
    (command: SendMessageBatchCommand): Promise<SendMessageBatchCommandOutput>;
    (command: SendMessageCommand): Promise<SendMessageCommandOutput>;
  };
}

export interface SqsWorkQueueConfiguration {
  readonly queueUrl: string;
}

/** @deprecated Prefer WorkNotificationFormatError for transport-neutral parsing. */
export class QueueMessageFormatError extends WorkNotificationFormatError {
  public constructor(message: string) {
    super(message);
    this.name = "QueueMessageFormatError";
  }
}

function parseTaskId(body: string | undefined): ReturnType<typeof decodeWorkNotification> {
  try {
    return decodeWorkNotification(body);
  } catch (error) {
    // decodeWorkNotification intentionally normalizes every parse failure.
    throw new QueueMessageFormatError((error as WorkNotificationFormatError).message);
  }
}

function requireReceipt(value: string | undefined): QueueReceipt {
  if (value === undefined) {
    throw new QueueMessageFormatError("SQS message receipt handle is missing");
  }

  return queueReceipt(value);
}

function entryId(index: number): string {
  return `entry_${index}`;
}

function batchOutcomes(
  count: number,
  response: SendMessageBatchCommandOutput,
): readonly BatchPublishOutcome[] {
  const expected = new Set(Array.from({ length: count }, (_value, index) => entryId(index)));
  const successful = new Set<string>();
  const failed = new Set<string>();

  for (const entry of response.Successful ?? []) {
    if (entry.Id === undefined || !expected.has(entry.Id) || successful.has(entry.Id)) {
      throw new Error("SQS batch response has an invalid successful entry");
    }
    successful.add(entry.Id);
  }
  for (const entry of response.Failed ?? []) {
    if (entry.Id === undefined || !expected.has(entry.Id) || failed.has(entry.Id)) {
      throw new Error("SQS batch response has an invalid failed entry");
    }
    failed.add(entry.Id);
  }

  if (successful.size + failed.size !== count) {
    throw new Error("SQS batch response did not account for every entry");
  }
  for (const id of successful) {
    if (failed.has(id)) {
      throw new Error("SQS batch response reports an entry as both successful and failed");
    }
  }

  return Array.from({ length: count }, (_value, index) =>
    successful.has(entryId(index)) ? { kind: "published" as const } : { kind: "failed" as const },
  );
}

export class SqsWorkQueue implements BatchWorkQueue {
  public constructor(
    private readonly client: SqsCommandClient,
    private readonly configuration: SqsWorkQueueConfiguration,
  ) {
    if (configuration.queueUrl.trim().length === 0) {
      throw new TypeError("queueUrl must be a non-empty string");
    }
  }

  public async delete(receipt: QueueReceipt): Promise<void> {
    await this.client.send(
      new DeleteMessageCommand({
        QueueUrl: this.configuration.queueUrl,
        ReceiptHandle: receipt,
      }),
    );
  }

  public async publish(notification: WorkNotification): Promise<void> {
    await this.client.send(
      new SendMessageCommand({
        MessageBody: JSON.stringify({ taskId: notification.taskId }),
        QueueUrl: this.configuration.queueUrl,
      }),
    );
  }

  /**
   * Uses SQS's per-entry batch result rather than treating HTTP 200 as an
   * all-or-nothing success.  SQS accepts at most ten entries per request.
   */
  public async publishBatch(
    notifications: readonly WorkNotification[],
  ): Promise<readonly BatchPublishOutcome[]> {
    if (notifications.length === 0 || notifications.length > 10) {
      throw new RangeError("SQS publishBatch requires between 1 and 10 notifications");
    }

    const response = await this.client.send(
      new SendMessageBatchCommand({
        Entries: notifications.map((notification, index) => ({
          Id: entryId(index),
          MessageBody: JSON.stringify({ taskId: notification.taskId }),
        })),
        QueueUrl: this.configuration.queueUrl,
      }),
    );
    return batchOutcomes(notifications.length, response);
  }

  public async *receive(options: ReceiveOptions): AsyncIterable<ReceivedWorkMessage> {
    this.validateReceiveOptions(options);
    const response = await this.client.send(
      new ReceiveMessageCommand({
        MaxNumberOfMessages: options.maxMessages,
        QueueUrl: this.configuration.queueUrl,
        VisibilityTimeout: options.visibilityTimeoutSeconds,
        WaitTimeSeconds: options.waitTimeSeconds,
      }),
      options.abortSignal === undefined ? undefined : { abortSignal: options.abortSignal },
    );

    for (const message of response.Messages ?? []) {
      yield {
        receipt: requireReceipt(message.ReceiptHandle),
        taskId: parseTaskId(message.Body),
      };
    }
  }

  private validateReceiveOptions(options: ReceiveOptions): void {
    if (!Number.isSafeInteger(options.maxMessages) || options.maxMessages < 1 || options.maxMessages > 10) {
      throw new RangeError("maxMessages must be an integer between 1 and 10");
    }
    if (
      !Number.isSafeInteger(options.visibilityTimeoutSeconds) ||
      options.visibilityTimeoutSeconds < 0 ||
      options.visibilityTimeoutSeconds > 43_200
    ) {
      throw new RangeError("visibilityTimeoutSeconds must be an integer between 0 and 43200");
    }
    if (
      !Number.isSafeInteger(options.waitTimeSeconds) ||
      options.waitTimeSeconds < 0 ||
      options.waitTimeSeconds > 20
    ) {
      throw new RangeError("waitTimeSeconds must be an integer between 0 and 20");
    }
  }
}
