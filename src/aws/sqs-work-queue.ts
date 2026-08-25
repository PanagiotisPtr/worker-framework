import {
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SendMessageCommand,
  type DeleteMessageCommandOutput,
  type ReceiveMessageCommandOutput,
  type SendMessageCommandOutput,
} from "@aws-sdk/client-sqs";

import { queueReceipt, taskId, type QueueReceipt } from "../contracts.js";
import type { ReceiveOptions, ReceivedWorkMessage, WorkNotification, WorkQueue } from "../queue.js";

export interface SqsCommandClient {
  readonly send: {
    (command: DeleteMessageCommand): Promise<DeleteMessageCommandOutput>;
    (command: ReceiveMessageCommand, options?: { readonly abortSignal?: AbortSignal }): Promise<ReceiveMessageCommandOutput>;
    (command: SendMessageCommand): Promise<SendMessageCommandOutput>;
  };
}

export interface SqsWorkQueueConfiguration {
  readonly queueUrl: string;
}

export class QueueMessageFormatError extends Error {
  public constructor(message: string) {
    super(message);
    this.name = "QueueMessageFormatError";
  }
}

function parseTaskId(body: string | undefined): ReturnType<typeof taskId> {
  if (body === undefined) {
    throw new QueueMessageFormatError("SQS message body is missing");
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    throw new QueueMessageFormatError("SQS message body is not valid JSON");
  }

  if (
    typeof parsed !== "object" ||
    parsed === null ||
    Array.isArray(parsed) ||
    !("taskId" in parsed) ||
    typeof parsed.taskId !== "string"
  ) {
    throw new QueueMessageFormatError('SQS message body must be {"taskId":"..."}');
  }

  return taskId(parsed.taskId);
}

function requireReceipt(value: string | undefined): QueueReceipt {
  if (value === undefined) {
    throw new QueueMessageFormatError("SQS message receipt handle is missing");
  }

  return queueReceipt(value);
}

export class SqsWorkQueue implements WorkQueue {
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

