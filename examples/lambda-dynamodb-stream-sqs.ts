/**
 * Deploy these three exports as separate Lambda handlers:
 * - dynamoDbStreamHandler: initial DynamoDB Stream -> SQS dispatch
 * - sqsHandler: SQS -> fenced task execution
 * - reconcilerHandler: scheduled watchdog/retry/lease-expiry recovery
 *
 * It imports the published package name. The repository test configuration
 * maps that name back to the local source so this example is typechecked.
 */
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { SQSClient } from "@aws-sdk/client-sqs";

import {
  createAwsWorkerRuntime,
  createLambdaDynamoDbStreamHandler,
  createLambdaEmfMetricSink,
  createLambdaSqsHandler,
  createScheduledReconcilerHandler,
  defineTask,
  requireSecureUrl,
  workerFrameworkConfigurationFromEnvironment,
  workerId,
  type Codec,
  type JsonObject,
  type JsonValue,
  type LambdaDynamoDbStreamEvent,
  type LambdaDynamoDbStreamBatchResponse,
  type LambdaSqsBatchResponse,
  type LambdaSqsEvent,
} from "@embedded-video/worker-framework";

interface EmailPayload {
  readonly recipientIds: readonly string[];
  readonly subject: string;
}

interface EmailResult {
  readonly sent: number;
}

interface EmailCheckpoint {
  readonly nextRecipient: number;
}

interface LambdaContext {
  readonly awsRequestId: string;
}

function object(value: JsonValue): JsonObject | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return undefined;
  }
  return value as JsonObject;
}

function nonEmptyString(value: JsonValue | undefined): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

function requiredEnvironment(name: string): string {
  const value = process.env[name];
  if (value === undefined || value.trim().length === 0) {
    throw new Error(`${name} must be configured`);
  }
  return value;
}

const emailPayloadCodec: Codec<EmailPayload> = {
  decode: (value) => {
    const candidate = object(value);
    const subject = candidate === undefined ? undefined : nonEmptyString(candidate.subject);
    const rawRecipients = candidate?.recipientIds;
    if (
      subject === undefined ||
      !Array.isArray(rawRecipients) ||
      rawRecipients.length === 0 ||
      rawRecipients.some((recipient) => typeof recipient !== "string" || recipient.trim().length === 0)
    ) {
      return { error: "recipientIds must be a non-empty string array and subject must be non-empty", ok: false };
    }
    return { ok: true, value: { recipientIds: rawRecipients, subject } };
  },
  encode: (value) => ({ recipientIds: value.recipientIds, subject: value.subject }),
};

const emailResultCodec: Codec<EmailResult> = {
  decode: (value) => {
    const sent = object(value)?.sent;
    return typeof sent === "number" && Number.isSafeInteger(sent) && sent >= 0
      ? { ok: true, value: { sent } }
      : { error: "sent must be a safe non-negative integer", ok: false };
  },
  encode: (value) => ({ sent: value.sent }),
};

const emailCheckpointCodec: Codec<EmailCheckpoint> = {
  decode: (value) => {
    const nextRecipient = object(value)?.nextRecipient;
    return typeof nextRecipient === "number" && Number.isSafeInteger(nextRecipient) && nextRecipient >= 0
      ? { ok: true, value: { nextRecipient } }
      : { error: "nextRecipient must be a safe non-negative integer", ok: false };
  },
  encode: (value) => ({ nextRecipient: value.nextRecipient }),
};

async function sendEmail(
  payload: Readonly<{ readonly recipientId: string; readonly subject: string }>,
  idempotencyKey: string,
  abortSignal: AbortSignal,
): Promise<void> {
  /**
   * The provider URL is checked before the token is attached, not after.
   *
   * `requiredEnvironment` only proves a value is non-empty, so `EMAIL_API_URL=http://provider…`
   * used to send this bearer token across a network in the clear — a leaked credential rather
   * than merely readable traffic, and nothing in the response would say so. `requireSecureUrl`
   * refuses plaintext to any host but loopback, so a stub provider in a test still works.
   *
   * Worth doing in an EXAMPLE precisely because it is an example: this file is the shape people
   * copy when they write their own handler, and a copied mistake is the one that spreads.
   */
  const response = await fetch(requireSecureUrl(requiredEnvironment("EMAIL_API_URL"), "EMAIL_API_URL"), {
    body: JSON.stringify(payload),
    headers: {
      Authorization: `Bearer ${requiredEnvironment("EMAIL_API_TOKEN")}`,
      "Content-Type": "application/json",
      "Idempotency-Key": idempotencyKey,
    },
    method: "POST",
    signal: abortSignal,
  });
  if (!response.ok) {
    throw new Error(`email provider returned ${response.status}`);
  }
}

const emailTask = defineTask<EmailPayload, EmailResult, EmailCheckpoint>({
  checkpoint: emailCheckpointCodec,
  handler: async (context) => {
    const firstRecipient = context.task.checkpoint?.nextRecipient ?? 0;
    for (let index = firstRecipient; index < context.task.payload.recipientIds.length; index += 1) {
      const recipientId = context.task.payload.recipientIds[index];
      if (recipientId === undefined) {
        return {
          error: { code: "CHECKPOINT_OUT_OF_RANGE", message: "checkpoint exceeds recipient count" },
          kind: "failed",
        };
      }
      await sendEmail(
        { recipientId, subject: context.task.payload.subject },
        // This key is stable across task recovery epochs and retries.
        `${context.task.taskId}:recipient:${recipientId}`,
        context.abortSignal,
      );
      if ((await context.checkpoint({ nextRecipient: index + 1 })).kind === "rejected") {
        return { error: { code: "LEASE_LOST", message: "ownership changed" }, kind: "retry" };
      }
    }
    return { kind: "succeeded", result: { sent: context.task.payload.recipientIds.length } };
  },
  payload: emailPayloadCodec,
  result: emailResultCodec,
  taskType: "email",
});

const configuration = workerFrameworkConfigurationFromEnvironment();
const dynamoClient = DynamoDBDocumentClient.from(new DynamoDBClient({}));
const sqsClient = new SQSClient({});

function runtime(invocationId: string) {
  return createAwsWorkerRuntime({
    configuration,
    dynamoClient,
    metrics: createLambdaEmfMetricSink({ namespace: "ExampleEmailWorker" }),
    sqsClient,
    task: emailTask,
    workerId: workerId(invocationId),
  });
}

/** Configure this handler with the table's NEW_IMAGE DynamoDB Stream. */
export async function dynamoDbStreamHandler(
  event: LambdaDynamoDbStreamEvent,
  context: LambdaContext,
): Promise<LambdaDynamoDbStreamBatchResponse> {
  const app = runtime(`stream:${context.awsRequestId}`);
  return createLambdaDynamoDbStreamHandler({
    dispatcher: app.initialDispatcher,
    taskDocumentCodec: app.taskDocumentCodec,
  })(event);
}

/** Configure this handler as the SQS event-source mapping target. */
export async function sqsHandler(
  event: LambdaSqsEvent,
  context: LambdaContext,
): Promise<LambdaSqsBatchResponse> {
  return createLambdaSqsHandler(runtime(`worker:${context.awsRequestId}`).worker)(event);
}

/** Invoke this handler periodically with EventBridge Scheduler. */
export async function reconcilerHandler(
  _event: unknown,
  context: LambdaContext,
) {
  return createScheduledReconcilerHandler(
    runtime(`reconciler:${context.awsRequestId}`).reconciler,
    { limitPerShard: 100 },
  )();
}

/** API services use this path when DynamoDB Streams owns initial publication. */
export async function createEmailTask(payload: EmailPayload, requestId: string): Promise<string> {
  const task = await runtime(`producer:${requestId}`).client.create(payload);
  return String(task.taskId);
}
