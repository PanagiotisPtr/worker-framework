import type { AttributeValue } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";

import type { PendingTask } from "../contracts.js";
import type { DynamoTaskDocumentCodec } from "../aws/dynamodb-task-repository.js";
import type { InitialTaskDispatcher } from "../runtime.js";

/** Structural DynamoDB Streams event types; compatible with aws-lambda. */
export interface LambdaDynamoDbStreamRecord {
  readonly eventName?: "INSERT" | "MODIFY" | "REMOVE" | string;
  readonly dynamodb?: {
    readonly NewImage?: Readonly<Record<string, AttributeValue>>;
    readonly SequenceNumber?: string;
  };
}

export interface LambdaDynamoDbStreamEvent {
  readonly Records: readonly LambdaDynamoDbStreamRecord[];
}

export interface LambdaDynamoDbBatchItemFailure {
  readonly itemIdentifier: string;
}

export interface LambdaDynamoDbStreamBatchResponse {
  readonly batchItemFailures: readonly LambdaDynamoDbBatchItemFailure[];
}

export interface LambdaDynamoDbStreamHandlerDependencies<P, R, C> {
  /** The runtime role that sends accepted initial tasks to the work queue. */
  readonly dispatcher: InitialTaskDispatcher<P, C>;
  /** Must be the same codec used by the DynamoDB task repository. */
  readonly taskDocumentCodec: DynamoTaskDocumentCodec<P, R, C>;
}

export type LambdaDynamoDbStreamHandler = (
  event: LambdaDynamoDbStreamEvent,
) => Promise<LambdaDynamoDbStreamBatchResponse>;

interface DispatchEntry<P, C> {
  readonly itemIdentifier: string;
  readonly task: PendingTask<P, C>;
}

const SQS_BATCH_LIMIT = 10;

function sequenceNumber(record: LambdaDynamoDbStreamRecord): string {
  const value = record.dynamodb?.SequenceNumber;
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new TypeError("DynamoDB Stream record sequence number is missing");
  }
  return value;
}

function initialTask<P, R, C>(
  record: LambdaDynamoDbStreamRecord,
  codec: DynamoTaskDocumentCodec<P, R, C>,
): PendingTask<P, C> | undefined {
  if (record.eventName !== "INSERT") {
    return undefined;
  }
  const image = record.dynamodb?.NewImage;
  if (image === undefined) {
    throw new TypeError("DynamoDB Stream INSERT record NewImage is missing");
  }

  const task = codec.decode(unmarshall(image) as Record<string, unknown>);
  return task.state === "PENDING" && task.scheduler?.reason === "DISPATCH_WATCHDOG"
    ? task
    : undefined;
}

/**
 * Creates the change-data-capture dispatcher for the stream-first producer
 * path. It processes only task INSERT records with an initial watchdog,
 * sends up to ten SQS messages per request through the runtime's batch queue,
 * and conditionally removes only the matching watchdog after acceptance.
 *
 * A failed SQS entry is reported by its stream sequence number. Accepted SQS
 * entries are acknowledged even when cleanup is unavailable: the watchdog is
 * intentionally retained for reconciler recovery, and a later duplicate is
 * fenced by the worker's conditional claim.
 */
export function createLambdaDynamoDbStreamHandler<P, R, C>(
  dependencies: LambdaDynamoDbStreamHandlerDependencies<P, R, C>,
): LambdaDynamoDbStreamHandler {
  return async (event) => {
    const failures: LambdaDynamoDbBatchItemFailure[] = [];
    const dispatches: DispatchEntry<P, C>[] = [];

    for (const record of event.Records) {
      const itemIdentifier = sequenceNumber(record);
      try {
        const task = initialTask(record, dependencies.taskDocumentCodec);
        if (task !== undefined) {
          dispatches.push({ itemIdentifier, task });
        }
      } catch {
        failures.push({ itemIdentifier });
      }
    }

    for (let offset = 0; offset < dispatches.length; offset += SQS_BATCH_LIMIT) {
      const group = dispatches.slice(offset, offset + SQS_BATCH_LIMIT);
      try {
        const publications = await dependencies.dispatcher.dispatch(
          group.map((entry) => entry.task),
        );
        if (publications.length !== group.length) {
          throw new Error("initial dispatcher returned a result count different from its request");
        }
        for (const [index, entry] of group.entries()) {
          const publication = publications[index];
          if (publication?.published !== true || publication.taskId !== entry.task.taskId) {
            failures.push({ itemIdentifier: entry.itemIdentifier });
          }
        }
      } catch {
        failures.push(...group.map((entry) => ({ itemIdentifier: entry.itemIdentifier })));
      }
    }

    return { batchItemFailures: failures };
  };
}
