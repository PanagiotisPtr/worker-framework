import { decodeWorkNotification } from "../queue.js";
import type { WorkerExecutor } from "../runtime.js";

/** Structural SQS event types; compatible with aws-lambda without requiring it. */
export interface LambdaSqsRecord {
  readonly body: string;
  readonly messageId: string;
}

export interface LambdaSqsEvent {
  readonly Records: readonly LambdaSqsRecord[];
}

export interface LambdaBatchItemFailure {
  readonly itemIdentifier: string;
}

export interface LambdaSqsBatchResponse {
  readonly batchItemFailures: readonly LambdaBatchItemFailure[];
}

export interface LambdaSqsHandlerOptions {
  /** FIFO queues stop at the first failure so later messages retain ordering. */
  readonly fifo?: boolean;
}

export type LambdaSqsHandler = (
  event: LambdaSqsEvent,
) => Promise<LambdaSqsBatchResponse>;

function recordIdentifier(record: LambdaSqsRecord): string {
  if (typeof record.messageId !== "string" || record.messageId.trim().length === 0) {
    throw new TypeError("SQS record messageId must be a non-empty string");
  }
  return record.messageId;
}

/**
 * Adapts the core executor to Lambda's event-source acknowledgement model.
 * All durable framework outcomes are acknowledged; only malformed messages and
 * unexpected infrastructure errors are returned for SQS retry/DLQ handling.
 */
export function createLambdaSqsHandler(
  worker: Pick<WorkerExecutor, "executeTask">,
  options: LambdaSqsHandlerOptions = {},
): LambdaSqsHandler {
  return async (event) => {
    const failures: LambdaBatchItemFailure[] = [];
    for (let index = 0; index < event.Records.length; index += 1) {
      const record = event.Records[index];
      if (record === undefined) {
        throw new TypeError("SQS event record is missing");
      }
      const itemIdentifier = recordIdentifier(record);
      try {
        await worker.executeTask(decodeWorkNotification(record.body));
      } catch {
        failures.push({ itemIdentifier });
        if (options.fifo === true) {
          for (const remaining of event.Records.slice(index + 1)) {
            failures.push({ itemIdentifier: recordIdentifier(remaining) });
          }
          break;
        }
      }
    }
    return { batchItemFailures: failures };
  };
}
