import { taskId, type QueueReceipt, type TaskId } from "./contracts.js";

export interface WorkNotification {
  readonly taskId: TaskId;
}

/** The outcome at the matching index of a batch publication request. */
export type BatchPublishOutcome =
  | { readonly kind: "published" }
  | { readonly kind: "failed" };

export class WorkNotificationFormatError extends Error {
  public constructor(message: string) {
    super(message);
    this.name = "WorkNotificationFormatError";
  }
}

/** Parses the only queue payload understood by the framework. */
export function decodeWorkNotification(body: string | undefined): TaskId {
  if (body === undefined) {
    throw new WorkNotificationFormatError("Work notification body is missing");
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch {
    throw new WorkNotificationFormatError("Work notification body is not valid JSON");
  }

  if (
    typeof parsed !== "object" ||
    parsed === null ||
    Array.isArray(parsed) ||
    !("taskId" in parsed) ||
    typeof parsed.taskId !== "string"
  ) {
    throw new WorkNotificationFormatError('Work notification body must be {"taskId":"..."}');
  }

  try {
    return taskId(parsed.taskId);
  } catch {
    throw new WorkNotificationFormatError("Work notification taskId is invalid");
  }
}

export interface ReceivedWorkMessage {
  readonly receipt: QueueReceipt;
  readonly taskId: TaskId;
}

export interface ReceiveOptions {
  readonly abortSignal?: AbortSignal;
  readonly maxMessages: number;
  readonly visibilityTimeoutSeconds: number;
  readonly waitTimeSeconds: number;
}

export interface WorkQueue {
  readonly delete: (receipt: QueueReceipt) => Promise<void>;
  readonly publish: (notification: WorkNotification) => Promise<void>;
  readonly receive: (options: ReceiveOptions) => AsyncIterable<ReceivedWorkMessage>;
}

/**
 * Optional capability for transports that can atomically submit several
 * notifications while still reporting success for each entry.  The result is
 * positional so callers retain the exact relationship to their source event.
 */
export interface BatchWorkQueue extends WorkQueue {
  readonly publishBatch: (
    notifications: readonly WorkNotification[],
  ) => Promise<readonly BatchPublishOutcome[]>;
}
