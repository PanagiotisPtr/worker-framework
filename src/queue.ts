import type { QueueReceipt, TaskId } from "./contracts.js";

export interface WorkNotification {
  readonly taskId: TaskId;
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

