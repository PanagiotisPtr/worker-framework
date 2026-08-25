import type { ReconcileReport } from "../framework.js";
import type { Reconciler } from "../runtime.js";

export interface ScheduledReconcilerHandlerOptions {
  readonly limitPerShard?: number;
}

export type ScheduledReconcilerHandler = () => Promise<ReconcileReport>;

/** Creates an EventBridge Scheduler/Lambda handler for one bounded recovery pass. */
export function createScheduledReconcilerHandler(
  reconciler: Reconciler,
  options: ScheduledReconcilerHandlerOptions = {},
): ScheduledReconcilerHandler {
  const limitPerShard = options.limitPerShard ?? 100;
  if (!Number.isSafeInteger(limitPerShard) || limitPerShard <= 0) {
    throw new TypeError("limitPerShard must be a positive safe integer");
  }

  return async () => reconciler.reconcileOnce(limitPerShard);
}
