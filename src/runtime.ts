import { randomUUID } from "node:crypto";

import {
  taskId,
  type PendingTask,
  type TaskDefinition,
  type TaskId,
  type WorkerId,
} from "./contracts.js";
import {
  mathRandomSource,
  systemClock,
  type Clock,
  type IdGenerator,
  type RandomSource,
  type WorkerFrameworkConfiguration,
} from "./config.js";
import {
  type CreateTaskRequest,
  type EnqueueTaskResult,
  type FrameworkDependencies,
  type InitialBatchPublishResult,
  type ReconcileReport,
  type WorkerRunResult,
  WorkerFramework,
} from "./framework.js";
import { noopMetricSink, type MetricSink } from "./metrics.js";
import type { ReceivedWorkMessage, WorkQueue } from "./queue.js";
import type { TaskRepository } from "./repository.js";

export interface EnqueueOptions {
  readonly taskId?: TaskId;
}

export interface TaskClient<P, C = never> {
  /** Persists a task and leaves its initial notification to a stream dispatcher. */
  readonly create: (payload: P, options?: EnqueueOptions) => Promise<PendingTask<P, C>>;
  readonly enqueue: (payload: P, options?: EnqueueOptions) => Promise<EnqueueTaskResult<P, C>>;
}

/** Role used by a durable change-data-capture source after task creation. */
export interface InitialTaskDispatcher<P, C = never> {
  readonly dispatch: (
    tasks: readonly PendingTask<P, C>[],
  ) => Promise<readonly InitialBatchPublishResult[]>;
}

export interface TaskAdministrator<P, R = unknown, C = never> {
  /** Re-opens only FAILED work, preserving its checkpoint and republishing it. */
  readonly recycleFailed: (
    taskId: TaskId,
  ) => Promise<import("./framework.js").RecycleFailedTaskResult<P, C>>;

  /**
   * Stops work an operator no longer wants run. Terminal, and NOT a failure — see `cancelTask`.
   *
   * The reason is required: a cancelled task found months later has to say why somebody stopped
   * it, or it is indistinguishable from a bug.
   */
  readonly cancel: (
    taskId: TaskId,
    reason: string,
  ) => Promise<import("./repository.js").CancelTaskResult<P, R, C>>;

  /** Reads one task, whatever state it is in, for an operator to look at. */
  readonly get: (taskId: TaskId) => Promise<import("./contracts.js").Task<P, R, C> | undefined>;
}

export interface WorkerExecutor {
  /** Acknowledge and process a message from a directly-polled WorkQueue. */
  readonly processMessage: (message: ReceivedWorkMessage) => Promise<WorkerRunResult>;
  /** Process a task when a surrounding runtime owns queue acknowledgement. */
  readonly executeTask: (taskId: TaskId) => Promise<WorkerRunResult>;
}

export interface Reconciler {
  readonly reconcileOnce: (limitPerShard?: number) => Promise<ReconcileReport>;
}

export interface WorkerRuntime<P, R, C> {
  readonly admin: TaskAdministrator<P, R, C>;
  readonly client: TaskClient<P, C>;
  readonly initialDispatcher: InitialTaskDispatcher<P, C>;
  readonly reconciler: Reconciler;
  readonly worker: WorkerExecutor;
}

export interface WorkerRuntimeDependencies<P, R, C> {
  readonly clock?: Clock;
  readonly configuration: WorkerFrameworkConfiguration;
  readonly idGenerator?: IdGenerator;
  readonly metrics?: MetricSink;
  readonly random?: RandomSource;
  readonly repository: TaskRepository<P, R, C>;
  readonly task: TaskDefinition<P, R, C>;
  readonly workerId: WorkerId;
  readonly workQueue: WorkQueue;
}

const randomUuidGenerator: IdGenerator = {
  nextTaskId: () => taskId(randomUUID()),
};

function frameworkDependencies<P, R, C>(
  dependencies: WorkerRuntimeDependencies<P, R, C>,
): FrameworkDependencies<P, R, C> {
  return {
    clock: dependencies.clock ?? systemClock,
    configuration: dependencies.configuration,
    idGenerator: dependencies.idGenerator ?? randomUuidGenerator,
    metrics: dependencies.metrics ?? noopMetricSink,
    random: dependencies.random ?? mathRandomSource,
    repository: dependencies.repository,
    taskDefinition: dependencies.task,
    workerId: dependencies.workerId,
    workQueue: dependencies.workQueue,
  };
}

/**
 * The normal application entry point.  It exposes producer, worker, and
 * reconciler roles separately while retaining one fully fenced core protocol.
 */
export function createWorkerRuntime<P, R, C>(
  dependencies: WorkerRuntimeDependencies<P, R, C>,
): WorkerRuntime<P, R, C> {
  const framework = new WorkerFramework(frameworkDependencies(dependencies));
  return {
    admin: {
      recycleFailed: async (nextTaskId) => framework.recycleFailedTask(nextTaskId),
      cancel: async (nextTaskId, reason) => framework.cancelTask(nextTaskId, reason),
      get: async (nextTaskId) => dependencies.repository.get(nextTaskId),
    },
    client: {
      create: async (payload, options) =>
        framework.createTask({
          ...(options?.taskId === undefined ? {} : { taskId: options.taskId }),
          payload,
        } satisfies CreateTaskRequest<P>),
      enqueue: async (payload, options) =>
        framework.enqueueTask({
          ...(options?.taskId === undefined ? {} : { taskId: options.taskId }),
          payload,
        } satisfies CreateTaskRequest<P>),
    },
    initialDispatcher: {
      dispatch: async (tasks) => framework.publishInitialBatch(tasks),
    },
    reconciler: {
      reconcileOnce: async (limitPerShard) => framework.reconcileOnce(limitPerShard),
    },
    worker: {
      executeTask: async (nextTaskId) => framework.executeTask(nextTaskId),
      processMessage: async (message) => framework.runMessage(message),
    },
  };
}
