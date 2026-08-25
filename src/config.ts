import {
  schedulerShard,
  taskType,
  timestamp,
  type SchedulerShard,
  type TaskId,
  type TaskType,
  type Timestamp,
} from "./contracts.js";

export interface Clock {
  readonly now: () => Timestamp;
}

export interface RandomSource {
  readonly next: () => number;
}

export interface IdGenerator {
  readonly nextTaskId: () => TaskId;
}

export interface WorkerFrameworkConfiguration {
  readonly dispatchLeaseDurationMs: number;
  readonly dispatchWatchdogTimeoutMs: number;
  readonly leaseDurationMs: number;
  readonly maxFailures: number;
  readonly maxRetryDelayMs: number;
  readonly queueUrl: string;
  readonly retryBaseDelayMs: number;
  readonly schedulerIndexName: string;
  readonly schedulerShardCount: number;
  readonly tableName: string;
  readonly taskType: TaskType;
}

export interface WorkerFrameworkConfigurationInput {
  readonly dispatchLeaseDurationMs: number;
  readonly dispatchWatchdogTimeoutMs: number;
  readonly leaseDurationMs: number;
  readonly maxFailures: number;
  readonly maxRetryDelayMs: number;
  readonly queueUrl: string;
  readonly retryBaseDelayMs: number;
  readonly schedulerIndexName: string;
  readonly schedulerShardCount: number;
  readonly tableName: string;
  readonly taskType: string;
}

function requirePositiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError(`${name} must be a positive safe integer`);
  }

  return value;
}

function requireName(value: string, name: string): string {
  if (value.trim().length === 0) {
    throw new TypeError(`${name} must be a non-empty string`);
  }

  return value;
}

export function createWorkerFrameworkConfiguration(
  input: WorkerFrameworkConfigurationInput,
): WorkerFrameworkConfiguration {
  const retryBaseDelayMs = requirePositiveInteger(input.retryBaseDelayMs, "retryBaseDelayMs");
  const maxRetryDelayMs = requirePositiveInteger(input.maxRetryDelayMs, "maxRetryDelayMs");

  if (maxRetryDelayMs < retryBaseDelayMs) {
    throw new RangeError("maxRetryDelayMs must be greater than or equal to retryBaseDelayMs");
  }

  return {
    dispatchLeaseDurationMs: requirePositiveInteger(
      input.dispatchLeaseDurationMs,
      "dispatchLeaseDurationMs",
    ),
    dispatchWatchdogTimeoutMs: requirePositiveInteger(
      input.dispatchWatchdogTimeoutMs,
      "dispatchWatchdogTimeoutMs",
    ),
    leaseDurationMs: requirePositiveInteger(input.leaseDurationMs, "leaseDurationMs"),
    maxFailures: requirePositiveInteger(input.maxFailures, "maxFailures"),
    maxRetryDelayMs,
    queueUrl: requireName(input.queueUrl, "queueUrl"),
    retryBaseDelayMs,
    schedulerIndexName: requireName(input.schedulerIndexName, "schedulerIndexName"),
    schedulerShardCount: requirePositiveInteger(
      input.schedulerShardCount,
      "schedulerShardCount",
    ),
    tableName: requireName(input.tableName, "tableName"),
    taskType: taskType(input.taskType),
  };
}

export const systemClock: Clock = {
  now: () => timestamp(Date.now()),
};

export const mathRandomSource: RandomSource = {
  next: () => Math.random(),
};

export function calculateRetryDelayMs(
  failureCount: number,
  configuration: Pick<
    WorkerFrameworkConfiguration,
    "maxRetryDelayMs" | "retryBaseDelayMs"
  >,
  random: RandomSource,
): number {
  if (!Number.isSafeInteger(failureCount) || failureCount <= 0) {
    throw new TypeError("failureCount must be a positive safe integer");
  }

  const randomValue = random.next();
  if (!Number.isFinite(randomValue) || randomValue < 0 || randomValue >= 1) {
    throw new RangeError("RandomSource.next must return a finite value in [0, 1)");
  }

  const exponent = Math.min(failureCount, 52);
  const unbounded = configuration.retryBaseDelayMs * 2 ** exponent;
  const maximum = Math.min(configuration.maxRetryDelayMs, unbounded);
  return Math.floor(randomValue * (maximum + 1));
}

export function schedulerShardFor(task: TaskId, shardCount: number): SchedulerShard {
  requirePositiveInteger(shardCount, "shardCount");

  let hash = 2166136261;
  for (const character of task) {
    hash ^= character.codePointAt(0) ?? 0;
    hash = Math.imul(hash, 16777619);
  }

  return schedulerShard((hash >>> 0) % shardCount);
}
