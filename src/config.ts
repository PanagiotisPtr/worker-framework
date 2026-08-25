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

export type Environment = Readonly<Record<string, string | undefined>>;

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

function requireQueueUrl(value: string): string {
  const queueUrl = requireName(value, "queueUrl");
  let parsed: URL;
  try {
    parsed = new URL(queueUrl);
  } catch {
    throw new TypeError("queueUrl must be an absolute HTTP(S) URL");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new TypeError("queueUrl must be an absolute HTTP(S) URL");
  }
  return queueUrl;
}

function requireEnvironmentValue(environment: Environment, name: string): string {
  const value = environment[name];
  if (value === undefined || value.trim().length === 0) {
    throw new TypeError(`${name} must be set to a non-empty value`);
  }
  return value;
}

function positiveIntegerFromEnvironment(environment: Environment, name: string): number {
  const raw = requireEnvironmentValue(environment, name);
  if (!/^\d+$/.test(raw)) {
    throw new TypeError(`${name} must be a positive safe integer`);
  }
  return requirePositiveInteger(Number(raw), name);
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
    queueUrl: requireQueueUrl(input.queueUrl),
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

/**
 * Reads every required operational setting explicitly.  Supplying an environment
 * object keeps startup configuration deterministic and makes it straightforward
 * to test or to use a secrets/config provider instead of process.env.
 */
export function workerFrameworkConfigurationFromEnvironment(
  environment: Environment = process.env,
): WorkerFrameworkConfiguration {
  return createWorkerFrameworkConfiguration({
    dispatchLeaseDurationMs: positiveIntegerFromEnvironment(
      environment,
      "WORKER_DISPATCH_LEASE_DURATION_MS",
    ),
    dispatchWatchdogTimeoutMs: positiveIntegerFromEnvironment(
      environment,
      "WORKER_DISPATCH_WATCHDOG_TIMEOUT_MS",
    ),
    leaseDurationMs: positiveIntegerFromEnvironment(environment, "WORKER_LEASE_DURATION_MS"),
    maxFailures: positiveIntegerFromEnvironment(environment, "WORKER_MAX_FAILURES"),
    maxRetryDelayMs: positiveIntegerFromEnvironment(
      environment,
      "WORKER_MAX_RETRY_DELAY_MS",
    ),
    queueUrl: requireEnvironmentValue(environment, "WORKER_QUEUE_URL"),
    retryBaseDelayMs: positiveIntegerFromEnvironment(
      environment,
      "WORKER_RETRY_BASE_DELAY_MS",
    ),
    schedulerIndexName: requireEnvironmentValue(environment, "WORKER_SCHEDULER_INDEX_NAME"),
    schedulerShardCount: positiveIntegerFromEnvironment(
      environment,
      "WORKER_SCHEDULER_SHARD_COUNT",
    ),
    tableName: requireEnvironmentValue(environment, "WORKER_TABLE_NAME"),
    taskType: requireEnvironmentValue(environment, "WORKER_TASK_TYPE"),
  });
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
    hash ^= character.codePointAt(0)!;
    hash = Math.imul(hash, 16777619);
  }

  return schedulerShard((hash >>> 0) % shardCount);
}
