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

/** Persisted scheduler-shard algorithm identifier; changing it requires migration. */
export const SCHEDULER_SHARD_HASH_VERSION = "code-point-fnv1a32-v1";

export interface WorkerFrameworkConfiguration {
  readonly clockSkewAllowanceMs: number;
  readonly dispatchLeaseDurationMs: number;
  readonly dispatchWatchdogTimeoutMs: number;
  readonly leaseDurationMs: number;
  readonly maxFailures: number;
  readonly maxRecoveries: number;
  readonly maxRetryDelayMs: number;
  readonly queueUrl: string;
  readonly retryBaseDelayMs: number;
  readonly schedulerIndexName: string;
  readonly schedulerShardCount: number;
  readonly tableName: string;
  readonly taskType: TaskType;
}

export interface WorkerFrameworkConfigurationInput {
  readonly clockSkewAllowanceMs: number;
  readonly dispatchLeaseDurationMs: number;
  readonly dispatchWatchdogTimeoutMs: number;
  readonly leaseDurationMs: number;
  readonly maxFailures: number;
  readonly maxRecoveries: number;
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

function requireNonNegativeInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${name} must be a safe non-negative integer`);
  }

  return value;
}

function requireName(value: string, name: string): string {
  if (value.trim().length === 0) {
    throw new TypeError(`${name} must be a non-empty string`);
  }

  return value;
}

/**
 * Hosts that may be reached over plaintext.
 *
 * Loopback only. A request that never leaves the machine cannot be read off the wire, and this is
 * how anyone runs against LocalStack or ElasticMQ — refusing it outright would push people to
 * disable the check rather than satisfy it, which is worse than allowing the case that is
 * genuinely safe.
 */
const PLAINTEXT_HOSTS = new Set(["localhost", "127.0.0.1", "[::1]", "::1"]);

/**
 * An absolute HTTP(S) URL that will not put a secret on the wire in the clear.
 *
 * EXPORTED, because the queue is not the only thing a worker talks to. A handler that attaches a
 * bearer token to an outbound call has exactly the same problem and no obvious place to solve it
 * — the framework's own reference handler had this bug, sending a provider token to whatever
 * `EMAIL_API_URL` happened to say, over whatever protocol it happened to name.
 *
 * Plaintext to LOOPBACK is allowed. A request that never leaves the machine cannot be read off
 * the wire, and it is how anyone runs against LocalStack, ElasticMQ, or a stub provider in a
 * test. Refusing it outright would push people to skip the check rather than satisfy it, which
 * is the worse outcome.
 *
 * Plaintext to anywhere else is refused, and the error names the host. A configuration mistake
 * should stop a worker starting, not be discovered later in a packet capture.
 */
export function requireSecureUrl(value: string, name: string): string {
  const url = requireName(value, name);
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new TypeError(`${name} must be an absolute HTTP(S) URL`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new TypeError(`${name} must be an absolute HTTP(S) URL`);
  }
  if (parsed.protocol === "http:" && !PLAINTEXT_HOSTS.has(parsed.hostname)) {
    throw new TypeError(
      `${name} must use https for a remote host; ${parsed.hostname} was given over plaintext ` +
        "http. Plaintext is permitted only for loopback, where the request never reaches a " +
        "network.",
    );
  }

  return url;
}

function requireQueueUrl(value: string): string {
  return requireSecureUrl(value, "queueUrl");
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

function nonNegativeIntegerFromEnvironment(environment: Environment, name: string): number {
  const raw = requireEnvironmentValue(environment, name);
  if (!/^\d+$/.test(raw)) {
    throw new TypeError(`${name} must be a safe non-negative integer`);
  }
  return requireNonNegativeInteger(Number(raw), name);
}

export function createWorkerFrameworkConfiguration(
  input: WorkerFrameworkConfigurationInput,
): WorkerFrameworkConfiguration {
  const clockSkewAllowanceMs = requireNonNegativeInteger(
    input.clockSkewAllowanceMs,
    "clockSkewAllowanceMs",
  );
  const leaseDurationMs = requirePositiveInteger(input.leaseDurationMs, "leaseDurationMs");
  const retryBaseDelayMs = requirePositiveInteger(input.retryBaseDelayMs, "retryBaseDelayMs");
  const maxRetryDelayMs = requirePositiveInteger(input.maxRetryDelayMs, "maxRetryDelayMs");

  if (maxRetryDelayMs < retryBaseDelayMs) {
    throw new RangeError("maxRetryDelayMs must be greater than or equal to retryBaseDelayMs");
  }
  if (leaseDurationMs <= 2 * clockSkewAllowanceMs) {
    throw new RangeError("leaseDurationMs must be greater than twice clockSkewAllowanceMs");
  }

  return {
    clockSkewAllowanceMs,
    dispatchLeaseDurationMs: requirePositiveInteger(
      input.dispatchLeaseDurationMs,
      "dispatchLeaseDurationMs",
    ),
    dispatchWatchdogTimeoutMs: requirePositiveInteger(
      input.dispatchWatchdogTimeoutMs,
      "dispatchWatchdogTimeoutMs",
    ),
    leaseDurationMs,
    maxFailures: requirePositiveInteger(input.maxFailures, "maxFailures"),
    maxRecoveries: requirePositiveInteger(input.maxRecoveries, "maxRecoveries"),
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
    clockSkewAllowanceMs: nonNegativeIntegerFromEnvironment(
      environment,
      "WORKER_CLOCK_SKEW_ALLOWANCE_MS",
    ),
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
    maxRecoveries: positiveIntegerFromEnvironment(environment, "WORKER_MAX_RECOVERIES"),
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
