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
  /**
   * How long a task may keep failing to DISPATCH before it is given up on.
   *
   * Dispatch failures were bounded by nothing. A descriptor is leased, the publish throws, a
   * metric is incremented and the descriptor is left where it is — so it becomes due again, and
   * again, forever. Neither `maxFailures` nor `maxRecoveries` applies, because no handler ever
   * claimed the task. A denied `sqs:SendMessage`, a deleted queue, a mistyped URL or a KMS policy
   * error therefore bills a DynamoDB query, an update and a failed SQS call on every schedule,
   * for as long as the account exists (embedded-video#8).
   *
   * Measured as AGE rather than an attempt count, deliberately: age needs no new persisted field
   * and no migration, and it bounds the thing that actually costs money — how long this repeats —
   * rather than a number whose meaning changes with the schedule interval.
   *
   * A task with no `createdAt` has no age and is never given up on. Those records predate the
   * field, and refusing to dispatch work because it is old enough to lack a timestamp would turn
   * a cost control into an outage.
   */
  readonly maxDispatchAgeMs: number;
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
  /**
   * How long a task may keep failing to DISPATCH before it is given up on.
   *
   * Dispatch failures were bounded by nothing. A descriptor is leased, the publish throws, a
   * metric is incremented and the descriptor is left where it is — so it becomes due again, and
   * again, forever. Neither `maxFailures` nor `maxRecoveries` applies, because no handler ever
   * claimed the task. A denied `sqs:SendMessage`, a deleted queue, a mistyped URL or a KMS policy
   * error therefore bills a DynamoDB query, an update and a failed SQS call on every schedule,
   * for as long as the account exists (embedded-video#8).
   *
   * Measured as AGE rather than an attempt count, deliberately: age needs no new persisted field
   * and no migration, and it bounds the thing that actually costs money — how long this repeats —
   * rather than a number whose meaning changes with the schedule interval.
   *
   * A task with no `createdAt` has no age and is never given up on. Those records predate the
   * field, and refusing to dispatch work because it is old enough to lack a timestamp would turn
   * a cost control into an outage.
   */
  readonly maxDispatchAgeMs?: number;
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

/**
 * Practical ceilings, because "a positive safe integer" is not a bound.
 *
 * Every one of these was accepted at `Number.MAX_SAFE_INTEGER`, which turns a nominal limit into
 * no limit at all. The concrete ones (embedded-video#8):
 *
 *   - `schedulerShardCount` drives ONE DynamoDB query loop per shard on every reconcile pass. At
 *     a million shards a single pass is a million queries; the pass never finishes, the Lambda
 *     times out, and the next one starts from shard zero and does it again — a bill that grows
 *     with a number somebody typed once.
 *   - `maxFailures` and `maxRecoveries` at that scale are not retry ceilings. A permanently
 *     broken handler retries until somebody notices the invoice.
 *   - A duration near the safe-integer limit overflows the timestamp arithmetic it feeds and is
 *     far outside Node's timer range, so a lease deadline computed from it does not fire.
 *
 * The values are deliberately generous — far past any real deployment — because the job here is
 * to catch a typo or a paste, not to express an opinion about how anyone runs their queue.
 */
/**
 * Six hours, when nobody says otherwise.
 *
 * Long enough that a queue outage, a throttle or a deploy window resolves itself and the work
 * still goes out; short enough that a permanently broken configuration stops costing money the
 * same working day. It is a default rather than a requirement so that existing callers keep
 * working — this field was added to bound a cost, and making it mandatory would break every
 * consumer to do it.
 */
const DEFAULT_MAX_DISPATCH_AGE_MS = 6 * 60 * 60 * 1000;

const LIMITS = {
  /** A day. Longer than any lease, retry delay or dispatch window has cause to be. */
  durationMs: 24 * 60 * 60 * 1000,
  /** More attempts than a working system needs and fewer than a runaway one wants. */
  retries: 1_000,
  /** Each shard is a query per pass; a thousand is already a heavy reconcile. */
  shards: 1_000,
} as const;

function requireAtMost(value: number, limit: number, name: string, why: string): number {
  if (value > limit) {
    throw new RangeError(`${name} must be at most ${limit}: ${why}`);
  }
  return value;
}

export function createWorkerFrameworkConfiguration(
  input: WorkerFrameworkConfigurationInput,
): WorkerFrameworkConfiguration {
  const clockSkewAllowanceMs = requireNonNegativeInteger(
    input.clockSkewAllowanceMs,
    "clockSkewAllowanceMs",
  );
  const duration = (value: number, name: string): number =>
    requireAtMost(
      requirePositiveInteger(value, name),
      LIMITS.durationMs,
      name,
      "a longer duration overflows the timestamp arithmetic it feeds and is outside Node's timer range",
    );

  const leaseDurationMs = duration(input.leaseDurationMs, "leaseDurationMs");
  const retryBaseDelayMs = duration(input.retryBaseDelayMs, "retryBaseDelayMs");
  const maxRetryDelayMs = duration(input.maxRetryDelayMs, "maxRetryDelayMs");

  if (maxRetryDelayMs < retryBaseDelayMs) {
    throw new RangeError("maxRetryDelayMs must be greater than or equal to retryBaseDelayMs");
  }
  if (leaseDurationMs <= 2 * clockSkewAllowanceMs) {
    throw new RangeError("leaseDurationMs must be greater than twice clockSkewAllowanceMs");
  }

  return {
    clockSkewAllowanceMs,
    dispatchLeaseDurationMs: duration(input.dispatchLeaseDurationMs, "dispatchLeaseDurationMs"),
    dispatchWatchdogTimeoutMs: duration(
      input.dispatchWatchdogTimeoutMs,
      "dispatchWatchdogTimeoutMs",
    ),
    leaseDurationMs,
    maxDispatchAgeMs: duration(
      input.maxDispatchAgeMs ?? DEFAULT_MAX_DISPATCH_AGE_MS,
      "maxDispatchAgeMs",
    ),
    maxFailures: requireAtMost(
      requirePositiveInteger(input.maxFailures, "maxFailures"),
      LIMITS.retries,
      "maxFailures",
      "a larger value is not a retry ceiling, it is the absence of one",
    ),
    maxRecoveries: requireAtMost(
      requirePositiveInteger(input.maxRecoveries, "maxRecoveries"),
      LIMITS.retries,
      "maxRecoveries",
      "a larger value is not a recovery ceiling, it is the absence of one",
    ),
    maxRetryDelayMs,
    queueUrl: requireQueueUrl(input.queueUrl),
    retryBaseDelayMs,
    schedulerIndexName: requireName(input.schedulerIndexName, "schedulerIndexName"),
    schedulerShardCount: requireAtMost(
      requirePositiveInteger(input.schedulerShardCount, "schedulerShardCount"),
      LIMITS.shards,
      "schedulerShardCount",
      "each shard costs one query on every reconcile pass",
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
