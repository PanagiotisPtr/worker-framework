import { describe, expect, it } from "vitest";

import {
  addMilliseconds,
  calculateRetryDelayMs,
  createWorkerFrameworkConfiguration,
  executionEpoch,
  hasScheduler,
  isTerminal,
  mathRandomSource,
  normalizeThrownError,
  requireSecureUrl,
  SCHEDULER_SHARD_HASH_VERSION,
  scheduleVersion,
  schedulerShardFor,
  systemClock,
  taskId,
  taskType,
  timestamp,
  versionValue,
  workerId,
  workerFrameworkConfigurationFromEnvironment,
  type PendingTask,
  type RandomSource,
} from "../src/index.js";

const configurationInput = {
  clockSkewAllowanceMs: 1_000,
  dispatchLeaseDurationMs: 5_000,
  dispatchWatchdogTimeoutMs: 10_000,
  leaseDurationMs: 60_000,
  maxFailures: 3,
  maxRecoveries: 5,
  maxRetryDelayMs: 10_000,
  queueUrl: "https://sqs.example.test/queue",
  retryBaseDelayMs: 100,
  schedulerIndexName: "scheduler-index",
  schedulerShardCount: 16,
  tableName: "tasks",
  taskType: "email",
};

const productionEnvironment = {
  WORKER_CLOCK_SKEW_ALLOWANCE_MS: "1000",
  WORKER_DISPATCH_LEASE_DURATION_MS: "5000",
  WORKER_DISPATCH_WATCHDOG_TIMEOUT_MS: "10000",
  WORKER_LEASE_DURATION_MS: "60000",
  WORKER_MAX_FAILURES: "3",
  WORKER_MAX_RECOVERIES: "5",
  WORKER_MAX_RETRY_DELAY_MS: "10000",
  WORKER_QUEUE_URL: "https://sqs.example.test/queue",
  WORKER_RETRY_BASE_DELAY_MS: "100",
  WORKER_SCHEDULER_INDEX_NAME: "scheduler-index",
  WORKER_SCHEDULER_SHARD_COUNT: "16",
  WORKER_TABLE_NAME: "tasks",
  WORKER_TASK_TYPE: "email",
};

describe("contracts and configuration", () => {
  it("brands and validates primitive protocol values", () => {
    expect(String(taskId("task-1"))).toBe("task-1");
    expect(String(taskType("email"))).toBe("email");
    expect(String(workerId("worker-1"))).toBe("worker-1");
    expect(Number(executionEpoch(3))).toBe(3);
    expect(Number(scheduleVersion(4))).toBe(4);
    expect(versionValue(scheduleVersion(4))).toBe(4);
    expect(Number(addMilliseconds(timestamp(4), 6))).toBe(10);

    for (const factory of [
      () => taskId(" "),
      () => taskType(""),
      () => workerId(""),
      () => executionEpoch(-1),
      () => scheduleVersion(1.5),
      () => timestamp(Number.POSITIVE_INFINITY),
      () => addMilliseconds(timestamp(1), -1),
    ]) {
      expect(factory).toThrow(TypeError);
    }
  });

  it("creates a validated production configuration", () => {
    const configuration = createWorkerFrameworkConfiguration(configurationInput);
    expect(configuration.taskType).toBe(taskType("email"));
    expect(configuration.queueUrl).toBe(configurationInput.queueUrl);

    expect(() =>
      createWorkerFrameworkConfiguration({
        ...configurationInput,
        maxRetryDelayMs: 99,
      }),
    ).toThrow(RangeError);
    expect(() =>
      createWorkerFrameworkConfiguration({
        ...configurationInput,
        schedulerShardCount: 0,
      }),
    ).toThrow(TypeError);
    expect(() =>
      createWorkerFrameworkConfiguration({
        ...configurationInput,
        clockSkewAllowanceMs: -1,
      }),
    ).toThrow("non-negative");
    expect(() =>
      createWorkerFrameworkConfiguration({
        ...configurationInput,
        leaseDurationMs: 2_000,
      }),
    ).toThrow("twice clockSkewAllowanceMs");
    expect(() =>
      createWorkerFrameworkConfiguration({
        ...configurationInput,
        queueUrl: " ",
      }),
    ).toThrow(TypeError);
    expect(() =>
      createWorkerFrameworkConfiguration({ ...configurationInput, queueUrl: "not-a-url" }),
    ).toThrow("absolute HTTP(S)");
    expect(() =>
      createWorkerFrameworkConfiguration({ ...configurationInput, queueUrl: "ftp://example.test/queue" }),
    ).toThrow("absolute HTTP(S)");
  });

  it("loads a complete, strict production configuration from an environment object", () => {
    expect(workerFrameworkConfigurationFromEnvironment(productionEnvironment)).toMatchObject({
      schedulerShardCount: 16,
      tableName: "tasks",
      taskType: taskType("email"),
    });
    expect(() =>
      workerFrameworkConfigurationFromEnvironment({
        ...productionEnvironment,
        WORKER_QUEUE_URL: "",
      }),
    ).toThrow("WORKER_QUEUE_URL");
    expect(() =>
      workerFrameworkConfigurationFromEnvironment({
        ...productionEnvironment,
        WORKER_MAX_FAILURES: "1.5",
      }),
    ).toThrow("WORKER_MAX_FAILURES");
    expect(() =>
      workerFrameworkConfigurationFromEnvironment({
        ...productionEnvironment,
        WORKER_CLOCK_SKEW_ALLOWANCE_MS: "-1",
      }),
    ).toThrow("WORKER_CLOCK_SKEW_ALLOWANCE_MS");
  });

  it("calculates bounded full-jitter retry delays and validates random sources", () => {
    const zero: RandomSource = { next: () => 0 };
    const almostOne: RandomSource = { next: () => 0.999999 };
    const configuration = createWorkerFrameworkConfiguration(configurationInput);

    expect(calculateRetryDelayMs(1, configuration, zero)).toBe(0);
    expect(calculateRetryDelayMs(100, configuration, almostOne)).toBe(10_000);
    expect(() => calculateRetryDelayMs(0, configuration, zero)).toThrow(TypeError);
    expect(() =>
      calculateRetryDelayMs(1, configuration, { next: () => 1 }),
    ).toThrow(RangeError);
    expect(() =>
      calculateRetryDelayMs(1, configuration, { next: () => Number.NaN }),
    ).toThrow(RangeError);
  });

  it("uses stable non-negative scheduler shards", () => {
    expect(SCHEDULER_SHARD_HASH_VERSION).toBe("code-point-fnv1a32-v1");
    const first = schedulerShardFor(taskId("stable"), 16);
    expect(first).toBe(schedulerShardFor(taskId("stable"), 16));
    expect(Number(first)).toBeGreaterThanOrEqual(0);
    expect(Number(first)).toBeLessThan(16);
    expect(() => schedulerShardFor(taskId("x"), 0)).toThrow(TypeError);
    expect(mathRandomSource.next()).toBeGreaterThanOrEqual(0);
    expect(Number(systemClock.now())).toBeGreaterThan(0);
  });

  it("narrows schedulable and terminal task states", () => {
    const pending: PendingTask<{ readonly recipient: string }> = {
      attempt: 0,
      executionEpoch: executionEpoch(0),
      failureCount: 0,
      maxFailures: 1,
      payload: { recipient: "a@example.test" },
      recoveryCount: 0,
      scheduleVersion: scheduleVersion(1),
      scheduler: {
        at: timestamp(10),
        reason: "DISPATCH_WATCHDOG",
        shard: schedulerShardFor(taskId("task"), 2),
      },
      state: "PENDING",
      taskId: taskId("task"),
      taskType: taskType("email"),
    };
    expect(hasScheduler(pending)).toBe(true);
    expect(isTerminal(pending)).toBe(false);
  });

  it("normalizes thrown values without persisting Error objects", () => {
    expect(normalizeThrownError(new Error("boom"))).toEqual({
      code: "UNHANDLED_EXCEPTION",
      message: "boom",
    });
    expect(normalizeThrownError("boom")).toEqual({
      code: "UNHANDLED_THROW",
      message: "boom",
    });
    expect(normalizeThrownError({ reason: "boom" })).toEqual({
      code: "UNHANDLED_THROW",
      message: "Task handler threw a non-Error value",
    });
  });
});

/**
 * Plaintext transport for the work queue.
 *
 * Reported against this repo (embedded-video#7): this function is the documented production
 * startup path and it accepted `http://` to any host, so one mistyped or tampered environment
 * variable put every queue operation and its credentials on the wire in the clear. Nothing
 * downstream notices — SQS answers over both — so the only symptom is that the traffic is
 * readable by anyone on the path.
 */
describe("queue URL transport", () => {
  const withQueueUrl = (queueUrl: string) =>
    createWorkerFrameworkConfiguration({ ...configurationInput, queueUrl });

  it("refuses plaintext to a remote host", () => {
    expect(() => withQueueUrl("http://sqs.eu-west-1.amazonaws.com/123/work")).toThrow(/https/);
  });

  it("names the host it refused, so the mistake is obvious from the message", () => {
    expect(() => withQueueUrl("http://sqs.example.test/queue")).toThrow(/sqs\.example\.test/);
  });

  it("accepts https to a remote host", () => {
    expect(withQueueUrl("https://sqs.example.test/queue").queueUrl).toBe(
      "https://sqs.example.test/queue",
    );
  });

  /**
   * Loopback stays allowed. A request that never leaves the machine cannot be read off the wire,
   * and this is how anyone runs against LocalStack or ElasticMQ — refusing it would push people
   * to disable the check rather than satisfy it.
   */
  it("still allows plaintext to loopback, where there is no wire to read", () => {
    for (const host of ["localhost", "127.0.0.1", "[::1]"]) {
      expect(withQueueUrl(`http://${host}:9324/queue`).queueUrl).toBe(`http://${host}:9324/queue`);
    }
  });

  it("still refuses a protocol that is neither", () => {
    expect(() => withQueueUrl("ftp://sqs.example.test/queue")).toThrow(/HTTP\(S\)/);
  });
});

/**
 * `requireSecureUrl` as a reusable guard.
 *
 * Exported because the queue is not the only thing a worker talks to. The framework's own
 * reference handler attached a bearer token to `EMAIL_API_URL` after checking only that it was
 * non-empty — so a plaintext URL there leaked a credential, which is worse than the readable
 * traffic the queue check prevents, and nothing in the response would have said so.
 */
describe("requireSecureUrl", () => {
  it("refuses plaintext to a remote host and names it", () => {
    expect(() => requireSecureUrl("http://provider.example.com/send", "EMAIL_API_URL")).toThrow(
      /EMAIL_API_URL.*provider\.example\.com/s,
    );
  });

  it("allows https", () => {
    expect(requireSecureUrl("https://provider.example.com/send", "EMAIL_API_URL")).toBe(
      "https://provider.example.com/send",
    );
  });

  it("allows plaintext to loopback, so a stub provider in a test still works", () => {
    expect(requireSecureUrl("http://127.0.0.1:8080/send", "EMAIL_API_URL")).toBe(
      "http://127.0.0.1:8080/send",
    );
  });

  it("refuses a non-HTTP protocol", () => {
    expect(() => requireSecureUrl("file:///etc/passwd", "EMAIL_API_URL")).toThrow(/HTTP\(S\)/);
  });

  it("refuses an empty value under the name it was given", () => {
    expect(() => requireSecureUrl("   ", "EMAIL_API_URL")).toThrow(/EMAIL_API_URL/);
  });
});

/**
 * Practical ceilings on configuration.
 *
 * Reported as a billing finding (embedded-video#8): every one of these accepted
 * `Number.MAX_SAFE_INTEGER`, which is not a bound. The values below are deliberately generous —
 * the job is to catch a typo or a paste, not to express an opinion about how anyone runs a queue.
 */
describe("configuration ceilings", () => {
  const withInput = (overrides: Record<string, number>) =>
    createWorkerFrameworkConfiguration({ ...configurationInput, ...overrides });

  it("refuses a shard count that would query itself to death", () => {
    // One DynamoDB query per shard per reconcile pass. At this scale a pass never finishes, the
    // Lambda times out, and the next one starts again from shard zero.
    expect(() => withInput({ schedulerShardCount: Number.MAX_SAFE_INTEGER })).toThrow(RangeError);
  });

  it("refuses retry counts that are not ceilings", () => {
    expect(() => withInput({ maxFailures: Number.MAX_SAFE_INTEGER })).toThrow(RangeError);
    expect(() => withInput({ maxRecoveries: Number.MAX_SAFE_INTEGER })).toThrow(RangeError);
  });

  it("refuses a duration that overflows the arithmetic it feeds", () => {
    // Far outside Node's timer range, so a lease deadline computed from it never fires.
    expect(() => withInput({ leaseDurationMs: Number.MAX_SAFE_INTEGER })).toThrow(RangeError);
    expect(() => withInput({ maxRetryDelayMs: Number.MAX_SAFE_INTEGER })).toThrow(RangeError);
  });

  it("still accepts values any real deployment would use", () => {
    const configuration = withInput({
      leaseDurationMs: 15 * 60 * 1000,
      maxFailures: 10,
      maxRecoveries: 5,
      schedulerShardCount: 16,
    });

    expect(configuration.schedulerShardCount).toBe(16);
  });

  it("defaults the dispatch budget rather than demanding one", () => {
    // Added to bound a cost. Making it mandatory would have broken every existing consumer to
    // do it.
    expect(createWorkerFrameworkConfiguration(configurationInput).maxDispatchAgeMs).toBeGreaterThan(0);
  });
});
