import {
  executionEpoch,
  schedulerShard,
  scheduleVersion,
  taskId,
  taskType,
  timestamp,
  workerId,
  type Codec,
  type JsonObject,
  type JsonValue,
  type SchedulerDescriptor,
  type Task,
  type TaskDefinition,
  type TaskError,
} from "../contracts.js";
import type { DynamoTaskDocumentCodec } from "./dynamodb-task-repository.js";

export class DynamoTaskDocumentCodecError extends Error {
  public constructor(message: string) {
    super(message);
    this.name = "DynamoTaskDocumentCodecError";
  }
}

function fail(message: string): never {
  throw new DynamoTaskDocumentCodecError(message);
}

function record(value: unknown, name: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return fail(`${name} must be an object`);
  }
  return value as Record<string, unknown>;
}

function stringField(value: Record<string, unknown>, name: string): string {
  const field = value[name];
  if (typeof field !== "string") {
    return fail(`${name} must be a string`);
  }
  return field;
}

function nonNegativeInteger(value: Record<string, unknown>, name: string): number {
  const field = value[name];
  if (typeof field !== "number" || !Number.isSafeInteger(field) || field < 0) {
    return fail(`${name} must be a safe non-negative integer`);
  }
  return field;
}

function positiveInteger(value: Record<string, unknown>, name: string): number {
  const field = value[name];
  if (typeof field !== "number" || !Number.isSafeInteger(field) || field <= 0) {
    return fail(`${name} must be a positive safe integer`);
  }
  return field;
}

function jsonValue(value: unknown, name: string, ancestors: ReadonlySet<object> = new Set()): JsonValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      return fail(`${name} cannot contain a non-finite number`);
    }
    return value;
  }
  if (typeof value !== "object") {
    return fail(`${name} must be JSON-serializable`);
  }
  if (ancestors.has(value)) {
    return fail(`${name} cannot contain a cycle`);
  }
  const nextAncestors = new Set(ancestors);
  nextAncestors.add(value);
  if (Array.isArray(value)) {
    return value.map((entry) => jsonValue(entry, name, nextAncestors));
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    return fail(`${name} must contain plain JSON objects`);
  }
  const result: Record<string, JsonValue> = {};
  for (const [key, nested] of Object.entries(value)) {
    /**
     * `defineProperty`, not assignment, and the difference is only visible for one key.
     *
     * `result["__proto__"] = x` does not create a property. It invokes the setter inherited from
     * `Object.prototype` and REPLACES this object's prototype — so a payload carrying a legal own
     * property named `__proto__` came out of here with that key missing and its value grafted
     * onto the prototype chain instead. `Object.keys` no longer showed it, and `result.polluted`
     * answered for a property the object did not have.
     *
     * A task payload is merchant data. That makes this both silent corruption of something a
     * customer sent and a prototype-pollution primitive reachable from outside, which is why it
     * is worth four lines of explanation.
     *
     * `defineProperty` writes an own data property under any name, including that one, and never
     * consults a setter.
     */
    Object.defineProperty(result, key, {
      configurable: true,
      enumerable: true,
      value: jsonValue(nested, name, nextAncestors),
      writable: true,
    });
  }
  return result;
}

function decoded<T>(codec: Codec<T>, value: unknown, name: string): T {
  let result: ReturnType<Codec<T>["decode"]>;
  try {
    result = codec.decode(jsonValue(value, name));
  } catch (error) {
    if (error instanceof DynamoTaskDocumentCodecError) {
      throw error;
    }
    return fail(`${name} codec threw during decode`);
  }
  if (!result.ok) {
    return fail(`${name} is invalid: ${result.error}`);
  }
  return result.value;
}

function encoded<T>(codec: Codec<T>, value: T, name: string): JsonValue {
  try {
    return jsonValue(codec.encode(value), name);
  } catch (error) {
    if (error instanceof DynamoTaskDocumentCodecError) {
      throw error;
    }
    return fail(`${name} codec threw during encode`);
  }
}

function scheduler(value: Record<string, unknown>): SchedulerDescriptor | undefined {
  const present = ["schedulerAt", "schedulerReason", "schedulerShard"].filter(
    (name) => value[name] !== undefined,
  );
  if (present.length === 0) {
    if (value.scheduler !== undefined) {
      return fail("legacy scheduler requires the canonical scheduler descriptor fields");
    }
    return undefined;
  }
  if (present.length !== 3) {
    return fail("scheduler descriptor fields must be all present or all absent");
  }
  const reason = stringField(value, "schedulerReason");
  if (reason !== "DISPATCH_WATCHDOG" && reason !== "LEASE_EXPIRY" && reason !== "RETRY") {
    return fail("schedulerReason is invalid");
  }
  try {
    const result: SchedulerDescriptor = {
      at: timestamp(nonNegativeInteger(value, "schedulerAt")),
      reason,
      shard: schedulerShard(nonNegativeInteger(value, "schedulerShard")),
    };
    if (value.scheduler !== undefined) {
      const legacy = record(value.scheduler, "scheduler");
      if (
        nonNegativeInteger(legacy, "at") !== Number(result.at) ||
        stringField(legacy, "reason") !== result.reason ||
        nonNegativeInteger(legacy, "shard") !== Number(result.shard)
      ) {
        return fail("legacy scheduler object does not match the scheduler descriptor fields");
      }
    }
    return result;
  } catch {
    return fail("scheduler is invalid");
  }
}

function optionalCheckpoint<C>(
  value: Record<string, unknown>,
  codec: Codec<C> | undefined,
): { readonly checkpoint?: C } {
  if (!("checkpoint" in value)) {
    return {};
  }
  if (codec === undefined) {
    return fail("checkpoint is present but no checkpoint codec is configured");
  }
  return { checkpoint: decoded(codec, value.checkpoint, "checkpoint") };
}

function taskError(value: unknown): TaskError {
  const error = record(value, "lastError");
  const code = stringField(error, "code");
  const message = stringField(error, "message");
  if ("details" in error) {
    const details = jsonValue(error.details, "lastError.details");
    if (typeof details !== "object" || details === null || Array.isArray(details)) {
      return fail("lastError.details must be a JSON object");
    }
    return { code, details: details as JsonObject, message };
  }
  return { code, message };
}

function schedulerFields(descriptor: SchedulerDescriptor | undefined): Record<string, unknown> {
  if (descriptor === undefined) {
    return {};
  }
  return {
    schedulerAt: Number(descriptor.at),
    schedulerReason: descriptor.reason,
    schedulerShard: Number(descriptor.shard),
  };
}

function taskScheduler(descriptor: SchedulerDescriptor | undefined): {
  readonly scheduler?: SchedulerDescriptor;
} {
  return descriptor === undefined ? {} : { scheduler: descriptor };
}

/**
 * Creates a strict DynamoDB document codec directly from defineTask().  It is
 * the canonical persistence boundary for payload, result, and checkpoint data.
 */
export function createDynamoTaskDocumentCodec<P, R, C>(
  definition: TaskDefinition<P, R, C>,
): DynamoTaskDocumentCodec<P, R, C> {
  return {
    decode: (item) => {
      const value = record(item, "task document");
      let base: {
        readonly attempt: number;
        readonly createdAt?: ReturnType<typeof timestamp>;
        readonly executionEpoch: ReturnType<typeof executionEpoch>;
        readonly failureCount: number;
        readonly maxFailures: number;
        readonly payload: P;
        readonly recoveryCount: number;
        readonly scheduleVersion: ReturnType<typeof scheduleVersion>;
        readonly taskId: ReturnType<typeof taskId>;
        readonly taskType: ReturnType<typeof taskType>;
      };
      try {
        const storedTaskType = taskType(stringField(value, "taskType"));
        if (storedTaskType !== definition.taskType) {
          return fail(`taskType ${storedTaskType} does not match ${definition.taskType}`);
        }
        base = {
          attempt: nonNegativeInteger(value, "attempt"),
          // Absent on every record written before this field existed, which is why it is read
          // permissively rather than through `nonNegativeInteger`: a strict read would reject
          // those records and take down every queue that already had work in it.
          ...(typeof value.createdAt === "number" && Number.isSafeInteger(value.createdAt) && value.createdAt >= 0
            ? { createdAt: timestamp(value.createdAt) }
            : {}),
          executionEpoch: executionEpoch(nonNegativeInteger(value, "executionEpoch")),
          failureCount: nonNegativeInteger(value, "failureCount"),
          maxFailures: positiveInteger(value, "maxFailures"),
          payload: decoded(definition.payloadCodec, value.payload, "payload"),
          recoveryCount: nonNegativeInteger(value, "recoveryCount"),
          scheduleVersion: scheduleVersion(nonNegativeInteger(value, "scheduleVersion")),
          taskId: taskId(stringField(value, "taskId")),
          taskType: storedTaskType,
        };
      } catch (error) {
        if (error instanceof DynamoTaskDocumentCodecError) {
          throw error;
        }
        return fail("task document has invalid base fields");
      }

      const descriptor = scheduler(value);
      switch (stringField(value, "state")) {
        case "PENDING":
          if (descriptor !== undefined && descriptor.reason !== "DISPATCH_WATCHDOG") {
            return fail("PENDING tasks can only have a dispatch-watchdog descriptor");
          }
          return {
            ...base,
            ...optionalCheckpoint(value, definition.checkpointCodec),
            ...(value.lastError === undefined ? {} : { lastError: taskError(value.lastError) }),
            ...taskScheduler(descriptor),
            state: "PENDING",
          };
        case "RUNNING": {
          if (descriptor !== undefined && descriptor.reason !== "LEASE_EXPIRY") {
            return fail("RUNNING tasks can only have a lease-expiry scheduler descriptor");
          }
          try {
            return {
              ...base,
              ...optionalCheckpoint(value, definition.checkpointCodec),
              ...(value.lastError === undefined ? {} : { lastError: taskError(value.lastError) }),
              leaseExpiresAt: timestamp(nonNegativeInteger(value, "leaseExpiresAt")),
              ownerId: workerId(stringField(value, "ownerId")),
              ...taskScheduler(descriptor),
              state: "RUNNING",
            };
          } catch (error) {
            if (error instanceof DynamoTaskDocumentCodecError) {
              throw error;
            }
            return fail("RUNNING task is invalid");
          }
        }
        case "RETRY_WAIT": {
          if (descriptor !== undefined && descriptor.reason !== "RETRY") {
            return fail("RETRY_WAIT tasks can only have a retry scheduler descriptor");
          }
          return {
            ...base,
            ...optionalCheckpoint(value, definition.checkpointCodec),
            lastError: taskError(value.lastError),
            nextAttemptAt: timestamp(nonNegativeInteger(value, "nextAttemptAt")),
            ...taskScheduler(descriptor),
            state: "RETRY_WAIT",
          };
        }
        case "SUCCEEDED":
          if (descriptor !== undefined) {
            return fail("SUCCEEDED tasks cannot have a scheduler descriptor");
          }
          return { ...base, result: decoded(definition.resultCodec, value.result, "result"), state: "SUCCEEDED" };
        case "FAILED":
          if (descriptor !== undefined) {
            return fail("FAILED tasks cannot have a scheduler descriptor");
          }
          return {
            ...base,
            ...optionalCheckpoint(value, definition.checkpointCodec),
            lastError: taskError(value.lastError),
            state: "FAILED",
          };
        case "CANCELLED": {
          if (descriptor !== undefined) {
            return fail("CANCELLED tasks cannot have a scheduler descriptor");
          }

          // The reason is required on the wire as well as in the type: a cancelled task found
          // months later has to say why somebody stopped it, and a record without one is a record
          // that lost the only thing distinguishing a deliberate stop from a bug.
          const reason = value.cancelledReason;
          if (typeof reason !== "string" || reason.length === 0) {
            return fail("CANCELLED tasks must carry a cancelledReason");
          }

          return {
            ...base,
            ...optionalCheckpoint(value, definition.checkpointCodec),
            ...(value.lastError === undefined
              ? {}
              : { lastError: taskError(value.lastError) }),
            cancelledReason: reason,
            state: "CANCELLED",
          };
        }
        default:
          return fail("state is invalid");
      }
    },
    encodeCheckpoint: (checkpoint) =>
      encodedCheckpoint(definition.checkpointCodec, checkpoint),
    encodeResult: (result) => encoded(definition.resultCodec, result, "result"),
    encodeTaskError: (error) => taskError(error),
    encode: (task) => {
      if (task.taskType !== definition.taskType) {
        return fail(`taskType ${task.taskType} does not match ${definition.taskType}`);
      }
      const base = {
        attempt: task.attempt,
        // Written only when the task has one. Persisting `undefined` would put an empty attribute
        // on the row, and a record that HAS the field but holds nothing is harder to reason about
        // later than one that simply predates it.
        ...(task.createdAt === undefined ? {} : { createdAt: Number(task.createdAt) }),
        executionEpoch: Number(task.executionEpoch),
        failureCount: task.failureCount,
        maxFailures: task.maxFailures,
        payload: encoded(definition.payloadCodec, task.payload, "payload"),
        recoveryCount: task.recoveryCount,
        scheduleVersion: Number(task.scheduleVersion),
        taskId: String(task.taskId),
        taskType: String(task.taskType),
      };
      switch (task.state) {
        case "PENDING":
          return {
            ...base,
            ...(task.checkpoint === undefined
              ? {}
              : { checkpoint: encodedCheckpoint(definition.checkpointCodec, task.checkpoint) }),
            ...(task.lastError === undefined ? {} : { lastError: taskError(task.lastError) }),
            ...schedulerFields(task.scheduler),
            state: task.state,
          };
        case "RUNNING":
          return {
            ...base,
            ...(task.checkpoint === undefined
              ? {}
                : { checkpoint: encodedCheckpoint(definition.checkpointCodec, task.checkpoint) }),
            ...(task.lastError === undefined ? {} : { lastError: taskError(task.lastError) }),
            leaseExpiresAt: Number(task.leaseExpiresAt),
            ownerId: String(task.ownerId),
            ...schedulerFields(task.scheduler),
            state: task.state,
          };
        case "RETRY_WAIT":
          return {
            ...base,
            ...(task.checkpoint === undefined
              ? {}
                : { checkpoint: encodedCheckpoint(definition.checkpointCodec, task.checkpoint) }),
            lastError: taskError(task.lastError),
            nextAttemptAt: Number(task.nextAttemptAt),
            ...schedulerFields(task.scheduler),
            state: task.state,
          };
        case "SUCCEEDED":
          return { ...base, result: encoded(definition.resultCodec, task.result, "result"), state: task.state };
        case "CANCELLED":
          return {
            ...base,
            ...(task.checkpoint === undefined
              ? {}
              : { checkpoint: encodedCheckpoint(definition.checkpointCodec, task.checkpoint) }),
            // Kept, because cancelling is a decision that can be regretted: what was banked is
            // what a recycle would resume from.
            ...(task.lastError === undefined ? {} : { lastError: taskError(task.lastError) }),
            cancelledReason: task.cancelledReason,
            state: task.state,
          };
        case "FAILED":
          return {
            ...base,
            ...(task.checkpoint === undefined
              ? {}
              : { checkpoint: encodedCheckpoint(definition.checkpointCodec, task.checkpoint) }),
            lastError: taskError(task.lastError),
            state: task.state,
          };
      }
    },
  };
}

function encodedCheckpoint<C>(codec: Codec<C> | undefined, value: C): JsonValue {
  if (codec === undefined) {
    return fail("checkpoint is present but no checkpoint codec is configured");
  }
  return encoded(codec, value, "checkpoint");
}
