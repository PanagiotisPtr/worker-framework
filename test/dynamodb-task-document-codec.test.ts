import { describe, expect, it } from "vitest";

import {
  createDynamoTaskDocumentCodec,
  defineTask,
  DynamoTaskDocumentCodecError,
  executionEpoch,
  scheduleVersion,
  schedulerShard,
  taskId,
  taskType,
  timestamp,
  workerId,
  type JsonValue,
  type Task,
} from "../src/index.js";

type Payload = { readonly name: string };
type Result = { readonly delivered: boolean };
type Checkpoint = { readonly cursor: number };

function record(value: JsonValue): Record<string, JsonValue> | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, JsonValue>)
    : undefined;
}

const payloadCodec = {
  decode: (value: JsonValue) => {
    const item = record(value);
    return item !== undefined && typeof item.name === "string"
      ? { ok: true as const, value: { name: item.name } }
      : { error: "name", ok: false as const };
  },
  encode: (value: Payload) => ({ name: value.name }),
};

const resultCodec = {
  decode: (value: JsonValue) => {
    const item = record(value);
    return item !== undefined && typeof item.delivered === "boolean"
      ? { ok: true as const, value: { delivered: item.delivered } }
      : { error: "delivered", ok: false as const };
  },
  encode: (value: Result) => ({ delivered: value.delivered }),
};

const checkpointCodec = {
  decode: (value: JsonValue) => {
    const item = record(value);
    return item !== undefined && typeof item.cursor === "number"
      ? { ok: true as const, value: { cursor: item.cursor } }
      : { error: "cursor", ok: false as const };
  },
  encode: (value: Checkpoint) => ({ cursor: value.cursor }),
};

const definition = defineTask<Payload, Result, Checkpoint>({
  checkpoint: checkpointCodec,
  handler: async () => ({ kind: "succeeded", result: { delivered: true } }),
  payload: payloadCodec,
  result: resultCodec,
  taskType: "email",
});

const base = {
  attempt: 1,
  executionEpoch: executionEpoch(2),
  failureCount: 1,
  maxFailures: 3,
  payload: { name: "Ada" },
  recoveryCount: 0,
  scheduleVersion: scheduleVersion(4),
  taskId: taskId("task"),
  taskType: taskType("email"),
};

const tasks: readonly Task<Payload, Result, Checkpoint>[] = [
  {
    ...base,
    scheduler: { at: timestamp(5), reason: "DISPATCH_WATCHDOG", shard: schedulerShard(1) },
    state: "PENDING",
  },
  {
    ...base,
    checkpoint: { cursor: 1 },
    lastError: { code: "RECYCLED", message: "operator recycled the task" },
    scheduler: { at: timestamp(5), reason: "DISPATCH_WATCHDOG", shard: schedulerShard(1) },
    state: "PENDING",
  },
  { ...base, state: "PENDING" },
  {
    ...base,
    checkpoint: { cursor: 2 },
    leaseExpiresAt: timestamp(8),
    ownerId: workerId("worker"),
    scheduler: { at: timestamp(8), reason: "LEASE_EXPIRY", shard: schedulerShard(1) },
    state: "RUNNING",
  },
  {
    ...base,
    lastError: { code: "RETRY", message: "previous attempt failed" },
    leaseExpiresAt: timestamp(8),
    ownerId: workerId("worker"),
    scheduler: { at: timestamp(8), reason: "LEASE_EXPIRY", shard: schedulerShard(1) },
    state: "RUNNING",
  },
  {
    ...base,
    leaseExpiresAt: timestamp(8),
    ownerId: workerId("worker"),
    state: "RUNNING",
  },
  {
    ...base,
    checkpoint: { cursor: 3 },
    lastError: { code: "RETRY", message: "try again" },
    nextAttemptAt: timestamp(9),
    scheduler: { at: timestamp(9), reason: "RETRY", shard: schedulerShard(1) },
    state: "RETRY_WAIT",
  },
  {
    ...base,
    lastError: { code: "RETRY", message: "try again" },
    nextAttemptAt: timestamp(9),
    scheduler: { at: timestamp(9), reason: "RETRY", shard: schedulerShard(1) },
    state: "RETRY_WAIT",
  },
  {
    ...base,
    lastError: { code: "RETRY", message: "try again" },
    nextAttemptAt: timestamp(9),
    state: "RETRY_WAIT",
  },
  { ...base, result: { delivered: true }, state: "SUCCEEDED" },
  {
    ...base,
    lastError: { code: "FAILED", details: { reason: "permanent" }, message: "nope" },
    state: "FAILED",
  },
  { ...base, lastError: { code: "FAILED", message: "nope" }, state: "FAILED" },
  {
    ...base,
    checkpoint: { cursor: 4 },
    lastError: { code: "FAILED", message: "resume later" },
    state: "FAILED",
  },
  // Appended rather than inserted: tests below index into this array by position, so anything
  // added in the middle silently re-points them at a different state.
  //
  // A cancelled task carries its reason, and keeps whatever it had banked — cancelling is a
  // decision that can be regretted.
  { ...base, cancelledReason: "queued by mistake", state: "CANCELLED" },
  {
    ...base,
    cancelledReason: "customer left",
    checkpoint: { cursor: 3 },
    lastError: { code: "RETRY", message: "an earlier attempt failed" },
    state: "CANCELLED",
  },
];

describe("createDynamoTaskDocumentCodec", () => {
  it("round-trips every task state and projects sparse scheduler-index fields", () => {
    const codec = createDynamoTaskDocumentCodec(definition);
    for (const task of tasks) {
      const item = codec.encode(task);
      expect(codec.decode(item)).toEqual(task);
      if ("scheduler" in task && task.scheduler !== undefined) {
        expect(item).toMatchObject({
          schedulerAt: Number(task.scheduler.at),
          schedulerReason: task.scheduler.reason,
          schedulerShard: Number(task.scheduler.shard),
        });
      } else {
        expect(item.schedulerAt).toBeUndefined();
      }
    }
  });

  it("rejects malformed, cross-task-type, and state-inconsistent documents", () => {
    const codec = createDynamoTaskDocumentCodec(definition);
    const valid = codec.encode(tasks[0] as Task<Payload, Result, Checkpoint>);
    const invalid = [
      null,
      { ...valid, attempt: -1 },
      { ...valid, maxFailures: 0 },
      { ...valid, taskId: "" },
      { ...valid, taskType: "other" },
      { ...valid, payload: { wrong: true } },
      { ...valid, payload: undefined },
      { ...valid, payload: ["array"] },
      { ...valid, state: "UNKNOWN" },
      { ...valid, schedulerReason: 1 },
      { ...valid, schedulerReason: "UNKNOWN" },
      { ...valid, schedulerAt: undefined },
      { ...valid, scheduler: { at: 1, reason: "UNKNOWN", shard: 1 } },
      { ...valid, scheduler: { at: 1, reason: "RETRY", shard: 1 } },
      { ...valid, scheduler: { at: Number(valid.schedulerAt), reason: "RETRY", shard: 1 } },
      { ...valid, scheduler: { at: Number(valid.schedulerAt), reason: valid.schedulerReason, shard: 2 } },
      { ...valid, scheduler: { reason: "RETRY" } },
      {
        ...valid,
        schedulerAt: undefined,
        schedulerReason: undefined,
        schedulerShard: undefined,
        scheduler: { at: 5, reason: "DISPATCH_WATCHDOG", shard: 1 },
      },
      { ...valid, scheduler: undefined, schedulerReason: "RETRY" },
      { ...valid, state: "RUNNING" },
      {
        ...createDynamoTaskDocumentCodec(definition).encode(tasks[3] as Task<Payload, Result, Checkpoint>),
        ownerId: "",
      },
      { ...valid, state: "RETRY_WAIT" },
      { ...valid, state: "SUCCEEDED", scheduler: valid.scheduler, result: { delivered: true } },
      { ...valid, state: "FAILED", scheduler: valid.scheduler, lastError: { code: "x", message: "x" } },
      { ...valid, state: "FAILED", scheduler: undefined, lastError: { code: 1, message: "x" } },
      { ...valid, state: "FAILED", schedulerAt: undefined, schedulerReason: undefined, schedulerShard: undefined, lastError: { code: "x", message: 1 } },
      { ...valid, state: "FAILED", schedulerAt: undefined, schedulerReason: undefined, schedulerShard: undefined, lastError: { code: "x", message: "x", details: 1 } },
      { ...valid, state: "FAILED", scheduler: undefined, lastError: { code: "x", message: "x", details: [] } },
    ];
    for (const item of invalid) {
      expect(() => codec.decode(item as Record<string, unknown>)).toThrow(
        DynamoTaskDocumentCodecError,
      );
    }

    expect(codec.encodeCheckpoint({ cursor: 4 })).toEqual({ cursor: 4 });
    expect(codec.encodeResult({ delivered: true })).toEqual({ delivered: true });
    expect(codec.encodeTaskError({ code: "x", message: "x" })).toEqual({
      code: "x",
      message: "x",
    });
  });

  it("requires a checkpoint codec whenever persisted checkpoint state exists", () => {
    const withoutCheckpoint = defineTask<Payload, Result, Checkpoint>({
      handler: async () => ({ kind: "succeeded", result: { delivered: true } }),
      payload: payloadCodec,
      result: resultCodec,
      taskType: "email",
    });
    const codec = createDynamoTaskDocumentCodec(withoutCheckpoint);
    const checkpointed = tasks[3] as Task<Payload, Result, Checkpoint>;
    expect(() => codec.encode(checkpointed)).toThrow("checkpoint");
    const item = createDynamoTaskDocumentCodec(definition).encode(checkpointed);
    expect(() => codec.decode(item)).toThrow("checkpoint");
    const retryItem = createDynamoTaskDocumentCodec(definition).encode(
      tasks[6] as Task<Payload, Result, Checkpoint>,
    );
    expect(() => codec.decode(retryItem)).toThrow("checkpoint");
  });

  it("rejects non-JSON codec output and cyclic malformed DynamoDB values", () => {
    const cyclic: { self?: unknown } = {};
    cyclic.self = cyclic;
    const unsafeDefinition = defineTask<Payload, Result, Checkpoint>({
      checkpoint: checkpointCodec,
      handler: async () => ({ kind: "succeeded", result: { delivered: true } }),
      payload: {
        decode: payloadCodec.decode,
        encode: () => cyclic as unknown as JsonValue,
      },
      result: resultCodec,
      taskType: "email",
    });
    expect(() =>
      createDynamoTaskDocumentCodec(unsafeDefinition).encode(tasks[0] as Task<Payload, Result, Checkpoint>),
    ).toThrow("cycle");

    const dateDefinition = defineTask<Payload, Result, Checkpoint>({
      checkpoint: checkpointCodec,
      handler: async () => ({ kind: "succeeded", result: { delivered: true } }),
      payload: {
        decode: payloadCodec.decode,
        encode: () => new Date() as unknown as JsonValue,
      },
      result: resultCodec,
      taskType: "email",
    });
    expect(() =>
      createDynamoTaskDocumentCodec(dateDefinition).encode(tasks[0] as Task<Payload, Result, Checkpoint>),
    ).toThrow("plain JSON");

    const throwingEncodeDefinition = defineTask<Payload, Result, Checkpoint>({
      checkpoint: checkpointCodec,
      handler: async () => ({ kind: "succeeded", result: { delivered: true } }),
      payload: {
        decode: payloadCodec.decode,
        encode: () => {
          throw new Error("payload encoder unavailable");
        },
      },
      result: resultCodec,
      taskType: "email",
    });
    expect(() =>
      createDynamoTaskDocumentCodec(throwingEncodeDefinition).encode(
        tasks[0] as Task<Payload, Result, Checkpoint>,
      ),
    ).toThrow("payload codec threw during encode");

    const codec = createDynamoTaskDocumentCodec(definition);
    const item = codec.encode(tasks[0] as Task<Payload, Result, Checkpoint>);
    expect(() => codec.decode({ ...item, payload: Number.NaN })).toThrow("non-finite");
    expect(() => codec.decode({ ...item, payload: cyclic })).toThrow("cycle");
    expect(() =>
      codec.encode({ ...tasks[0], taskType: taskType("other") } as Task<Payload, Result, Checkpoint>),
    ).toThrow("taskType");
    expect(() =>
      codec.encode({
        ...tasks[tasks.length - 1],
        lastError: { code: "x", details: new Date() as unknown as import("../src/index.js").JsonObject, message: "x" },
      } as Task<Payload, Result, Checkpoint>),
    ).toThrow("plain JSON");
  });

  it("normalizes unexpected checkpoint-codec failures at the serialization boundary", () => {
    const throwingCheckpointDefinition = defineTask<Payload, Result, Checkpoint>({
      checkpoint: {
        decode: () => {
          throw new Error("checkpoint decoder unavailable");
        },
        encode: checkpointCodec.encode,
      },
      handler: async () => ({ kind: "succeeded", result: { delivered: true } }),
      payload: payloadCodec,
      result: resultCodec,
      taskType: "email",
    });
    const codec = createDynamoTaskDocumentCodec(throwingCheckpointDefinition);
    for (const task of [tasks[3], tasks[6]]) {
      const item = createDynamoTaskDocumentCodec(definition).encode(
        task as Task<Payload, Result, Checkpoint>,
      );
      expect(() => codec.decode(item)).toThrow("checkpoint codec threw during decode");
    }
  });
});

describe("cancelled task documents", () => {
  it("refuses a cancelled document with no reason", () => {
    const codec = createDynamoTaskDocumentCodec(definition);
    const item = codec.encode({ ...base, cancelledReason: "queued by mistake", state: "CANCELLED" });

    // A cancelled task found months later has to say why somebody stopped it. Without the reason
    // it is indistinguishable from a bug, which is the one thing cancelling exists not to look
    // like.
    const { cancelledReason: _reason, ...withoutReason } = item;
    expect(() => codec.decode(withoutReason)).toThrow(/cancelledReason/);
    expect(() => codec.decode({ ...item, cancelledReason: "" })).toThrow(/cancelledReason/);
  });

  it("refuses a cancelled document that still sits in a scheduler shard", () => {
    const codec = createDynamoTaskDocumentCodec(definition);
    const item = codec.encode({ ...base, cancelledReason: "queued by mistake", state: "CANCELLED" });

    // A terminal task in a shard is work the reconciler would keep finding after somebody stopped
    // it deliberately.
    expect(() =>
      codec.decode({
        ...item,
        schedulerAt: 5,
        schedulerReason: "DISPATCH_WATCHDOG",
        schedulerShard: 1,
      }),
    ).toThrow(/scheduler descriptor/);
  });
});

/**
 * `createdAt`, which is optional on purpose.
 *
 * Every task record written before the framework recorded a creation time has no value for it. A
 * required field would make the codec reject those documents outright, so a change that only adds
 * a metric would instead take down every queue with work already in it.
 */
describe("createdAt", () => {
  const codec = createDynamoTaskDocumentCodec(definition);
  const base = tasks[0] as Task<Payload, Result, Checkpoint>;

  it("round-trips a creation time when the task has one", () => {
    const item = codec.encode({ ...base, createdAt: timestamp(1_700_000_000_000) });

    expect(item.createdAt).toBe(1_700_000_000_000);
    expect(codec.decode(item)).toMatchObject({ createdAt: 1_700_000_000_000 });
  });

  it("writes no attribute at all when the task has none", () => {
    // Not `createdAt: undefined`. A record that HAS the field and holds nothing is harder to
    // reason about later than one that plainly predates it.
    const item = codec.encode(base);

    expect("createdAt" in item).toBe(false);
  });

  it("decodes a document written before the field existed", () => {
    const item = codec.encode(base);
    const decoded = codec.decode(item);

    expect(decoded).not.toHaveProperty("createdAt");
    // The point: it decodes at all. A strict read here is an outage on every existing queue.
    expect(decoded).toMatchObject({ taskId: base.taskId });
  });

  /**
   * A value that is present but not a usable timestamp is treated as absent rather than fatal.
   *
   * The job still needs to run. Refusing to decode the whole record because a metrics field is
   * malformed would trade a missing datapoint for a stuck queue, which is the wrong way round.
   */
  it("ignores a creation time that is not a usable timestamp", () => {
    for (const bad of [-1, 1.5, "yesterday", null, Number.MAX_SAFE_INTEGER + 2]) {
      const decoded = codec.decode({ ...codec.encode(base), createdAt: bad });

      expect(decoded).not.toHaveProperty("createdAt");
    }
  });
});
