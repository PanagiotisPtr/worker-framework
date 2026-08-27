import {
  GetCommand,
  PutCommand,
  QueryCommand,
  UpdateCommand,
  type GetCommandOutput,
  type PutCommandOutput,
  type QueryCommandOutput,
  type UpdateCommandOutput,
} from "@aws-sdk/lib-dynamodb";

import {
  addMilliseconds,
  hasScheduler,
  timestampValue,
  type FailedTask,
  type FencedWriteResult,
  type PendingTask,
  type RunningTask,
  type Task,
  type TaskError,
  type TaskId,
  type Timestamp,
} from "../contracts.js";
import { IndeterminateClaimError } from "../repository.js";
import type {
  CancelTaskCommand,
  CancelTaskResult,
  CheckpointCommand,
  ClaimInput,
  ClaimResult,
  CompleteCommand,
  CreateTaskResult,
  DispatchLease,
  DispatchLeaseAcquireInput,
  DispatchLeaseResult,
  DueQuery,
  FailCommand,
  FailResult,
  FencedCommand,
  HeartbeatCommand,
  RecycleFailedCommand,
  RecycleFailedResult,
  SchedulerCandidate,
  SchedulerCleanupResult,
  TaskRepository,
} from "../repository.js";

export interface DynamoDbDocumentClient {
  readonly send: {
    (command: GetCommand): Promise<GetCommandOutput>;
    (command: PutCommand): Promise<PutCommandOutput>;
    (command: QueryCommand): Promise<QueryCommandOutput>;
    (command: UpdateCommand): Promise<UpdateCommandOutput>;
  };
}

/**
 * Persistence codec for the canonical top-level task document described by
 * spec.md. Custom codecs may migrate application values, but their encoded
 * control fields must retain the canonical names used by conditional updates.
 */
export interface DynamoTaskDocumentCodec<P, R, C> {
  readonly decode: (item: Record<string, unknown>) => Task<P, R, C>;
  readonly encode: (task: Task<P, R, C>) => Record<string, unknown>;
  readonly encodeCheckpoint: (checkpoint: C) => unknown;
  readonly encodeResult: (result: R) => unknown;
  readonly encodeTaskError: (error: TaskError) => unknown;
}

export interface DynamoDbTaskRepositoryConfiguration {
  readonly schedulerIndexName: string;
  readonly tableName: string;
}

/** A conditional conflict that cannot safely be acknowledged as a lost claim. */
export class IndeterminateClaimConflictError extends IndeterminateClaimError {
  public constructor(taskId: TaskId) {
    super(taskId);
    this.name = "IndeterminateClaimConflictError";
  }
}

function isConditionalCheckFailure(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "name" in error &&
    error.name === "ConditionalCheckFailedException"
  );
}

function canonicalTaskDocument<P, R, C>(
  codec: DynamoTaskDocumentCodec<P, R, C>,
  task: Task<P, R, C>,
): Record<string, unknown> {
  const item = codec.encode(task);
  if (
    item.taskId !== String(task.taskId) ||
    item.state !== task.state ||
    item.executionEpoch !== Number(task.executionEpoch) ||
    item.attempt !== task.attempt ||
    item.failureCount !== task.failureCount ||
    item.recoveryCount !== task.recoveryCount ||
    item.maxFailures !== task.maxFailures ||
    item.scheduleVersion !== Number(task.scheduleVersion)
  ) {
    throw new TypeError("Dynamo task codec must preserve canonical top-level control fields");
  }
  return item;
}

function fencedCondition(input: FencedCommand): {
  readonly ConditionExpression: string;
  readonly ExpressionAttributeNames: Record<string, string>;
  readonly ExpressionAttributeValues: Record<string, unknown>;
} {
  return {
    ConditionExpression:
      "#state = :running AND #epoch = :epoch AND #owner = :owner AND #lease > :leaseCutoff",
    ExpressionAttributeNames: {
      "#epoch": "executionEpoch",
      "#lease": "leaseExpiresAt",
      "#owner": "ownerId",
      "#state": "state",
    },
    ExpressionAttributeValues: {
      ":epoch": Number(input.epoch),
      ":leaseCutoff": timestampValue(input.leaseValidityCutoff ?? input.now),
      ":owner": input.workerId,
      ":running": "RUNNING",
    },
  };
}

function requireEncodedValue(value: unknown, name: string): unknown {
  if (value === undefined) {
    throw new TypeError(`${name} codec must not encode undefined`);
  }
  return value;
}

function eligibilityCutoff(input: {
  readonly eligibilityCutoff?: Timestamp;
  readonly now: Timestamp;
}): Timestamp {
  return input.eligibilityCutoff ?? input.now;
}

function isSameCandidate<P, R, C>(candidate: SchedulerCandidate<P, R, C>): boolean {
  const task = candidate.task;
  return (
    hasScheduler(task) &&
    task.scheduler.at === candidate.scheduler.at &&
    task.scheduler.reason === candidate.scheduler.reason &&
    task.scheduler.shard === candidate.scheduler.shard
  );
}

export class DynamoDbTaskRepository<P, R, C> implements TaskRepository<P, R, C> {
  public constructor(
    private readonly client: DynamoDbDocumentClient,
    private readonly codec: DynamoTaskDocumentCodec<P, R, C>,
    private readonly configuration: DynamoDbTaskRepositoryConfiguration,
  ) {
    if (configuration.tableName.trim().length === 0) {
      throw new TypeError("tableName must be a non-empty string");
    }
    if (configuration.schedulerIndexName.trim().length === 0) {
      throw new TypeError("schedulerIndexName must be a non-empty string");
    }
  }

  public async acquireDispatchLease(
    input: DispatchLeaseAcquireInput<P, R, C>,
  ): Promise<DispatchLeaseResult<P, R, C>> {
    if (!isSameCandidate(input.candidate)) {
      return { kind: "not-acquired" };
    }

    const previous = input.candidate.task;
    const scheduler = input.candidate.scheduler;
    const cutoff = eligibilityCutoff(input);
    if (timestampValue(scheduler.at) > timestampValue(cutoff)) {
      return { kind: "not-acquired" };
    }

    const names: Record<string, string> = {
      "#epoch": "executionEpoch",
      "#legacyScheduler": "scheduler",
      "#schedulerAt": "schedulerAt",
      "#schedulerReason": "schedulerReason",
      "#schedulerShard": "schedulerShard",
      "#state": "state",
      "#version": "scheduleVersion",
    };
    const values: Record<string, unknown> = {
      ":cutoff": timestampValue(cutoff),
      ":epoch": Number(previous.executionEpoch),
      ":newSchedulerAt": timestampValue(
        addMilliseconds(input.now, input.dispatchLeaseDurationMs),
      ),
      ":one": 1,
      ":schedulerAt": timestampValue(scheduler.at),
      ":schedulerReason": scheduler.reason,
      ":schedulerShard": Number(scheduler.shard),
      ":state": previous.state,
      ":version": Number(previous.scheduleVersion),
    };
    const common =
      "#state = :state AND #epoch = :epoch AND #schedulerReason = :schedulerReason " +
      "AND #schedulerAt = :schedulerAt AND #schedulerAt <= :cutoff " +
      "AND #schedulerShard = :schedulerShard AND #version = :version";
    let branch: string;
    switch (scheduler.reason) {
      case "DISPATCH_WATCHDOG":
        if (previous.state !== "PENDING") {
          return { kind: "not-acquired" };
        }
        branch = "#state = :pending";
        values[":pending"] = "PENDING";
        break;
      case "RETRY":
        if (
          previous.state !== "RETRY_WAIT" ||
          timestampValue(previous.nextAttemptAt) > timestampValue(cutoff)
        ) {
          return { kind: "not-acquired" };
        }
        names["#nextAttemptAt"] = "nextAttemptAt";
        values[":nextAttemptAt"] = timestampValue(previous.nextAttemptAt);
        values[":retryWait"] = "RETRY_WAIT";
        branch =
          "#state = :retryWait AND #nextAttemptAt = :nextAttemptAt " +
          "AND #nextAttemptAt <= :cutoff";
        break;
      case "LEASE_EXPIRY":
        if (
          previous.state !== "RUNNING" ||
          timestampValue(previous.leaseExpiresAt) > timestampValue(cutoff)
        ) {
          return { kind: "not-acquired" };
        }
        names["#lease"] = "leaseExpiresAt";
        values[":lease"] = timestampValue(previous.leaseExpiresAt);
        values[":running"] = "RUNNING";
        branch = "#state = :running AND #lease = :lease AND #lease <= :cutoff";
        break;
    }

    const updated = await this.update({
      ConditionExpression: `${common} AND ${branch}`,
      ExpressionAttributeNames: names,
      ExpressionAttributeValues: values,
      Key: { taskId: previous.taskId },
      UpdateExpression:
        "SET #schedulerAt = :newSchedulerAt, #version = #version + :one " +
        "REMOVE #legacyScheduler",
    });
    if (updated === undefined) {
      return { kind: "not-acquired" };
    }
    if (!hasScheduler(updated)) {
      throw new Error("Dispatch-lease update returned a task without a scheduler descriptor");
    }

    return {
      kind: "acquired",
      lease: {
        expectedAt: updated.scheduler.at,
        expectedEpoch: updated.executionEpoch,
        expectedReason: updated.scheduler.reason,
        expectedShard: updated.scheduler.shard,
        expectedState: updated.state,
        expectedVersion: updated.scheduleVersion,
        taskId: updated.taskId,
      },
      task: updated,
    };
  }

  public async checkpoint(
    input: CheckpointCommand<C>,
  ): Promise<FencedWriteResult<P, C, R>> {
    const condition = fencedCondition(input);
    const updated = await this.update({
      ...condition,
      ExpressionAttributeNames: {
        ...condition.ExpressionAttributeNames,
        "#checkpoint": "checkpoint",
      },
      ExpressionAttributeValues: {
        ...condition.ExpressionAttributeValues,
        ":checkpoint": requireEncodedValue(
          this.codec.encodeCheckpoint(input.checkpoint),
          "checkpoint",
        ),
      },
      Key: { taskId: input.taskId },
      UpdateExpression: "SET #checkpoint = :checkpoint",
    });
    if (updated?.state !== "RUNNING") {
      return { kind: "rejected", task: updated ?? (await this.get(input.taskId)) };
    }
    return { kind: "applied", task: updated };
  }

  public async claim(input: ClaimInput): Promise<ClaimResult<P, R, C>> {
    const maxRecoveries = input.maxRecoveries;
    if (!Number.isSafeInteger(maxRecoveries) || maxRecoveries <= 0) {
      throw new TypeError("ClaimInput.maxRecoveries must be a positive safe integer");
    }
    const previous = await this.get(input.taskId);
    if (previous === undefined) {
      return { kind: "not-claimable", reason: "missing", task: undefined };
    }

    const cutoff = eligibilityCutoff(input);
    let source: "expired-lease" | "pending" | "retry";
    let condition: string;
    const names: Record<string, string> = {
      "#attempt": "attempt",
      "#epoch": "executionEpoch",
      "#lease": "leaseExpiresAt",
      "#legacyScheduler": "scheduler",
      "#nextAttemptAt": "nextAttemptAt",
      "#owner": "ownerId",
      "#schedulerAt": "schedulerAt",
      "#schedulerReason": "schedulerReason",
      "#schedulerShard": "schedulerShard",
      "#state": "state",
      "#version": "scheduleVersion",
    };
    const values: Record<string, unknown> = {
      ":leaseExpiry": timestampValue(addMilliseconds(input.now, input.leaseDurationMs)),
      ":leaseReason": "LEASE_EXPIRY",
      ":one": 1,
      ":owner": input.workerId,
      ":running": "RUNNING",
      ":schedulerShard": Number(input.schedulerShard),
    };
    switch (previous.state) {
      case "PENDING":
        source = "pending";
        values[":pending"] = "PENDING";
        condition = "#state = :pending";
        break;
      case "RETRY_WAIT":
        if (timestampValue(previous.nextAttemptAt) > timestampValue(cutoff)) {
          if (!hasScheduler(previous) || previous.scheduler.reason !== "RETRY") {
            throw new IndeterminateClaimConflictError(input.taskId);
          }
          return { kind: "not-claimable", reason: "retry-not-due", task: previous };
        }
        source = "retry";
        values[":cutoff"] = timestampValue(cutoff);
        values[":retryWait"] = "RETRY_WAIT";
        condition = "#state = :retryWait AND #nextAttemptAt <= :cutoff";
        break;
      case "RUNNING":
        if (timestampValue(previous.leaseExpiresAt) > timestampValue(cutoff)) {
          if (!hasScheduler(previous) || previous.scheduler.reason !== "LEASE_EXPIRY") {
            throw new IndeterminateClaimConflictError(input.taskId);
          }
          return { kind: "not-claimable", reason: "lease-active", task: previous };
        }
        if (previous.recoveryCount >= maxRecoveries) {
          return this.exhaustRecovery(previous, input, cutoff, maxRecoveries);
        }
        source = "expired-lease";
        names["#recovery"] = "recoveryCount";
        values[":cutoff"] = timestampValue(cutoff);
        values[":maxRecoveries"] = maxRecoveries;
        condition =
          "#state = :running AND #lease <= :cutoff AND #recovery < :maxRecoveries";
        break;
      case "CANCELLED":
      case "FAILED":
      case "SUCCEEDED":
        // A cancelled task is terminal in exactly the way a failed one is: nothing claims it, and
        // only an explicit administrative action can bring it back.
        return { kind: "not-claimable", reason: "terminal", task: previous };
    }

    const recoveryIncrement = source === "expired-lease" ? ", #recovery = #recovery + :one" : "";
    const updated = await this.update({
      ConditionExpression: condition,
      ExpressionAttributeNames: names,
      ExpressionAttributeValues: values,
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #state = :running, #owner = :owner, #epoch = #epoch + :one, " +
        "#attempt = #attempt + :one, #lease = :leaseExpiry, " +
        "#schedulerReason = :leaseReason, #schedulerAt = :leaseExpiry, " +
        "#schedulerShard = :schedulerShard, #version = #version + :one" +
        `${recoveryIncrement} REMOVE #nextAttemptAt, #legacyScheduler`,
    });
    if (updated === undefined) {
      return this.notClaimableAfterConflict(input, cutoff);
    }
    if (updated.state !== "RUNNING" || !hasScheduler(updated)) {
      throw new Error("Conditional claim returned an invalid RUNNING task");
    }
    return { kind: "claimed", source, task: { ...updated, scheduler: updated.scheduler } };
  }

  public async clearSchedulerDescriptor(
    input: DispatchLease,
  ): Promise<SchedulerCleanupResult<P, R, C>> {
    const updated = await this.update({
      ConditionExpression:
        "#state = :state AND #epoch = :epoch AND #schedulerReason = :schedulerReason " +
        "AND #schedulerAt = :schedulerAt AND #schedulerShard = :schedulerShard " +
        "AND #version = :version",
      ExpressionAttributeNames: {
        "#epoch": "executionEpoch",
        "#legacyScheduler": "scheduler",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#state": "state",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ":epoch": Number(input.expectedEpoch),
        ":one": 1,
        ":schedulerAt": timestampValue(input.expectedAt),
        ":schedulerReason": input.expectedReason,
        ":schedulerShard": Number(input.expectedShard),
        ":state": input.expectedState,
        ":version": Number(input.expectedVersion),
      },
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #version = #version + :one " +
        "REMOVE #schedulerReason, #schedulerAt, #schedulerShard, #legacyScheduler",
    });
    return updated === undefined ? { cleared: false } : { cleared: true, task: updated };
  }

  public async complete(
    input: CompleteCommand<R>,
  ): Promise<
    | { readonly kind: "applied"; readonly task: import("../contracts.js").SucceededTask<P, R> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  > {
    const condition = fencedCondition(input);
    const updated = await this.update({
      ...condition,
      ExpressionAttributeNames: {
        ...condition.ExpressionAttributeNames,
        "#checkpoint": "checkpoint",
        "#lastError": "lastError",
        "#legacyScheduler": "scheduler",
        "#nextAttemptAt": "nextAttemptAt",
        "#result": "result",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ...condition.ExpressionAttributeValues,
        ":one": 1,
        ":result": requireEncodedValue(this.codec.encodeResult(input.result), "result"),
        ":succeeded": "SUCCEEDED",
      },
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #state = :succeeded, #result = :result, #version = #version + :one " +
        "REMOVE #owner, #lease, #nextAttemptAt, #schedulerReason, #schedulerAt, " +
        "#schedulerShard, #legacyScheduler, #checkpoint, #lastError",
    });
    if (updated?.state !== "SUCCEEDED") {
      return { kind: "rejected", task: updated ?? (await this.get(input.taskId)) };
    }
    return { kind: "applied", task: updated };
  }

  /**
   * Retires a task the worker holds, because the work has no subject left.
   *
   * The same fenced condition `complete` carries: a worker whose lease has moved on must not be
   * able to retire a task another worker is now running. The scheduler descriptor is removed for
   * the same reason `cancel` removes it — a CANCELLED task must not sit in a shard the reconciler
   * sweeps, and the codec refuses to decode one that does.
   *
   * The checkpoint is KEPT, exactly as an operator's cancel keeps it. Abandoning is a decision
   * that can be regretted, and what was banked is what a recycle would resume from.
   */
  public async abandon(
    input: import("../repository.js").AbandonTaskCommand,
  ): Promise<
    | { readonly kind: "applied"; readonly task: import("../contracts.js").CancelledTask<P, C> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  > {
    const condition = fencedCondition(input);
    const updated = await this.update({
      ...condition,
      ExpressionAttributeNames: {
        ...condition.ExpressionAttributeNames,
        "#cancelledReason": "cancelledReason",
        "#legacyScheduler": "scheduler",
        "#nextAttemptAt": "nextAttemptAt",
        "#result": "result",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ...condition.ExpressionAttributeValues,
        ":cancelled": "CANCELLED",
        ":one": 1,
        ":reason": input.reason,
      },
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #state = :cancelled, #cancelledReason = :reason, #version = #version + :one " +
        "REMOVE #owner, #lease, #nextAttemptAt, #schedulerReason, #schedulerAt, " +
        "#schedulerShard, #legacyScheduler, #result",
    });
    if (updated?.state !== "CANCELLED") {
      return { kind: "rejected", task: updated ?? (await this.get(input.taskId)) };
    }
    return { kind: "applied", task: updated };
  }

  public async create(task: PendingTask<P, C>): Promise<CreateTaskResult<P, R, C>> {
    try {
      await this.client.send(
        new PutCommand({
          ConditionExpression: "attribute_not_exists(#taskId)",
          ExpressionAttributeNames: { "#taskId": "taskId" },
          Item: canonicalTaskDocument(this.codec, task),
          TableName: this.configuration.tableName,
        }),
      );
      return { kind: "created", task };
    } catch (error) {
      if (!isConditionalCheckFailure(error)) {
        throw error;
      }
      const existing = await this.get(task.taskId);
      if (existing === undefined) {
        throw new Error("Task disappeared after a conditional create conflict");
      }
      return { kind: "exists", task: existing };
    }
  }

  public async fail(input: FailCommand): Promise<FailResult<P, R, C>> {
    const previous = await this.get(input.taskId);
    if (previous?.state !== "RUNNING") {
      return { kind: "rejected", task: previous };
    }

    const condition = fencedCondition(input);
    const error = requireEncodedValue(this.codec.encodeTaskError(input.error), "task error");
    const failureCount = previous.failureCount + (input.retryable ? 1 : 0);
    if (!Number.isSafeInteger(failureCount)) {
      throw new RangeError("failureCount exceeds the safe integer range");
    }
    const retry = input.retryable && failureCount < previous.maxFailures;
    const names: Record<string, string> = {
      ...condition.ExpressionAttributeNames,
      "#failureCount": "failureCount",
      "#lastError": "lastError",
      "#legacyScheduler": "scheduler",
      "#maxFailures": "maxFailures",
      "#nextAttemptAt": "nextAttemptAt",
      "#schedulerAt": "schedulerAt",
      "#schedulerReason": "schedulerReason",
      "#schedulerShard": "schedulerShard",
      "#version": "scheduleVersion",
    };
    const values: Record<string, unknown> = {
      ...condition.ExpressionAttributeValues,
      ":error": error,
      ":failureCount": previous.failureCount,
      ":maxFailures": previous.maxFailures,
      ":one": 1,
    };
    let updateExpression: string;
    if (retry) {
      const schedulerShard = input.schedulerShard ?? previous.scheduler?.shard;
      if (schedulerShard === undefined) {
        throw new Error("A retry transition requires a scheduler shard");
      }
      const nextAttemptAt = addMilliseconds(input.now, input.retryDelayMs);
      values[":nextAttemptAt"] = timestampValue(nextAttemptAt);
      values[":retry"] = "RETRY";
      values[":retryWait"] = "RETRY_WAIT";
      values[":schedulerShard"] = Number(schedulerShard);
      updateExpression =
        "SET #state = :retryWait, #failureCount = #failureCount + :one, " +
        "#lastError = :error, #nextAttemptAt = :nextAttemptAt, " +
        "#schedulerReason = :retry, #schedulerAt = :nextAttemptAt, " +
        "#schedulerShard = :schedulerShard, #version = #version + :one " +
        "REMOVE #owner, #lease, #legacyScheduler";
    } else {
      values[":failed"] = "FAILED";
      const failureIncrement = input.retryable
        ? ", #failureCount = #failureCount + :one"
        : "";
      updateExpression =
        "SET #state = :failed, #lastError = :error, #version = #version + :one" +
        `${failureIncrement} REMOVE #owner, #lease, #nextAttemptAt, #schedulerReason, ` +
        "#schedulerAt, #schedulerShard, #legacyScheduler";
    }

    const updated = await this.update({
      ConditionExpression:
        `${condition.ConditionExpression} AND #failureCount = :failureCount ` +
        "AND #maxFailures = :maxFailures",
      ExpressionAttributeNames: names,
      ExpressionAttributeValues: values,
      Key: { taskId: input.taskId },
      UpdateExpression: updateExpression,
    });
    if (updated === undefined) {
      return { kind: "rejected", task: await this.get(input.taskId) };
    }
    if (retry && updated.state === "RETRY_WAIT") {
      return { kind: "retry-scheduled", task: updated };
    }
    if (!retry && updated.state === "FAILED") {
      return { kind: "failed", task: updated };
    }
    throw new Error("Failure update returned an invalid task state");
  }

  public async get(taskId: TaskId): Promise<Task<P, R, C> | undefined> {
    const response = await this.client.send(
      new GetCommand({
        ConsistentRead: true,
        Key: { taskId },
        TableName: this.configuration.tableName,
      }),
    );
    return response.Item === undefined
      ? undefined
      : this.codec.decode(response.Item as Record<string, unknown>);
  }

  public async heartbeat(
    input: HeartbeatCommand,
  ): Promise<FencedWriteResult<P, C, R>> {
    const condition = fencedCondition(input);
    const leaseExpiresAt = addMilliseconds(input.now, input.leaseDurationMs);
    const updated = await this.update({
      ...condition,
      ExpressionAttributeNames: {
        ...condition.ExpressionAttributeNames,
        "#legacyScheduler": "scheduler",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ...condition.ExpressionAttributeValues,
        ":leaseExpiresAt": timestampValue(leaseExpiresAt),
        ":leaseReason": "LEASE_EXPIRY",
        ":one": 1,
        ":schedulerShard": Number(input.schedulerShard),
      },
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #lease = :leaseExpiresAt, #schedulerReason = :leaseReason, " +
        "#schedulerAt = :leaseExpiresAt, #schedulerShard = :schedulerShard, " +
        "#version = #version + :one REMOVE #legacyScheduler",
    });
    if (updated?.state !== "RUNNING") {
      return { kind: "rejected", task: updated ?? (await this.get(input.taskId)) };
    }
    return { kind: "applied", task: updated };
  }

  public async *listDue(
    query: DueQuery,
  ): AsyncIterable<SchedulerCandidate<P, R, C>> {
    if (!Number.isSafeInteger(query.limit) || query.limit <= 0) {
      throw new TypeError("DueQuery.limit must be a positive safe integer");
    }

    let exclusiveStartKey: Record<string, unknown> | undefined;
    let remaining = query.limit;
    do {
      const response = await this.client.send(
        new QueryCommand({
          ExpressionAttributeNames: {
            "#schedulerAt": "schedulerAt",
            "#schedulerShard": "schedulerShard",
          },
          ExpressionAttributeValues: {
            ":now": timestampValue(query.now),
            ":shard": Number(query.shard),
          },
          IndexName: this.configuration.schedulerIndexName,
          KeyConditionExpression: "#schedulerShard = :shard AND #schedulerAt <= :now",
          Limit: remaining,
          ExclusiveStartKey: exclusiveStartKey,
          TableName: this.configuration.tableName,
        }),
      );
      for (const item of response.Items ?? []) {
        const task = this.codec.decode(item as Record<string, unknown>);
        if (hasScheduler(task)) {
          yield { scheduler: task.scheduler, task };
          remaining -= 1;
          if (remaining === 0) {
            return;
          }
        }
      }
      exclusiveStartKey = response.LastEvaluatedKey as Record<string, unknown> | undefined;
    } while (exclusiveStartKey !== undefined && remaining > 0);
  }

  /**
   * Stops a task an operator no longer wants run.
   *
   * The condition refuses a task that is already terminal — cancelling something SUCCEEDED would
   * rewrite history, and cancelling something already FAILED or CANCELLED changes nothing while
   * looking like it did.
   *
   * **The epoch bump is what makes cancelling a RUNNING task safe.** A worker holding the task is
   * fenced on `executionEpoch`, so once this lands its next checkpoint, heartbeat or completion is
   * refused and it stops. Without the bump the worker would finish and write its own outcome over
   * the cancellation, and the operator's decision would be silently undone by whichever process
   * happened to be mid-flight.
   *
   * The scheduler descriptor goes with it: a terminal task must not sit in a shard the reconciler
   * sweeps, or the repair path would keep finding work that was deliberately stopped.
   */
  public async cancel(input: CancelTaskCommand): Promise<CancelTaskResult<P, R, C>> {
    const updated = await this.update({
      ConditionExpression:
        "#taskType = :taskType AND #state <> :succeeded AND #state <> :failed AND #state <> :cancelled",
      ExpressionAttributeNames: {
        "#cancelledAt": "cancelledAt",
        "#epoch": "executionEpoch",
        "#lease": "leaseExpiresAt",
        "#legacyScheduler": "scheduler",
        "#nextAttemptAt": "nextAttemptAt",
        "#owner": "ownerId",
        "#reason": "cancelledReason",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#state": "state",
        "#taskType": "taskType",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ":cancelled": "CANCELLED",
        ":cancelledAt": timestampValue(input.now),
        ":failed": "FAILED",
        ":one": 1,
        ":reason": input.reason,
        ":succeeded": "SUCCEEDED",
        ":taskType": String(input.taskType),
      },
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #state = :cancelled, #reason = :reason, #cancelledAt = :cancelledAt, " +
        "#epoch = #epoch + :one, #version = #version + :one " +
        "REMOVE #owner, #lease, #nextAttemptAt, #schedulerAt, #schedulerReason, " +
        "#schedulerShard, #legacyScheduler",
    });

    if (updated === undefined) {
      // Either there is no such task, or it is already terminal. Read it back so the caller can
      // say which — "already SUCCEEDED" is a different thing to tell an operator than "no such
      // task", and neither is a fault.
      const current = await this.get(input.taskId);
      return current === undefined
        ? { kind: "not-cancelled" }
        : { kind: "not-cancelled", state: current.state };
    }

    if (updated.state !== "CANCELLED") {
      throw new Error("Cancel update returned a task that is not CANCELLED");
    }

    return { kind: "cancelled", task: updated };
  }

  public async recycleFailed(
    input: RecycleFailedCommand,
  ): Promise<RecycleFailedResult<P, R, C>> {
    const updated = await this.update({
      ConditionExpression: "#state = :failed AND #taskType = :taskType",
      ExpressionAttributeNames: {
        "#createdAt": "createdAt",
        "#failureCount": "failureCount",
        "#lease": "leaseExpiresAt",
        "#legacyScheduler": "scheduler",
        "#nextAttemptAt": "nextAttemptAt",
        "#owner": "ownerId",
        "#recoveryCount": "recoveryCount",
        "#result": "result",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#state": "state",
        "#taskType": "taskType",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ":createdAt": timestampValue(input.now),
        ":failed": "FAILED",
        ":one": 1,
        ":pending": "PENDING",
        ":schedulerAt": timestampValue(
          addMilliseconds(input.now, input.dispatchWatchdogTimeoutMs),
        ),
        ":schedulerReason": "DISPATCH_WATCHDOG",
        ":schedulerShard": Number(input.schedulerShard),
        ":taskType": String(input.taskType),
        ":zero": 0,
      },
      Key: { taskId: input.taskId },
      /**
       * `createdAt` is RESET, and that is the whole point of it being here.
       *
       * A recycled task keeps its original creation time otherwise, so the latency metric would
       * measure from then — including every hour the task sat in FAILED waiting for a human to
       * look at it. An operator recycling a batch of week-old failures on Monday morning would
       * land a week-long sample in the series an SLO is written against, once per task, and the
       * SLO would fire on an operator's action rather than on anything the system did.
       *
       * Recycling is a request for the work to happen again. The clock for "how long did this
       * take" starts when it is asked for, so the field means the current lifecycle's beginning
       * rather than the row's.
       */
      UpdateExpression:
        "SET #state = :pending, #failureCount = :zero, #recoveryCount = :zero, " +
        "#createdAt = :createdAt, " +
        "#schedulerReason = :schedulerReason, #schedulerAt = :schedulerAt, " +
        "#schedulerShard = :schedulerShard, #version = #version + :one " +
        "REMOVE #owner, #lease, #nextAttemptAt, #result, #legacyScheduler",
    });
    if (updated === undefined) {
      return { kind: "not-recycled" };
    }
    if (updated.state !== "PENDING" || !hasScheduler(updated)) {
      throw new Error("Recycle update returned an invalid PENDING task");
    }
    return { kind: "recycled", task: { ...updated, scheduler: updated.scheduler } };
  }

  private async exhaustRecovery(
    previous: RunningTask<P, C>,
    input: ClaimInput,
    cutoff: Timestamp,
    maxRecoveries: number,
  ): Promise<ClaimResult<P, R, C>> {
    const error: TaskError = {
      code: "RECOVERY_LIMIT_REACHED",
      message: `Task exceeded its recovery limit of ${maxRecoveries}`,
    };
    const updated = await this.update({
      ConditionExpression:
        "#state = :running AND #epoch = :epoch AND #owner = :owner " +
        "AND #lease = :lease AND #lease <= :cutoff AND #recovery >= :maxRecoveries",
      ExpressionAttributeNames: {
        "#epoch": "executionEpoch",
        "#lastError": "lastError",
        "#lease": "leaseExpiresAt",
        "#legacyScheduler": "scheduler",
        "#nextAttemptAt": "nextAttemptAt",
        "#owner": "ownerId",
        "#recovery": "recoveryCount",
        "#schedulerAt": "schedulerAt",
        "#schedulerReason": "schedulerReason",
        "#schedulerShard": "schedulerShard",
        "#state": "state",
        "#version": "scheduleVersion",
      },
      ExpressionAttributeValues: {
        ":cutoff": timestampValue(cutoff),
        ":epoch": Number(previous.executionEpoch),
        ":error": requireEncodedValue(this.codec.encodeTaskError(error), "task error"),
        ":failed": "FAILED",
        ":lease": timestampValue(previous.leaseExpiresAt),
        ":maxRecoveries": maxRecoveries,
        ":one": 1,
        ":owner": previous.ownerId,
        ":running": "RUNNING",
      },
      Key: { taskId: input.taskId },
      UpdateExpression:
        "SET #state = :failed, #lastError = :error, #version = #version + :one " +
        "REMOVE #owner, #lease, #nextAttemptAt, #schedulerReason, #schedulerAt, " +
        "#schedulerShard, #legacyScheduler",
    });
    if (updated === undefined) {
      return this.notClaimableAfterConflict(input, cutoff);
    }
    if (updated.state !== "FAILED") {
      throw new Error("Recovery-limit update returned an invalid task state");
    }
    return { kind: "recovery-limit-reached", task: updated as FailedTask<P, C> };
  }

  private async notClaimableAfterConflict(
    input: ClaimInput,
    cutoff: Timestamp,
  ): Promise<ClaimResult<P, R, C>> {
    const current = await this.get(input.taskId);
    if (current === undefined) {
      return { kind: "not-claimable", reason: "missing", task: undefined };
    }
    switch (current.state) {
      case "CANCELLED":
      case "FAILED":
      case "SUCCEEDED":
        return { kind: "not-claimable", reason: "terminal", task: current };
      case "PENDING":
        throw new IndeterminateClaimConflictError(input.taskId);
      case "RETRY_WAIT":
        if (timestampValue(current.nextAttemptAt) <= timestampValue(cutoff)) {
          throw new IndeterminateClaimConflictError(input.taskId);
        }
        if (!hasScheduler(current) || current.scheduler.reason !== "RETRY") {
          throw new IndeterminateClaimConflictError(input.taskId);
        }
        return { kind: "not-claimable", reason: "retry-not-due", task: current };
      case "RUNNING":
        if (timestampValue(current.leaseExpiresAt) <= timestampValue(cutoff)) {
          throw new IndeterminateClaimConflictError(input.taskId);
        }
        if (!hasScheduler(current) || current.scheduler.reason !== "LEASE_EXPIRY") {
          throw new IndeterminateClaimConflictError(input.taskId);
        }
        return { kind: "not-claimable", reason: "lease-active", task: current };
    }
  }

  private async update(input: {
    readonly ConditionExpression: string;
    readonly ExpressionAttributeNames: Record<string, string>;
    readonly ExpressionAttributeValues: Record<string, unknown>;
    readonly Key: Readonly<Record<string, unknown>>;
    readonly UpdateExpression: string;
  }): Promise<Task<P, R, C> | undefined> {
    try {
      const response = await this.client.send(
        new UpdateCommand({
          ...input,
          ReturnValues: "ALL_NEW",
          ReturnValuesOnConditionCheckFailure: "ALL_OLD",
          TableName: this.configuration.tableName,
        }),
      );
      if (response.Attributes === undefined) {
        throw new Error("DynamoDB UpdateItem did not return ALL_NEW attributes");
      }
      return this.codec.decode(response.Attributes as Record<string, unknown>);
    } catch (error) {
      if (isConditionalCheckFailure(error)) {
        return undefined;
      }
      throw error;
    }
  }
}
