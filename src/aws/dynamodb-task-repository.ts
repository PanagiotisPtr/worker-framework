import {
  GetCommand,
  PutCommand,
  QueryCommand,
  type GetCommandOutput,
  type PutCommandOutput,
  type QueryCommandOutput,
} from "@aws-sdk/lib-dynamodb";

import {
  hasScheduler,
  timestampValue,
  type FencedWriteResult,
  type PendingTask,
  type RunningTask,
  type Task,
  type TaskId,
} from "../contracts.js";
import { InMemoryTaskRepository } from "../in-memory.js";
import type {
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
  SchedulerCandidate,
  SchedulerCleanupResult,
  TaskRepository,
} from "../repository.js";

export interface DynamoDbDocumentClient {
  readonly send: {
    (command: GetCommand): Promise<GetCommandOutput>;
    (command: PutCommand): Promise<PutCommandOutput>;
    (command: QueryCommand): Promise<QueryCommandOutput>;
  };
}

export interface DynamoTaskDocumentCodec<P, R, C> {
  readonly decode: (item: Record<string, unknown>) => Task<P, R, C>;
  readonly encode: (task: Task<P, R, C>) => Record<string, unknown>;
}

export interface DynamoDbTaskRepositoryConfiguration {
  readonly schedulerIndexName: string;
  readonly tableName: string;
}

function isConditionalCheckFailure(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "name" in error &&
    error.name === "ConditionalCheckFailedException"
  );
}

function conditionFor<P, R, C>(task: Task<P, R, C>): {
  readonly ConditionExpression: string;
  readonly ExpressionAttributeNames: Record<string, string>;
  readonly ExpressionAttributeValues: Record<string, unknown>;
} {
  const names: Record<string, string> = {
    "#epoch": "executionEpoch",
    "#state": "state",
    "#taskId": "taskId",
    "#version": "scheduleVersion",
  };
  const values: Record<string, unknown> = {
    ":epoch": Number(task.executionEpoch),
    ":state": task.state,
    ":taskId": task.taskId,
    ":version": Number(task.scheduleVersion),
  };

  return {
    ConditionExpression:
      "#taskId = :taskId AND #state = :state AND #epoch = :epoch AND #version = :version",
    ExpressionAttributeNames: names,
    ExpressionAttributeValues: values,
  };
}

function runningCondition<P, C>(
  task: RunningTask<P, C>,
  now: import("../contracts.js").Timestamp,
): {
  readonly ConditionExpression: string;
  readonly ExpressionAttributeNames: Record<string, string>;
  readonly ExpressionAttributeValues: Record<string, unknown>;
} {
  const condition = conditionFor(task);
  return {
    ConditionExpression: `${condition.ConditionExpression} AND #owner = :owner AND #lease > :now`,
    ExpressionAttributeNames: {
      ...condition.ExpressionAttributeNames,
      "#lease": "leaseExpiresAt",
      "#owner": "ownerId",
    },
    ExpressionAttributeValues: {
      ...condition.ExpressionAttributeValues,
      ":now": timestampValue(now),
      ":owner": task.ownerId,
    },
  };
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
    const previous = input.candidate.task;
    if (!hasScheduler(previous)) {
      return { kind: "not-acquired" };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.acquireDispatchLease(input);
    if (result.kind === "not-acquired") {
      return result;
    }

    if (!(await this.persist(previous, result.task, conditionFor(previous)))) {
      return { kind: "not-acquired" };
    }
    return result;
  }

  public async checkpoint(
    input: CheckpointCommand<C>,
  ): Promise<FencedWriteResult<P, C, R>> {
    const previous = await this.get(input.taskId);
    if (previous === undefined) {
      return { kind: "rejected", task: undefined };
    }
    if (previous.state !== "RUNNING") {
      return { kind: "rejected", task: previous };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.checkpoint(input);
    if (result.kind === "rejected") {
      return result;
    }

    if (!(await this.persist(previous, result.task, runningCondition(previous, input.now)))) {
      return { kind: "rejected", task: await this.get(input.taskId) };
    }
    return { kind: "applied", task: result.task };
  }

  public async claim(input: ClaimInput): Promise<ClaimResult<P, R, C>> {
    const previous = await this.get(input.taskId);
    if (previous === undefined) {
      return { kind: "not-claimable", reason: "missing", task: undefined };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.claim(input);
    if (result.kind === "not-claimable") {
      return result;
    }

    if (await this.persist(previous, result.task, conditionFor(previous))) {
      return result;
    }
    return this.notClaimableAfterConflict(input.taskId, input.now);
  }

  public async clearSchedulerDescriptor(
    input: DispatchLease,
  ): Promise<SchedulerCleanupResult<P, R, C>> {
    const previous = await this.get(input.taskId);
    if (previous === undefined) {
      return { cleared: false };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.clearSchedulerDescriptor(input);
    if (!result.cleared) {
      return result;
    }

    return (await this.persist(previous, result.task, conditionFor(previous)))
      ? result
      : { cleared: false };
  }

  public async complete(
    input: CompleteCommand<R>,
  ): Promise<
    | { readonly kind: "applied"; readonly task: import("../contracts.js").SucceededTask<P, R> }
    | { readonly kind: "rejected"; readonly task: Task<P, R, C> | undefined }
  > {
    const previous = await this.get(input.taskId);
    if (previous === undefined) {
      return { kind: "rejected", task: undefined };
    }
    if (previous.state !== "RUNNING") {
      return { kind: "rejected", task: previous };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.complete(input);
    if (result.kind === "rejected") {
      return result;
    }

    if (await this.persist(previous, result.task, runningCondition(previous, input.now))) {
      return result;
    }
    return { kind: "rejected", task: await this.get(input.taskId) };
  }

  public async create(task: PendingTask<P>): Promise<CreateTaskResult<P, R, C>> {
    try {
      await this.client.send(
        new PutCommand({
          ConditionExpression: "attribute_not_exists(#taskId)",
          ExpressionAttributeNames: { "#taskId": "taskId" },
          Item: this.codec.encode(task),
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
    if (previous === undefined) {
      return { kind: "rejected", task: undefined };
    }
    if (previous.state !== "RUNNING") {
      return { kind: "rejected", task: previous };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.fail(input);
    if (result.kind === "rejected") {
      return result;
    }

    if (await this.persist(previous, result.task, runningCondition(previous, input.now))) {
      return result;
    }
    return { kind: "rejected", task: await this.get(input.taskId) };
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
    const previous = await this.get(input.taskId);
    if (previous === undefined) {
      return { kind: "rejected", task: undefined };
    }
    if (previous.state !== "RUNNING") {
      return { kind: "rejected", task: previous };
    }

    const simulated = new InMemoryTaskRepository<P, R, C>([previous]);
    const result = await simulated.heartbeat(input);
    if (result.kind === "rejected") {
      return result;
    }

    if (await this.persist(previous, result.task, runningCondition(previous, input.now))) {
      return result;
    }
    return { kind: "rejected", task: await this.get(input.taskId) };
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

  private async notClaimableAfterConflict(
    taskId: TaskId,
    now: import("../contracts.js").Timestamp,
  ): Promise<ClaimResult<P, R, C>> {
    const current = await this.get(taskId);
    if (current === undefined) {
      return { kind: "not-claimable", reason: "missing", task: undefined };
    }
    switch (current.state) {
      case "FAILED":
      case "SUCCEEDED":
        return { kind: "not-claimable", reason: "terminal", task: current };
      case "PENDING":
        return { kind: "not-claimable", reason: "lease-active", task: current };
      case "RETRY_WAIT":
        return {
          kind: "not-claimable",
          reason: timestampValue(current.nextAttemptAt) > timestampValue(now)
            ? "retry-not-due"
            : "lease-active",
          task: current,
        };
      case "RUNNING":
        return {
          kind: "not-claimable",
          // A conditional claim conflict is never safe to retry on this delivery.
          // The competing worker may have acquired or renewed the lease after our read.
          reason: "lease-active",
          task: current,
        };
    }
  }

  private async persist(
    previous: Task<P, R, C>,
    updated: Task<P, R, C>,
    condition: {
      readonly ConditionExpression: string;
      readonly ExpressionAttributeNames: Record<string, string>;
      readonly ExpressionAttributeValues: Record<string, unknown>;
    },
  ): Promise<boolean> {
    try {
      await this.client.send(
        new PutCommand({
          ...condition,
          Item: this.codec.encode(updated),
          TableName: this.configuration.tableName,
        }),
      );
      return true;
    } catch (error) {
      if (isConditionalCheckFailure(error)) {
        return false;
      }
      throw error;
    }
  }
}
