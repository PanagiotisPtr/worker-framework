import { DynamoDbTaskRepository, type DynamoDbDocumentClient, type DynamoTaskDocumentCodec } from "./dynamodb-task-repository.js";
import { createDynamoTaskDocumentCodec } from "./dynamodb-task-document-codec.js";
import { SqsWorkQueue, type SqsCommandClient } from "./sqs-work-queue.js";
import { createWorkerRuntime, type WorkerRuntime, type WorkerRuntimeDependencies } from "../runtime.js";

export interface AwsWorkerRuntimeDependencies<P, R, C>
  extends Omit<WorkerRuntimeDependencies<P, R, C>, "repository" | "workQueue"> {
  readonly dynamoClient: DynamoDbDocumentClient;
  readonly sqsClient: SqsCommandClient;
  /** Override the default strict codec for an existing/migrating document shape. */
  readonly taskDocumentCodec?: DynamoTaskDocumentCodec<P, R, C>;
}

/**
 * The normal runtime plus the codec used to decode its DynamoDB Stream image.
 * Exposing the exact codec keeps the stream dispatcher and repository at one
 * persistence boundary, including any explicit migration adapter.
 */
export interface AwsWorkerRuntime<P, R, C> extends WorkerRuntime<P, R, C> {
  readonly taskDocumentCodec: DynamoTaskDocumentCodec<P, R, C>;
}

/** Wires the standard DynamoDB and SQS adapters into the high-level runtime. */
export function createAwsWorkerRuntime<P, R, C>(
  dependencies: AwsWorkerRuntimeDependencies<P, R, C>,
): AwsWorkerRuntime<P, R, C> {
  const taskDocumentCodec =
    dependencies.taskDocumentCodec ?? createDynamoTaskDocumentCodec(dependencies.task);
  const runtime = createWorkerRuntime({
    ...(dependencies.clock === undefined ? {} : { clock: dependencies.clock }),
    configuration: dependencies.configuration,
    ...(dependencies.idGenerator === undefined
      ? {}
      : { idGenerator: dependencies.idGenerator }),
    ...(dependencies.metrics === undefined ? {} : { metrics: dependencies.metrics }),
    ...(dependencies.random === undefined ? {} : { random: dependencies.random }),
    repository: new DynamoDbTaskRepository(
      dependencies.dynamoClient,
      taskDocumentCodec,
      {
        schedulerIndexName: dependencies.configuration.schedulerIndexName,
        tableName: dependencies.configuration.tableName,
      },
    ),
    task: dependencies.task,
    workerId: dependencies.workerId,
    workQueue: new SqsWorkQueue(dependencies.sqsClient, {
      queueUrl: dependencies.configuration.queueUrl,
    }),
  });
  return { ...runtime, taskDocumentCodec };
}
