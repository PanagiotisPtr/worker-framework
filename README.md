# Worker Framework

An interface-first, at-least-once worker runtime for TypeScript. It uses an
authoritative task record, execution epochs, conditional writes, dispatch
leases, and durable scheduler descriptors to make duplicate queue delivery and
recovery safe.

The public seam is deliberately small:

- `TaskRepository<P, R, C>` owns authoritative state and fencing.
- `WorkQueue` carries only opaque receipts and task IDs.
- `MetricSink` is observational; a metric failure never changes task state.
- `Codec<T>` keeps payload, result, and checkpoint serialization explicit.

`InMemoryTaskRepository` is a deterministic test adapter. Production adapters
are `DynamoDbTaskRepository` and `SqsWorkQueue`; both depend on narrow command
client interfaces, so they can be tested without AWS and replaced where needed.

## Production configuration

Use `workerFrameworkConfigurationFromEnvironment()` at application startup. It
fails closed: every setting is required, blank values are rejected, durations
and counts must be positive safe integers, and the queue URL must be HTTP(S).

```sh
WORKER_TASK_TYPE=email
WORKER_TABLE_NAME=worker-tasks
WORKER_SCHEDULER_INDEX_NAME=scheduler-due
WORKER_QUEUE_URL=https://sqs.eu-west-1.amazonaws.com/123456789012/email-work
WORKER_SCHEDULER_SHARD_COUNT=32
WORKER_DISPATCH_LEASE_DURATION_MS=30000
WORKER_DISPATCH_WATCHDOG_TIMEOUT_MS=60000
WORKER_LEASE_DURATION_MS=120000
WORKER_MAX_FAILURES=8
WORKER_RETRY_BASE_DELAY_MS=1000
WORKER_MAX_RETRY_DELAY_MS=300000
```

Keep `WORKER_LEASE_DURATION_MS` comfortably above normal handler runtime and
have long-running handlers call `context.heartbeat()`. A rejected heartbeat or
checkpoint aborts the supplied signal and the framework reports `lease-lost`
without persisting the handler outcome.

## Application API

Define a task once, then use role-specific APIs. `defineTask()` is the single
home for typed payload, result, and optional checkpoint validation. The normal
producer path is `client.enqueue(payload)`: it persists the task, publishes it,
and safely leaves the watchdog in place if publication fails.

```ts
import {
  createAwsWorkerRuntime,
  defineTask,
  workerFrameworkConfigurationFromEnvironment,
  workerId,
} from "worker-framework";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { SQSClient } from "@aws-sdk/client-sqs";

const emailTask = defineTask<EmailPayload, EmailResult, EmailCheckpoint>({
  taskType: "email",
  payload: emailPayloadCodec,
  result: emailResultCodec,
  checkpoint: emailCheckpointCodec,
  handler: async (context) => {
    const start = context.task.checkpoint?.nextRecipient ?? 0;
    for (let index = start; index < context.task.payload.recipientIds.length; index += 1) {
      const recipientId = context.task.payload.recipientIds[index];
      await sendEmail(recipientId, {
        // Stable business idempotency, independent of a fencing epoch.
        idempotencyKey: `${context.task.taskId}:recipient:${recipientId}`,
      });
      if ((await context.checkpoint({ nextRecipient: index + 1 })).kind === "rejected") {
        return { kind: "retry", error: { code: "LEASE_LOST", message: "Lease lost" } };
      }
    }
    return { kind: "succeeded", result: { sent: context.task.payload.recipientIds.length } };
  },
});

const configuration = workerFrameworkConfigurationFromEnvironment();
const runtime = createAwsWorkerRuntime({
  configuration,
  dynamoClient: DynamoDBDocumentClient.from(new DynamoDBClient({})),
  sqsClient: new SQSClient({}),
  task: emailTask,
  workerId: workerId("api-service"),
});

await runtime.client.enqueue({ recipientIds: ["recipient_123"] });
```

`createAwsWorkerRuntime()` constructs the DynamoDB repository, SQS queue,
defaults for time/IDs/randomness/no-op metrics, and a strict DynamoDB document
codec from the task definition. Payload, result, and checkpoint data are
serialized and deserialized through their configured codecs, with strict
document-shape validation. Pass `taskDocumentCodec` only when adopting an
existing document format that needs a migration adapter.

The DynamoDB table primary key is `taskId` (string). Create a GSI named by
`WORKER_SCHEDULER_INDEX_NAME` with partition key `schedulerShard` (number) and
sort key `schedulerAt` (number), using an `ALL` projection so reconciliation can
decode the complete task. Only nonterminal task records with a scheduler
descriptor should materialize both attributes, making the index sparse.

The runtime intentionally separates deployment roles:

- `runtime.client.enqueue(payload)` is for API/producer services.
- `runtime.worker.processMessage(message)` is for a directly-polled worker.
- `runtime.worker.executeTask(taskId)` is for runtimes that own acknowledgement,
  such as Lambda's SQS event-source mapping.
- `runtime.reconciler.reconcileOnce(limit)` is one bounded recovery pass.

Checkpointing is application-owned: the handler reads
`context.task.checkpoint`, performs an idempotent external action, and persists
the *next* durable cursor through `context.checkpoint(value)`. A rejected
checkpoint or heartbeat aborts the handler and prevents a final outcome write.
Checkpointing is not a heartbeat; long-running work must call
`context.heartbeat()` separately.

The DynamoDB adapter uses consistent reads followed by conditional full-item
replacement. The condition includes the task ID, state, execution epoch, and
schedule version; handler mutations additionally require the owning worker and
an unexpired lease. This is intentional fencing, not a best-effort lock.

## Lambda deployment

Use separate Lambda functions for the SQS worker and scheduled reconciler. They
share the same task definition, table, queue, and configuration, but each uses
the role-specific facade.

```ts
import {
  createAwsWorkerRuntime,
  createLambdaEmfMetricSink,
  createLambdaSqsHandler,
  createScheduledReconcilerHandler,
  workerId,
} from "worker-framework";

function runtime(invocationId: string) {
  return createAwsWorkerRuntime({
    configuration,
    dynamoClient,
    sqsClient,
    task: emailTask,
    workerId: workerId(invocationId),
    metrics: createLambdaEmfMetricSink({ namespace: "EmailService" }),
  });
}

export const sqsHandler = async (event, context) =>
  createLambdaSqsHandler(runtime(context.awsRequestId).worker)(event);

export const reconcilerHandler = async (_event, context) =>
  createScheduledReconcilerHandler(
    runtime(context.awsRequestId).reconciler,
    { limitPerShard: 100 },
  )();
```

Configure the SQS event-source mapping with `ReportBatchItemFailures` and a
DLQ. The Lambda handler acknowledges all durable framework outcomes and returns
only malformed records or unexpected infrastructure failures for SQS retry. For
FIFO queues, pass `{ fifo: true }`; it reports the failed record and every
unprocessed record, preserving order. [AWS’s SQS Lambda error-handling guide](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html)
describes that response model.

Use EventBridge Scheduler to invoke the reconciler on a periodic schedule. The
protocol is safe if invocations overlap because dispatch leases fence them, but
restricting reconciler concurrency avoids unnecessary contention.

## Metrics

`EmfFileMetricSink` writes one UTF-8 EMF JSON line per event, serializes writes,
creates the parent directory, and rejects malformed/cyclic/oversized records.
Point the CloudWatch agent's file collector at that path:

```json
{
  "logs": {
    "logs_collected": {
      "files": {
        "collect_list": [
          {
            "file_path": "/var/log/worker-framework/metrics.emf.jsonl",
            "log_group_name": "/services/workers",
            "log_stream_name": "{instance_id}"
          }
        ]
      }
    }
  }
}
```

The agent forwards the EMF lines; CloudWatch extracts the embedded metrics.
Grant the agent identity permission to create/write the configured log group and
stream, and rotate the file using normal OS log rotation.

For Lambda, use `createLambdaEmfMetricSink()` instead. It writes the same valid
EMF JSON line to stdout without making a CloudWatch API call; Lambda forwards
stdout to its log stream, so no CloudWatch agent can or should tail `/tmp`.
[AWS documents this Lambda EMF path](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch_Embedded_Metric_Format_Libraries.html).
For Node.js EMF output, keep Lambda’s log format compatible with raw EMF records;
AWS notes that the JSON log format can prevent recognition. [Lambda log-format guidance](https://docs.aws.amazon.com/lambda/latest/dg/monitoring-cloudwatchlogs-logformat.html)

## Verification

```sh
npm run verify
./formal/check.sh
```

The test suite enforces 100% statements, branches, functions, and lines for
executable implementation files. The formal checker explores safety, progress,
and stress configurations of the TLA+ model in `formal/`.
