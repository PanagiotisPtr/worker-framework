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

## AWS wiring

Use the AWS SDK v3 clients with the provided adapters. The repository's codec
is an application-owned strict boundary: it must encode a `Task<P,R,C>` to a
plain DynamoDB document, decode it back with validation, and materialize the
three GSI fields when a scheduler descriptor exists:
`schedulerShard` (number), `schedulerAt` (epoch milliseconds), and optionally
`schedulerReason`.

```ts
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { SQSClient } from "@aws-sdk/client-sqs";
import {
  DynamoDbTaskRepository,
  SqsWorkQueue,
  WorkerFramework,
  workerFrameworkConfigurationFromEnvironment,
} from "worker-framework";

const configuration = workerFrameworkConfigurationFromEnvironment();
const repository = new DynamoDbTaskRepository(
  DynamoDBDocumentClient.from(new DynamoDBClient({})),
  taskDocumentCodec, // DynamoTaskDocumentCodec<Payload, Result, Checkpoint>
  {
    tableName: configuration.tableName,
    schedulerIndexName: configuration.schedulerIndexName,
  },
);
const workQueue = new SqsWorkQueue(new SQSClient({}), {
  queueUrl: configuration.queueUrl,
});

const worker = new WorkerFramework({
  configuration,
  repository,
  workQueue,
  // clock, idGenerator, metrics, random, taskDefinition, workerId
});
```

The DynamoDB table primary key is `taskId` (string). Create a GSI named by
`WORKER_SCHEDULER_INDEX_NAME` with partition key `schedulerShard` (number) and
sort key `schedulerAt` (number). Only nonterminal task records with a scheduler
descriptor should materialize both attributes, making the index sparse.

Run `reconcileOnce()` on a bounded periodic scheduler. It claims each due GSI
entry under a dispatch lease, publishes its `taskId` to SQS, then conditionally
removes the descriptor. A publish failure leaves the descriptor in place. SQS
workers pass each received notification to `runMessage()`.

The DynamoDB adapter uses consistent reads followed by conditional full-item
replacement. The condition includes the task ID, state, execution epoch, and
schedule version; handler mutations additionally require the owning worker and
an unexpired lease. This is intentional fencing, not a best-effort lock.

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

## Verification

```sh
npm run verify
./formal/check.sh
```

The test suite enforces 100% statements, branches, functions, and lines for
executable implementation files. The formal checker explores safety, progress,
and stress configurations of the TLA+ model in `formal/`.
