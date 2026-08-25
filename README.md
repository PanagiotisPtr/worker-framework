# Worker Framework

An interface-first, at-least-once worker runtime for TypeScript. It uses an
authoritative task record, execution epochs, conditional writes, dispatch
leases, and durable scheduler descriptors to make duplicate queue delivery and
recovery safe.

The public seam is deliberately small:

- `TaskRepository<P, R, C>` owns authoritative state and fencing.
- `WorkQueue` carries only opaque receipts and task IDs.
- `BatchWorkQueue` is an optional queue capability that reports each batched
  publication outcome at the corresponding request index.
- `MetricSink` is observational; a metric failure never changes task state.
- `Codec<T>` keeps payload, result, and checkpoint serialization explicit.
- `TaskAdministrator` isolates the privileged failed-task recycle operation.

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
WORKER_CLOCK_SKEW_ALLOWANCE_MS=1000
WORKER_DISPATCH_LEASE_DURATION_MS=30000
WORKER_DISPATCH_WATCHDOG_TIMEOUT_MS=60000
WORKER_LEASE_DURATION_MS=120000
WORKER_MAX_FAILURES=8
WORKER_MAX_RECOVERIES=5
WORKER_RETRY_BASE_DELAY_MS=1000
WORKER_MAX_RETRY_DELAY_MS=300000
```

Set `WORKER_CLOCK_SKEW_ALLOWANCE_MS` to the maximum absolute host-clock skew
your infrastructure enforces. The lease must exceed twice that allowance and
should also leave a network/write budget. Keep it comfortably above normal
handler runtime and have long-running handlers call `context.heartbeat()`. The
framework aborts the supplied signal at the skew-padded lease deadline; task
code and external clients must observe that signal. A rejected heartbeat or
checkpoint also aborts it and reports `lease-lost` without persisting the
handler outcome. `WORKER_MAX_RECOVERIES` independently bounds repeated
expired-lease claims.

## Application API

Define a task once, then use role-specific APIs. `defineTask()` is the single
home for typed payload, result, and optional checkpoint validation.

There are two mutually exclusive initial-dispatch modes:

- `client.enqueue(payload)` is the simple, synchronous producer path. It
  persists then publishes directly to SQS, retaining the watchdog if publication
  fails.
- `client.create(payload)` is the DynamoDB Streams path. It persists only; the
  Stream dispatcher publishes the INSERT record to SQS. Use this mode for every
  producer of a stream-dispatched task—do not call `enqueue()` for the same
  task, or the duplicate notification is merely safe rather than useful.

```ts
import {
  createAwsWorkerRuntime,
  defineTask,
  taskId,
  workerFrameworkConfigurationFromEnvironment,
  workerId,
} from "@embedded-video/worker-framework";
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
existing document format that needs a migration adapter. Such an adapter may
change application-value serialization, but must retain the canonical
top-level control-field names because atomic conditions and updates address
those fields directly.

The DynamoDB table primary key is `taskId` (string). Create a GSI named by
`WORKER_SCHEDULER_INDEX_NAME` with partition key `schedulerShard` (number) and
sort key `schedulerAt` (number), using an `ALL` projection so reconciliation can
decode the complete task. Only nonterminal task records with a scheduler
descriptor should materialize both attributes, making the index sparse.
The stock task-specific runtime assumes this table, GSI, and Stream contain one
task type. Use dedicated resources per task type; sharing them requires a
registry codec and scheduler query layer able to decode every projected item.

The runtime intentionally separates deployment roles:

- `runtime.client.enqueue(payload)` is for API/producer services.
- `runtime.client.create(payload)` persists a stream-dispatched task without a
  direct initial queue write.
- `runtime.admin.recycleFailed(taskId)` is an explicitly privileged operation
  that reopens failed work while preserving its checkpoint.
- `runtime.initialDispatcher.dispatch(tasks)` performs a batched, conditional
  initial publish; it is normally called only by the DynamoDB Streams handler.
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

Every transition to `FAILED` retains the last checkpoint. Recycling performs
one conditional `FAILED → PENDING` update, resets `failureCount` and
`recoveryCount`, preserves attempt/epoch history and `lastError`, installs a
new versioned watchdog, then publishes through the normal exact-cleanup path:

```ts
const recycled = await runtime.admin.recycleFailed(taskId("failed-task-id"));
if (recycled.kind === "recycled") {
  // recycled.task.checkpoint is available to the next claimed handler
}
```

Only an administrative role should expose this API. Concurrent recycle calls
are safe: at most one observes `FAILED`; a publication error leaves the new
watchdog for reconciliation. `SUCCEEDED` tasks can never be recycled.

The DynamoDB adapter uses branch-specific, conditional `UpdateItem` operations
for every authoritative mutation (and a conditional `PutItem` only for initial
creation). Checkpoint, claim, heartbeat, completion, failure, cleanup, and
recycle update only their targeted fields; atomic arithmetic advances epochs,
counters, and scheduler generations. Worker mutations require the matching
state, epoch, owner, and skew-padded unexpired lease. Strong reads are used only
to classify conflicts or evaluate a branch—not to replace authoritative task
documents.

## Lambda deployment

The production stream-first deployment has three independent Lambda functions.
They share the task definition, task table, queue, and configuration; they do
not share in-memory state. A recycle endpoint or operations command is a
separate privileged control-plane role, not part of the worker Lambda.

```text
API / producer ── client.create() ──> DynamoDB task table
                                         │ NEW_IMAGE INSERT
                                         ▼
                              stream-dispatch Lambda
                              SendMessageBatch + conditional cleanup
                                         │
                                         ▼
                                    SQS Standard queue
                                         │
                                         ▼
                                    worker Lambda

EventBridge Scheduler ──> reconciler Lambda <── sparse scheduler GSI
                                  │
                                  └──────────> SQS Standard queue
```

The complete, typechecked reference implementation is
[examples/lambda-dynamodb-stream-sqs.ts](examples/lambda-dynamodb-stream-sqs.ts).
It exports `dynamoDbStreamHandler`, `sqsHandler`, `reconcilerHandler`, and a
stream-first `createEmailTask()` producer function. Alongside the core
`WORKER_*` configuration, that example expects `EMAIL_API_URL` and
`EMAIL_API_TOKEN`; replace its HTTP email adapter with your own idempotent
business integration as appropriate.

At a high level, its handler wiring is:

```ts
import {
  createAwsWorkerRuntime,
  createLambdaDynamoDbStreamHandler,
  createLambdaEmfMetricSink,
  createLambdaSqsHandler,
  createScheduledReconcilerHandler,
  workerId,
} from "@embedded-video/worker-framework";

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

export const dynamoDbStreamHandler = async (event, context) => {
  const app = runtime(context.awsRequestId);
  return createLambdaDynamoDbStreamHandler({
    dispatcher: app.initialDispatcher,
    taskDocumentCodec: app.taskDocumentCodec,
  })(event);
};

export const reconcilerHandler = async (_event, context) =>
  createScheduledReconcilerHandler(
    runtime(context.awsRequestId).reconciler,
    { limitPerShard: 100 },
  )();
```

For this architecture, producers call `runtime.client.create(payload)`, not
`enqueue(payload)`. The stream dispatcher decodes the same strict task document
codec used by the repository, accepts only `INSERT` images whose task is
`PENDING` with a `DISPATCH_WATCHDOG`, sends at most ten task IDs in each SQS
batch, and conditionally removes the matching watchdog after each accepted
entry. An SQS HTTP 200 is not assumed to mean a full batch succeeded—the
per-entry response is checked.

### Required DynamoDB resources

Create the task table and scheduler GSI described above, then enable its stream
with `NEW_IMAGE`. `KEYS_ONLY` is insufficient: the handler needs the complete
persisted task document in `NewImage` to decode payload/checkpoint codecs and
construct its exact cleanup condition. `NEW_AND_OLD_IMAGES` also works but
unnecessarily increases stream payload size. DynamoDB documents the stream view
types in its [Streams API reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/dynamodb-api.pdf).

Use a dedicated, uniformly distributed `taskId` partition key. The reference
deployment uses an SQS **Standard** queue. It is intentionally at-least-once;
the task record’s conditional claim is the authority. A FIFO queue needs a
custom `WorkQueue`/`BatchWorkQueue` implementation that supplies a meaningful
`MessageGroupId` and deduplication strategy. The generic SQS Lambda handler can
still be configured with `{ fifo: true }` to stop after its first failed record.

### DynamoDB Stream event-source mapping

Configure the stream-dispatch function with these starting values, then load
test them against your item size and downstream throughput:

```yaml
EventSourceArn: <worker-table-stream-arn>
StartingPosition: LATEST
BatchSize: 100
MaximumBatchingWindowInSeconds: 1
ParallelizationFactor: 2
FunctionResponseTypes:
  - ReportBatchItemFailures
BisectBatchOnFunctionError: true
MaximumRetryAttempts: 5
DestinationConfig:
  OnFailure:
    Destination: <stream-failure-sqs-or-sns-arn>
FilterCriteria:
  Filters:
    - Pattern: '{"eventName":["INSERT"]}'
```

`ReportBatchItemFailures` is required: returning a response alone is not
enough. For DynamoDB Streams, Lambda checkpoints at the lowest reported failed
sequence number, so later records can be delivered again; this framework treats
that as normal. With a finite retry limit, alert and investigate the stream
failure destination. The initial watchdog remains a safety net for a discarded
or unavailable stream record. See AWS’s guides to [DynamoDB Stream event-source
mappings](https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-eventsourcemapping.html)
and [partial batch responses](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-batchfailurereporting.html).

The dispatcher chunks a Lambda batch into groups of ten because SQS
`SendMessageBatch` has that hard limit and can partially fail even when the
request returns HTTP 200. [AWS’s SendMessageBatch reference](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessageBatch.html)
describes both properties. Keep the Lambda batch size moderate: a 100-record
stream batch causes at most ten concurrent watchdog cleanup writes at a time
and ten sequential SQS batch calls.

`ParallelizationFactor` is a throughput control, not a correctness control;
the stream mapping supports up to ten concurrent batches per shard. Increase it
only after observing stable iterator age, DynamoDB capacity, and downstream
API behavior. [AWS lists the current mapping limits and parameters](https://docs.aws.amazon.com/en_gb/lambda/latest/dg/services-ddb-params.html).

### SQS worker event-source mapping

Configure the worker function separately with `ReportBatchItemFailures`, a DLQ,
and a visibility timeout that safely exceeds its maximum handler duration. The
handler claims before it executes; all durable framework outcomes, including a
lost claim due to duplicate delivery, are acknowledged. Only malformed records
or unexpected infrastructure errors appear in `batchItemFailures` for retry.
[AWS’s SQS Lambda error-handling guide](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html)
describes that response model.

Set the Lambda timeout below
`WORKER_LEASE_DURATION_MS - WORKER_CLOCK_SKEW_ALLOWANCE_MS`, leaving time for
the last checkpoint/outcome write. The SQS visibility timeout is not a lease;
DynamoDB’s fenced lease is authoritative. For workloads that can outlive the
lease, divide them into checkpoints and call `context.heartbeat()` before the
lease expires.

### Scheduled reconciler

Use EventBridge Scheduler to invoke the reconciler on a periodic schedule. The
protocol is safe if invocations overlap because dispatch leases fence them, but
restricting reconciler concurrency avoids unnecessary contention. A one-minute
cadence and `limitPerShard: 100` is a conservative starting point. The
reconciler repairs exactly the cases the fast path deliberately tolerates:
stream outage, SQS publication failure, post-send cleanup failure, retry delay,
and expired worker lease.

### IAM and operations

Give each role a separate least-privilege execution role. The Stream Lambda
needs stream read permissions (`DescribeStream`, `GetRecords`,
`GetShardIterator`, `ListStreams`), `sqs:SendMessage` on the work queue, and
`dynamodb:UpdateItem` on the task table for conditional watchdog cleanup.
The worker needs DynamoDB `GetItem`/`UpdateItem`; its event-source mapping role
also needs SQS receive/delete/get-attributes permissions. The reconciler needs
DynamoDB `Query` on the scheduler GSI plus task `UpdateItem`, and
`sqs:SendMessage`. Producers need `PutItem` (and `GetItem` to resolve an
idempotent create conflict). Grant an admin endpoint `UpdateItem` and
`sqs:SendMessage` only if it exposes `recycleFailed`; do not grant that action
to worker business code. All functions need their normal CloudWatch Logs
permissions.

Monitor DynamoDB Stream iterator age, stream Lambda errors/throttles and its
failure destination, SQS queue depth and DLQ depth, DynamoDB throttles, Lambda
timeouts, and the framework’s `DispatchFailed`, `DispatchCleanupFailed`, and
`LeaseLost`/`TaskRecycled` EMF metrics. Size DynamoDB capacity and Lambda concurrency before
a known burst; the stream dispatcher is intentionally small and batched, but
the authoritative table remains the throughput bottleneck.

### Failure semantics

| Event | Durable result | Recovery path |
| --- | --- | --- |
| Task write fails | No task exists | Producer receives an error and may retry with its idempotency key. |
| Stream dispatch fails before SQS accepts | Watchdog remains | Lambda retry; then reconciler after the watchdog deadline. |
| One SQS batch entry fails | That Stream record is reported failed | Lambda retries from the failed sequence; duplicate earlier accepts are safe. |
| SQS accepts but watchdog cleanup fails | Queue notification is durable; watchdog remains | The event is acknowledged; reconciler may later send a safe duplicate. |
| Worker receives a duplicate | Conditional claim is rejected | Worker acknowledges it without running business logic. |
| Worker dies after a business side effect | An expired lease is recovered | Handler resumes from its checkpoint; the external effect must be idempotent. |
| Failure/recovery budget is exhausted | Task is `FAILED` and its checkpoint remains | An operator may inspect it and invoke the privileged recycle API. |

The last row is the boundary of the framework’s guarantee. Checkpoint *after*
an idempotent business effect using a stable key derived from task ID and the
business step; do not use `context.fencing.idempotencyKey` as that value changes
with the execution epoch.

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
