import { appendFile, mkdir } from "node:fs/promises";
import { dirname } from "node:path";

import { timestampValue, type JsonObject, type JsonValue, type Timestamp } from "./contracts.js";

export type MetricUnit =
  | "Bits"
  | "Bits/Second"
  | "Bytes"
  | "Bytes/Second"
  | "Count"
  | "Count/Second"
  | "Gigabits"
  | "Gigabits/Second"
  | "Gigabytes"
  | "Gigabytes/Second"
  | "Kilobits"
  | "Kilobits/Second"
  | "Kilobytes"
  | "Kilobytes/Second"
  | "Megabits"
  | "Megabits/Second"
  | "Megabytes"
  | "Megabytes/Second"
  | "Microseconds"
  | "Milliseconds"
  | "None"
  | "Percent"
  | "Seconds"
  | "Terabits"
  | "Terabits/Second"
  | "Terabytes"
  | "Terabytes/Second";

export interface MetricEvent {
  readonly dimensions?: Readonly<Record<string, string>>;
  readonly name: string;
  readonly properties?: JsonObject;
  readonly timestamp?: Timestamp;
  readonly unit?: MetricUnit;
  readonly value: number | readonly number[];
}

export interface MetricSink {
  readonly emit: (event: MetricEvent) => Promise<void>;
  readonly flush: () => Promise<void>;
  readonly close: () => Promise<void>;
}

export const noopMetricSink: MetricSink = {
  close: async () => undefined,
  emit: async () => undefined,
  flush: async () => undefined,
};

export interface MetricClock {
  readonly now: () => Timestamp;
}

export interface MetricFileSystem {
  readonly appendFile: (
    path: string,
    data: string,
    options: { readonly encoding: "utf8"; readonly mode?: number },
  ) => Promise<void>;
  readonly mkdir: (
    path: string,
    options: { readonly recursive: true },
  ) => Promise<void>;
}

export interface EmfFileMetricSinkConfiguration {
  readonly clock: MetricClock;
  readonly defaultDimensions?: Readonly<Record<string, string>>;
  readonly fileMode?: number;
  readonly filePath: string;
  readonly maxEventBytes?: number;
  readonly namespace: string;
}

export interface EmfLogMetricSinkConfiguration {
  readonly clock: MetricClock;
  readonly defaultDimensions?: Readonly<Record<string, string>>;
  readonly maxEventBytes?: number;
  readonly namespace: string;
}

/** A deliberately tiny output boundary that makes EMF suitable for Lambda stdout. */
export interface MetricLineWriter {
  readonly write: (line: string) => void | Promise<void>;
}

interface EmfMetricDefinition {
  readonly Name: string;
  readonly Unit?: MetricUnit;
}

interface EmfDirective {
  readonly CloudWatchMetrics: readonly [
    {
      readonly Dimensions: readonly [readonly string[]];
      readonly Metrics: readonly [EmfMetricDefinition];
      readonly Namespace: string;
    },
  ];
  readonly Timestamp: number;
}

export class MetricEventTooLargeError extends Error {
  public constructor(readonly byteLength: number, readonly maximumByteLength: number) {
    super(`EMF metric event is ${byteLength} bytes; maximum is ${maximumByteLength} bytes`);
    this.name = "MetricEventTooLargeError";
  }
}

export class MetricValidationError extends Error {
  public constructor(message: string) {
    super(message);
    this.name = "MetricValidationError";
  }
}

const DEFAULT_MAX_EVENT_BYTES = 1_048_576;

const nodeFileSystem: MetricFileSystem = {
  appendFile: async (path, data, options) => {
    await appendFile(path, data, options);
  },
  mkdir: async (path, options) => {
    await mkdir(path, options);
  },
};

const standardOutputMetricLineWriter: MetricLineWriter = {
  write: async (line) => {
    process.stdout.write(line);
  },
};

function validateName(value: string, name: string): void {
  if (value.length === 0 || value.length > 255) {
    throw new MetricValidationError(`${name} must contain between 1 and 255 characters`);
  }
}

function validateDimensions(dimensions: Readonly<Record<string, string>>): void {
  const entries = Object.entries(dimensions);
  if (entries.length > 30) {
    throw new MetricValidationError("An EMF metric may have at most 30 dimensions");
  }

  for (const [name, value] of entries) {
    validateName(name, "dimension name");
    if (value.length === 0 || value.length > 1024) {
      throw new MetricValidationError(
        "dimension values must contain between 1 and 1024 characters",
      );
    }
  }
}

function validateJsonValue(value: JsonValue, ancestors: ReadonlySet<object> = new Set()): void {
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new MetricValidationError("Metric properties cannot contain non-finite numbers");
    }
    return;
  }
  if (value === null || typeof value === "string" || typeof value === "boolean") {
    return;
  }
  if (Array.isArray(value)) {
    if (ancestors.has(value)) {
      throw new MetricValidationError("Metric properties cannot contain cycles");
    }
    const nextAncestors = new Set(ancestors);
    nextAncestors.add(value);
    for (const item of value) {
      validateJsonValue(item, nextAncestors);
    }
    return;
  }
  if (typeof value === "object") {
    if (ancestors.has(value)) {
      throw new MetricValidationError("Metric properties cannot contain cycles");
    }
    const nextAncestors = new Set(ancestors);
    nextAncestors.add(value);
    for (const nested of Object.values(value)) {
      validateJsonValue(nested, nextAncestors);
    }
  }
}

function validateMetricValue(value: MetricEvent["value"]): void {
  const values = Array.isArray(value) ? value : [value];
  if (values.length === 0 || values.length > 100) {
    throw new MetricValidationError("Metric value arrays must contain between 1 and 100 values");
  }
  for (const numericValue of values) {
    if (!Number.isFinite(numericValue)) {
      throw new MetricValidationError("Metric values must be finite numbers");
    }
  }
}

interface SerializationConfiguration {
  readonly clock: MetricClock;
  readonly defaultDimensions: Readonly<Record<string, string>> | undefined;
  readonly maxEventBytes: number;
  readonly namespace: string;
}

function validateSerializationConfiguration(
  configuration: Pick<EmfLogMetricSinkConfiguration, "defaultDimensions" | "maxEventBytes" | "namespace">,
): void {
  validateName(configuration.namespace, "namespace");
  if (
    configuration.maxEventBytes !== undefined &&
    (!Number.isSafeInteger(configuration.maxEventBytes) ||
      configuration.maxEventBytes <= 0 ||
      configuration.maxEventBytes > DEFAULT_MAX_EVENT_BYTES)
  ) {
    throw new MetricValidationError(
      `maxEventBytes must be a positive safe integer no greater than ${DEFAULT_MAX_EVENT_BYTES}`,
    );
  }
  validateDimensions(configuration.defaultDimensions ?? {});
}

function toJsonLine(event: MetricEvent, configuration: SerializationConfiguration): string {
  validateName(event.name, "metric name");
  validateMetricValue(event.value);

  const dimensions = {
    ...(configuration.defaultDimensions ?? {}),
    ...(event.dimensions ?? {}),
  };
  validateDimensions(dimensions);

  const properties = event.properties ?? {};
  validateJsonValue(properties);
  const reservedNames = new Set(["_aws", event.name, ...Object.keys(dimensions)]);
  for (const key of Object.keys(properties)) {
    if (reservedNames.has(key)) {
      throw new MetricValidationError(`Metric property ${key} conflicts with an EMF field`);
    }
  }

  const definition: EmfMetricDefinition =
    event.unit === undefined ? { Name: event.name } : { Name: event.name, Unit: event.unit };
  const directive: EmfDirective = {
    CloudWatchMetrics: [
      {
        Dimensions: [Object.keys(dimensions)],
        Metrics: [definition],
        Namespace: configuration.namespace,
      },
    ],
    Timestamp: timestampValue(event.timestamp ?? configuration.clock.now()),
  };
  const line = `${JSON.stringify({
    _aws: directive,
    ...dimensions,
    ...properties,
    [event.name]: event.value,
  })}\n`;
  const size = Buffer.byteLength(line, "utf8");
  if (size > configuration.maxEventBytes) {
    throw new MetricEventTooLargeError(size, configuration.maxEventBytes);
  }
  return line;
}

export class EmfFileMetricSink implements MetricSink {
  private closed = false;
  private writeTail: Promise<void> = Promise.resolve();

  public constructor(
    private readonly configuration: EmfFileMetricSinkConfiguration,
    private readonly fileSystem: MetricFileSystem = nodeFileSystem,
  ) {
    validateSerializationConfiguration(configuration);
    if (configuration.filePath.trim().length === 0) {
      throw new MetricValidationError("filePath must be a non-empty string");
    }
    if (
      configuration.fileMode !== undefined &&
      (!Number.isSafeInteger(configuration.fileMode) ||
        configuration.fileMode < 0 ||
        configuration.fileMode > 0o777)
    ) {
      throw new MetricValidationError("fileMode must be a Unix permission mask between 0 and 0o777");
    }
  }

  public async close(): Promise<void> {
    this.closed = true;
    await this.flush();
  }

  public async emit(event: MetricEvent): Promise<void> {
    if (this.closed) {
      throw new MetricValidationError("Cannot emit after the metric sink is closed");
    }
    const line = toJsonLine(event, {
      clock: this.configuration.clock,
      defaultDimensions: this.configuration.defaultDimensions,
      maxEventBytes: this.configuration.maxEventBytes ?? DEFAULT_MAX_EVENT_BYTES,
      namespace: this.configuration.namespace,
    });
    await this.enqueue(async () => {
      await this.fileSystem.mkdir(dirname(this.configuration.filePath), { recursive: true });
      await this.fileSystem.appendFile(
        this.configuration.filePath,
        line,
        this.configuration.fileMode === undefined
          ? { encoding: "utf8" }
          : { encoding: "utf8", mode: this.configuration.fileMode },
      );
    });
  }

  public async flush(): Promise<void> {
    await this.writeTail;
  }

  private async enqueue(operation: () => Promise<void>): Promise<void> {
    const next = this.writeTail.then(operation, operation);
    this.writeTail = next.then(
      () => undefined,
      () => undefined,
    );
    await next;
  }
}

/**
 * Emits one EMF JSON line to a generic log stream.  Lambda forwards stdout to
 * CloudWatch Logs, while other runtimes may provide their own writer.
 */
export class EmfLogMetricSink implements MetricSink {
  private closed = false;
  private writeTail: Promise<void> = Promise.resolve();

  public constructor(
    private readonly configuration: EmfLogMetricSinkConfiguration,
    private readonly lineWriter: MetricLineWriter = standardOutputMetricLineWriter,
  ) {
    validateSerializationConfiguration(configuration);
  }

  public async close(): Promise<void> {
    this.closed = true;
    await this.flush();
  }

  public async emit(event: MetricEvent): Promise<void> {
    if (this.closed) {
      throw new MetricValidationError("Cannot emit after the metric sink is closed");
    }
    const line = toJsonLine(event, {
      clock: this.configuration.clock,
      defaultDimensions: this.configuration.defaultDimensions,
      maxEventBytes: this.configuration.maxEventBytes ?? DEFAULT_MAX_EVENT_BYTES,
      namespace: this.configuration.namespace,
    });
    await this.enqueue(async () => {
      await this.lineWriter.write(line);
    });
  }

  public async flush(): Promise<void> {
    await this.writeTail;
  }

  private async enqueue(operation: () => Promise<void>): Promise<void> {
    const next = this.writeTail.then(operation, operation);
    this.writeTail = next.then(
      () => undefined,
      () => undefined,
    );
    await next;
  }
}
