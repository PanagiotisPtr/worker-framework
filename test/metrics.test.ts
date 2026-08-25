import { describe, expect, it, vi } from "vitest";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";

import {
  EmfFileMetricSink,
  EmfLogMetricSink,
  MetricEventTooLargeError,
  MetricValidationError,
  noopMetricSink,
  timestamp,
  type MetricFileSystem,
  type MetricLineWriter,
} from "../src/index.js";

class RecordingFileSystem implements MetricFileSystem {
  public readonly appends: Array<{ readonly data: string; readonly options: { readonly encoding: "utf8"; readonly mode?: number }; readonly path: string }> = [];
  public readonly directories: string[] = [];
  public appendFailure = false;
  public mkdirFailure = false;

  public readonly appendFile = async (
    path: string,
    data: string,
    options: { readonly encoding: "utf8"; readonly mode?: number },
  ): Promise<void> => {
    if (this.appendFailure) {
      throw new Error("append failed");
    }
    this.appends.push({ data, options, path });
  };

  public readonly mkdir = async (
    path: string,
    _options: { readonly recursive: true },
  ): Promise<void> => {
    if (this.mkdirFailure) {
      throw new Error("mkdir failed");
    }
    this.directories.push(path);
  };
}

class RecordingLineWriter implements MetricLineWriter {
  public readonly lines: string[] = [];
  public failure = false;

  public readonly write = async (line: string): Promise<void> => {
    if (this.failure) {
      throw new Error("write failed");
    }
    this.lines.push(line);
  };
}

const clock = { now: () => timestamp(123) };

function sink(
  fileSystem: RecordingFileSystem | undefined = undefined,
  configuration: Partial<{
    readonly defaultDimensions: Readonly<Record<string, string>>;
    readonly fileMode: number;
    readonly filePath: string;
    readonly maxEventBytes: number;
    readonly namespace: string;
  }> = {},
): { readonly fileSystem: RecordingFileSystem; readonly sink: EmfFileMetricSink } {
  const actualFileSystem = fileSystem ?? new RecordingFileSystem();
  return {
    fileSystem: actualFileSystem,
    sink: new EmfFileMetricSink(
      {
        clock,
        filePath: configuration.filePath ?? "/tmp/metrics/worker.emf.jsonl",
        namespace: configuration.namespace ?? "WorkerFramework",
        ...(configuration.defaultDimensions === undefined
          ? {}
          : { defaultDimensions: configuration.defaultDimensions }),
        ...(configuration.fileMode === undefined ? {} : { fileMode: configuration.fileMode }),
        ...(configuration.maxEventBytes === undefined
          ? {}
          : { maxEventBytes: configuration.maxEventBytes }),
      },
      actualFileSystem,
    ),
  };
}

describe("EmfFileMetricSink", () => {
  it("writes one UTF-8 EMF NDJSON record per metric with merged dimensions", async () => {
    const subject = sink(undefined, {
      defaultDimensions: { Environment: "test", Service: "worker" },
      fileMode: 0o640,
    });
    await subject.sink.emit({
      dimensions: { TaskType: "email" },
      name: "TasksClaimed",
      properties: { detail: { source: "test" } },
      timestamp: timestamp(321),
      unit: "Count",
      value: 1,
    });
    await subject.sink.flush();

    expect(subject.fileSystem.directories).toEqual(["/tmp/metrics"]);
    expect(subject.fileSystem.appends).toHaveLength(1);
    const append = subject.fileSystem.appends[0];
    if (append === undefined) {
      throw new Error("test setup failed");
    }
    expect(append.options).toEqual({ encoding: "utf8", mode: 0o640 });
    expect(append.data.endsWith("\n")).toBe(true);
    expect(JSON.parse(append.data)).toEqual({
      _aws: {
        CloudWatchMetrics: [
          {
            Dimensions: [["Environment", "Service", "TaskType"]],
            Metrics: [{ Name: "TasksClaimed", Unit: "Count" }],
            Namespace: "WorkerFramework",
          },
        ],
        Timestamp: 321,
      },
      Environment: "test",
      Service: "worker",
      TaskType: "email",
      TasksClaimed: 1,
      detail: { source: "test" },
    });
  });

  it("supports default timestamps, value arrays, and writes in call order", async () => {
    const subject = sink();
    await Promise.all([
      subject.sink.emit({ name: "Latency", value: [1, 2, 3] }),
      subject.sink.emit({ name: "Tasks", value: 2 }),
    ]);
    await subject.sink.flush();

    expect(subject.fileSystem.appends).toHaveLength(2);
    expect(JSON.parse(subject.fileSystem.appends[0]?.data ?? "")).toMatchObject({
      Latency: [1, 2, 3],
      _aws: { Timestamp: 123 },
    });
    expect(JSON.parse(subject.fileSystem.appends[1]?.data ?? "")).toMatchObject({
      Tasks: 2,
      _aws: { Timestamp: 123 },
    });
  });

  it("validates configuration and events before writing", async () => {
    for (const configuration of [
      { namespace: "" },
      { filePath: " " },
      { maxEventBytes: 0 },
      { maxEventBytes: 1_048_577 },
      { fileMode: -1 },
      { fileMode: 0o1000 },
      { defaultDimensions: Object.fromEntries(Array.from({ length: 31 }, (_, index) => [`d${index}`, "x"])) },
    ]) {
      expect(() => sink(new RecordingFileSystem(), configuration)).toThrow(MetricValidationError);
    }

    const subject = sink();
    await expect(subject.sink.emit({ name: "", value: 1 })).rejects.toThrow(MetricValidationError);
    await expect(
      subject.sink.emit({ dimensions: { d: "" }, name: "metric", value: 1 }),
    ).rejects.toThrow(MetricValidationError);
    await expect(
      subject.sink.emit({ name: "metric", value: Number.NaN }),
    ).rejects.toThrow(MetricValidationError);
    await expect(
      subject.sink.emit({ name: "metric", value: [] }),
    ).rejects.toThrow(MetricValidationError);
    await expect(
      subject.sink.emit({ name: "metric", properties: { _aws: "no" }, value: 1 }),
    ).rejects.toThrow(MetricValidationError);
    await expect(
      subject.sink.emit({ name: "metric", properties: { metric: "no" }, value: 1 }),
    ).rejects.toThrow(MetricValidationError);
  });

  it("rejects cycles and oversized records without appending", async () => {
    const circular: { readonly self?: unknown } = {};
    Object.assign(circular, { self: circular });
    const subject = sink(new RecordingFileSystem(), { maxEventBytes: 100 });
    await expect(
      subject.sink.emit({
        name: "metric",
        properties: circular as { readonly [key: string]: import("../src/index.js").JsonValue },
        value: 1,
      }),
    ).rejects.toThrow(MetricValidationError);
    await expect(
      subject.sink.emit({ name: "metric", properties: { text: "x".repeat(200) }, value: 1 }),
    ).rejects.toBeInstanceOf(MetricEventTooLargeError);
    expect(subject.fileSystem.appends).toHaveLength(0);
  });

  it("validates nested JSON values and metric samples", async () => {
    const subject = sink();
    await subject.sink.emit({
      name: "validNested",
      properties: { number: 1, values: [true, null, "value"] },
      value: 1,
    });
    const circularArray: unknown[] = [];
    circularArray.push(circularArray);
    for (const event of [
      { name: "metric", properties: { value: Number.POSITIVE_INFINITY }, value: 1 },
      { name: "metric", properties: { values: circularArray as unknown as import("../src/index.js").JsonValue }, value: 1 },
      { name: "metric", value: [Number.NaN] },
      { name: "metric", value: Array.from({ length: 101 }, () => 1) },
      { dimensions: { d: "x".repeat(1025) }, name: "metric", value: 1 },
      { name: "x".repeat(256), value: 1 },
    ]) {
      await expect(subject.sink.emit(event)).rejects.toThrow(MetricValidationError);
    }
    expect(subject.fileSystem.appends).toHaveLength(1);
  });

  it("provides a no-op sink for applications that disable metrics", async () => {
    await expect(noopMetricSink.emit({ name: "metric", value: 1 })).resolves.toBeUndefined();
    await expect(noopMetricSink.flush()).resolves.toBeUndefined();
    await expect(noopMetricSink.close()).resolves.toBeUndefined();
  });

  it("writes serialized EMF lines to generic log writers", async () => {
    const writer = new RecordingLineWriter();
    const logSink = new EmfLogMetricSink(
      {
        clock,
        defaultDimensions: { Service: "worker" },
        namespace: "WorkerFramework",
      },
      writer,
    );
    await Promise.all([
      logSink.emit({ name: "Tasks", value: 1 }),
      logSink.emit({ name: "Latency", unit: "Milliseconds", value: 2 }),
    ]);
    await logSink.flush();
    expect(writer.lines.map((line) => JSON.parse(line))).toEqual([
      expect.objectContaining({ Service: "worker", Tasks: 1 }),
      expect.objectContaining({ Latency: 2 }),
    ]);

    writer.failure = true;
    await expect(logSink.emit({ name: "Tasks", value: 1 })).rejects.toThrow("write failed");
    writer.failure = false;
    await expect(logSink.emit({ name: "Tasks", value: 1 })).resolves.toBeUndefined();
    await logSink.close();
    await expect(logSink.emit({ name: "Tasks", value: 1 })).rejects.toThrow("closed");
  });

  it("supports the default stdout EMF writer", async () => {
    const write = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    try {
      const logSink = new EmfLogMetricSink({ clock, namespace: "WorkerFramework" });
      await logSink.emit({ name: "DefaultWriter", value: 1 });
      await logSink.close();
      expect(write).toHaveBeenCalledOnce();
    } finally {
      write.mockRestore();
    }
  });

  it("uses the production Node filesystem implementation when no adapter is supplied", async () => {
    const directory = await mkdtemp(join(tmpdir(), "worker-framework-metrics-"));
    const filePath = join(directory, "metrics.emf.jsonl");
    try {
      const productionSink = new EmfFileMetricSink({
        clock,
        filePath,
        namespace: "WorkerFramework",
      });
      await productionSink.emit({ name: "Tasks", value: 1 });
      await productionSink.close();
      await expect(readFile(filePath, "utf8")).resolves.toContain('"Tasks":1');
    } finally {
      await rm(directory, { force: true, recursive: true });
    }
  });

  it("keeps the write queue usable after filesystem failures and closes safely", async () => {
    const fileSystem = new RecordingFileSystem();
    fileSystem.mkdirFailure = true;
    const subject = sink(fileSystem);
    await expect(subject.sink.emit({ name: "metric", value: 1 })).rejects.toThrow("mkdir failed");
    fileSystem.mkdirFailure = false;
    fileSystem.appendFailure = true;
    await expect(subject.sink.emit({ name: "metric", value: 1 })).rejects.toThrow("append failed");
    fileSystem.appendFailure = false;
    await subject.sink.emit({ name: "metric", value: 1 });
    await subject.sink.close();
    await expect(subject.sink.emit({ name: "metric", value: 1 })).rejects.toThrow(
      "closed",
    );
  });
});
