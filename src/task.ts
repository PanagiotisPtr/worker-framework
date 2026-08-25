import { taskType, type Codec, type TaskDefinition, type TaskHandler, type TaskType } from "./contracts.js";

export interface DefineTaskOptions<P, R, C> {
  readonly checkpoint?: Codec<C>;
  readonly handler: TaskHandler<P, R, C>;
  readonly payload: Codec<P>;
  readonly result: Codec<R>;
  readonly taskType: string | TaskType;
}

/**
 * Defines the complete application contract for a task in one place.  The
 * resulting object remains the low-level TaskDefinition used by repositories
 * and the runtime, so no type information is lost behind the convenience API.
 */
export function defineTask<P, R, C>(options: DefineTaskOptions<P, R, C>): TaskDefinition<P, R, C> {
  if (typeof options.handler !== "function") {
    throw new TypeError("Task handler must be a function");
  }
  if (typeof options.payload.encode !== "function" || typeof options.payload.decode !== "function") {
    throw new TypeError("payload codec must provide encode and decode functions");
  }
  if (typeof options.result.encode !== "function" || typeof options.result.decode !== "function") {
    throw new TypeError("result codec must provide encode and decode functions");
  }
  if (
    options.checkpoint !== undefined &&
    (typeof options.checkpoint.encode !== "function" || typeof options.checkpoint.decode !== "function")
  ) {
    throw new TypeError("checkpoint codec must provide encode and decode functions");
  }

  return {
    ...(options.checkpoint === undefined ? {} : { checkpointCodec: options.checkpoint }),
    handler: options.handler,
    payloadCodec: options.payload,
    resultCodec: options.result,
    taskType: taskType(options.taskType),
  };
}
