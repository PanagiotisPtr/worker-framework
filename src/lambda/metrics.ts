import { systemClock, type Clock } from "../config.js";
import {
  EmfLogMetricSink,
  type EmfLogMetricSinkConfiguration,
  type MetricLineWriter,
} from "../metrics.js";

export interface LambdaEmfMetricSinkConfiguration
  extends Omit<EmfLogMetricSinkConfiguration, "clock"> {
  readonly clock?: Clock;
}

/**
 * Emits valid EMF records to stdout by default, which Lambda forwards to its
 * log stream.  No CloudWatch SDK or in-function agent is required.
 */
export function createLambdaEmfMetricSink(
  configuration: LambdaEmfMetricSinkConfiguration,
  lineWriter?: MetricLineWriter,
): EmfLogMetricSink {
  return new EmfLogMetricSink(
    {
      ...configuration,
      clock: configuration.clock ?? systemClock,
    },
    lineWriter,
  );
}
