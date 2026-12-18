// Zero-dependency structural OpenTelemetry hooks for `ldp-bun`.
//
// Pass any `@opentelemetry/api` tracer (`trace.getTracer('my-app')`) via
// `Options.tracer` or `HttpOptions.tracer` to automatically emit `CLIENT`
// spans on SQL, KV, queue, search, lock, timer, admin, and publish calls and
// propagate W3C `traceparent` / `tracestate` end-to-end to the LDP server.
//
// Runtime-neutral (no `Bun` or Node imports) so `browser.ts` bundles cleanly.

/** OpenTelemetry `SpanKind.CLIENT` numeric value (`2`). */
export const SPAN_KIND_CLIENT = 2;
/** OpenTelemetry `SpanStatusCode.UNSET` numeric value (`0`). */
export const SPAN_STATUS_UNSET = 0;
/** OpenTelemetry `SpanStatusCode.OK` numeric value (`1`). */
export const SPAN_STATUS_OK = 1;
/** OpenTelemetry `SpanStatusCode.ERROR` numeric value (`2`). */
export const SPAN_STATUS_ERROR = 2;

export type OtelSpanKind = 0 | 1 | 2 | 3 | 4;
export type OtelSpanStatusCode = 0 | 1 | 2;
export type OtelAttributeValue = string | number | boolean;
export type OtelAttributes = Record<string, OtelAttributeValue | undefined>;

/** Structural subset of `@opentelemetry/api` `SpanContext`. */
export interface OtelSpanContext {
  traceId: string;
  spanId: string;
  traceFlags: number;
  traceState?: { serialize(): string } | string;
}

/** Structural subset of `@opentelemetry/api` `Span`. */
export interface OtelSpan {
  spanContext(): OtelSpanContext;
  setAttribute?(key: string, value: OtelAttributeValue): unknown;
  setAttributes?(attributes: OtelAttributes): unknown;
  setStatus(status: { code: OtelSpanStatusCode; message?: string }): unknown;
  recordException(exception: Error | string): void;
  end(): void;
}

/** Structural subset of `@opentelemetry/api` `SpanOptions`. */
export interface OtelSpanOptions {
  kind?: OtelSpanKind;
  attributes?: OtelAttributes;
}

/**
 * Structural subset of `@opentelemetry/api` `Tracer`.
 * Pass `trace.getTracer('my-service')` directly without installing a wrapper.
 */
export interface OtelTracer {
  startActiveSpan<T>(name: string, options: OtelSpanOptions, fn: (span: OtelSpan) => T): T;
}

/** Formatted W3C Trace Context headers extracted from an active span. */
export interface TraceHeader {
  traceparent: string;
  tracestate?: string;
}

const HEX32 = /^[0-9a-fA-F]{32}$/;
const HEX16 = /^[0-9a-fA-F]{16}$/;
const ZERO32 = '00000000000000000000000000000000';
const ZERO16 = '0000000000000000';

/**
 * Formats a W3C `traceparent` (and optional `tracestate`) from an active span.
 * Returns `undefined` if the span context is missing or carries all-zero IDs
 * (for example, `@opentelemetry/api`'s default no-op span).
 */
export function spanToTraceHeader(span: OtelSpan | undefined): TraceHeader | undefined {
  if (!span || typeof span.spanContext !== 'function') return undefined;
  const ctx = span.spanContext();
  if (!ctx) return undefined;
  const traceId = ctx.traceId;
  const spanId = ctx.spanId;
  if (
    typeof traceId !== 'string' ||
    typeof spanId !== 'string' ||
    !HEX32.test(traceId) ||
    !HEX16.test(spanId) ||
    traceId === ZERO32 ||
    spanId === ZERO16
  ) {
    return undefined;
  }
  const flags = ((ctx.traceFlags ?? 0) & 0xff).toString(16).padStart(2, '0');
  const traceparent = `00-${traceId.toLowerCase()}-${spanId.toLowerCase()}-${flags}`;
  let tracestate: string | undefined;
  if (typeof ctx.traceState === 'string') {
    if (ctx.traceState.length > 0) tracestate = ctx.traceState;
  } else if (ctx.traceState && typeof ctx.traceState.serialize === 'function') {
    const serialized = ctx.traceState.serialize();
    if (serialized.length > 0) tracestate = serialized;
  }
  return tracestate ? { traceparent, tracestate } : { traceparent };
}

/**
 * Returns `true` when a W3C `traceparent` carries the sampled flag bit (`0x01`).
 * Used on the binary protocol to omit `T_TRACE` prefix frames for unsampled spans
 * so server requests stay on zero-copy / batched fast paths.
 */
export function isSampledTraceparent(traceparent: string): boolean {
  const len = traceparent.length;
  if (len < 3 || traceparent.charCodeAt(len - 3) !== 45 /* '-' */) return false;
  const hi = traceparent.charCodeAt(len - 2);
  const lo = traceparent.charCodeAt(len - 1);
  const hiHex = (hi >= 48 && hi <= 57) || (hi >= 97 && hi <= 102) || (hi >= 65 && hi <= 70);
  if (!hiHex) return false;
  if (lo >= 48 && lo <= 57) return ((lo - 48) & 1) === 1;
  if (lo >= 97 && lo <= 102) return ((lo - 87) & 1) === 1;
  if (lo >= 65 && lo <= 70) return ((lo - 55) & 1) === 1;
  return false;
}

function recordSpanError(span: OtelSpan, err: unknown): void {
  const exc = err instanceof Error ? err : String(err);
  span.recordException(exc);
  span.setStatus({
    code: SPAN_STATUS_ERROR,
    message: err instanceof Error ? err.message : String(err),
  });
}

/**
 * Runs an async client operation inside a `CLIENT` span when `tracer` is set,
 * passing the formatted W3C trace header for propagation.
 */
export function runWithSpan<T>(
  tracer: OtelTracer | undefined,
  name: string,
  attributes: OtelAttributes,
  fn: (trace: TraceHeader | undefined) => Promise<T>,
): Promise<T> {
  if (!tracer) return fn(undefined);
  return tracer.startActiveSpan(name, { kind: SPAN_KIND_CLIENT, attributes }, (span) => {
    const trace = spanToTraceHeader(span);
    let p: Promise<T>;
    try {
      p = fn(trace);
    } catch (err) {
      recordSpanError(span, err);
      span.end();
      throw err;
    }
    return p.then(
      (res) => {
        span.end();
        return res;
      },
      (err) => {
        recordSpanError(span, err);
        span.end();
        throw err;
      },
    );
  });
}

/**
 * Runs a synchronous client operation (such as fire-and-forget `publish`) inside
 * a `CLIENT` span when `tracer` is set.
 */
export function runSyncWithSpan<T>(
  tracer: OtelTracer | undefined,
  name: string,
  attributes: OtelAttributes,
  fn: (trace: TraceHeader | undefined) => T,
): T {
  if (!tracer) return fn(undefined);
  return tracer.startActiveSpan(name, { kind: SPAN_KIND_CLIENT, attributes }, (span) => {
    const trace = spanToTraceHeader(span);
    try {
      return fn(trace);
    } catch (err) {
      recordSpanError(span, err);
      throw err;
    } finally {
      span.end();
    }
  });
}
