// Environment-aware HTTP data-port client for ldp (port 7422 by default).
//
// Works seamlessly in BOTH Bun servers and browser/client bundles from the same
// package:
// - On Bun 1.4+, creates an isolated `Bun.FetchSession` keep-alive pool
//   (closed cleanly by `.close()` / `using`) and uses native `Bun.JSONL.parse`.
// - In browsers, uses standard `globalThis.fetch` and standard JSON parsing
//   with zero Bun/Node-only imports.

import { resolveQuery } from './bind.ts';
import { isBun, nowMs, sleepMs } from './env.ts';
import {
  ClosedError,
  LockError,
  NoRespondersError,
  RefusedError,
  ResourceError,
  SearchError,
  SqlError,
  TimeoutError,
  UnreachableError,
} from './errors.ts';
import { type OtelTracer, type TraceHeader, runWithSpan } from './otel.ts';
import { pathSegment } from './path.ts';
import { HttpNamespaceAdmin } from './provision.ts';
import { runInSnapshot } from './snapshot.ts';
import {
  parseAppliedCatalog,
  parseAppliedDatabase,
  parseAppliedKv,
  parseAppliedQueue,
  parseAppliedSchedule,
  parseCatalogInfo,
  parseCatalogList,
  parseDatabaseInfo,
  parseDatabaseList,
  parseKvInfo,
  parseKvList,
  parseConsumerControlsReply,
  parseQueueInfo,
  parseQueueList,
  parseScheduleInfo,
  parseScheduleList,
  serializeEnsureCatalog,
  serializeEnsureDatabase,
  serializeEnsureKv,
  serializeEnsureQueue,
  serializeQueueControls,
  serializeSchedule,
} from './resources.ts';
import {
  type AppliedCatalog,
  type AppliedCollection,
  type AppliedDatabase,
  type AppliedKvStore,
  type AppliedQueue,
  type AppliedSchedule,
  type Catalog,
  type CatalogSnapshot,
  type CatalogInfo,
  type Collection,
  type CollectionInfo,
  type CollectionSpec,
  type ConsumerInfo,
  CONTENT_TYPE,
  type DatabaseInfo,
  type DeadLetterMeta,
  type DelayedResult,
  type DelayOptions,
  type DeleteResult,
  type DeleteWhereOptions,
  EMPTY_BYTES,
  type EnsureCatalogOptions,
  type EnsureDatabaseOptions,
  type EnsureKvStoreOptions,
  type EnsureQueueOptions,
  type FacetResult,
  type FieldSpec,
  type Headers,
  type HeadersInput,
  type HttpIngestResult,
  type HttpOptions,
  type HttpReply,
  type ImportItemResult,
  type KvStoreInfo,
  LOCK_NOT_FOUND,
  LOCK_UNAVAILABLE,
  type Lock,
  type LockInfo,
  type LockOptions,
  lockAcquireOp,
  type MultiSearchItem,
  type PayloadInput,
  type PeekedMessage,
  type PeekedQueueMessage,
  type PeekOptions,
  type PeekResult,
  type PurgeOptions,
  type PurgeResult,
  type OutboxStatus,
  type QueueControls,
  type QueueInfo,
  type RequeueOptions,
  type RequeueResult,
  type ResourceApplied,
  type ScheduleInfo,
  type ScheduleSpec,
  type SchemaDiff,
  SEARCH_NOT_FOUND,
  type SearchHit,
  type SearchParam,
  type SearchQuery,
  type SearchResult,
  makeSqlAnswer,
  type SqlAnswer,
  type SqlColumn,
  type SqlOptions,
  type SqlParam,
  type SqlResult,
  type SqlRowBatch,
  type SqlStream,
  type SqlTransaction,
  type SqlValue,
  type SyncsStatus,
  type TransactionOptions,
  type WaitOutboxOptions,
  type WaitOutboxResult,
  type WaitReadyOptions,
  type WaitSyncOptions,
  decodeBase64,
  encodePayload,
  findAllHeaders,
  findHeader,
  normalizeHeaders,
  parseDeadLetterHeaders,
  parseTimestamp,
  toRfc3339,
  validateHeaders,
} from './types.ts';
import type { CollectionDef, FieldDef } from './schema.ts';
import {
  DatabaseHandle,
  type DefaultDatabase,
  type DescribedQuery,
  type IntMode,
  type SqlAdminAnswer,
  type SqlRunner,
  runTypedTransaction,
} from './typed.ts';
export { sql } from './typed.ts';

const SQL_RETRY_MS = 8_000;
const QUEUE_RETRY_MS = 8_000;
const SEARCH_RETRY_MS = 8_000;
const SCHEMA_RETRY_MS = 10_000;
const textDecoder = new TextDecoder();
const textEncoder = new TextEncoder();

interface BunFetchSessionLike {
  readonly fetch: typeof globalThis.fetch;
  close(): void;
}

function createBunSession(opts?: Record<string, unknown>): BunFetchSessionLike | null {
  if (!isBun) return null;
  const B = globalThis.Bun as unknown as {
    FetchSession?: new (init?: Record<string, unknown>) => BunFetchSessionLike;
  };
  if (typeof B?.FetchSession !== 'function') return null;
  return new B.FetchSession(opts ?? {});
}

class HttpSqlResultImpl implements SqlResult {
  constructor(
    public columns: SqlColumn[],
    public rows: SqlValue[][],
    public tag: string,
    public rowsAffected: number,
  ) {}

  objects<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T[] {
    const cols = this.columns;
    const ncols = cols.length;
    const names: string[] = new Array(ncols);
    for (let c = 0; c < ncols; c++) names[c] = cols[c]!.name;
    const rows = this.rows;
    const out: T[] = new Array(rows.length);
    for (let r = 0; r < rows.length; r++) {
      const row = rows[r]!;
      const obj: Record<string, SqlValue> = {};
      for (let c = 0; c < ncols; c++) obj[names[c]!] = row[c];
      out[r] = obj as T;
    }
    return out;
  }

  first<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T | null {
    const row = this.rows[0];
    if (!row) return null;
    const obj: Record<string, SqlValue> = {};
    const cols = this.columns;
    for (let c = 0; c < cols.length; c++) obj[cols[c]!.name] = row[c];
    return obj as T;
  }

  scalar<T = SqlValue>(): T | undefined {
    return this.rows[0]?.[0] as T | undefined;
  }
}

class HttpReplyImpl implements HttpReply {
  constructor(
    readonly headers: Headers,
    readonly payload: Uint8Array,
  ) {}

  text(): string {
    return textDecoder.decode(this.payload);
  }

  json<T = unknown>(): T {
    return JSON.parse(textDecoder.decode(this.payload)) as T;
  }

  header(name: string): string | undefined {
    return findHeader(this.headers, name);
  }

  headersOf(name: string): string[] {
    return findAllHeaders(this.headers, name);
  }

  get contentType(): string | undefined {
    return findHeader(this.headers, CONTENT_TYPE);
  }
}

function encodeSqlParamJson(v: SqlParam, index: number): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === 'boolean' || typeof v === 'string') return v;
  if (typeof v === 'number') return v;
  if (typeof v === 'bigint') {
    if (v >= -9007199254740991n && v <= 9007199254740991n) return Number(v);
    return v.toString();
  }
  if (v instanceof Date) return v.toISOString();
  if (v instanceof Uint8Array) {
    let hex = '\\x';
    for (let i = 0; i < v.length; i++) hex += v[i]!.toString(16).padStart(2, '0');
    return hex;
  }
  if (Array.isArray(v)) {
    return v.map((el) => encodeSqlParamJson(el as SqlParam, index));
  }
  if (typeof v === 'object') return v;
  throw new TypeError(`parameter $${index + 1}: a ${typeof v} cannot be sent`);
}

function parseSqlTimestamp(s: string): Date {
  // Naive `timestamp` strings omit trailing `Z`, which JS `new Date()` would
  // otherwise parse in local time; ldp's session time zone is always UTC.
  const hasTz = s.endsWith('Z') || s.endsWith('z') || /[+-]\d{2}:?\d{2}$/.test(s);
  return new Date(hasTz ? s : `${s}Z`);
}

function toBodyInit(bytes: Uint8Array): BodyInit {
  if (bytes.buffer instanceof ArrayBuffer) {
    return bytes as Uint8Array<ArrayBuffer>;
  }
  return new Uint8Array(bytes);
}

function decodeHexBytes(s: string): Uint8Array {
  const hex = s.slice(2);
  const out = new Uint8Array(hex.length >>> 1);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

/**
 * HTTP data-port client for ldp.
 * Supports SQL, Search, Ingest (pub/sub & request/reply), Locks, and health checks
 * from both Bun servers (using `Bun.FetchSession`) and browser/client bundles.
 */
export class HttpClient implements Disposable, AsyncDisposable {
  private readonly endpoints: string[];
  readonly namespace: string;
  private readonly authHeader: string;
  private readonly defaultDb?: string;
  private readonly defaultIntMode: IntMode;
  private readonly defaultTimeoutMs?: number;
  private readonly session: BunFetchSessionLike | null;
  private readonly fetchFn: typeof globalThis.fetch;
  private readonly tracer?: OtelTracer;
  private readonly recordSqlText: boolean;
  private endpointRr = 0;
  private closed = false;

  constructor(opts: HttpOptions) {
    const raw = Array.isArray(opts.endpoints) ? opts.endpoints : [opts.endpoints];
    this.endpoints = raw.map((e) => e.replace(/\/+$/, '')).filter((e) => e.length > 0);
    if (this.endpoints.length === 0) throw new Error('at least one HTTP endpoint is required');
    if (!opts.namespace) throw new Error('namespace is required');
    if (!opts.token) throw new Error('API token is required');
    this.namespace = opts.namespace;
    this.authHeader = `Bearer ${opts.token}`;
    this.defaultDb = opts.database;
    this.defaultIntMode = opts.intMode ?? 'number';
    this.defaultTimeoutMs = opts.timeoutMs;
    this.tracer = opts.tracer;
    this.recordSqlText = Boolean(opts.recordSqlText);
    if (opts.fetch) {
      this.session = null;
      this.fetchFn = opts.fetch;
    } else {
      this.session = createBunSession(opts.sessionOptions);
      this.fetchFn = this.session ? this.session.fetch : globalThis.fetch.bind(globalThis);
    }
  }

  get isClosed(): boolean {
    return this.closed;
  }

  /** Close idle keep-alive sockets in this client's `Bun.FetchSession` pool (no-op in browsers). */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.session?.close();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }

  // --- Health ---

  async healthz(signal?: AbortSignal): Promise<boolean> {
    const res = await this.rawFetch('GET', '/healthz', undefined, undefined, signal, true);
    return res.ok;
  }

  // --- Ingest (Subjects & Queues) ---

  /**
   * Publish to `subject` over HTTP (`POST /v1/namespaces/{namespace}/subjects/{subject}`).
   * Stored in collecting queues automatically; pass `{ sync: true }` for `fdatasync`.
   * When `opts.msgId` is provided (idempotent deduplication), retries transient
   * `503` / unreachable failures with backoff for up to 8 s across leader handoffs.
   */
  publish(
    subject: string,
    payload: PayloadInput = EMPTY_BYTES,
    opts?: {
      headers?: HeadersInput;
      msgId?: string;
      reply?: string;
      sync?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<HttpIngestResult> {
    if (!this.tracer) return this.publishInner(subject, payload, opts, undefined);
    return runWithSpan(
      this.tracer,
      'ldp.pub',
      {
        'messaging.system': 'ldp',
        'db.namespace': this.namespace,
        'messaging.destination.name': subject,
        'messaging.operation.name': 'publish',
      },
      (trace) => this.publishInner(subject, payload, opts, trace),
    );
  }

  private async publishInner(
    subject: string,
    payload: PayloadInput,
    opts:
      | {
          headers?: HeadersInput;
          msgId?: string;
          reply?: string;
          sync?: boolean;
          signal?: AbortSignal;
        }
      | undefined,
    trace: TraceHeader | undefined,
  ): Promise<HttpIngestResult> {
    const encoded = encodePayload(payload, normalizeHeaders(opts?.headers));
    const httpHeaders = buildIngestHeaders(encoded.headers, opts?.msgId, opts?.reply, opts?.sync);
    const body = typeof encoded.data === 'string' ? textEncoder.encode(encoded.data) : encoded.data;
    const path = `/v1/namespaces/${pathSegment(this.namespace)}/subjects/${pathSegment(subject)}`;
    const repeatable = Boolean(opts?.msgId);
    const deadline = repeatable ? nowMs() + QUEUE_RETRY_MS : 0;
    let wait = 50;
    for (;;) {
      let failure: Error;
      try {
        const res = await this.rawFetch(
          'POST',
          path,
          httpHeaders,
          toBodyInit(body),
          opts?.signal,
          repeatable,
          undefined,
          trace,
        );
        const text = await res.text();
        if (res.ok) return JSON.parse(text) as HttpIngestResult;
        const msg = extractJsonError(text);
        if (res.status === 401 || res.status === 403) throw new RefusedError(msg);
        failure = new Error(`HTTP ${res.status}: ${msg}`);
        if (!repeatable || res.status !== 503) throw failure;
      } catch (e) {
        if (!repeatable || !(e instanceof UnreachableError)) throw e;
        failure = e;
      }
      if (this.closed || opts?.signal?.aborted || nowMs() + wait > deadline) throw failure;
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /**
   * HTTP request/reply (`POST /v1/namespaces/{namespace}/subjects/{subject}` with `Ldp-Request-Timeout`).
   */
  request(
    subject: string,
    payload: PayloadInput = EMPTY_BYTES,
    opts?: {
      headers?: HeadersInput;
      timeoutMs?: number;
      sync?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<HttpReply> {
    if (!this.tracer) return this.requestInner(subject, payload, opts, undefined);
    return runWithSpan(
      this.tracer,
      'ldp.request',
      {
        'messaging.system': 'ldp',
        'db.namespace': this.namespace,
        'messaging.destination.name': subject,
        'messaging.operation.name': 'request',
      },
      (trace) => this.requestInner(subject, payload, opts, trace),
    );
  }

  private async requestInner(
    subject: string,
    payload: PayloadInput,
    opts:
      | {
          headers?: HeadersInput;
          timeoutMs?: number;
          sync?: boolean;
          signal?: AbortSignal;
        }
      | undefined,
    trace: TraceHeader | undefined,
  ): Promise<HttpReply> {
    const waitMs = Math.max(1, Math.round(opts?.timeoutMs ?? 5000));
    const encoded = encodePayload(payload, normalizeHeaders(opts?.headers));
    const httpHeaders = buildIngestHeaders(encoded.headers, undefined, undefined, opts?.sync);
    httpHeaders['Ldp-Request-Timeout'] = `${waitMs}ms`;
    const body = typeof encoded.data === 'string' ? textEncoder.encode(encoded.data) : encoded.data;
    const path = `/v1/namespaces/${pathSegment(this.namespace)}/subjects/${pathSegment(subject)}`;
    const res = await this.rawFetch(
      'POST',
      path,
      httpHeaders,
      toBodyInit(body),
      opts?.signal,
      false,
      waitMs + 2000,
      trace,
    );
    if (res.status === 504) throw new TimeoutError('no reply in time');
    if (!res.ok) {
      const msg = extractJsonError(await res.text());
      if (res.status === 503 && msg.toLowerCase().includes('no responders')) {
        throw new NoRespondersError(msg);
      }
      if (res.status === 401 || res.status === 403) throw new RefusedError(msg);
      throw new Error(`HTTP ${res.status}: ${msg}`);
    }
    const respHeaders: Headers = [];
    res.headers.forEach((value, name) => {
      const lower = name.toLowerCase();
      if (lower === CONTENT_TYPE) {
        respHeaders.push([CONTENT_TYPE, value]);
      } else if (lower.startsWith('ldp-header-')) {
        respHeaders.push([lower.slice('ldp-header-'.length), value]);
      }
    });
    const bytes = new Uint8Array(await res.arrayBuffer());
    return new HttpReplyImpl(respHeaders, bytes);
  }

  // --- Namespace Resource Management (KV stores, Queues, Databases) ---

  private resourceFetch(
    method: string,
    subpath: string,
    body?: string,
    signal?: AbortSignal,
  ): Promise<{ status: number; ok: boolean; text: string }> {
    if (!this.tracer) return this.resourceFetchInner(method, subpath, body, signal, undefined);
    return runWithSpan(
      this.tracer,
      'ldp.admin',
      {
        'db.system.name': 'ldp',
        'db.namespace': this.namespace,
        'http.request.method': method,
        'url.path': subpath,
      },
      (trace) => this.resourceFetchInner(method, subpath, body, signal, trace),
    );
  }

  private async resourceFetchInner(
    method: string,
    subpath: string,
    body: string | undefined,
    signal: AbortSignal | undefined,
    trace: TraceHeader | undefined,
  ): Promise<{ status: number; ok: boolean; text: string }> {
    const deadline = nowMs() + SCHEMA_RETRY_MS;
    let wait = 50;
    const path = `/v1/namespaces/${pathSegment(this.namespace)}${subpath}`;
    const headers: Record<string, string> | undefined =
      body !== undefined ? { 'content-type': 'application/json' } : undefined;
    for (;;) {
      let failure: Error;
      try {
        const res = await this.rawFetch(method, path, headers, body, signal, true, undefined, trace);
        const text = await res.text();
        if (res.status !== 503) {
          return { status: res.status, ok: res.ok, text };
        }
        failure = new ResourceError(res.status, extractJsonError(text));
      } catch (e) {
        if (this.closed || signal?.aborted) throw e;
        if (!(e instanceof UnreachableError)) throw e;
        failure = e;
      }
      if (nowMs() + wait > deadline) throw failure;
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /**
   * Publish to `subject` later over HTTP (`Ldp-Delay` / `Ldp-Deliver-At`): after `opts.delay` ms or at
   * `opts.at`. A non-empty `opts.msgId` replaces a delayed message waiting with that id.
   */
  publishDelayed(
    subject: string,
    payload: PayloadInput = EMPTY_BYTES,
    opts: DelayOptions & { signal?: AbortSignal } = {},
  ): Promise<DelayedResult> {
    if (!this.tracer) return this.publishDelayedInner(subject, payload, opts, undefined);
    return runWithSpan(
      this.tracer,
      'ldp.timer.delay',
      {
        'db.system.name': 'ldp',
        'db.namespace': this.namespace,
        'messaging.destination.name': subject,
        'db.operation.name': 'delay',
      },
      (trace) => this.publishDelayedInner(subject, payload, opts, trace),
    );
  }

  private async publishDelayedInner(
    subject: string,
    payload: PayloadInput,
    opts: DelayOptions & { signal?: AbortSignal },
    trace: TraceHeader | undefined,
  ): Promise<DelayedResult> {
    const encoded = encodePayload(payload, normalizeHeaders(opts.headers));
    const httpHeaders = buildIngestHeaders(encoded.headers, opts.msgId, opts.reply, opts.sync);
    if (opts.at !== undefined) {
      httpHeaders['Ldp-Deliver-At'] = toRfc3339(opts.at);
    } else {
      httpHeaders['Ldp-Delay'] = `${Math.max(0, Math.round(opts.delayMs ?? 0))}ms`;
    }
    const body = typeof encoded.data === 'string' ? textEncoder.encode(encoded.data) : encoded.data;
    const path = `/v1/namespaces/${pathSegment(this.namespace)}/subjects/${pathSegment(subject)}`;
    const repeatable = Boolean(opts.msgId);
    const deadline = nowMs() + QUEUE_RETRY_MS;
    let wait = 50;
    for (;;) {
      let failure: Error;
      try {
        const res = await this.rawFetch(
          'POST',
          path,
          httpHeaders,
          toBodyInit(body),
          opts.signal,
          repeatable,
          undefined,
          trace,
        );
        const text = await res.text();
        if (res.ok) {
          const json = JSON.parse(text) as { at?: string; replaced: boolean };
          return { at: parseTimestamp(json.at), replaced: Boolean(json.replaced) };
        }
        const msg = extractJsonError(text);
        if (res.status === 401 || res.status === 403) throw new RefusedError(msg);
        failure = new ResourceError(res.status, msg);
        if (res.status !== 503) throw failure;
      } catch (e) {
        if (!(e instanceof UnreachableError) || !repeatable) throw e;
        failure = e;
      }
      if (this.closed || opts.signal?.aborted || nowMs() + wait > deadline) throw failure;
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /** Take back the delayed message waiting with `msgId`: `false` if none was. */
  async cancelDelayed(msgId: string, signal?: AbortSignal): Promise<boolean> {
    const res = await this.resourceFetch('DELETE', `/delayed/${pathSegment(msgId)}`, undefined, signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return Boolean((JSON.parse(res.text) as { found?: boolean }).found);
  }

  /**
   * Open a handle to schedule `name` in this namespace: create or update it,
   * inspect it, pause and resume it, run it now, or delete it.
   */
  schedule(name: string): HttpScheduleHandle {
    return new HttpScheduleHandle(this, name);
  }

  /** List this namespace's schedules, with their state. */
  async listSchedules(signal?: AbortSignal): Promise<ScheduleInfo[]> {
    const res = await this.resourceFetch('GET', '/schedules', undefined, signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseScheduleList(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** @deprecated Use `schedule(name).ensure(…)`. */
  ensureSchedule(name: string, spec: ScheduleSpec, signal?: AbortSignal): Promise<AppliedSchedule> {
    return this.schedule(name).ensure(spec, signal);
  }

  /** @deprecated Use `schedule(name).info()`. */
  getSchedule(name: string, signal?: AbortSignal): Promise<ScheduleInfo | null> {
    return this.schedule(name).info(signal);
  }

  /** @deprecated Use `schedule(name).delete()`. */
  deleteSchedule(name: string, signal?: AbortSignal): Promise<boolean> {
    return this.schedule(name).delete(signal);
  }

  /** @deprecated Use `schedule(name).pause()`, `.resume()` or `.run()`. */
  scheduleAction(name: string, action: 'pause' | 'resume' | 'run', signal?: AbortSignal): Promise<ScheduleInfo> {
    return this.schedule(name)[action](signal);
  }

  /**
   * Return an explicit namespace-admin handle (`HttpNamespaceAdmin`) for
   * provisioning or deleting durable infrastructure containers (databases,
   * catalogs, KV stores, queues). Requires a namespace `admin` token.
   */
  admin(): HttpNamespaceAdmin {
    return new HttpNamespaceAdmin(this);
  }

  /** Declaratively ensure a KV store exists in this namespace (requires namespace `admin` token). */
  async _ensureKv(name: string, opts?: EnsureKvStoreOptions, signal?: AbortSignal): Promise<AppliedKvStore> {
    const res = await this.resourceFetch('PUT', `/kv-stores/${pathSegment(name)}`, serializeEnsureKv(opts), signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseAppliedKv(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** Inspect one KV store in this namespace (`null` if it does not exist). */
  async getKvStore(name: string, signal?: AbortSignal): Promise<KvStoreInfo | null> {
    const res = await this.resourceFetch('GET', `/kv-stores/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return parseKvInfo(JSON.parse(res.text) as Record<string, unknown>);
    if (res.status === 404) return null;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** @deprecated The older name of `getKvStore`. */
  getKv(name: string, signal?: AbortSignal): Promise<KvStoreInfo | null> {
    return this.getKvStore(name, signal);
  }

  /** List all KV stores in this namespace. */
  async listKvStores(signal?: AbortSignal): Promise<KvStoreInfo[]> {
    const res = await this.resourceFetch('GET', '/kv-stores', undefined, signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseKvList(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** @deprecated The older name of `listKvStores`. */
  listKvs(signal?: AbortSignal): Promise<KvStoreInfo[]> {
    return this.listKvStores(signal);
  }

  /** Delete a KV store from this namespace (`true` if deleted, `false` if absent). */
  async _deleteKv(name: string, signal?: AbortSignal): Promise<boolean> {
    const res = await this.resourceFetch('DELETE', `/kv-stores/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return true;
    if (res.status === 404) return false;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** Declaratively ensure a queue exists in this namespace (requires namespace `admin` token). */
  async _ensureQueue(name: string, opts: EnsureQueueOptions, signal?: AbortSignal): Promise<AppliedQueue> {
    const res = await this.resourceFetch(
      'PUT',
      `/queues/${pathSegment(name)}`,
      serializeEnsureQueue(opts),
      signal,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseAppliedQueue(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** Inspect one queue in this namespace (`null` if it does not exist). */
  async getQueue(name: string, signal?: AbortSignal): Promise<QueueInfo | null> {
    const res = await this.resourceFetch('GET', `/queues/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return parseQueueInfo(JSON.parse(res.text) as Record<string, unknown>);
    if (res.status === 404) return null;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** List all queues in this namespace. */
  async listQueues(signal?: AbortSignal): Promise<QueueInfo[]> {
    const res = await this.resourceFetch('GET', '/queues', undefined, signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseQueueList(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** Delete a queue from this namespace (`true` if deleted, `false` if absent). */
  async _deleteQueue(name: string, signal?: AbortSignal): Promise<boolean> {
    const res = await this.resourceFetch('DELETE', `/queues/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return true;
    if (res.status === 404) return false;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** Return a lightweight handle to queue `name` for inspection, DLQ requeue, purge, and live controls. */
  queue(name: string): HttpQueueHandle {
    return new HttpQueueHandle(this, name);
  }

  /** @internal */
  async _resource(
    method: string,
    subpath: string,
    body?: string,
    signal?: AbortSignal,
    repeatable = true,
  ): Promise<{ status: number; ok: boolean; text: string }> {
    if (repeatable) {
      return this.resourceFetch(method, subpath, body, signal);
    }
    const path = `/v1/namespaces/${pathSegment(this.namespace)}${subpath}`;
    const headers: Record<string, string> | undefined =
      body !== undefined ? { 'content-type': 'application/json' } : undefined;
    const res = await this.rawFetch(method, path, headers, body, signal, false);
    const text = await res.text();
    return { status: res.status, ok: res.ok, text };
  }

  /** Declaratively ensure a SQL database exists in this namespace (requires namespace `admin` token). */
  async _ensureDatabase(name: string, opts?: EnsureDatabaseOptions, signal?: AbortSignal): Promise<AppliedDatabase> {
    const res = await this.resourceFetch(
      'PUT',
      `/databases/${pathSegment(name)}`,
      serializeEnsureDatabase(opts),
      signal,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseAppliedDatabase(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** Inspect one SQL database in this namespace (`null` if it does not exist). */
  async getDatabase(name: string, signal?: AbortSignal): Promise<DatabaseInfo | null> {
    const res = await this.resourceFetch('GET', `/databases/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return parseDatabaseInfo(JSON.parse(res.text) as Record<string, unknown>);
    if (res.status === 404) return null;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** Delete a SQL database from this namespace (`true` if deleted, `false` if absent). */
  async _deleteDatabase(name: string, signal?: AbortSignal): Promise<boolean> {
    const res = await this.resourceFetch('DELETE', `/databases/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return true;
    if (res.status === 404) return false;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  // --- SQL Databases ---

  async listDatabases(signal?: AbortSignal): Promise<DatabaseInfo[]> {
    const res = await this.resourceFetch('GET', '/databases', undefined, signal);
    if (!res.ok) {
      if (res.status === 401 || res.status === 403) throw new RefusedError(extractJsonError(res.text));
      throw new ResourceError(res.status, extractJsonError(res.text));
    }
    return parseDatabaseList(JSON.parse(res.text));
  }

  /** Declaratively ensure a search catalog exists in this namespace (requires namespace `admin` token). */
  async _ensureCatalog(name: string, opts?: EnsureCatalogOptions, signal?: AbortSignal): Promise<AppliedCatalog> {
    const res = await this.resourceFetch(
      'PUT',
      `/catalogs/${pathSegment(name)}`,
      serializeEnsureCatalog(opts),
      signal,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseAppliedCatalog(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** Inspect one search catalog in this namespace (`null` if it does not exist). */
  async getCatalog(name: string, signal?: AbortSignal): Promise<CatalogInfo | null> {
    const res = await this.resourceFetch('GET', `/catalogs/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return parseCatalogInfo(JSON.parse(res.text) as Record<string, unknown>);
    if (res.status === 404) return null;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** Delete a search catalog and all its collections and documents (`true` if deleted, `false` if absent). */
  async _deleteCatalog(name: string, signal?: AbortSignal): Promise<boolean> {
    const res = await this.resourceFetch('DELETE', `/catalogs/${pathSegment(name)}`, undefined, signal);
    if (res.ok) return true;
    if (res.status === 404) return false;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** List all search catalogs in this namespace. */
  async listCatalogs(signal?: AbortSignal): Promise<CatalogInfo[]> {
    const res = await this.resourceFetch('GET', '/catalogs', undefined, signal);
    if (!res.ok) {
      if (res.status === 401 || res.status === 403) throw new RefusedError(extractJsonError(res.text));
      throw new ResourceError(res.status, extractJsonError(res.text));
    }
    return parseCatalogList(JSON.parse(res.text));
  }

  private _defaultDb: DatabaseHandle<DefaultDatabase> | null = null;

  /**
   * Raw namespace resource / introspection request (`/v1/namespaces/{ns}...`)
   * with optional explicit timeout override (for long-poll outbox/sync waits).
   */
  async adminRequest(
    method: string,
    subpath: string,
    body?: Uint8Array | string | object,
    timeoutMs?: number,
    signal?: AbortSignal,
  ): Promise<SqlAdminAnswer> {
    const path = `/v1/namespaces/${pathSegment(this.namespace)}${subpath}`;
    let payload: BodyInit | undefined;
    let headers: Record<string, string> | undefined;
    if (body !== undefined && body !== null) {
      headers = { 'content-type': 'application/json' };
      payload = typeof body === 'string' || body instanceof Uint8Array ? (body as BodyInit) : JSON.stringify(body);
    }
    const res = await this.rawFetch(method, path, headers, payload, signal, false, timeoutMs);
    const text = await res.text();
    return { status: res.status, ok: res.ok, text: () => text };
  }

  /** @deprecated Use `db(name).outboxStatus()`. */
  outboxStatus(database: string): Promise<OutboxStatus> {
    return this.db(database).outboxStatus();
  }

  /** @deprecated Use `db(name).syncsStatus()`. */
  syncStatus(database: string): Promise<SyncsStatus> {
    return this.db(database).syncsStatus();
  }

  /** @deprecated Use `db(name).syncsStatus()`. */
  syncsStatus(database: string): Promise<SyncsStatus> {
    return this.db(database).syncsStatus();
  }

  /** @deprecated Use `db(name).waitOutbox(…)`. */
  waitOutbox(database: string, opts?: WaitOutboxOptions): Promise<WaitOutboxResult> {
    return this.db(database).waitOutbox(opts);
  }

  /** @deprecated Use `db(name).waitSync(…)`. */
  waitSync(database: string, sync: string, opts?: WaitSyncOptions): Promise<WaitOutboxResult> {
    return this.db(database).waitSync(sync, opts);
  }

  private get sqlRunner(): SqlRunner {
    return {
      sql: (database, sql, params, opts) => this.runSql(database, sql, params, opts),
      sqlStream: (database, sql, params, opts) => this.runSqlStream(database, sql, params, opts),
      transaction: (database, fn, opts) => this.runTransaction(database, fn, opts),
      adminRequest: (method, path, body, timeoutMs) =>
        this.adminRequest(method, path, body as Uint8Array | string | object | undefined, timeoutMs),
      closed: this.closed,
    };
  }

  private runSql(
    database: string,
    sql: string,
    params: readonly SqlParam[] = [],
    opts?: SqlOptions,
  ): Promise<SqlAnswer> {
    if (!this.tracer) return this.runSqlInner(database, sql, params, opts, undefined);
    const attrs: Record<string, string | number | boolean | undefined> = {
      'db.system.name': 'ldp',
      'db.namespace': this.namespace,
      'ldp.database': database,
      'db.operation.name': 'sql',
    };
    if (this.recordSqlText) attrs['db.query.text'] = sql;
    return runWithSpan(this.tracer, 'ldp.sql', attrs, (trace) =>
      this.runSqlInner(database, sql, params, opts, trace),
    );
  }

  private async runSqlInner(
    database: string,
    sql: string,
    params: readonly SqlParam[],
    opts: SqlOptions | undefined,
    trace: TraceHeader | undefined,
  ): Promise<SqlAnswer> {
    const deadline = nowMs() + SQL_RETRY_MS;
    const stale = Boolean(opts?.stale) && opts?.session === undefined;
    let wait = 50;
    for (;;) {
      try {
        return await this.sqlOnce(database, sql, params, opts, trace);
      } catch (e) {
        const refused = e instanceof SqlError && e.unavailable;
        const staleUnreachable = stale && e instanceof UnreachableError;
        if (
          (!refused && !staleUnreachable) ||
          opts?.session !== undefined ||
          this.closed ||
          opts?.signal?.aborted ||
          nowMs() + wait > deadline
        ) {
          throw e;
        }
      }
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  private runSqlStream(database: string, sql: string, params: readonly SqlParam[] = [], opts?: SqlOptions): SqlStream {
    const http = this;
    const controller = new AbortController();
    let cancelled = false;
    let abortedBySignal = false;
    let session: string | undefined;
    let lsn: number | undefined;

    const signal = opts?.signal;
    const onAbort = () => {
      abortedBySignal = true;
      cancelled = true;
      controller.abort(signal?.reason);
    };
    if (signal) {
      if (signal.aborted) {
        abortedBySignal = true;
        cancelled = true;
        controller.abort(signal.reason);
      } else {
        signal.addEventListener('abort', onAbort, { once: true });
      }
    }

    const cancel = () => {
      if (cancelled) return;
      cancelled = true;
      controller.abort();
    };

    async function* iterate(): AsyncIterableIterator<SqlRowBatch> {
      try {
        if (abortedBySignal) throw signal?.reason ?? new Error('aborted');
        if (cancelled) return;
        const ans = await http.runSql(database, sql, params, {
          ...opts,
          signal: controller.signal,
        });
        session = ans.session;
        lsn = ans.lsn;
        for (let i = 0; i < ans.results.length; i++) {
          if (abortedBySignal) throw signal?.reason ?? new Error('aborted');
          if (cancelled) return;
          const r = ans.results[i]!;
          if (r.rows.length > 0) {
            yield {
              resultIndex: i,
              columns: r.columns,
              rows: r.rows,
              tag: r.tag,
              rowsAffected: r.rowsAffected,
              objects: () => r.objects(),
            };
          }
        }
      } catch (e) {
        if (cancelled && !abortedBySignal) return;
        throw e;
      } finally {
        signal?.removeEventListener('abort', onAbort);
        cancel();
      }
    }

    return {
      get session() {
        return session;
      },
      get lsn() {
        return lsn;
      },
      cancel,
      [Symbol.asyncIterator]() {
        return iterate();
      },
    };
  }

  /**
   * Statically parse, bind, and describe one SQL statement against `database`
   * without executing it (`POST /v1/namespaces/{ns}/databases/{db}/describe`,
   * or `POST /v1/namespaces/{ns}/describe` when `database === ''`).
   */
  describe(database: string, sql: string, signal?: AbortSignal): Promise<DescribedQuery> {
    if (!this.tracer) return this.describeInner(database, sql, signal, undefined);
    const attrs: Record<string, string | number | boolean | undefined> = {
      'db.system.name': 'ldp',
      'db.namespace': this.namespace,
      'ldp.database': database,
      'db.operation.name': 'describe',
    };
    if (this.recordSqlText) attrs['db.query.text'] = sql;
    return runWithSpan(this.tracer, 'ldp.sql.describe', attrs, (trace) =>
      this.describeInner(database, sql, signal, trace),
    );
  }

  private async describeInner(
    database: string,
    sql: string,
    signal: AbortSignal | undefined,
    trace: TraceHeader | undefined,
  ): Promise<DescribedQuery> {
    const path =
      database === ''
        ? `/v1/namespaces/${pathSegment(this.namespace)}/describe`
        : `/v1/namespaces/${pathSegment(this.namespace)}/databases/${pathSegment(database)}/describe`;
    const res = await this.rawFetch(
      'POST',
      path,
      { 'content-type': 'application/json' },
      JSON.stringify({ sql }),
      signal,
      true,
      undefined,
      trace,
    );
    const data = (await res.json()) as DescribedQuery & { error?: string; code?: string };
    if (!res.ok) {
      throw new SqlError(data.error ?? `HTTP ${res.status}`, data.code ?? '08P01', res.status);
    }
    return data;
  }

  /**
   * Statically parse, bind, and describe a namespace-level cross-database SQL
   * query (`POST /v1/namespaces/{ns}/describe`).
   */
  describeNamespace(sql: string, signal?: AbortSignal): Promise<DescribedQuery> {
    return this.describe('', sql, signal);
  }

  /** Default SQL database configured on `HttpOptions.database`, if any. */
  get defaultDatabase(): string | undefined {
    return this.defaultDb;
  }

  /**
   * Return a lightweight handle bound to a SQL database in this namespace
   * (supports raw `.sql()`, `.sqlStream()`, typed `.query*()`, `.execute()`,
   * and `.transaction()`).
   *
   * Omit `database` to use the default database configured on
   * `connectHttp({ database })`.
   */
  db(): DatabaseHandle<DefaultDatabase>;
  db<Db extends string>(database: Db): DatabaseHandle<Db>;
  db(database?: string): DatabaseHandle<string> {
    if (database === undefined) {
      if (!this.defaultDb) {
        throw new SqlError(
          'no default database configured on connectHttp({ database }); pass `database` or use client.db(name)',
          '08003',
          400,
        );
      }
      if (!this._defaultDb) {
        this._defaultDb = new DatabaseHandle(this.sqlRunner, this.defaultDb as DefaultDatabase, this.defaultIntMode);
      }
      return this._defaultDb;
    }
    return new DatabaseHandle(this.sqlRunner, database, this.defaultIntMode);
  }

  private runTransaction<Db extends string, T>(
    database: Db,
    fn: (tx: SqlTransaction<Db>) => Promise<T>,
    opts?: TransactionOptions,
  ): Promise<T> {
    return runTypedTransaction(this.sqlRunner, database, this.defaultIntMode, true, fn, opts, sleepMs);
  }

  private async sqlOnce(
    database: string,
    sql: string,
    params: readonly SqlParam[],
    opts?: SqlOptions,
    trace?: TraceHeader,
  ): Promise<SqlAnswer> {
    const stale = Boolean(opts?.stale) && opts?.session === undefined;
    const payload: Record<string, unknown> = { sql };
    if (params.length > 0) payload.params = params.map((p, i) => encodeSqlParamJson(p, i));
    if (opts?.session !== undefined) payload.session = opts.session;
    if (opts?.begin) payload.begin = true;
    if (stale) payload.stale = true;
    if (opts?.minLsn !== undefined) payload.minLsn = Number(opts.minLsn);

    const path =
      database === ''
        ? `/v1/namespaces/${pathSegment(this.namespace)}/sql`
        : `/v1/namespaces/${pathSegment(this.namespace)}/databases/${pathSegment(database)}/sql`;
    const res = await this.rawFetch(
      'POST',
      path,
      { 'content-type': 'application/json' },
      JSON.stringify(payload),
      opts?.signal,
      stale,
      undefined,
      trace,
    );
    const data = (await res.json()) as {
      error?: string;
      code?: string;
      session?: string | null;
      lsn?: number;
      results?: Array<{
        columns: SqlColumn[];
        rows: SqlValue[][];
        tag: string;
        rowsAffected: number;
      }>;
    };
    if (!res.ok) {
      throw new SqlError(
        data.error ?? `HTTP ${res.status}`,
        data.code ?? '08P01',
        res.status,
        data.session ?? undefined,
      );
    }
    const results: SqlResult[] = (data.results ?? []).map((r) => {
      // Decode `\x...` hex bytes and ISO timestamps for parity with the binary protocol.
      const byteCols: number[] = [];
      const byteArrCols: number[] = [];
      const tsCols: number[] = [];
      const tsArrCols: number[] = [];
      for (let c = 0; c < r.columns.length; c++) {
        const ty = r.columns[c]!.type;
        if (ty === 'bytes') byteCols.push(c);
        else if (ty === 'bytes[]') byteArrCols.push(c);
        else if (ty === 'timestamp' || ty === 'timestamptz') tsCols.push(c);
        else if (ty === 'timestamp[]' || ty === 'timestamptz[]') tsArrCols.push(c);
      }
      if (byteCols.length > 0 || byteArrCols.length > 0 || tsCols.length > 0 || tsArrCols.length > 0) {
        for (let i = 0; i < r.rows.length; i++) {
          const row = r.rows[i]!;
          for (let j = 0; j < byteCols.length; j++) {
            const col = byteCols[j]!;
            const val = row[col];
            if (typeof val === 'string' && val.startsWith('\\x')) {
              row[col] = decodeHexBytes(val);
            }
          }
          for (let j = 0; j < byteArrCols.length; j++) {
            const col = byteArrCols[j]!;
            const val = row[col];
            if (Array.isArray(val)) {
              for (let k = 0; k < val.length; k++) {
                const el = val[k];
                if (typeof el === 'string' && el.startsWith('\\x')) {
                  val[k] = decodeHexBytes(el);
                }
              }
            }
          }
          for (let j = 0; j < tsCols.length; j++) {
            const col = tsCols[j]!;
            const val = row[col];
            if (typeof val === 'string') {
              row[col] = parseSqlTimestamp(val);
            }
          }
          for (let j = 0; j < tsArrCols.length; j++) {
            const col = tsArrCols[j]!;
            const val = row[col];
            if (Array.isArray(val)) {
              for (let k = 0; k < val.length; k++) {
                const el = val[k];
                if (typeof el === 'string') {
                  val[k] = parseSqlTimestamp(el);
                }
              }
            }
          }
        }
      }
      return new HttpSqlResultImpl(r.columns, r.rows, r.tag, r.rowsAffected);
    });
    return makeSqlAnswer(results, data.session || undefined, data.lsn);
  }

  // --- Search ---

  private searchFetch(
    method: string,
    path: string,
    body: BodyInit | undefined,
    contentType: string | undefined,
    repeatable: boolean,
    signal?: AbortSignal,
    retryMs = SEARCH_RETRY_MS,
  ): Promise<{ status: number; ok: boolean; text: string }> {
    if (!this.tracer) {
      return this.searchFetchInner(method, path, body, contentType, repeatable, signal, retryMs, undefined);
    }
    return runWithSpan(
      this.tracer,
      'ldp.search',
      {
        'db.system.name': 'ldp',
        'db.namespace': this.namespace,
        'http.request.method': method,
        'url.path': path,
      },
      (trace) => this.searchFetchInner(method, path, body, contentType, repeatable, signal, retryMs, trace),
    );
  }

  private async searchFetchInner(
    method: string,
    path: string,
    body: BodyInit | undefined,
    contentType: string | undefined,
    repeatable: boolean,
    signal: AbortSignal | undefined,
    retryMs: number,
    trace: TraceHeader | undefined,
  ): Promise<{ status: number; ok: boolean; text: string }> {
    const headers: Record<string, string> | undefined = contentType ? { 'content-type': contentType } : undefined;
    if (!repeatable) {
      const res = await this.rawFetch(method, path, headers, body, signal, false, undefined, trace);
      const text = await res.text();
      return { status: res.status, ok: res.ok, text };
    }
    const deadline = nowMs() + retryMs;
    let wait = 50;
    for (;;) {
      let retryRes: { status: number; ok: boolean; text: string } | undefined;
      let retryErr: Error | undefined;
      try {
        const res = await this.rawFetch(method, path, headers, body, signal, true, undefined, trace);
        const text = await res.text();
        if (res.status !== 503) return { status: res.status, ok: res.ok, text };
        retryRes = { status: res.status, ok: res.ok, text };
      } catch (e) {
        if (!(e instanceof UnreachableError)) throw e;
        retryErr = e;
      }
      if (this.closed || signal?.aborted || nowMs() + wait > deadline) {
        if (retryRes) return retryRes;
        throw retryErr!;
      }
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /** Return a lightweight handle bound to search catalog `name`. */
  catalog(name: string): Catalog {
    return new HttpCatalogHandle(this, name);
  }

  /** Execute multiple searches (potentially across catalogs/namespaces) in one HTTP round-trip. */
  async multiSearch(
    searches: readonly MultiSearchItem[],
    signal?: AbortSignal,
  ): Promise<({ ok: true; result: SearchResult } | { ok: false; error: SearchError })[]> {
    const path = `/v1/namespaces/${pathSegment(this.namespace)}/multi_search`;
    const body = JSON.stringify({
      searches: searches.map((item) => {
        const q = serializeSearchQuery(item);
        if (item.namespace !== undefined) q.namespace = item.namespace;
        q.catalog = item.catalog;
        q.collection = item.collection;
        return q;
      }),
    });
    const res = await this.searchFetch('POST', path, body, 'application/json', true, signal);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as {
      results?: Array<RawSearchResultJson & { error?: string; status?: number }>;
    };
    return (data.results ?? []).map((item) =>
      typeof item.error === 'string'
        ? { ok: false as const, error: new SearchError(item.status ?? 500, item.error) }
        : { ok: true as const, result: parseSearchResult(item) },
    );
  }

  private catalogPath(catalog: string): string {
    return `/v1/namespaces/${pathSegment(this.namespace)}/catalogs/${pathSegment(catalog)}`;
  }

  /** @internal */
  async _listCollections(catalog: string, signal?: AbortSignal): Promise<CollectionInfo[]> {
    const path = `${this.catalogPath(catalog)}/collections`;
    const res = await this.searchFetch('GET', path, undefined, undefined, true, signal);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { collections?: RawCollectionInfoJson[] };
    return (data.collections ?? []).map(parseCollectionInfo);
  }

  /** @internal */
  async _getCollection(catalog: string, name: string, signal?: AbortSignal): Promise<CollectionInfo | null> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(name)}`;
    const res = await this.searchFetch('GET', path, undefined, undefined, true, signal);
    if (res.status === 404) return null;
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return parseCollectionInfo(JSON.parse(res.text) as RawCollectionInfoJson);
  }

  /** @internal */
  async _ensureCollection(
    catalog: string,
    name: string,
    spec: CollectionSpec,
    signal?: AbortSignal,
  ): Promise<AppliedCollection> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(name)}`;
    const res = await this.searchFetch(
      'PUT',
      path,
      JSON.stringify({ fields: spec.fields.map(fieldSpecToJson) }),
      'application/json',
      true,
      signal,
      SCHEMA_RETRY_MS,
    );
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { applied: ResourceApplied; collection: RawCollectionInfoJson };
    return { applied: data.applied, collection: parseCollectionInfo(data.collection) };
  }

  /** @internal */
  async _diffSchema(
    catalog: string,
    name: string,
    spec: CollectionSpec,
    signal?: AbortSignal,
  ): Promise<SchemaDiff> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(name)}/schema/diff`;
    const res = await this.searchFetch(
      'POST',
      path,
      JSON.stringify({ fields: spec.fields.map(fieldSpecToJson) }),
      'application/json',
      true,
      signal,
    );
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return parseSchemaDiff(JSON.parse(res.text) as RawSchemaDiffJson);
  }

  /** @internal */
  async _deleteCollection(catalog: string, name: string, signal?: AbortSignal): Promise<boolean> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(name)}`;
    const res = await this.searchFetch('DELETE', path, undefined, undefined, true, signal);
    if (res.status === 404) return false;
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { deleted?: boolean };
    return Boolean(data.deleted);
  }

  /** @internal */
  async _createSnapshot(catalog: string): Promise<{ id: string; idleTimeoutMs: number }> {
    const path = `${this.catalogPath(catalog)}/snapshots`;
    const res = await this.searchFetch('POST', path, undefined, undefined, true);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { snapshot: string; idleTimeoutMs: number };
    return { id: data.snapshot, idleTimeoutMs: data.idleTimeoutMs };
  }

  /** @internal */
  async _closeSnapshot(catalog: string, id: string): Promise<boolean> {
    const path = `${this.catalogPath(catalog)}/snapshots/${pathSegment(id)}`;
    const res = await this.searchFetch('DELETE', path, undefined, undefined, true);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return Boolean((JSON.parse(res.text) as { deleted?: boolean }).deleted);
  }

  /** @internal */
  async _searchCollection<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    query: SearchQuery = {},
    signal?: AbortSignal,
  ): Promise<SearchResult<T>> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/search`;
    const res = await this.searchFetch(
      'POST',
      path,
      JSON.stringify(serializeSearchQuery(query)),
      'application/json',
      true,
      signal,
    );
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return parseSearchResult<T>(JSON.parse(res.text) as RawSearchResultJson);
  }

  /** @internal */
  async _getDoc<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    id: string,
    signal?: AbortSignal,
  ): Promise<T | null> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/documents/${pathSegment(id)}`;
    const res = await this.searchFetch('GET', path, undefined, undefined, true, signal);
    if (res.status === 404) return null;
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return JSON.parse(res.text) as T;
  }

  /** @internal */
  async _upsertDoc<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    doc: Uint8Array | string | object,
    signal?: AbortSignal,
  ): Promise<T> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/documents`;
    const body: BodyInit = doc instanceof Uint8Array ? toBodyInit(doc) : typeof doc === 'string' ? doc : JSON.stringify(doc);
    const res = await this.searchFetch('POST', path, body, 'application/json', false, signal);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return JSON.parse(res.text) as T;
  }

  /** @internal */
  async _patchDoc<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    id: string,
    patch: Uint8Array | string | object,
    signal?: AbortSignal,
  ): Promise<T> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/documents/${pathSegment(id)}`;
    const body: BodyInit = patch instanceof Uint8Array ? toBodyInit(patch) : typeof patch === 'string' ? patch : JSON.stringify(patch);
    const res = await this.searchFetch('PATCH', path, body, 'application/json', false, signal);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    return JSON.parse(res.text) as T;
  }

  /** @internal */
  async _deleteDoc(catalog: string, collection: string, id: string, signal?: AbortSignal): Promise<boolean> {
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/documents/delete`;
    const res = await this.searchFetch('POST', path, JSON.stringify({ id }), 'application/json', true, signal);
    if (res.status === 404) return false;
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { deleted?: boolean };
    return Boolean(data.deleted);
  }

  /** @internal */
  async _deleteWhere(catalog: string, collection: string, request: DeleteWhereOptions, signal?: AbortSignal): Promise<number> {
    const opts = resolveQuery(request);
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/documents`;
    const payload: Record<string, unknown> = {};
    if (opts.where !== undefined) payload.where = opts.where;
    if (opts.params !== undefined && opts.params.length > 0) payload.params = opts.params.map(serializeSearchParam);
    if (opts.q !== undefined) payload.q = opts.q;
    if (opts.queryBy !== undefined && opts.queryBy.length > 0) payload.queryBy = opts.queryBy;
    const res = await this.searchFetch('DELETE', path, JSON.stringify(payload), 'application/json', false, signal);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { numDeleted?: number };
    return data.numDeleted ?? 0;
  }

  /** @internal */
  async _importDocs(
    catalog: string,
    collection: string,
    docs: readonly (Uint8Array | string | object)[],
    signal?: AbortSignal,
  ): Promise<ImportItemResult[]> {
    if (docs.length === 0) return [];
    const path = `${this.catalogPath(catalog)}/collections/${pathSegment(collection)}/documents/import`;
    const parts: string[] = new Array(docs.length);
    for (let i = 0; i < docs.length; i++) {
      const d = docs[i]!;
      parts[i] = d instanceof Uint8Array ? textDecoder.decode(d) : typeof d === 'string' ? d : JSON.stringify(d);
    }
    const body = `[${parts.join(',')}]`;
    const res = await this.searchFetch('POST', path, body, 'application/json', false, signal);
    if (!res.ok) throw new SearchError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as { results?: ImportItemResult[] };
    return data.results ?? [];
  }

  // --- Locks ---

  listLocks(prefixOrSignal?: string | AbortSignal, signal?: AbortSignal): Promise<LockInfo[]> {
    if (!this.tracer) return this.listLocksInner(prefixOrSignal, signal, undefined);
    return runWithSpan(
      this.tracer,
      'ldp.lock.list',
      {
        'db.system.name': 'ldp',
        'db.namespace': this.namespace,
        'db.operation.name': 'list',
      },
      (trace) => this.listLocksInner(prefixOrSignal, signal, trace),
    );
  }

  private async listLocksInner(
    prefixOrSignal: string | AbortSignal | undefined,
    signal: AbortSignal | undefined,
    trace: TraceHeader | undefined,
  ): Promise<LockInfo[]> {
    let prefix = '';
    let sig = signal;
    if (typeof prefixOrSignal === 'string') {
      prefix = prefixOrSignal;
    } else if (prefixOrSignal) {
      sig = prefixOrSignal;
    }
    const qs = prefix.length > 0 ? `?prefix=${encodeURIComponent(prefix)}` : '';
    const res = await this.rawFetch(
      'GET',
      `/v1/namespaces/${pathSegment(this.namespace)}/locks${qs}`,
      undefined,
      undefined,
      sig,
      true,
      undefined,
      trace,
    );
    const text = await res.text();
    if (!res.ok) {
      if (res.status === 401 || res.status === 403) throw new RefusedError(extractJsonError(text));
      throw new LockError(extractJsonError(text), LOCK_UNAVAILABLE);
    }
    const parsed = JSON.parse(text) as {
      locks?: Array<{
        name?: string;
        waiting?: number;
        maxWriters?: number;
        holders?: Array<{
          token?: number | string;
          write?: boolean;
          owner?: string;
          sinceAt?: string;
          leaseLeftMs?: number;
          session?: number | string;
        }>;
      }>;
    };
    return (parsed.locks ?? []).map((l) => ({
      name: String(l.name ?? ''),
      waiting: Number(l.waiting ?? 0),
      maxWriters: Number(l.maxWriters ?? 0),
      holders: (l.holders ?? []).map((h) => ({
        token: BigInt(h.token ?? 0),
        write: Boolean(h.write),
        owner: String(h.owner ?? ''),
        since: parseTimestamp(h.sinceAt),
        leaseLeftMs: Number(h.leaseLeftMs ?? 0),
        session: BigInt(h.session ?? 0),
      })),
    }));
  }

  lock(name: string, opts: LockOptions = {}): Promise<Lock | null> {
    if (!this.tracer) return this.lockInner(name, opts, undefined);
    return runWithSpan(
      this.tracer,
      'ldp.lock.acquire',
      {
        'db.system.name': 'ldp',
        'db.namespace': this.namespace,
        'db.operation.name': 'acquire',
      },
      (trace) => this.lockInner(name, opts, trace),
    );
  }

  private async lockInner(name: string, opts: LockOptions, trace: TraceHeader | undefined): Promise<Lock | null> {
    const acquire = lockAcquireOp(name, opts);
    if (acquire.op !== 'acquire') throw new TypeError('unreachable');
    const waitMs = acquire.waitMs;
    const path = `/v1/namespaces/${pathSegment(this.namespace)}/locks/${pathSegment(name)}`;
    const res = await this.rawFetch(
      'POST',
      path,
      { 'content-type': 'application/json' },
      JSON.stringify({
        mode: acquire.write ? 'write' : 'read',
        ...(acquire.write ? { maxWriters: acquire.maxWriters } : {}),
        leaseMs: acquire.leaseMs,
        waitMs: waitMs,
        owner: acquire.owner,
      }),
      undefined,
      false,
      waitMs + 5000,
      trace,
    );
    const text = await res.text();
    if (res.status === 409) {
      if (extractJsonError(text).startsWith('max_writers_mismatch')) throw new LockError(extractJsonError(text), 3);
      return null;
    }
    if (!res.ok) {
      const msg = extractJsonError(text);
      if (res.status === 401 || res.status === 403) throw new LockError(msg, 2);
      throw new LockError(msg, res.status === 503 ? LOCK_UNAVAILABLE : 6);
    }
    const granted = JSON.parse(text) as { token: number | string; leaseMs: number };
    const token = BigInt(granted.token);
    const actualLease = granted.leaseMs;

    let lost = false;
    let released = false;
    let renewing = false;
    let expiresAt = nowMs() + actualLease;

    const markLost = () => {
      if (lost || released) return;
      lost = true;
      clearInterval(timer);
      opts.onLost?.();
    };

    const timer = setInterval(async () => {
      if (released || lost || renewing || this.closed) {
        if (this.closed) markLost();
        return;
      }
      if (nowMs() >= expiresAt) {
        markLost();
        return;
      }
      renewing = true;
      const attemptAt = nowMs();
      try {
        const renewRes = await this.rawFetch(
          'POST',
          `${path}/renew`,
          { 'content-type': 'application/json' },
          JSON.stringify({ token: Number(token) }),
          undefined,
          true,
        );
        if (renewRes.ok) {
          if (!lost && !released) expiresAt = attemptAt + actualLease;
        } else if (renewRes.status === 404 || nowMs() >= expiresAt) {
          markLost();
        }
      } catch {
        if (nowMs() >= expiresAt) markLost();
      } finally {
        renewing = false;
      }
    }, Math.max(1, Math.floor(actualLease / 3)));
    (timer as { unref?: () => void }).unref?.();

    const releaseInner = async (relTrace: TraceHeader | undefined): Promise<void> => {
      const relRes = await this.rawFetch(
        'DELETE',
        `${path}?token=${token.toString()}`,
        undefined,
        undefined,
        undefined,
        true,
        undefined,
        relTrace,
      );
      if (!relRes.ok && relRes.status !== 404) {
        throw new LockError(extractJsonError(await relRes.text()), relRes.status === 404 ? LOCK_NOT_FOUND : 6);
      }
    };

    const release = async (): Promise<void> => {
      if (released) return;
      released = true;
      clearInterval(timer);
      if (this.closed) return;
      if (!this.tracer) {
        await releaseInner(undefined);
        return;
      }
      await runWithSpan(
        this.tracer,
        'ldp.lock.release',
        {
          'db.system.name': 'ldp',
          'db.namespace': this.namespace,
          'db.operation.name': 'release',
        },
        (relTrace) => releaseInner(relTrace),
      );
    };

    return {
      name,
      token,
      get lost() {
        if (!lost && !released && nowMs() >= expiresAt) markLost();
        return lost;
      },
      release,
      [Symbol.asyncDispose]: release,
    };
  }

  lockWrite(name: string, waitMs = 0): Promise<Lock | null> {
    return this.lock(name, { mode: 'write', waitMs });
  }

  lockRead(name: string, waitMs = 0): Promise<Lock | null> {
    return this.lock(name, { mode: 'read', waitMs });
  }

  lockWriters(name: string, maxWriters: number, waitMs = 0): Promise<Lock | null> {
    return this.lock(name, { mode: 'write', maxWriters, waitMs });
  }

  // --- Fetch & Endpoint Failover ---

  private async rawFetch(
    method: string,
    path: string,
    extraHeaders?: Record<string, string>,
    body?: BodyInit,
    signal?: AbortSignal,
    failoverOnNetworkError = false,
    timeoutOverrideMs?: number,
    trace?: TraceHeader,
  ): Promise<Response> {
    if (this.closed) throw new ClosedError('the client is closed');
    const headers: Record<string, string> = { authorization: this.authHeader };
    if (extraHeaders) {
      for (const [k, v] of Object.entries(extraHeaders)) headers[k] = v;
    }
    if (trace) {
      headers.traceparent = trace.traceparent;
      if (trace.tracestate) headers.tracestate = trace.tracestate;
    }

    const total = this.endpoints.length;
    const start = (this.endpointRr++ >>> 0) % total;
    const attempts = failoverOnNetworkError ? total : 1;
    let lastErr: unknown;

    for (let i = 0; i < attempts; i++) {
      const base = this.endpoints[(start + i) % total]!;
      const timeoutMs = timeoutOverrideMs ?? this.defaultTimeoutMs;
      let effectiveSignal = signal;
      let timeoutCtrl: AbortController | undefined;
      let timer: ReturnType<typeof setTimeout> | undefined;

      if (timeoutMs !== undefined && timeoutMs > 0) {
        timeoutCtrl = new AbortController();
        timer = setTimeout(() => timeoutCtrl!.abort(new TimeoutError('request timed out')), timeoutMs);
        (timer as { unref?: () => void }).unref?.();
        if (signal && typeof AbortSignal.any === 'function') {
          effectiveSignal = AbortSignal.any([signal, timeoutCtrl.signal]);
        } else if (!signal) {
          effectiveSignal = timeoutCtrl.signal;
        }
      }

      try {
        const res = await this.fetchFn(`${base}${path}`, {
          method,
          headers,
          body,
          signal: effectiveSignal,
        });
        if (res.status === 503 && failoverOnNetworkError && i + 1 < attempts) {
          // Try next endpoint if this node returned 503.
          await res.arrayBuffer().catch(() => {});
          continue;
        }
        return res;
      } catch (e) {
        lastErr = e;
        if (signal?.aborted) throw signal.reason ?? e;
        if (timeoutCtrl?.signal.aborted) throw new TimeoutError('request timed out');
        if (i + 1 >= attempts) {
          throw new UnreachableError(e instanceof Error ? e.message : String(e));
        }
      } finally {
        if (timer) clearTimeout(timer);
      }
    }
    throw new UnreachableError(lastErr instanceof Error ? lastErr.message : 'no HTTP endpoint reachable');
  }
}

function buildIngestHeaders(
  input?: HeadersInput,
  msgId?: string,
  reply?: string,
  sync?: boolean,
): Record<string, string> {
  const pairs = normalizeHeaders(input);
  validateHeaders(pairs);
  const out: Record<string, string> = {};
  for (let i = 0; i < pairs.length; i++) {
    const [name, value] = pairs[i]!;
    if (name.toLowerCase() === CONTENT_TYPE) {
      out['Content-Type'] = value;
    } else {
      out[`Ldp-Header-${name}`] = value;
    }
  }
  if (msgId) out['Ldp-Msg-Id'] = msgId;
  if (reply) out['Ldp-Reply-To'] = reply;
  if (sync) out['Ldp-Sync'] = 'true';
  return out;
}

function extractJsonError(text: string): string {
  try {
    const parsed = JSON.parse(text) as { error?: unknown };
    if (typeof parsed?.error === 'string') return parsed.error;
  } catch {
    // Plain text error body.
  }
  return text;
}

interface RawCollectionInfoJson {
  name: string;
  createdAt?: string;
  fields: Record<string, unknown>[];
  documents: number;
  segments: number;
  indexBytes: number;
  schemaVersion: number;
  reindexing?: boolean;
  unfitDocuments?: number;
  unfitExample?: string;
}

interface RawSearchHitJson {
  document: unknown;
  score?: number;
  vectorDistance?: number;
  geoDistanceMeters?: Record<string, number>;
}

interface RawSearchResultJson {
  found: number;
  searchTimeMs: number;
  hits: RawSearchHitJson[];
  facets?: Record<string, FacetResult>;
}

/** A field declaration as the HTTP API spells it (snake_case keys). */
function fieldSpecToJson(f: FieldSpec): Record<string, unknown> {
  const { fields, ...rest } = f;
  const out: Record<string, unknown> = { ...rest };
  if (fields !== undefined) out.fields = fields.map(fieldSpecToJson);
  return out;
}

/** A field declaration from the HTTP API, in this client's camelCase. */
function fieldSpecFromJson(raw: Record<string, unknown>): FieldSpec {
  const { fields, ...rest } = raw;
  const out = { ...rest } as unknown as FieldSpec;
  if (Array.isArray(fields)) out.fields = (fields as Record<string, unknown>[]).map(fieldSpecFromJson);
  return out;
}

function parseCollectionInfo(raw: RawCollectionInfoJson): CollectionInfo {
  const out: CollectionInfo = {
    name: raw.name,
    createdAt: parseTimestamp(raw.createdAt),
    fields: (raw.fields ?? []).map(fieldSpecFromJson),
    documents: raw.documents ?? 0,
    segments: raw.segments ?? 0,
    indexBytes: raw.indexBytes ?? 0,
    schemaVersion: raw.schemaVersion ?? 0,
    reindexing: Boolean(raw.reindexing),
    unfitDocuments: raw.unfitDocuments ?? 0,
  };
  if (raw.unfitExample !== undefined) out.unfitExample = raw.unfitExample;
  return out;
}

interface RawFieldChangeJson {
  name: string;
  before: Record<string, unknown>;
  after: Record<string, unknown>;
}

interface RawSchemaDiffJson {
  exists: boolean;
  inSync: boolean;
  schemaVersion: number;
  added?: Record<string, unknown>[];
  removed?: Record<string, unknown>[];
  changed?: RawFieldChangeJson[];
  unchanged?: string[];
  reindexRequired: boolean;
}

function parseSchemaDiff(raw: RawSchemaDiffJson): SchemaDiff {
  return {
    exists: Boolean(raw.exists),
    inSync: Boolean(raw.inSync),
    schemaVersion: raw.schemaVersion ?? 0,
    added: (raw.added ?? []).map(fieldSpecFromJson),
    removed: (raw.removed ?? []).map(fieldSpecFromJson),
    changed: (raw.changed ?? []).map((c) => ({
      name: c.name,
      before: fieldSpecFromJson(c.before),
      after: fieldSpecFromJson(c.after),
    })),
    unchanged: raw.unchanged ?? [],
    reindexRequired: Boolean(raw.reindexRequired),
  };
}

function parseSearchResult<T = Record<string, unknown>>(raw: RawSearchResultJson): SearchResult<T> {
  const hits: SearchHit<T>[] = (raw.hits ?? []).map((h) => {
    const hit: SearchHit<T> = { document: h.document as T };
    if (h.score !== undefined) hit.score = h.score;
    if (h.vectorDistance !== undefined) hit.vectorDistance = h.vectorDistance;
    if (h.geoDistanceMeters !== undefined) hit.geoDistanceMeters = h.geoDistanceMeters;
    return hit;
  });
  return {
    found: raw.found ?? 0,
    searchTimeMs: raw.searchTimeMs ?? 0,
    hits,
    facets: raw.facets ?? {},
  };
}

function serializeSearchParam(v: SearchParam): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === 'bigint') return Number(v);
  if (v instanceof Date) return v.toISOString();
  if (Array.isArray(v)) return v.map(serializeSearchParam);
  return v;
}

function serializeSearchQuery(query: SearchQuery): Record<string, unknown> {
  const q = resolveQuery(query);
  const out: Record<string, unknown> = {};
  if (q.q !== undefined) out.q = q.q;
  if (q.queryBy !== undefined && q.queryBy.length > 0) out.queryBy = q.queryBy;
  if (q.where !== undefined) out.where = q.where;
  if (q.params !== undefined && q.params.length > 0) out.params = q.params.map(serializeSearchParam);
  if (q.sort !== undefined && q.sort.length > 0) out.sort = q.sort;
  if (q.vector !== undefined) {
    out.vector = {
      field: q.vector.field,
      values: Array.isArray(q.vector.values) ? q.vector.values : Array.from(q.vector.values),
    };
  }
  if (q.include !== undefined && q.include.length > 0) out.include = q.include;
  if (q.exclude !== undefined && q.exclude.length > 0) out.exclude = q.exclude;
  if (q.join !== undefined && q.join.length > 0) out.join = q.join;
  if (q.link !== undefined && q.link.length > 0) out.link = q.link;
  if (q.facets !== undefined && q.facets.length > 0) {
    out.facets = q.facets.map((f) => {
      if (typeof f === 'string') return f;
      const spec: Record<string, unknown> = { field: f.field };
      if (f.collection !== undefined) spec.collection = f.collection;
      if (f.selected !== undefined && f.selected.length > 0) spec.selected = f.selected.map(serializeSearchParam);
      if (f.limit !== undefined) spec.limit = f.limit;
      if (f.prefix !== undefined) spec.prefix = f.prefix;
      if (f.returnParent) spec.returnParent = true;
      return spec;
    });
  }
  if (q.limit !== undefined) out.limit = q.limit;
  if (q.offset !== undefined) out.offset = q.offset;
  if (q.snapshot !== undefined) out.snapshot = q.snapshot;
  return out;
}

class HttpCatalogHandle implements Catalog {
  constructor(
    private readonly client: HttpClient,
    readonly name: string,
  ) {}

  listCollections(): Promise<CollectionInfo[]> {
    return this.client._listCollections(this.name);
  }

  getCollection(name: string): Promise<CollectionInfo | null> {
    return this.client._getCollection(this.name, name);
  }

  ensureCollection(name: string, spec: CollectionSpec): Promise<AppliedCollection> {
    return this.client._ensureCollection(this.name, name, spec);
  }

  diffSchema(name: string, spec: CollectionSpec): Promise<SchemaDiff> {
    return this.client._diffSchema(this.name, name, spec);
  }

  deleteCollection(name: string): Promise<boolean> {
    return this.client._deleteCollection(this.name, name);
  }

  snapshot<T>(fn: (snap: CatalogSnapshot) => Promise<T>): Promise<T> {
    return runInSnapshot(
      this,
      () => this.client._createSnapshot(this.name),
      (id) => this.client._closeSnapshot(this.name, id),
      fn,
    );
  }

  collection<Doc = Record<string, unknown>>(name: string): Collection<Doc>;
  collection<Def extends CollectionDef<string, any, any>>(def: Def): Collection<Def['_doc']>;
  collection(nameOrDef: string | CollectionDef<string, any, any>): Collection<any> {
    if (typeof nameOrDef === 'string') {
      return new HttpCollectionHandle(this.client, this.name, nameOrDef);
    }
    return new HttpCollectionHandle(this.client, this.name, nameOrDef.name, nameOrDef.toSpec());
  }
}

class HttpCollectionHandle<Doc = Record<string, unknown>> implements Collection<Doc> {
  constructor(
    private readonly client: HttpClient,
    readonly catalog: string,
    readonly name: string,
    private readonly defaultSpec?: CollectionSpec,
  ) {}

  private resolveSpec(spec: CollectionSpec | undefined, op: string): CollectionSpec {
    const resolved = spec ?? this.defaultSpec;
    if (!resolved) {
      throw new SearchError(
        400,
        `${op}() requires a schema spec unless the collection was opened with a CollectionDef from defineCollection()`,
      );
    }
    return resolved;
  }

  async ensure(spec?: CollectionSpec): Promise<AppliedCollection> {
    return this.client._ensureCollection(this.catalog, this.name, this.resolveSpec(spec, 'ensure'));
  }

  async diffSchema(spec?: CollectionSpec): Promise<SchemaDiff> {
    return this.client._diffSchema(this.catalog, this.name, this.resolveSpec(spec, 'diffSchema'));
  }

  info(): Promise<CollectionInfo | null> {
    return this.client._getCollection(this.catalog, this.name);
  }

  async waitReady(opts?: WaitReadyOptions): Promise<CollectionInfo> {
    const timeoutMs = opts?.timeoutMs ?? 30_000;
    const pollMs = Math.max(1, opts?.pollIntervalMs ?? 100);
    const deadline = nowMs() + timeoutMs;
    for (;;) {
      const info = await this.info();
      if (!info) {
        throw new SearchError(SEARCH_NOT_FOUND, `collection '${this.catalog}.${this.name}' does not exist`);
      }
      if (!info.reindexing) return info;
      const rem = deadline - nowMs();
      if (rem <= 0) {
        throw new TimeoutError('timed out waiting for collection to be ready');
      }
      await sleepMs(Math.min(pollMs, rem));
    }
  }

  search<T = Doc>(query: SearchQuery = {}): Promise<SearchResult<T>> {
    return this.client._searchCollection<T>(this.catalog, this.name, query);
  }

  get<T = Doc>(id: string): Promise<T | null> {
    return this.client._getDoc<T>(this.catalog, this.name, id);
  }

  upsert<T = Doc>(doc: Uint8Array | string | any): Promise<T> {
    return this.client._upsertDoc<T>(this.catalog, this.name, doc);
  }

  patch<T = Doc>(id: string, patch: Uint8Array | string | any): Promise<T> {
    return this.client._patchDoc<T>(this.catalog, this.name, id, patch);
  }

  delete(id: string): Promise<boolean> {
    return this.client._deleteDoc(this.catalog, this.name, id);
  }

  deleteWhere(opts: DeleteWhereOptions): Promise<number> {
    return this.client._deleteWhere(this.catalog, this.name, opts);
  }

  import<T = Doc>(docs: readonly (Uint8Array | string | any)[]): Promise<ImportItemResult[]> {
    return this.client._importDocs(this.catalog, this.name, docs as readonly (Uint8Array | string | object)[]);
  }
}

class HttpPeekedMessageImpl implements PeekedQueueMessage {
  readonly seq: bigint;
  readonly time: Date;
  readonly subject: string;
  readonly reply?: string;
  readonly msgId: string;
  readonly headers: Headers;
  readonly payload: Uint8Array;

  constructor(m: PeekedMessage) {
    this.seq = m.seq;
    this.time = m.time;
    this.subject = m.subject;
    if (m.reply !== undefined) this.reply = m.reply;
    this.msgId = m.msgId;
    this.headers = m.headers;
    this.payload = m.payload;
  }

  text(): string {
    return textDecoder.decode(this.payload);
  }

  json<T = unknown>(): T {
    return JSON.parse(textDecoder.decode(this.payload)) as T;
  }

  header(name: string): string | undefined {
    return findHeader(this.headers, name);
  }

  headersOf(name: string): string[] {
    return findAllHeaders(this.headers, name);
  }

  get contentType(): string | undefined {
    return findHeader(this.headers, CONTENT_TYPE);
  }

  deadLetter(): DeadLetterMeta | null {
    return parseDeadLetterHeaders(this.headers);
  }
}

function parseHttpPeekedMessage(raw: Record<string, unknown>): PeekedQueueMessage {
  const hdrs = Array.isArray(raw.headers)
    ? (raw.headers as Array<[string, string]>).map(([k, v]): [string, string] => [String(k), String(v)])
    : [];
  const payload =
    typeof raw.payloadB64 === 'string' && raw.payloadB64.length > 0 ? decodeBase64(raw.payloadB64) : EMPTY_BYTES;
  const replyRaw = typeof raw.reply === 'string' && raw.reply.length > 0 ? raw.reply : undefined;
  return new HttpPeekedMessageImpl({
    seq: BigInt(Math.trunc(Number(raw.seq ?? 0))),
    time: parseTimestamp(raw.timeAt),
    subject: String(raw.subject ?? ''),
    reply: replyRaw,
    msgId: String(raw.msgId ?? ''),
    headers: hdrs,
    payload,
  });
}

function bigIntArg(v: bigint | number | undefined): string {
  if (v === undefined) return '0';
  return typeof v === 'bigint' ? v.toString() : String(Math.trunc(v));
}

function jsonBigInt(v: bigint | number | undefined): number {
  if (v === undefined) return 0;
  return typeof v === 'bigint' ? Number(v) : Math.trunc(v);
}

/** HTTP handle to one queue for inspection, deletion/purging, DLQ requeue, and live controls. */
export class HttpQueueHandle {
  constructor(
    private readonly client: HttpClient,
    readonly name: string,
  ) {}

  private basePath(): string {
    return `/queues/${pathSegment(this.name)}`;
  }

  info(signal?: AbortSignal): Promise<QueueInfo | null> {
    return this.client.getQueue(this.name, signal);
  }

  async peek(opts?: PeekOptions, signal?: AbortSignal): Promise<PeekResult> {
    const q = new URLSearchParams();
    if (opts?.after !== undefined) q.set('after', bigIntArg(opts.after));
    if (opts?.before !== undefined) q.set('before', bigIntArg(opts.before));
    if (opts?.limit !== undefined) q.set('limit', String(Math.max(1, Math.trunc(opts.limit))));
    if (opts?.subject) q.set('subject', opts.subject);
    if (opts?.newestFirst !== undefined) q.set('newestFirst', String(opts.newestFirst));
    if (opts?.includePayload !== undefined) q.set('includePayload', String(opts.includePayload));
    const qs = q.toString();
    const res = await this.client._resource(
      'GET',
      `${this.basePath()}/messages${qs ? `?${qs}` : ''}`,
      undefined,
      signal,
      true,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as Record<string, unknown>;
    const msgs = Array.isArray(data.messages) ? data.messages : [];
    return {
      first: BigInt(Math.trunc(Number(data.first ?? 0))),
      last: BigInt(Math.trunc(Number(data.last ?? 0))),
      total: BigInt(Math.trunc(Number(data.total ?? 0))),
      bytes: BigInt(Math.trunc(Number(data.bytes ?? 0))),
      more: Boolean(data.more),
      messages: msgs.map((m) => parseHttpPeekedMessage((m ?? {}) as Record<string, unknown>)),
    };
  }

  async get(seq: bigint | number, signal?: AbortSignal): Promise<PeekedQueueMessage | null> {
    const res = await this.client._resource(
      'GET',
      `${this.basePath()}/messages/${pathSegment(bigIntArg(seq))}`,
      undefined,
      signal,
      true,
    );
    if (res.status === 404) return null;
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseHttpPeekedMessage(JSON.parse(res.text) as Record<string, unknown>);
  }

  delete(seq: bigint | number, signal?: AbortSignal): Promise<DeleteResult> {
    return this.deleteMany([seq], signal);
  }

  async deleteMany(seqs: readonly (bigint | number)[], signal?: AbortSignal): Promise<DeleteResult> {
    if (seqs.length === 0) return { deleted: 0n, freedBytes: 0n };
    const body = JSON.stringify({ seqs: seqs.map((s) => jsonBigInt(s)) });
    const res = await this.client._resource('POST', `${this.basePath()}/messages/delete`, body, signal, true);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as Record<string, unknown>;
    return {
      deleted: BigInt(Math.trunc(Number(data.deleted ?? 0))),
      freedBytes: BigInt(Math.trunc(Number(data.freedBytes ?? 0))),
    };
  }

  async purge(opts?: PurgeOptions, signal?: AbortSignal): Promise<PurgeResult> {
    const payload: Record<string, unknown> = {};
    if (opts?.beforeSeq !== undefined) payload.beforeSeq = jsonBigInt(opts.beforeSeq);
    if (opts?.subject) payload.subject = opts.subject;
    if (opts?.all) payload.all = true;
    if (opts?.limit !== undefined) payload.limit = Math.max(0, Math.trunc(opts.limit));
    const res = await this.client._resource(
      'POST',
      `${this.basePath()}/purge`,
      JSON.stringify(payload),
      signal,
      false,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as Record<string, unknown>;
    return {
      deleted: BigInt(Math.trunc(Number(data.deleted ?? 0))),
      freedBytes: BigInt(Math.trunc(Number(data.freedBytes ?? 0))),
      more: Boolean(data.more),
    };
  }

  async requeue(
    seqs: readonly (bigint | number)[],
    opts?: RequeueOptions,
    signal?: AbortSignal,
  ): Promise<RequeueResult> {
    if (seqs.length === 0) return { requeued: 0n, deleted: 0n, skipped: 0n, more: false, errors: [] };
    return this.runRequeue({ seqs: seqs.map((s) => jsonBigInt(s)), all: false }, opts, signal);
  }

  requeueAll(opts?: RequeueOptions, signal?: AbortSignal): Promise<RequeueResult> {
    return this.runRequeue({ all: true }, opts, signal);
  }

  private async runRequeue(
    base: Record<string, unknown>,
    opts?: RequeueOptions,
    signal?: AbortSignal,
  ): Promise<RequeueResult> {
    const payload: Record<string, unknown> = { ...base };
    if (opts?.targetQueue) payload.targetQueue = opts.targetQueue;
    if (opts?.targetSubject) payload.targetSubject = opts.targetSubject;
    if (opts?.keep !== undefined) payload.keep = opts.keep;
    if (opts?.subject) payload.subject = opts.subject;
    if (opts?.limit !== undefined) payload.limit = Math.max(0, Math.trunc(opts.limit));
    const res = await this.client._resource(
      'POST',
      `${this.basePath()}/requeue`,
      JSON.stringify(payload),
      signal,
      false,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    const data = JSON.parse(res.text) as Record<string, unknown>;
    const errs = Array.isArray(data.errors) ? data.errors : [];
    return {
      requeued: BigInt(Math.trunc(Number(data.requeued ?? 0))),
      deleted: BigInt(Math.trunc(Number(data.deleted ?? 0))),
      skipped: BigInt(Math.trunc(Number(data.skipped ?? 0))),
      more: Boolean(data.more),
      errors: errs.map((e) => {
        const obj = (e ?? {}) as Record<string, unknown>;
        return { seq: BigInt(Math.trunc(Number(obj.seq ?? 0))), error: String(obj.error ?? '') };
      }),
    };
  }

  async setControls(controls: QueueControls, signal?: AbortSignal): Promise<QueueInfo> {
    const res = await this.client._resource(
      'PATCH',
      `${this.basePath()}/controls`,
      serializeQueueControls(controls),
      signal,
      true,
    );
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseQueueInfo(JSON.parse(res.text) as Record<string, unknown>);
  }

  async pause(signal?: AbortSignal): Promise<QueueInfo> {
    const res = await this.client._resource('POST', `${this.basePath()}/pause`, undefined, signal, true);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseQueueInfo(JSON.parse(res.text) as Record<string, unknown>);
  }

  async resume(signal?: AbortSignal): Promise<QueueInfo> {
    const res = await this.client._resource('POST', `${this.basePath()}/resume`, undefined, signal, true);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseQueueInfo(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** Open a handle to the live controls of consumer `name` (fetching messages needs a TCP `Client`). */
  consumer(name: string): HttpConsumerHandle {
    return new HttpConsumerHandle(this.client, this.name, name);
  }

  /** @deprecated Use `consumer(name).setControls(…)`. */
  setConsumerControls(consumer: string, controls: QueueControls, signal?: AbortSignal): Promise<ConsumerInfo | null> {
    return this.consumer(consumer).setControls(controls, signal);
  }

  /** @deprecated Use `consumer(name).pause()`. */
  pauseConsumer(consumer: string, signal?: AbortSignal): Promise<ConsumerInfo | null> {
    return this.consumer(consumer).pause(signal);
  }

  /** @deprecated Use `consumer(name).resume()`. */
  resumeConsumer(consumer: string, signal?: AbortSignal): Promise<ConsumerInfo | null> {
    return this.consumer(consumer).resume(signal);
  }

  /** @deprecated Use `consumer(name).delete()`. */
  deleteConsumer(consumer: string, signal?: AbortSignal): Promise<boolean> {
    return this.consumer(consumer).delete(signal);
  }
}

/**
 * Handle to one consumer's live controls over HTTP, from
 * `http.queue(name).consumer(name)`.
 */
export class HttpConsumerHandle {
  constructor(
    private readonly client: HttpClient,
    readonly queue: string,
    readonly name: string,
  ) {}

  private get path(): string {
    return `/queues/${pathSegment(this.queue)}/consumers/${pathSegment(this.name)}`;
  }

  /** Pause deliveries for this consumer (`null` if the queue has no such consumer). */
  pause(signal?: AbortSignal): Promise<ConsumerInfo | null> {
    return this.control('POST', 'pause', undefined, signal);
  }

  /** Resume deliveries for this consumer (`null` if the queue has no such consumer). */
  resume(signal?: AbortSignal): Promise<ConsumerInfo | null> {
    return this.control('POST', 'resume', undefined, signal);
  }

  /** Update this consumer's live controls (`null` if the queue has no such consumer). */
  setControls(controls: QueueControls, signal?: AbortSignal): Promise<ConsumerInfo | null> {
    return this.control('PATCH', 'controls', serializeQueueControls(controls), signal);
  }

  /** Delete (forget) this consumer's state (`false` if the queue did not exist). */
  async delete(signal?: AbortSignal): Promise<boolean> {
    const res = await this.client._resource('DELETE', this.path, undefined, signal, true);
    if (res.ok) return true;
    if (res.status === 404) return false;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  private async control(
    method: string,
    action: 'pause' | 'resume' | 'controls',
    body: string | undefined,
    signal?: AbortSignal,
  ): Promise<ConsumerInfo | null> {
    const res = await this.client._resource(method, `${this.path}/${action}`, body, signal, true);
    if (!res.ok) {
      const msg = extractJsonError(res.text);
      if (res.status === 404 && msg.includes('has no consumer')) return null;
      throw new ResourceError(res.status, msg);
    }
    return parseConsumerControlsReply(JSON.parse(res.text) as Record<string, unknown>);
  }
}

/**
 * Handle to one schedule over HTTP: create or update it, inspect it, pause and
 * resume it, run it now, or delete it. From `http.schedule(name)`.
 */
export class HttpScheduleHandle {
  constructor(
    private readonly client: HttpClient,
    readonly name: string,
  ) {}

  private get path(): string {
    return `/schedules/${pathSegment(this.name)}`;
  }

  /** Create the schedule, or update its settings if they differ (requires a `read_write` token). */
  async ensure(spec: ScheduleSpec, signal?: AbortSignal): Promise<AppliedSchedule> {
    const res = await this.client._resource('PUT', this.path, serializeSchedule(spec), signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseAppliedSchedule(JSON.parse(res.text) as Record<string, unknown>);
  }

  /** The schedule's settings and state (`null` if it does not exist). */
  async info(signal?: AbortSignal): Promise<ScheduleInfo | null> {
    const res = await this.client._resource('GET', this.path, undefined, signal);
    if (res.ok) return parseScheduleInfo(JSON.parse(res.text) as Record<string, unknown>);
    if (res.status === 404) return null;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  /** Pause the schedule (requires `read_write`). */
  pause(signal?: AbortSignal): Promise<ScheduleInfo> {
    return this.action('pause', signal);
  }

  /** Resume the paused schedule from its next tick (requires `read_write`). */
  resume(signal?: AbortSignal): Promise<ScheduleInfo> {
    return this.action('resume', signal);
  }

  /** Publish the schedule's message now, outside its ticks (requires `read_write`). */
  run(signal?: AbortSignal): Promise<ScheduleInfo> {
    return this.action('run', signal);
  }

  /** Delete the schedule (requires `read_write`): `false` if it did not exist. */
  async delete(signal?: AbortSignal): Promise<boolean> {
    const res = await this.client._resource('DELETE', this.path, undefined, signal);
    if (res.ok) return true;
    if (res.status === 404) return false;
    throw new ResourceError(res.status, extractJsonError(res.text));
  }

  private async action(action: 'pause' | 'resume' | 'run', signal?: AbortSignal): Promise<ScheduleInfo> {
    const res = await this.client._resource('POST', `${this.path}/${action}`, undefined, signal);
    if (!res.ok) throw new ResourceError(res.status, extractJsonError(res.text));
    return parseScheduleInfo(JSON.parse(res.text) as Record<string, unknown>);
  }
}

/** Create an HTTP data-port client for ldp (works in Bun servers and browsers). */
export function connectHttp(opts: HttpOptions): HttpClient {
  return new HttpClient(opts);
}
