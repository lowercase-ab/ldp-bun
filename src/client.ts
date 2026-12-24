// Tier-1 Bun-native ldp client (`ldp-bun`), on par with the Rust `ldp-client`.
//
// Uses `Bun.connect()` TCP sockets with coalesced Buffer staging, zero-copy
// frame decoding, 0-hop smart routing (with immediate `KV_MOVED` hints and
// round-robin read replicas), DNS prefetching, monotonic `Bun.nanoseconds()`
// deadlines, `Bun.sleep()`, `Bun.JSONL`, and `Symbol.asyncDispose`/`Symbol.dispose`.

import { assertBunRuntime, nowMs, sleepMs } from './env.ts';
import {
  ClosedError,
  IncompatibleVersionError,
  KvError,
  LdpError,
  LockError,
  NoRespondersError,
  QueueError,
  RateLimitedError,
  RefusedError,
  ResourceError,
  SearchError,
  SqlError,
  TimeoutError,
  TimerError,
  UnknownError,
  UnreachableError,
  wholeSecs,
} from './errors.ts';
import {
  type MigrateDownOptions,
  type MigrateDownReport,
  type MigrateOptions,
  type MigrateReport,
  type MigrationStatus,
  migrate as runMigrate,
  migrateDown as runMigrateDown,
  migrateStatus as runMigrateStatus,
} from './migrate.ts';
import {
  type OtelTracer,
  SPAN_KIND_CLIENT,
  SPAN_STATUS_ERROR,
  type TraceHeader,
  runSyncWithSpan,
  runWithSpan,
  spanToTraceHeader,
} from './otel.ts';
import { pathSegment } from './path.ts';
import { DecodedDelivered, DecodedKvEntry, PING, type WireKvBatchItem, decodeUtf8, encodePub } from './proto.ts';
import * as sw from './searchwire.ts';
import { runInSnapshot } from './snapshot.ts';
import { InFlightDisconnectError, parseAddr, TcpConn, type TcpSqlStream } from './socket.ts';
import { NO_PIN, splitPin } from './tls.ts';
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
import { NamespaceAdmin } from './provision.ts';
import { normalizeSeeds, runSetup, type SetupOptions, type SetupReport } from './setup.ts';
import {
  type AdminAnswer,
  type AppliedCatalog,
  type AppliedCollection,
  type AppliedDatabase,
  type AppliedKvStore,
  type AppliedQueue,
  type AppliedSchedule,
  type Auth,
  type Catalog,
  type CatalogSnapshot,
  type CatalogInfo,
  type Collection,
  type CollectionInfo,
  type CollectionSpec,
  type ConnectedInfo,
  type ConsumerInfo,
  CONTENT_TYPE,
  type DatabaseInfo,
  type DeadLetterMeta,
  DEFAULT_MAX_PAYLOAD,
  type DelayedResult,
  type DelayOptions,
  type DeleteResult,
  type DeleteWhereOptions,
  type Delivered,
  type DeliveredMessage,
  type Delivery,
  EMPTY_BYTES,
  type EnsureCatalogOptions,
  type EnsureDatabaseOptions,
  type EnsureKvStoreOptions,
  type EnsureQueueOptions,
  ERR_PERMISSION,
  ERR_SUBJECT,
  FEAT_SQL_BEGIN,
  type Headers,
  type ImportItemResult,
  type KeepAliveOptions,
  type KvBatchWrite,
  type KvWrite,
  type KvDeleteOptions,
  type KvEntry,
  type KvIncrOptions,
  type KvIncrResult,
  type KvStoreInfo,
  type KvPutOptions,
  type KvReply,
  type KvScanItem,
  type KvScanOptions,
  type KvScanResult,
  type KvValue,
  KV_MOVED,
  KV_INVALID,
  KV_UNAVAILABLE,
  KV_UNKNOWN,
  type Lock,
  type LockInfo,
  type LockOp,
  type MessageLease,
  type LockOptions,
  type LockSession,
  type LockSessionOptions,
  type SessionLockOptions,
  lockAcquireOp,
  type LockReply,
  LOCK_MOVED,
  LOCK_NOT_FOUND,
  LOCK_UNAVAILABLE,
  type Message,
  type MultiSearchItem,
  type NodeAddr,
  type Options,
  type OutboxStatus,
  type PayloadInput,
  type PeekedMessage,
  type PeekedQueueMessage,
  type PeekOptions,
  type PeekResult,
  type PublishOptions,
  type PurgeOptions,
  type PurgeResult,
  type QueueControls,
  type QueueInfo,
  type QueueReply,
  type RequeueOptions,
  type RequeueResult,
  ROUTE_DB,
  ROUTE_KV,
  ROUTE_LOCKS,
  ROUTE_QUEUE,
  ROUTE_SEARCH,
  type RequestOptions,
  type Role,
  type ScheduleInfo,
  type ScheduleSpec,
  type Route,
  STATUS_HEADER,
  STATUS_NO_RESPONDERS,
  type SchemaDiff,
  type StoredRequestOptions,
  SEARCH_NOT_FOUND,
  SEARCH_UNAVAILABLE,
  type SearchQuery,
  type SearchResult,
  type SqlAnswer,
  type SqlOptions,
  type SqlParam,
  type SqlRowBatch,
  type SqlStream,
  type SqlTransaction,
  type StoredPublishOptions,
  type StoredPublishResult,
  type Subscription,
  type SyncsStatus,
  type TimerOp,
  type TimerReply,
  type TransactionOptions,
  type WaitOutboxOptions,
  type WaitOutboxResult,
  type WaitReadyOptions,
  type WaitSyncOptions,
  encodePayload,
  findAllHeaders,
  findHeader,
  newInbox,
  normalizeHeaders,
  parseDeadLetterHeaders,
  toTimestampDate,
  validateHeaders,
} from './types.ts';
import type { CollectionDef, FieldDef } from './schema.ts';
import {
  DatabaseHandle,
  type DefaultDatabase,
  type IntMode,
  type SqlRunner,
  runTypedTransaction,
} from './typed.ts';

const DEFAULT_MAX_PENDING_BYTES = 4 * 1024 * 1024; // 4 MiB, matching Rust MAX_PENDING
const DEFAULT_CONNECT_TIMEOUT_MS = 3000;
const DEFAULT_KEEPALIVE_MS = 30_000;
const KV_RETRY_MS = 8_000;
const QUEUE_RETRY_MS = 8_000;
const SQL_RETRY_MS = 8_000;
const SEARCH_RETRY_MS = 8_000;
const SCHEMA_RETRY_MS = 10_000;
const LOCK_RETRY_MS = 20_000;
const MAX_MOVED_HOPS = 3;

/**
 * The addresses to try for a connection: a pinned client's seeds (one node's
 * addresses) in order; otherwise the known nodes and the seeds in random
 * order, each node's addresses kept together in the order it advertises
 * them. The address that worked last goes first.
 */
export function connectOrder(
  seeds: readonly string[],
  nodes: readonly NodeAddr[],
  pinned: boolean,
  lastGood: string | null,
): string[] {
  const groups: string[][] = [];
  if (pinned) {
    groups.push([...seeds]);
  } else {
    for (let i = 0; i < nodes.length; i++) groups.push(nodes[i]!.addrs);
    const listed = new Set(groups.flat());
    for (let i = 0; i < seeds.length; i++) if (!listed.has(seeds[i]!)) groups.push([seeds[i]!]);
    // Fisher-Yates shuffle
    for (let i = groups.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      [groups[i], groups[j]] = [groups[j]!, groups[i]!];
    }
  }
  const out = [...new Set(groups.flat())];
  if (lastGood !== null) {
    const i = out.indexOf(lastGood);
    if (i > 0) {
      out.splice(i, 1);
      out.unshift(lastGood);
    }
  }
  return out;
}

function byteLengthOf(data: Uint8Array | string): number {
  return typeof data === 'string' ? Buffer.byteLength(data, 'utf8') : data.length;
}

function prefetchDns(nodes: readonly NodeAddr[]): void {
  if (typeof Bun?.dns?.prefetch !== 'function') return;
  for (let i = 0; i < nodes.length; i++) {
    const n = nodes[i]!;
    for (let j = 0; j < n.addrs.length; j++) {
      let addr: { hostname: string; port: number };
      try {
        addr = parseAddr(n.addrs[j]!);
      } catch {
        continue;
      }
      // Skip obvious IPv4/IPv6 literals to avoid unnecessary resolver calls.
      if (/^[\d.:a-fA-F]+$/.test(addr.hostname)) continue;
      try {
        Bun.dns.prefetch(addr.hostname, addr.port);
      } catch {
        // Best-effort hint only.
      }
    }
  }
}

// --- Monomorphic wrapper classes (zero per-message/entry closure allocations) ---

class MessageImpl implements Message {
  readonly reply?: string;

  constructor(
    private readonly client: Client,
    readonly subject: string,
    reply: string | undefined,
    readonly headers: Headers,
    readonly payload: Uint8Array,
  ) {
    if (reply !== undefined) this.reply = reply;
  }

  text(): string {
    return decodeUtf8(this.payload);
  }

  json<T = unknown>(): T {
    return JSON.parse(decodeUtf8(this.payload)) as T;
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

  respond(payload: PayloadInput = EMPTY_BYTES, opts?: PublishOptions): boolean {
    if (!this.reply) return false;
    this.client.publish(this.reply, payload, opts);
    return true;
  }
}

class KvValueImpl implements KvValue {
  readonly version: bigint;
  private readonly _timeMs: number;
  private _timeDate?: Date;
  readonly headers: Headers;
  readonly value: Uint8Array;

  constructor(entry: KvEntry) {
    this.version = entry.version;
    this._timeMs = entry instanceof DecodedKvEntry ? entry._timeMs : entry.time.getTime();
    this.headers = entry.headers;
    this.value = entry.value;
  }

  get time(): Date {
    return (this._timeDate ??= new Date(this._timeMs));
  }

  static {
    const desc = Object.getOwnPropertyDescriptor(KvValueImpl.prototype, 'time');
    if (desc) Object.defineProperty(KvValueImpl.prototype, 'time', { ...desc, enumerable: true });
  }

  text(): string {
    return decodeUtf8(this.value);
  }

  json<T = unknown>(): T {
    return JSON.parse(decodeUtf8(this.value)) as T;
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

class KvScanItemImpl implements KvScanItem {
  readonly entry: KvValue;

  constructor(
    readonly key: Uint8Array,
    entry: KvEntry,
  ) {
    this.entry = new KvValueImpl(entry);
  }

  keyText(): string {
    return decodeUtf8(this.key);
  }
}

class DeliveredMessageImpl implements DeliveredMessage {
  readonly seq: bigint;
  private readonly _timeMs: number;
  private _timeDate?: Date;
  readonly deliveries: number;
  readonly subject: string;
  readonly reply?: string;
  readonly headers: Headers;
  readonly payload: Uint8Array;

  constructor(
    private readonly client: Client,
    m: Delivered,
  ) {
    this.seq = m.seq;
    this._timeMs = m instanceof DecodedDelivered ? m._timeMs : m.time.getTime();
    this.deliveries = m.deliveries;
    this.subject = m.subject;
    if (m.reply !== undefined) this.reply = m.reply;
    this.headers = m.headers;
    this.payload = m.payload;
  }

  get time(): Date {
    return (this._timeDate ??= new Date(this._timeMs));
  }

  static {
    const desc = Object.getOwnPropertyDescriptor(DeliveredMessageImpl.prototype, 'time');
    if (desc) Object.defineProperty(DeliveredMessageImpl.prototype, 'time', { ...desc, enumerable: true });
  }

  text(): string {
    return decodeUtf8(this.payload);
  }

  json<T = unknown>(): T {
    return JSON.parse(decodeUtf8(this.payload)) as T;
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

  respond(payload: PayloadInput = EMPTY_BYTES, opts?: PublishOptions): boolean {
    if (!this.reply) return false;
    this.client.publish(this.reply, payload, opts);
    return true;
  }

  deadLetter(): DeadLetterMeta | null {
    return parseDeadLetterHeaders(this.headers);
  }
}

class PeekedQueueMessageImpl implements PeekedQueueMessage {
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
    return decodeUtf8(this.payload);
  }

  json<T = unknown>(): T {
    return JSON.parse(decodeUtf8(this.payload)) as T;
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

// --- Subscription (callback and/or async iterable + Disposable) ---

interface SubEntry {
  pattern: string;
  deliver: (msg: Message) => void;
  close: () => void;
  /** Unsubscribed on the server, still delivering until the server confirmed it. */
  draining?: boolean;
}

class SubscriptionImpl implements Subscription {
  private closed = false;
  private queue: Message[] = [];
  private queueHead = 0;
  private waiters: Array<{ resolve: (msg: Message | null) => void; cleanup?: () => void }> = [];

  constructor(
    private readonly onUnsub: () => void,
    private readonly handler?: (msg: Message) => void,
    private readonly onDrain?: () => Promise<void>,
  ) {}

  _deliver(msg: Message): void {
    if (this.closed) return;
    if (this.handler) {
      this.handler(msg);
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter.cleanup?.();
      waiter.resolve(msg);
      return;
    }
    this.queue.push(msg);
  }

  _close(): void {
    if (this.closed) return;
    this.closed = true;
    const ws = this.waiters;
    this.waiters = [];
    for (let i = 0; i < ws.length; i++) {
      ws[i]!.cleanup?.();
      ws[i]!.resolve(null);
    }
  }

  unsubscribe(): void {
    if (this.closed) return;
    this._close();
    this.onUnsub();
  }

  async drain(): Promise<void> {
    if (this.closed) return;
    if (this.onDrain) await this.onDrain();
    else this.onUnsub();
    this._close();
  }

  [Symbol.dispose](): void {
    this.unsubscribe();
  }

  recv(signal?: AbortSignal): Promise<Message | null> {
    if (this.queueHead < this.queue.length) {
      const msg = this.queue[this.queueHead++]!;
      if (this.queueHead === this.queue.length) {
        this.queue.length = 0;
        this.queueHead = 0;
      } else if (this.queueHead > 64) {
        this.queue = this.queue.slice(this.queueHead);
        this.queueHead = 0;
      }
      return Promise.resolve(msg);
    }
    if (this.closed) return Promise.resolve(null);
    if (signal?.aborted) {
      return Promise.reject(signal.reason ?? new Error('aborted'));
    }
    return new Promise<Message | null>((resolve, reject) => {
      const entry: { resolve: (msg: Message | null) => void; cleanup?: () => void } = { resolve };
      if (signal) {
        const onAbort = () => {
          const idx = this.waiters.indexOf(entry);
          if (idx >= 0) this.waiters.splice(idx, 1);
          reject(signal.reason ?? new Error('aborted'));
        };
        signal.addEventListener('abort', onAbort, { once: true });
        entry.cleanup = () => signal.removeEventListener('abort', onAbort);
      }
      this.waiters.push(entry);
    });
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Message> {
    while (true) {
      const msg = await this.recv();
      if (msg === null) return;
      yield msg;
    }
  }
}

// --- Queue Consumer & KV Change Feed ---

/** Named consumer handle for a queue (mirrors Rust `ldp_client::Consumer`). */
export class Consumer implements AsyncIterable<Delivery> {
  private maxBatch = 64;
  private startFromNew = false;
  private subjectFilter = '';
  private buffered: Delivery[] = [];
  private bufHead = 0;

  constructor(
    private readonly client: Client,
    readonly queue: string,
    readonly name: string,
  ) {}

  /** How many messages to lease per fetch (default 64). */
  batch(size: number): this {
    this.maxBatch = Math.max(1, Math.min(0xffff, Math.round(size)));
    return this;
  }

  /** If this consumer name is new to the queue, start after existing messages. */
  fromNew(): this {
    this.startFromNew = true;
    return this;
  }

  /**
   * Deliver only messages whose subject matches `pattern` (`*` for one token,
   * final `>` for the rest). Fixed when the consumer is first created; fetching
   * an existing consumer with a different filter rejects with `QueueError` (`.conflict`).
   */
  filter(pattern: string): this {
    this.subjectFilter = pattern;
    return this;
  }

  /** Next delivery, or `null` if none arrives within `waitMs` (clamped to 5000 ms per server call). */
  async poll(waitMs = 1000): Promise<Delivery | null> {
    if (this.bufHead < this.buffered.length) {
      return this.shiftBuffered();
    }
    const clamped = Math.max(0, Math.min(5000, Math.round(waitMs)));
    const reply = await this.client._queueFetch(
      this.queue,
      this.name,
      this.maxBatch,
      clamped,
      this.startFromNew,
      this.subjectFilter,
    );
    if (reply.kind !== 'messages') throw new QueueError('unexpected reply', 0);
    if (reply.missed) {
      this.buffered.push({ kind: 'missed', from: reply.missed[0], to: reply.missed[1] });
    }
    for (let i = 0; i < reply.messages.length; i++) {
      this.buffered.push({ kind: 'message', message: new DeliveredMessageImpl(this.client, reply.messages[i]!) });
    }
    return this.bufHead < this.buffered.length ? this.shiftBuffered() : null;
  }

  /** Wait as long as it takes for the next delivery (polls in 5 s intervals, like Rust `Consumer::next`). */
  async next(signal?: AbortSignal): Promise<Delivery> {
    for (;;) {
      if (signal?.aborted) throw signal.reason ?? new Error('aborted');
      const d = await this.poll(5000);
      if (d !== null) return d;
    }
  }

  /**
   * Acknowledge delivered sequences. Pass `{ sync: true }` to persist and
   * `fdatasync` the consumer floor across in-sync replicas before resolving.
   */
  async ack(seqs: readonly bigint[], opts?: { sync?: boolean }): Promise<void> {
    if (seqs.length === 0) return;
    const reply = await this.client._queueAck(this.queue, this.name, seqs, Boolean(opts?.sync));
    if (reply.kind !== 'ok') throw new QueueError('unexpected reply', 0);
  }

  /** Shorthand for `ack(seqs, { sync: true })` (mirrors Rust `Consumer::ack_sync`). */
  ackSync(seqs: readonly bigint[]): Promise<void> {
    return this.ack(seqs, { sync: true });
  }

  /**
   * Negatively acknowledge leased sequences so they become eligible for
   * redelivery after `opts.delayMs` (default 0: immediately; at most 15 minutes).
   */
  async nack(seqs: readonly bigint[], opts?: { delayMs?: number }): Promise<void> {
    if (seqs.length === 0) return;
    const delayMs = Math.max(0, Math.min(0xffffffff, Math.round(opts?.delayMs ?? 0)));
    const reply = await this.client._queueNack(this.queue, this.name, seqs, delayMs);
    if (reply.kind !== 'ok') throw new QueueError('unexpected reply', 0);
  }

  /**
   * Extend the ack lease on in-progress sequences by `opts.leaseMs` from now
   * (omitted or 0: reset to the queue's default `ackWait`; at most 1 hour).
   */
  async extend(seqs: readonly bigint[], opts?: { leaseMs?: number }): Promise<void> {
    if (seqs.length === 0) return;
    const extendMs = Math.max(0, Math.min(0xffffffff, Math.round(opts?.leaseMs ?? 0)));
    const reply = await this.client._queueExtend(this.queue, this.name, seqs, extendMs);
    if (reply.kind !== 'ok') throw new QueueError('unexpected reply', 0);
  }

  /**
   * Periodically extend the ack lease on one or more in-progress sequences in
   * the background until the returned `MessageLease` is disposed (`using` /
   * `await using`) or `stop()` is called.
   *
   * Renewals fire every `interval` ms (default `lease / 3`, min 250 ms) so
   * fast messages finishing before the first tick incur zero extra RPCs.
   */
  keepAlive(seqs: bigint | readonly bigint[], opts?: KeepAliveOptions): MessageLease {
    const list = typeof seqs === 'bigint' ? [seqs] : [...seqs];
    let stopped = list.length === 0;
    const lease = Math.max(1_000, Math.min(3_600_000, Math.round(opts?.leaseMs ?? 30_000)));
    const interval = Math.max(50, Math.round(opts?.intervalMs ?? Math.max(250, Math.floor(lease / 3))));
    let timer: ReturnType<typeof setInterval> | null = null;
    let inFlight = false;

    const stop = () => {
      if (stopped) return;
      stopped = true;
      if (timer !== null) {
        clearInterval(timer);
        timer = null;
      }
    };

    if (!stopped) {
      timer = setInterval(() => {
        if (stopped || inFlight) return;
        if (this.client.isClosed) {
          stop();
          return;
        }
        inFlight = true;
        this.extend(list, { leaseMs: lease })
          .catch((err) => {
            if (err instanceof ClosedError || this.client.isClosed) {
              stop();
              return;
            }
            opts?.onError?.(err);
          })
          .finally(() => {
            inFlight = false;
          });
      }, interval);
      (timer as { unref?: () => void }).unref?.();
    }

    return {
      stop,
      get stopped() {
        return stopped;
      },
      [Symbol.dispose]: stop,
      async [Symbol.asyncDispose]() {
        stop();
      },
    };
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Delivery> {
    while (!this.client.isClosed) {
      yield await this.next();
    }
  }

  private shiftBuffered(): Delivery {
    const d = this.buffered[this.bufHead++]!;
    if (this.bufHead === this.buffered.length) {
      this.buffered.length = 0;
      this.bufHead = 0;
    }
    return d;
  }

  /** Pause deliveries for this consumer on its queue. */
  pause(): Promise<ConsumerInfo | null> {
    return this.client._consumerPauseAction(this.queue, this.name, 'pause');
  }

  /** Resume deliveries for this consumer on its queue. */
  resume(): Promise<ConsumerInfo | null> {
    return this.client._consumerPauseAction(this.queue, this.name, 'resume');
  }

  /** Update live controls (`paused`, `rateLimit`, `maxInFlight`) for this consumer. */
  setControls(controls: QueueControls): Promise<ConsumerInfo | null> {
    return this.client._setConsumerControls(this.queue, this.name, controls);
  }

  /** Delete (forget) this consumer's state on the queue. */
  delete(): Promise<boolean> {
    return this.client._deleteConsumer(this.queue, this.name);
  }
}

function toBigIntSeq(v: bigint | number): bigint {
  return typeof v === 'bigint' ? v : BigInt(Math.trunc(v));
}

function assertQueueSeg(what: string, value: string): void {
  if (!value || value.includes('/') || value.includes('?') || value.includes('#')) {
    throw new TypeError(`invalid ${what} name '${value}'`);
  }
}

/**
 * Handle to one schedule: create or update it, inspect it, pause and resume it,
 * run it now, or delete it. From `client.schedule(name)`.
 */
export class ScheduleHandle {
  constructor(
    private readonly client: Client,
    readonly name: string,
  ) {}

  private get path(): string {
    return `/schedules/${pathSegment(this.name)}`;
  }

  /**
   * Create the schedule, or update its settings if they differ (requires
   * namespace `read_write` role): the cluster publishes to its subject once per
   * tick (interval or cron), from one node.
   */
  async ensure(spec: ScheduleSpec): Promise<AppliedSchedule> {
    const answer = await this.client.adminRequest('PUT', this.path, serializeSchedule(spec));
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseAppliedSchedule(answer.json<Record<string, unknown>>());
  }

  /** The schedule's settings and state (`null` if it does not exist). */
  async info(): Promise<ScheduleInfo | null> {
    const answer = await this.client.adminRequest('GET', this.path);
    if (answer.ok) return parseScheduleInfo(answer.json<Record<string, unknown>>());
    if (answer.status === 404) return null;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /** Pause the schedule (requires namespace `read_write` role). */
  pause(): Promise<ScheduleInfo> {
    return this.action('pause');
  }

  /** Resume the paused schedule from its next tick (requires namespace `read_write` role). */
  resume(): Promise<ScheduleInfo> {
    return this.action('resume');
  }

  /** Publish the schedule's message now, outside its ticks (read-write access). */
  run(): Promise<ScheduleInfo> {
    return this.action('run');
  }

  /** Delete the schedule (requires namespace `read_write` role): `false` if it did not exist. */
  async delete(): Promise<boolean> {
    const answer = await this.client.adminRequest('DELETE', this.path);
    if (answer.ok) return true;
    if (answer.status === 404) return false;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  private async action(action: 'pause' | 'resume' | 'run'): Promise<ScheduleInfo> {
    const answer = await this.client.adminRequest('POST', `${this.path}/${action}`);
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseScheduleInfo(answer.json<Record<string, unknown>>());
  }
}

/** Handle to one queue for read-only inspection, purge, DLQ requeue, and live controls. */
export class QueueHandle {
  constructor(
    private readonly client: Client,
    readonly name: string,
  ) {}

  info(): Promise<QueueInfo | null> {
    assertQueueSeg('queue', this.name);
    return this.client.getQueue(this.name);
  }

  peek(opts?: PeekOptions): Promise<PeekResult> {
    return this.client._queuePeek(this.name, opts);
  }

  get(seq: bigint | number): Promise<PeekedQueueMessage | null> {
    return this.client._queueGet(this.name, toBigIntSeq(seq));
  }

  delete(seq: bigint | number): Promise<DeleteResult> {
    return this.deleteMany([seq]);
  }

  deleteMany(seqs: readonly (bigint | number)[]): Promise<DeleteResult> {
    return this.client._queueDelete(this.name, seqs.map(toBigIntSeq));
  }

  purge(opts?: PurgeOptions): Promise<PurgeResult> {
    return this.client._queuePurge(this.name, opts);
  }

  requeue(seqs: readonly (bigint | number)[], opts?: RequeueOptions): Promise<RequeueResult> {
    return this.client._queueRequeue(this.name, seqs.map(toBigIntSeq), false, opts);
  }

  requeueAll(opts?: RequeueOptions): Promise<RequeueResult> {
    return this.client._queueRequeue(this.name, [], true, opts);
  }

  setControls(controls: QueueControls): Promise<QueueInfo> {
    return this.client._setQueueControls(this.name, controls);
  }

  pause(): Promise<QueueInfo> {
    return this.client._queuePauseAction(this.name, 'pause');
  }

  resume(): Promise<QueueInfo> {
    return this.client._queuePauseAction(this.name, 'resume');
  }

  /** Open a named consumer of this queue. Clients using the same name share its messages. */
  consumer(name: string): Consumer {
    return new Consumer(this.client, this.name, name);
  }

  /** @deprecated Use `consumer(name).setControls(…)`. */
  setConsumerControls(consumer: string, controls: QueueControls): Promise<ConsumerInfo | null> {
    return this.consumer(consumer).setControls(controls);
  }

  /** @deprecated Use `consumer(name).pause()`. */
  pauseConsumer(consumer: string): Promise<ConsumerInfo | null> {
    return this.consumer(consumer).pause();
  }

  /** @deprecated Use `consumer(name).resume()`. */
  resumeConsumer(consumer: string): Promise<ConsumerInfo | null> {
    return this.consumer(consumer).resume();
  }

  /** @deprecated Use `consumer(name).delete()`. */
  deleteConsumer(consumer: string): Promise<boolean> {
    return this.consumer(consumer).delete();
  }
}

// --- Key-Value Handle ---

const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;

function toSignedI64(delta: number | bigint): bigint {
  if (typeof delta === 'bigint') {
    if (delta < I64_MIN || delta > I64_MAX) throw new RangeError('delta does not fit in a signed 64-bit integer');
    return delta;
  }
  if (!Number.isSafeInteger(delta)) throw new RangeError('delta must be a safe integer or bigint');
  return BigInt(delta);
}

/** Handle to one KV store in the client's namespace (mirrors Rust `ldp_client::KvStore`). */
export class KvStore {
  constructor(
    private readonly client: Client,
    readonly name: string,
  ) {}

  async get(key: Uint8Array | string, opts?: { stale?: boolean }): Promise<KvValue | null> {
    const stale = Boolean(opts?.stale);
    const reply = await this.client._kvRead('get', this.name, stale, (conn, trace) =>
      conn.kvGet(this.name, key, stale, trace),
    );
    if (reply.kind !== 'value') throw new KvError('unexpected reply', 0);
    return reply.entry ? new KvValueImpl(reply.entry) : null;
  }

  getStale(key: Uint8Array | string): Promise<KvValue | null> {
    return this.get(key, { stale: true });
  }

  async put(key: Uint8Array | string, value: PayloadInput, opts?: KvPutOptions): Promise<bigint> {
    const encoded = encodePayload(value, normalizeHeaders(opts?.headers));
    validateHeaders(encoded.headers);
    if (byteLengthOf(encoded.data) > this.client.maxPayload) {
      throw new RangeError(`payload larger than ${this.client.maxPayload} bytes`);
    }
    const expect = opts?.expect;
    const ttl = wholeSecs('ttlSecs', opts?.ttlSecs);
    const sync = Boolean(opts?.sync);
    const reply = await this.client._kvWrite('put', this.name, (conn, trace) =>
      conn.kvPut(this.name, key, encoded.data, encoded.headers, expect, ttl, sync, trace),
    );
    if (reply.kind !== 'version') throw new KvError('unexpected reply', 0);
    return reply.version;
  }

  /** Shorthand for `put(key, value, { ...opts, sync: true })` (mirrors Rust `KvStore::put_sync`). */
  putSync(key: Uint8Array | string, value: PayloadInput, opts?: Omit<KvPutOptions, 'sync'>): Promise<bigint> {
    return this.put(key, value, { ...opts, sync: true });
  }

  async delete(key: Uint8Array | string, opts?: KvDeleteOptions): Promise<bigint> {
    const expect = opts?.expect;
    const sync = Boolean(opts?.sync);
    const reply = await this.client._kvWrite('delete', this.name, (conn, trace) =>
      conn.kvDelete(this.name, key, expect, sync, trace),
    );
    if (reply.kind !== 'version') throw new KvError('unexpected reply', 0);
    return reply.version;
  }

  /** Shorthand for `delete(key, { ...opts, sync: true })` (mirrors Rust `KvStore::delete_sync`). */
  deleteSync(key: Uint8Array | string, opts?: Omit<KvDeleteOptions, 'sync'>): Promise<bigint> {
    return this.delete(key, { ...opts, sync: true });
  }

  /**
   * Atomically add `delta` (default `1`) to a UTF-8 decimal 64-bit integer at `key`.
   * Missing or expired keys start at `0`. `ttl` follows the same rule as `put`.
   */
  async incr(key: Uint8Array | string, delta: number | bigint = 1, opts?: KvIncrOptions): Promise<KvIncrResult> {
    const d = toSignedI64(delta);
    const ttl = wholeSecs('ttlSecs', opts?.ttlSecs);
    const sync = Boolean(opts?.sync);
    const reply = await this.client._kvWrite('incr', this.name, (conn, trace) =>
      conn.kvIncr(this.name, key, d, ttl, sync, trace),
    );
    if (reply.kind !== 'incr') throw new KvError('unexpected reply', 0);
    return { value: reply.value, version: reply.version };
  }

  /** Shorthand for `incr(key, delta, { ...opts, sync: true })` (mirrors Rust `KvStore::incr_sync`). */
  incrSync(
    key: Uint8Array | string,
    delta: number | bigint = 1,
    opts?: Omit<KvIncrOptions, 'sync'>,
  ): Promise<KvIncrResult> {
    return this.incr(key, delta, { ...opts, sync: true });
  }

  /**
   * Atomically subtract `delta` (default `1`) from a UTF-8 decimal 64-bit integer at `key`.
   * Missing or expired keys start at `0`. `ttl` follows the same rule as `put`.
   */
  async decr(key: Uint8Array | string, delta: number | bigint = 1, opts?: KvIncrOptions): Promise<KvIncrResult> {
    const d = toSignedI64(delta);
    if (d === I64_MIN) throw new RangeError('counter overflow');
    return this.incr(key, -d, opts);
  }

  /** Shorthand for `decr(key, delta, { ...opts, sync: true })` (mirrors Rust `KvStore::decr_sync`). */
  decrSync(
    key: Uint8Array | string,
    delta: number | bigint = 1,
    opts?: Omit<KvIncrOptions, 'sync'>,
  ): Promise<KvIncrResult> {
    return this.decr(key, delta, { ...opts, sync: true });
  }

  async scan(opts: KvScanOptions = {}): Promise<KvScanResult> {
    const start = opts.start ?? EMPTY_BYTES;
    const end = opts.end ?? EMPTY_BYTES;
    const limit = opts.limit ?? 1000;
    const stale = Boolean(opts.stale);
    const reply = await this.client._kvRead('scan', this.name, stale, (conn, trace) =>
      conn.kvScan(this.name, start, end, limit, stale, trace),
    );
    if (reply.kind !== 'entries') throw new KvError('unexpected reply', 0);
    const items: KvScanItem[] = new Array(reply.items.length);
    for (let i = 0; i < reply.items.length; i++) {
      const it = reply.items[i]!;
      items[i] = new KvScanItemImpl(it.key, it.entry);
    }
    return { items, more: reply.more };
  }

  scanStale(opts: Omit<KvScanOptions, 'stale'> = {}): Promise<KvScanResult> {
    return this.scan({ ...opts, stale: true });
  }

  /** Write or delete several keys atomically: all of the writes happen or none. Returns the version of each. */
  batch(writes: readonly KvWrite[], opts?: { sync?: boolean }): Promise<bigint[]> {
    return this.client._kvBatch(this.name, writes, opts);
  }

  /** Shorthand for `batch(writes, { sync: true })` (mirrors Rust `KvStore::batch_sync`). */
  batchSync(writes: readonly KvWrite[]): Promise<bigint[]> {
    return this.batch(writes, { sync: true });
  }

  /**
   * Delete every key starting with `prefix` in batches; returns the total
   * number of keys deleted. `prefix` must not be empty; call `clear()` to
   * delete all keys in this KV store.
   */
  async deletePrefix(prefix: Uint8Array | string): Promise<number> {
    const prefixBytes = typeof prefix === 'string' ? Buffer.from(prefix, 'utf8') : prefix;
    if (prefixBytes.byteLength === 0) {
      throw new LdpError('prefix must not be empty; use clear() to delete all keys', 'invalid');
    }
    return this.deletePrefixInner(prefixBytes);
  }

  private async deletePrefixInner(prefixBytes: Uint8Array): Promise<number> {
    const end = kvPrefixEnd(prefixBytes);
    let cursor: Uint8Array = prefixBytes;
    let deleted = 0;
    for (;;) {
      const page = await this.scan({ start: cursor, end, limit: 256 });
      if (page.items.length === 0) break;
      const items: KvWrite[] = new Array(page.items.length);
      for (let i = 0; i < page.items.length; i++) {
        items[i] = { key: page.items[i]!.key, value: null };
      }
      await this.batch(items);
      deleted += items.length;
      if (!page.more) break;
      const lastKey = page.items[page.items.length - 1]!.key;
      const next = new Uint8Array(lastKey.length + 1);
      next.set(lastKey, 0);
      next[lastKey.length] = 0;
      cursor = next;
    }
    return deleted;
  }

  /** Delete all keys in this KV store; returns the number of keys deleted. */
  clear(): Promise<number> {
    return this.deletePrefixInner(EMPTY_BYTES);
  }
}

/** @deprecated The older name of {@link KvStore}. */
export const Kv = KvStore;
/** @deprecated The older name of {@link KvStore}. */
export type Kv = KvStore;

function kvPrefixEnd(prefix: Uint8Array): Uint8Array {
  for (let i = prefix.length - 1; i >= 0; i--) {
    if (prefix[i]! < 0xff) {
      const end = new Uint8Array(i + 1);
      end.set(prefix.subarray(0, i + 1), 0);
      end[i] = prefix[i]! + 1;
      return end;
    }
  }
  return EMPTY_BYTES;
}

interface RouteEntry {
  route: Route;
  rr: number;
}

// --- Client ---

export class Client implements AsyncDisposable {
  private primary: TcpConn | null = null;
  private closed = false;
  private reconnecting = false;

  // Subscriptions & pub/sub offline queue
  private nextSid = 1;
  private readonly subs = new Map<number, SubEntry>();
  private offlineQueue: Uint8Array[] = [];
  private offlineBytes = 0;
  private offlineFlushes: Array<{ resolve: () => void; reject: (e: Error) => void }> = [];

  // Cluster discovery, 2-level route table (component -> name -> RouteEntry), and pinned peers
  private known: NodeAddr[] = [];
  private readonly routes = new Map<number, Map<string, RouteEntry>>();
  private readonly peers = new Map<string, TcpConn>();
  private readonly peerAddrs = new Map<string, string>();
  /** Per node, the address its pinned connection was last made on. */
  private readonly peerGood = new Map<string, string>();
  /** The address the primary connection was last made on: tried first. */
  private lastGood: string | null = null;
  private readonly dialing = new Map<string, Promise<TcpConn | null>>();

  // Request/reply inbox
  private inbox: string | null = null;
  private nextReply = 1;
  private readonly replies = new Map<number, { resolve: (msg: Message) => void; reject: (e: Error) => void }>();

  // Last non-fatal or disconnect server error
  private lastError: string | null = null;
  private _info: ConnectedInfo | null = null;

  /** Cluster name from the last `CONNECTED` handshake. */
  cluster = '';
  /** Connected primary node name. */
  node = '';
  /** Effective role in this connection's namespace. */
  role: Role = 'read_only';
  /** Maximum payload size accepted by the cluster. */
  maxPayload = DEFAULT_MAX_PAYLOAD;

  private readonly maxPendingBytes: number;
  private readonly maxPendingCount: number;
  private readonly connectTimeoutMs: number;
  private readonly keepAliveMs: number;
  private readonly tracer?: OtelTracer;
  private readonly recordSqlText: boolean;

  private constructor(private readonly opts: Options & { seeds: string[] }) {
    this.maxPendingBytes = opts.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES;
    this.maxPendingCount = opts.maxPending ?? Number.POSITIVE_INFINITY;
    this.connectTimeoutMs = opts.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS;
    this.keepAliveMs = opts.keepAliveMs ?? DEFAULT_KEEPALIVE_MS;
    this.tracer = opts.tracer;
    this.recordSqlText = Boolean(opts.recordSqlText);
  }

  /**
   * Connect to the first seed node that answers using Bun's native TCP sockets.
   * Rejects with `EnvironmentError` outside Bun, `RefusedError` on bad credentials,
   * `RateLimitedError` when throttled, or `UnreachableError` if no node answers.
   */
  static async connect(opts: Options): Promise<Client> {
    assertBunRuntime();
    const rawSeeds = normalizeSeeds(opts.seeds);
    if (!rawSeeds.length) throw new Error('no seed nodes given');
    const split = splitPin(rawSeeds);
    const pin = opts.pin ?? split.pin;
    if (!pin) throw new Error(NO_PIN);
    if (!split.seeds.length) throw new Error('no seed nodes given');
    const logger = opts.logger;
    const onStatus =
      opts.onStatus ??
      (logger?.info ? (status, detail) => logger.info!({ status, detail }, 'ldp connection status') : undefined);
    const onError =
      opts.onError ?? (logger?.warn ? (msg) => logger.warn!({ msg }, 'ldp non-fatal error') : undefined);
    const client = new Client({
      ...opts,
      seeds: split.seeds,
      pin,
      ...(onStatus ? { onStatus } : {}),
      ...(onError ? { onError } : {}),
    });
    // Validate auth eagerly before dialing.
    client.resolveAuth();
    const conn = await client.establish();
    client.attachPrimary(conn);
    return client;
  }

  /** Namespace this client is bound to. */
  get namespace(): string {
    return this.opts.namespace;
  }

  /**
   * Execute a declarative `read_write` application startup plan: verifies that
   * all admin-provisioned containers exist (failing fast if any are missing),
   * applies declared SQL migrations, ensures search collections, and ensures
   * schedules.
   */
  setup(opts: SetupOptions): Promise<SetupReport> {
    return runSetup(this, opts);
  }

  /**
   * Return an explicit namespace-admin handle (`NamespaceAdmin`) for
   * provisioning or deleting durable infrastructure containers (databases,
   * catalogs, KV stores, queues). Requires a namespace `admin` token.
   */
  admin(): NamespaceAdmin {
    return new NamespaceAdmin(this);
  }

  /** True when the client has been closed permanently (explicitly or due to revoked access). */
  get isClosed(): boolean {
    return this.closed;
  }

  /** True when the primary TCP session is currently connected and usable. */
  get connected(): boolean {
    return Boolean(this.primary?.isOpen);
  }

  /** Snapshot of the last `CONNECTED` handshake info (mirrors Rust `Client::info`). */
  get info(): ConnectedInfo | null {
    return this._info ? { ...this._info, nodes: [...this.known] } : null;
  }

  /** The cluster's live nodes as last reported by the server (mirrors Rust `Client::nodes`). */
  get nodes(): NodeAddr[] {
    return [...this.known];
  }

  /** Current unified routing table pushed by the server. */
  get currentRoutes(): Route[] {
    const out: Route[] = [];
    for (const byName of this.routes.values()) {
      for (const entry of byName.values()) out.push(entry.route);
    }
    return out;
  }

  /** The last error reported by the server, cleared by reading it (mirrors Rust `Client::take_error`). */
  takeError(): string | null {
    const e = this.lastError;
    this.lastError = null;
    return e;
  }

  // --- Pub/Sub & Request/Reply ---

  /** Publish a message to `subject`. Queued while reconnecting; `flush()` waits until the server has it. */
  publish(subject: string, payload: PayloadInput = EMPTY_BYTES, opts?: PublishOptions): void {
    if (!this.tracer) {
      this.publishInner(subject, payload, opts, undefined);
      return;
    }
    runSyncWithSpan(
      this.tracer,
      'ldp.pub',
      {
        'messaging.system': 'ldp',
        'db.namespace': this.opts.namespace,
        'messaging.destination.name': subject,
        'messaging.operation.name': 'publish',
      },
      (trace) => this.publishInner(subject, payload, opts, trace),
    );
  }

  private publishInner(
    subject: string,
    payload: PayloadInput,
    opts: PublishOptions | undefined,
    trace: TraceHeader | undefined,
  ): void {
    if (this.closed) throw new ClosedError('the client is closed');
    if (!subject || Buffer.byteLength(subject, 'utf8') > 0xffff) {
      throw new RangeError('invalid subject');
    }
    const reply = opts?.reply ?? '';
    if (opts?.reply !== undefined && (!reply || Buffer.byteLength(reply, 'utf8') > 0xffff)) {
      throw new RangeError('invalid reply subject');
    }
    const encoded = encodePayload(payload, normalizeHeaders(opts?.headers));
    validateHeaders(encoded.headers);
    const payloadLen = byteLengthOf(encoded.data);
    if (payloadLen > this.maxPayload) {
      throw new RangeError(`payload larger than ${this.maxPayload} bytes`);
    }

    const conn = this.primary;
    if (conn?.isOpen) {
      if (conn.pendingWriteBytes + payloadLen > this.maxPendingBytes) {
        throw new ClosedError('write buffer full: backpressure limit exceeded');
      }
      conn.sendPub(subject, encoded.data, encoded.headers, reply, trace);
      return;
    }

    const frame = encodePub(subject, encoded.data, encoded.headers, reply);
    if (this.offlineQueue.length >= this.maxPendingCount || this.offlineBytes + frame.length > this.maxPendingBytes) {
      throw new ClosedError('disconnected, and too many messages are waiting');
    }
    this.offlineQueue.push(frame);
    this.offlineBytes += frame.length;
  }

  /**
   * Subscribe to a subject or NATS-style wildcard pattern (`*` matches one token,
   * `>` matches the rest). Pass a callback for zero-overhead push delivery, or
   * omit it to pull with `await sub.recv()` / `for await (const msg of sub)`.
   */
  subscribe(pattern: string, handler?: (msg: Message) => void): Subscription {
    if (this.closed) throw new ClosedError('the client is closed');
    const sid = this.nextSid++;
    const sub = new SubscriptionImpl(
      () => {
        if (this.subs.delete(sid)) {
          this.primary?.sendUnsub(sid);
        }
      },
      handler,
      async () => {
        const entry = this.subs.get(sid);
        if (!entry || entry.draining) return;
        entry.draining = true;
        this.primary?.sendUnsub(sid);
        // Messages the server sent before it took the unsubscribe arrive
        // before the answer to this flush, and are still delivered.
        await this.flush().catch(() => {});
        this.subs.delete(sid);
      },
    );
    this.subs.set(sid, {
      pattern,
      deliver: (msg) => sub._deliver(msg),
      close: () => sub._close(),
    });
    this.primary?.sendSub(sid, pattern);
    return sub;
  }

  /**
   * Publish a request and resolve with the first reply, or reject with
   * `NoRespondersError`, `TimeoutError`, or the abort reason.
   */
  request(subject: string, payload: PayloadInput = EMPTY_BYTES, opts?: RequestOptions): Promise<Message> {
    if (this.closed) return Promise.reject(new ClosedError('the client is closed'));
    const signal = opts?.signal;
    if (signal?.aborted) return Promise.reject(signal.reason ?? new Error('aborted'));

    const replySubject = this.ensureInbox();
    const token = this.nextReply++;
    return new Promise<Message>((resolve, reject) => {
      const done = this.registerReplyWaiter(token, opts?.timeoutMs ?? 5000, signal, resolve, reject);
      try {
        this.publish(subject, payload, { headers: opts?.headers, reply: `${replySubject}.${token}` });
      } catch (e) {
        done();
        reject(e);
      }
    });
  }

  /**
   * Publish a stored request (confirmed into every collecting queue) and
   * resolve with the first reply. Rejects immediately with `NoRespondersError`
   * if neither a queue nor a live subscriber received `subject`.
   */
  async requestStored(
    subject: string,
    payload: PayloadInput = EMPTY_BYTES,
    opts?: StoredRequestOptions,
  ): Promise<Message> {
    if (this.closed) throw new ClosedError('the client is closed');
    const signal = opts?.signal;
    if (signal?.aborted) throw signal.reason ?? new Error('aborted');

    const inbox = this.ensureInbox();
    const token = this.nextReply++;
    let cleanup: (() => void) | undefined;
    const replyPromise = new Promise<Message>((resolve, reject) => {
      cleanup = this.registerReplyWaiter(token, opts?.timeoutMs ?? 5000, signal, resolve, reject);
    });
    // Avoid unhandled rejection if publishStored fails or returns 0 queues & 0 reached.
    replyPromise.catch(() => {});

    let res: StoredPublishResult;
    try {
      res = await this.publishStored(subject, payload, {
        headers: opts?.headers,
        reply: `${inbox}.${token}`,
        msgId: opts?.msgId,
        sync: opts?.sync,
      });
    } catch (e) {
      cleanup?.();
      throw e;
    }
    if (res.queues === 0 && res.reached === 0) {
      cleanup?.();
      throw new NoRespondersError('no responders: nobody receives this subject');
    }
    return replyPromise;
  }

  private ensureInbox(): string {
    if (!this.inbox) {
      const inbox = newInbox();
      this.inbox = inbox;
      this.subscribe(`${inbox}.*`, (msg) => {
        const token = Number(msg.subject.slice(inbox.length + 1));
        this.replies.get(token)?.resolve(msg);
      });
    }
    return this.inbox;
  }

  private registerReplyWaiter(
    token: number,
    timeoutMs: number,
    signal: AbortSignal | undefined,
    resolve: (msg: Message) => void,
    reject: (err: Error) => void,
  ): () => void {
    const timer = setTimeout(() => {
      done();
      reject(new TimeoutError('no reply in time'));
    }, timeoutMs);
    (timer as { unref?: () => void }).unref?.();

    const onAbort = () => {
      done();
      reject((signal?.reason instanceof Error ? signal.reason : new Error(String(signal?.reason ?? 'aborted'))));
    };
    if (signal) signal.addEventListener('abort', onAbort, { once: true });

    const done = () => {
      clearTimeout(timer);
      if (signal) signal.removeEventListener('abort', onAbort);
      this.replies.delete(token);
    };

    this.replies.set(token, {
      resolve: (msg) => {
        done();
        if (msg.payload.byteLength === 0 && msg.header(STATUS_HEADER) === STATUS_NO_RESPONDERS) {
          reject(new NoRespondersError('no responders: nobody receives this subject'));
          return;
        }
        resolve(msg);
      },
      reject: (e) => {
        done();
        reject(e);
      },
    });
    return done;
  }

  /** Resolves once the server has processed everything sent before this call. */
  flush(): Promise<void> {
    if (this.closed) return Promise.reject(new ClosedError('the client is closed'));
    const conn = this.primary;
    if (conn?.isOpen) return conn.flush();
    return new Promise<void>((resolve, reject) => {
      this.offlineFlushes.push({ resolve, reject });
      this.offlineQueue.push(PING);
      this.offlineBytes += PING.length;
    });
  }

  // --- KV Stores ---

  /** Open a handle to KV store `name` in this connection's namespace. */
  kvStore(name: string): KvStore {
    return new KvStore(this, name);
  }

  /** @deprecated The older name of `kvStore`. */
  kv(name: string): KvStore {
    return this.kvStore(name);
  }

  /** @deprecated Use `kvStore(name).batch(writes)`; here every item names the same KV store. */
  kvBatch(items: readonly KvBatchWrite[], opts?: { sync?: boolean }): Promise<bigint[]> {
    return this._kvBatch(items[0]?.kv ?? '', items, opts);
  }

  /** Internal: `KvStore.batch`, and `kvBatch`, whose items name their KV store. */
  async _kvBatch(
    store: string,
    items: readonly (KvWrite & { kv?: string })[],
    opts?: { sync?: boolean },
  ): Promise<bigint[]> {
    if (items.length === 0) throw new KvError('a batch has 1 to 1000 writes', 6);
    const wireItems: WireKvBatchItem[] = new Array(items.length);
    for (let i = 0; i < items.length; i++) {
      const item = items[i]!;
      if (item.value === undefined || item.value === null) {
        wireItems[i] = {
          kv: item.kv ?? store,
          key: item.key,
          value: null,
          expect: item.expect,
          ttlSecs: wholeSecs('ttlSecs', item.ttlSecs),
        };
      } else {
        const encoded = encodePayload(item.value, normalizeHeaders(item.headers));
        validateHeaders(encoded.headers);
        wireItems[i] = {
          kv: item.kv ?? store,
          key: item.key,
          value: encoded.data,
          headers: encoded.headers,
          expect: item.expect,
          ttlSecs: wholeSecs('ttlSecs', item.ttlSecs),
        };
      }
    }
    const sync = Boolean(opts?.sync);
    const reply = await this._kvWrite('batch', store, (conn, trace) => conn.kvBatch(store, wireItems, sync, trace));
    if (reply.kind !== 'versions') throw new KvError('unexpected reply', 0);
    return reply.versions;
  }

  /** @deprecated Use `kvStore(name).batchSync(writes)`. */
  kvBatchSync(items: readonly KvBatchWrite[]): Promise<bigint[]> {
    return this.kvBatch(items, { sync: true });
  }

  /** Internal repeatable KV read (0-hop leader or round-robin reader, immediate MOVED hops, 8 s retry). */
  _kvRead(
    op: string,
    name: string,
    stale: boolean,
    send: (conn: TcpConn, trace?: TraceHeader) => Promise<KvReply>,
  ): Promise<KvReply> {
    if (!this.tracer) return this._kvReadInner(name, stale, send, undefined);
    return runWithSpan(
      this.tracer,
      `ldp.kv.${op}`,
      {
        'db.system.name': 'ldp',
        'db.namespace': this.opts.namespace,
        'db.collection.name': name,
        'db.operation.name': op,
      },
      (trace) => this._kvReadInner(name, stale, send, trace),
    );
  }

  private async _kvReadInner(
    name: string,
    stale: boolean,
    send: (conn: TcpConn, trace?: TraceHeader) => Promise<KvReply>,
    trace: TraceHeader | undefined,
  ): Promise<KvReply> {
    let deadline = 0;
    let wait = 50;
    let hops = 0;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      let reply: KvReply;
      try {
        const maybe = this.connFor(ROUTE_KV, name, stale);
        const conn = maybe instanceof Promise ? await maybe : maybe;
        if (!conn) throw new ClosedError('disconnected');
        reply = await send(conn, trace);
      } catch (e) {
        if (!(e instanceof ClosedError) || this.closed) throw e;
        const now = nowMs();
        if (deadline === 0) deadline = now + KV_RETRY_MS;
        if (now + wait > deadline) throw e;
        await sleepMs(wait);
        wait = Math.min(wait * 2, 500);
        continue;
      }
      if (reply.kind !== 'error') return reply;
      if (reply.code === KV_MOVED) {
        this.moved(ROUTE_KV, name, reply.message);
        if (++hops <= MAX_MOVED_HOPS && reply.message.length > 0) continue;
        const now = nowMs();
        if (deadline === 0) deadline = now + KV_RETRY_MS;
        if (now + wait <= deadline) {
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
          continue;
        }
        throw new KvError(`the KV store moved to ${reply.message}`, KV_UNAVAILABLE);
      }
      if (reply.code === KV_UNAVAILABLE) {
        const now = nowMs();
        if (deadline === 0) deadline = now + KV_RETRY_MS;
        if (now + wait <= deadline) {
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
          continue;
        }
      }
      throw new KvError(reply.message, reply.code);
    }
  }

  /**
   * Internal KV write: retries ONLY when the server confirmed nothing was written
   * (`KV_MOVED` / `KV_UNAVAILABLE`) or before transmission. An in-flight disconnect
   * always rejects with `UnknownError` so writes are never silently duplicated.
   */
  _kvWrite(
    op: string,
    name: string,
    send: (conn: TcpConn, trace?: TraceHeader) => Promise<KvReply>,
  ): Promise<KvReply> {
    if (!this.tracer) return this._kvWriteInner(name, send, undefined);
    return runWithSpan(
      this.tracer,
      `ldp.kv.${op}`,
      {
        'db.system.name': 'ldp',
        'db.namespace': this.opts.namespace,
        'db.collection.name': name,
        'db.operation.name': op,
      },
      (trace) => this._kvWriteInner(name, send, trace),
    );
  }

  private async _kvWriteInner(
    name: string,
    send: (conn: TcpConn, trace?: TraceHeader) => Promise<KvReply>,
    trace: TraceHeader | undefined,
  ): Promise<KvReply> {
    let deadline = 0;
    let wait = 50;
    let hops = 0;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      let reply: KvReply;
      try {
        const maybe = this.connFor(ROUTE_KV, name, false);
        const conn = maybe instanceof Promise ? await maybe : maybe;
        if (!conn) throw new ClosedError('disconnected');
        reply = await send(conn, trace);
      } catch (e) {
        if (e instanceof InFlightDisconnectError) {
          throw new UnknownError('disconnected');
        }
        if (!(e instanceof ClosedError) || this.closed) throw e;
        const now = nowMs();
        if (deadline === 0) deadline = now + KV_RETRY_MS;
        if (now + wait > deadline) throw e;
        await sleepMs(wait);
        wait = Math.min(wait * 2, 500);
        continue;
      }
      if (reply.kind !== 'error') return reply;
      if (reply.code === KV_MOVED) {
        this.moved(ROUTE_KV, name, reply.message);
        if (++hops <= MAX_MOVED_HOPS && reply.message.length > 0) continue;
        const now = nowMs();
        if (deadline === 0) deadline = now + KV_RETRY_MS;
        if (now + wait <= deadline) {
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
          continue;
        }
        throw new KvError(`the KV store moved to ${reply.message}`, KV_UNAVAILABLE);
      }
      if (reply.code === KV_UNAVAILABLE) {
        const now = nowMs();
        if (deadline === 0) deadline = now + KV_RETRY_MS;
        if (now + wait <= deadline) {
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
          continue;
        }
      }
      throw new KvError(reply.message, reply.code);
    }
  }

  // --- Queues ---

  /** Open a handle to queue `name` for inspection, deletion/purging, DLQ requeue, and live controls. */
  queue(name: string): QueueHandle {
    return new QueueHandle(this, name);
  }

  /** @deprecated Use `queue(name).consumer(…)`. */
  consumer(queue: string, name: string): Consumer {
    return this.queue(queue).consumer(name);
  }

  /**
   * Publish to `subject` and wait until every collecting queue stores the message.
   * Retries on uncertain outcomes ONLY when `opts.msgId` is provided (idempotent dedup).
   * Pass `{ sync: true }` to wait for WAL `fdatasync` on all in-sync replicas.
   */
  async publishStored(
    subject: string,
    payload: PayloadInput = EMPTY_BYTES,
    opts?: StoredPublishOptions,
  ): Promise<StoredPublishResult> {
    if (this.closed) throw new ClosedError('the client is closed');
    const encoded = encodePayload(payload, normalizeHeaders(opts?.headers));
    validateHeaders(encoded.headers);
    if (byteLengthOf(encoded.data) > this.maxPayload) {
      throw new RangeError(`payload larger than ${this.maxPayload} bytes`);
    }
    const replyTo = opts?.reply ?? '';
    const msgId = opts?.msgId ?? '';
    const sync = Boolean(opts?.sync);
    const repeatable = msgId.length > 0;

    const reply = await this._queueOp('publish', subject, '', repeatable, true, (conn, trace) =>
      conn.queuePublish(subject, encoded.data, encoded.headers, replyTo, msgId, sync, trace),
    );
    if (reply.kind !== 'stored') throw new QueueError('unexpected reply', 0);
    return { queues: reply.queues, reached: reply.reached };
  }

  /** Shorthand for `publishStored(subject, payload, { ...opts, sync: true })`. */
  publishStoredSync(
    subject: string,
    payload: PayloadInput = EMPTY_BYTES,
    opts?: Omit<StoredPublishOptions, 'sync'>,
  ): Promise<StoredPublishResult> {
    return this.publishStored(subject, payload, { ...opts, sync: true });
  }

  _queueFetch(
    queue: string,
    consumer: string,
    max: number,
    waitMs: number,
    fromNew: boolean,
    filter = '',
  ): Promise<QueueReply> {
    return this._queueOp('fetch', queue, queue, true, false, (conn, trace) =>
      conn.queueFetch(queue, consumer, max, waitMs, fromNew, filter, trace),
    );
  }

  _queueAck(queue: string, consumer: string, seqs: readonly bigint[], sync: boolean): Promise<QueueReply> {
    return this._queueOp('ack', queue, queue, true, false, (conn, trace) =>
      conn.queueAck(queue, consumer, seqs, sync, trace),
    );
  }

  _queueNack(queue: string, consumer: string, seqs: readonly bigint[], delayMs: number): Promise<QueueReply> {
    return this._queueOp('nack', queue, queue, true, false, (conn, trace) =>
      conn.queueNack(queue, consumer, seqs, delayMs, trace),
    );
  }

  _queueExtend(queue: string, consumer: string, seqs: readonly bigint[], extendMs: number): Promise<QueueReply> {
    return this._queueOp('extend', queue, queue, true, false, (conn, trace) =>
      conn.queueExtend(queue, consumer, seqs, extendMs, trace),
    );
  }

  async _queuePeek(queue: string, opts?: PeekOptions): Promise<PeekResult> {
    const after = opts?.after !== undefined ? toBigIntSeq(opts.after) : 0n;
    const before = opts?.before !== undefined ? toBigIntSeq(opts.before) : 0n;
    const limit = Math.max(1, Math.trunc(opts?.limit ?? 50));
    const subjectFilter = opts?.subject ?? '';
    const newestFirst = Boolean(opts?.newestFirst);
    const includePayload = opts?.includePayload !== false;
    const reply = await this._queueOp('peek', queue, queue, true, false, (conn, trace) =>
      conn.queuePeek(queue, after, before, limit, subjectFilter, newestFirst, includePayload, trace),
    );
    if (reply.kind !== 'peeked') throw new QueueError('unexpected reply', 0);
    return {
      first: reply.first,
      last: reply.last,
      total: reply.total,
      bytes: reply.bytes,
      more: reply.more,
      messages: reply.messages.map((m) => new PeekedQueueMessageImpl(m)),
    };
  }

  async _queueGet(queue: string, seq: bigint): Promise<PeekedQueueMessage | null> {
    const reply = await this._queueOp('get', queue, queue, true, false, (conn, trace) =>
      conn.queueGet(queue, seq, trace),
    );
    if (reply.kind !== 'message') throw new QueueError('unexpected reply', 0);
    return reply.message ? new PeekedQueueMessageImpl(reply.message) : null;
  }

  async _queueDelete(queue: string, seqs: readonly bigint[]): Promise<DeleteResult> {
    if (seqs.length === 0) return { deleted: 0n, freedBytes: 0n };
    const reply = await this._queueOp('delete', queue, queue, true, false, (conn, trace) =>
      conn.queueDelete(queue, seqs, trace),
    );
    if (reply.kind !== 'deleted') throw new QueueError('unexpected reply', 0);
    return { deleted: reply.deleted, freedBytes: reply.freedBytes };
  }

  async _queuePurge(queue: string, opts?: PurgeOptions): Promise<PurgeResult> {
    const beforeSeq = opts?.beforeSeq !== undefined ? toBigIntSeq(opts.beforeSeq) : 0n;
    const subjectFilter = opts?.subject ?? '';
    const limit = Math.max(0, Math.trunc(opts?.limit ?? 0));
    const reply = await this._queueOp('purge', queue, queue, false, false, (conn, trace) =>
      conn.queuePurge(queue, beforeSeq, subjectFilter, limit, trace),
    );
    if (reply.kind !== 'purged') throw new QueueError('unexpected reply', 0);
    return { deleted: reply.deleted, freedBytes: reply.freedBytes, more: reply.more };
  }

  async _queueRequeue(
    queue: string,
    seqs: readonly bigint[],
    all: boolean,
    opts?: RequeueOptions,
  ): Promise<RequeueResult> {
    if (!all && seqs.length === 0) {
      return { requeued: 0n, deleted: 0n, skipped: 0n, more: false, errors: [] };
    }
    const limit = Math.max(0, Math.trunc(opts?.limit ?? 0));
    const subjectFilter = opts?.subject ?? '';
    const targetQueue = opts?.targetQueue ?? '';
    const targetSubject = opts?.targetSubject ?? '';
    const keep = Boolean(opts?.keep);
    const reply = await this._queueOp('requeue', queue, queue, false, false, (conn, trace) =>
      conn.queueRequeue(queue, seqs, all, limit, subjectFilter, targetQueue, targetSubject, keep, trace),
    );
    if (reply.kind !== 'requeued') throw new QueueError('unexpected reply', 0);
    return {
      requeued: reply.requeued,
      deleted: reply.deleted,
      skipped: reply.skipped,
      more: reply.more,
      errors: reply.errors,
    };
  }

  async _setQueueControls(queue: string, controls: QueueControls): Promise<QueueInfo> {
    assertQueueSeg('queue', queue);
    const answer = await this.adminRequest(
      'PATCH',
      `/queues/${pathSegment(queue)}/controls`,
      serializeQueueControls(controls),
    );
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseQueueInfo(answer.json<Record<string, unknown>>());
  }

  async _queuePauseAction(queue: string, action: 'pause' | 'resume'): Promise<QueueInfo> {
    assertQueueSeg('queue', queue);
    const answer = await this.adminRequest('POST', `/queues/${pathSegment(queue)}/${action}`);
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseQueueInfo(answer.json<Record<string, unknown>>());
  }

  async _setConsumerControls(
    queue: string,
    consumer: string,
    controls: QueueControls,
  ): Promise<ConsumerInfo | null> {
    assertQueueSeg('queue', queue);
    assertQueueSeg('consumer', consumer);
    const answer = await this.adminRequest(
      'PATCH',
      `/queues/${pathSegment(queue)}/consumers/${pathSegment(consumer)}/controls`,
      serializeQueueControls(controls),
    );
    if (!answer.ok) {
      const msg = extractAdminError(answer);
      if (answer.status === 404 && msg.includes('has no consumer')) return null;
      throw new ResourceError(answer.status, msg);
    }
    return parseConsumerControlsReply(answer.json<Record<string, unknown>>());
  }

  async _consumerPauseAction(
    queue: string,
    consumer: string,
    action: 'pause' | 'resume',
  ): Promise<ConsumerInfo | null> {
    assertQueueSeg('queue', queue);
    assertQueueSeg('consumer', consumer);
    const answer = await this.adminRequest(
      'POST',
      `/queues/${pathSegment(queue)}/consumers/${pathSegment(consumer)}/${action}`,
    );
    if (!answer.ok) {
      const msg = extractAdminError(answer);
      if (answer.status === 404 && msg.includes('has no consumer')) return null;
      throw new ResourceError(answer.status, msg);
    }
    return parseConsumerControlsReply(answer.json<Record<string, unknown>>());
  }

  async _deleteConsumer(queue: string, consumer: string): Promise<boolean> {
    assertQueueSeg('queue', queue);
    assertQueueSeg('consumer', consumer);
    const answer = await this.adminRequest(
      'DELETE',
      `/queues/${pathSegment(queue)}/consumers/${pathSegment(consumer)}`,
    );
    if (answer.ok) return true;
    if (answer.status === 404) return false;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  private _queueOp(
    op: string,
    target: string,
    queue: string,
    repeatable: boolean,
    anyNode: boolean,
    send: (conn: TcpConn, trace?: TraceHeader) => Promise<QueueReply>,
  ): Promise<QueueReply> {
    if (!this.tracer) return this._queueOpInner(queue, repeatable, anyNode, send, undefined);
    return runWithSpan(
      this.tracer,
      `ldp.queue.${op}`,
      {
        'messaging.system': 'ldp',
        'db.namespace': this.opts.namespace,
        'messaging.destination.name': target,
        'messaging.operation.name': op,
      },
      (trace) => this._queueOpInner(queue, repeatable, anyNode, send, trace),
    );
  }

  private async _queueOpInner(
    queue: string,
    repeatable: boolean,
    anyNode: boolean,
    send: (conn: TcpConn, trace?: TraceHeader) => Promise<QueueReply>,
    trace: TraceHeader | undefined,
  ): Promise<QueueReply> {
    let deadline = 0;
    let wait = 50;
    let hops = 0;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      let reply: QueueReply;
      try {
        const maybe = anyNode ? this.primary : this.connFor(ROUTE_QUEUE, queue, false);
        const conn = maybe instanceof Promise ? await maybe : maybe;
        if (!conn || !conn.isOpen) throw new ClosedError('disconnected');
        reply = await send(conn, trace);
      } catch (e) {
        if (e instanceof InFlightDisconnectError && !repeatable) {
          throw new UnknownError('disconnected');
        }
        if (!(e instanceof ClosedError) || this.closed) throw e;
        const now = nowMs();
        if (deadline === 0) deadline = now + QUEUE_RETRY_MS;
        if (now + wait > deadline) throw e;
        await sleepMs(wait);
        wait = Math.min(wait * 2, 500);
        continue;
      }
      if (reply.kind !== 'error') return reply;
      if (reply.code === KV_MOVED && !anyNode) {
        this.moved(ROUTE_QUEUE, queue, reply.message);
        if (++hops <= MAX_MOVED_HOPS && reply.message.length > 0) continue;
        const now = nowMs();
        if (deadline === 0) deadline = now + QUEUE_RETRY_MS;
        if (now + wait <= deadline) {
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
          continue;
        }
        throw new QueueError(`the queue moved to ${reply.message}`, KV_UNAVAILABLE);
      }
      if (reply.code === KV_UNAVAILABLE || reply.code === KV_MOVED || (reply.code === KV_UNKNOWN && repeatable)) {
        const now = nowMs();
        if (deadline === 0) deadline = now + QUEUE_RETRY_MS;
        if (now + wait <= deadline) {
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
          continue;
        }
      }
      throw new QueueError(reply.message, reply.code);
    }
  }

  // --- SQL Databases ---

  private _defaultDb: DatabaseHandle<DefaultDatabase> | null = null;

  private get sqlRunner(): SqlRunner {
    return {
      sql: (database, sql, params, opts) => this.runSql(database, sql, params, opts),
      sqlStream: (database, sql, params, opts) => this.runSqlStream(database, sql, params, opts),
      transaction: (database, fn, opts) => this.runTransaction(database, fn, opts),
      adminRequest: (method, path, body, timeoutMs) =>
        this.adminRequest(method, path, body as Uint8Array | string | object | undefined, timeoutMs),
      migrations: {
        up: (database, opts) => runMigrate(this, database, opts),
        down: (database, opts) => runMigrateDown(this, database, opts),
        status: (database, opts) => runMigrateStatus(this, database, opts),
      },
      closed: this.closed,
    };
  }

  private supportsSqlBegin(): boolean {
    return ((this._info?.features ?? 0n) & FEAT_SQL_BEGIN) !== 0n;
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
      'db.namespace': this.opts.namespace,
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
    let deadline = 0;
    let wait = 50;
    for (;;) {
      try {
        return await this.sqlOnce(database, sql, params, opts, trace);
      } catch (e) {
        const refused = e instanceof SqlError && e.unavailable;
        const preSendDisconnect = e instanceof ClosedError && !(e instanceof InFlightDisconnectError);
        if ((!refused && !preSendDisconnect) || opts?.session !== undefined || this.closed) throw e;
        const now = nowMs();
        if (deadline === 0) deadline = now + SQL_RETRY_MS;
        if (now + wait > deadline) throw e;
      }
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  private runSqlStream(database: string, sql: string, params: readonly SqlParam[] = [], opts?: SqlOptions): SqlStream {
    const client = this;
    const stale = Boolean(opts?.stale) && opts?.session === undefined;
    let active: TcpSqlStream | null = null;
    let cancelled = false;
    let abortedBySignal = false;
    let session: string | undefined;
    let lsn: number | undefined;

    const cancel = () => {
      if (cancelled) return;
      cancelled = true;
      if (active) {
        active.cancel();
        active = null;
      }
    };

    const signal = opts?.signal;
    const onAbort = () => {
      abortedBySignal = true;
      cancel();
    };
    if (signal) {
      if (signal.aborted) {
        abortedBySignal = true;
        cancelled = true;
      } else {
        signal.addEventListener('abort', onAbort, { once: true });
      }
    }

    async function* iterateBody(trace: TraceHeader | undefined): AsyncIterableIterator<SqlRowBatch> {
      let deadline = 0;
      let wait = 50;
      let yieldedAny = false;
      let forcePrimary = false;
      try {
        for (;;) {
          if (abortedBySignal) {
            throw signal?.reason ?? new Error('aborted');
          }
          if (cancelled) return;
          if (client.closed) throw new ClosedError('the client is closed');

          let conn: TcpConn | null;
          if (forcePrimary && client.primary?.isOpen) {
            conn = client.primary;
            forcePrimary = false;
          } else {
            const maybe = client.connFor(ROUTE_DB, database, stale);
            conn = maybe instanceof Promise ? await maybe : maybe;
          }
          if (abortedBySignal) throw signal?.reason ?? new Error('aborted');
          if (cancelled) return;

          try {
            if (!conn) throw new ClosedError('disconnected');
            const inner = conn.sqlStream(database, sql, params, opts?.session, stale, opts?.minLsn, trace);
            active = inner;
            if (cancelled) {
              inner.cancel();
              active = null;
              if (abortedBySignal) throw signal?.reason ?? new Error('aborted');
              return;
            }
            for await (const batch of inner) {
              yieldedAny = true;
              yield batch;
            }
            session = inner.session;
            lsn = inner.lsn;
            active = null;
            if (abortedBySignal) throw signal?.reason ?? new Error('aborted');
            return;
          } catch (e) {
            active = null;
            if (abortedBySignal) throw signal?.reason ?? new Error('aborted');
            if (cancelled) return;
            if (e instanceof InFlightDisconnectError) {
              throw new UnknownError('disconnected');
            }
            // Pre-send peer disconnect before any batch was yielded: fall back to primary.
            if (
              !yieldedAny &&
              e instanceof ClosedError &&
              conn !== null &&
              conn !== client.primary &&
              client.primary?.isOpen &&
              !client.closed
            ) {
              forcePrimary = true;
              continue;
            }
            const refused = e instanceof SqlError && e.unavailable;
            const preSendDisconnect = e instanceof ClosedError;
            if (yieldedAny || (!refused && !preSendDisconnect) || opts?.session !== undefined || client.closed) {
              throw e;
            }
            const now = nowMs();
            if (deadline === 0) deadline = now + SQL_RETRY_MS;
            if (now + wait > deadline) throw e;
          }
          await sleepMs(wait);
          wait = Math.min(wait * 2, 500);
        }
      } finally {
        signal?.removeEventListener('abort', onAbort);
        cancel();
      }
    }

    function iterate(): AsyncIterableIterator<SqlRowBatch> {
      const tracer = client.tracer;
      if (!tracer) return iterateBody(undefined);
      const attrs: Record<string, string | number | boolean | undefined> = {
        'db.system.name': 'ldp',
        'db.namespace': client.opts.namespace,
        'ldp.database': database,
        'db.operation.name': 'sql.stream',
      };
      if (client.recordSqlText) attrs['db.query.text'] = sql;
      return tracer.startActiveSpan('ldp.sql', { kind: SPAN_KIND_CLIENT, attributes: attrs }, (span) => {
        const trace = spanToTraceHeader(span);
        const inner = iterateBody(trace);
        return (async function* () {
          try {
            yield* inner;
          } catch (err) {
            span.recordException(err instanceof Error ? err : String(err));
            span.setStatus({
              code: SPAN_STATUS_ERROR,
              message: err instanceof Error ? err.message : String(err),
            });
            throw err;
          } finally {
            span.end();
          }
        })();
      });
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

  /** Default SQL database configured on `Options.database`, if any. */
  get defaultDatabase(): string | undefined {
    return this.opts.database;
  }

  private get intMode(): IntMode {
    return this.opts.intMode ?? 'number';
  }

  /**
   * Return a lightweight handle bound to a SQL database in this namespace
   * (supports raw `.sql()`, `.sqlStream()`, typed `.query*()`, `.execute()`,
   * `.transaction()`, and `.migrate()`).
   *
   * Omit `database` to use the default database configured on
   * `connect({ database })`.
   */
  db(): DatabaseHandle<DefaultDatabase>;
  db<Db extends string>(database: Db): DatabaseHandle<Db>;
  db(database?: string): DatabaseHandle<string> {
    if (database === undefined) {
      if (!this.opts.database) {
        throw new SqlError(
          'no default database configured on connect({ database }); pass `database` to connect() or use client.db(name)',
          '08003',
          400,
        );
      }
      if (!this._defaultDb) {
        this._defaultDb = new DatabaseHandle(this.sqlRunner, this.opts.database as DefaultDatabase, this.intMode);
      }
      return this._defaultDb;
    }
    return new DatabaseHandle(this.sqlRunner, database, this.intMode);
  }

  private runTransaction<Db extends string, T>(
    database: Db,
    fn: (tx: SqlTransaction<Db>) => Promise<T>,
    opts?: TransactionOptions,
  ): Promise<T> {
    return runTypedTransaction(
      this.sqlRunner,
      database,
      this.intMode,
      this.supportsSqlBegin(),
      fn,
      opts,
      sleepMs,
    );
  }

  /** @deprecated Use `db(name).migrate(…)`. */
  migrate(database: string, opts: MigrateOptions): Promise<MigrateReport> {
    return this.db(database).migrate(opts);
  }

  /** @deprecated Use `db(name).migrateDown(…)`. */
  migrateDown(database: string, opts: MigrateDownOptions): Promise<MigrateDownReport> {
    return this.db(database).migrateDown(opts);
  }

  /** @deprecated Use `db(name).migrateStatus(…)`. */
  migrateStatus(database: string, opts: MigrateOptions): Promise<MigrationStatus[]> {
    return this.db(database).migrateStatus(opts);
  }

  private async sqlOnce(
    database: string,
    sql: string,
    params: readonly SqlParam[],
    opts?: SqlOptions,
    trace?: TraceHeader,
  ): Promise<SqlAnswer> {
    if (this.closed) throw new ClosedError('the client is closed');
    const stale = Boolean(opts?.stale) && opts?.session === undefined;
    const begin = Boolean(opts?.begin);
    const maybe = this.connFor(ROUTE_DB, database, stale);
    const conn = maybe instanceof Promise ? await maybe : maybe;
    if (!conn) throw new ClosedError('disconnected');
    try {
      return await conn.sql(database, sql, params, opts?.session, stale, opts?.minLsn, begin, trace);
    } catch (e) {
      if (e instanceof InFlightDisconnectError) {
        throw new UnknownError('disconnected');
      }
      // Pre-send peer disconnect (e.g. peer just closed before writing): fall back to primary.
      if (e instanceof ClosedError && conn !== this.primary && this.primary?.isOpen && !this.closed) {
        try {
          return await this.primary.sql(database, sql, params, opts?.session, stale, opts?.minLsn, begin, trace);
        } catch (e2) {
          if (e2 instanceof InFlightDisconnectError) throw new UnknownError('disconnected');
          throw e2;
        }
      }
      throw e;
    }
  }

  // --- Search ---

  /**
   * Execute one encoded native binary `SearchOp` (`T_SEARCH_REQ` / `T_SEARCH_RESP` /
   * `T_SEARCH_CHUNK`). Reads route directly across serving members (`readers`) of
   * the search group; writes route to the group's leader. Retries transient
   * `SEARCH_UNAVAILABLE` responses (and disconnects for repeatable ops) with backoff.
   */
  private sendSearchOp(
    catalog: string,
    opBytes: Uint8Array,
    isRead: boolean,
    repeatable: boolean,
    retryMs = SEARCH_RETRY_MS,
  ): Promise<sw.DecodedSearchReply> {
    if (!this.tracer) return this.sendSearchOpInner(catalog, opBytes, isRead, repeatable, retryMs, undefined);
    const attrs: Record<string, string | number | boolean | undefined> = {
      'db.system.name': 'ldp',
      'db.namespace': this.opts.namespace,
      'db.operation.name': isRead ? 'search' : 'search.write',
    };
    if (catalog) attrs['ldp.catalog'] = catalog;
    return runWithSpan(this.tracer, 'ldp.search', attrs, (trace) =>
      this.sendSearchOpInner(catalog, opBytes, isRead, repeatable, retryMs, trace),
    );
  }

  private async sendSearchOpInner(
    catalog: string,
    opBytes: Uint8Array,
    isRead: boolean,
    repeatable: boolean,
    retryMs: number,
    trace: TraceHeader | undefined,
  ): Promise<sw.DecodedSearchReply> {
    if (this.closed) throw new ClosedError('the client is closed');
    const deadline = nowMs() + retryMs;
    let wait = 50;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      const maybe = catalog
        ? this.connFor(ROUTE_SEARCH, catalog, isRead)
        : this.primary?.isOpen
          ? this.primary
          : null;
      const conn = maybe instanceof Promise ? await maybe : maybe;
      let retryErr: Error | null = null;
      if (!conn) {
        retryErr = new ClosedError('disconnected');
      } else {
        try {
          const reply = await conn.searchOp(opBytes, trace);
          if (reply.kind === 'error') {
            const err = new SearchError(reply.error.code, reply.error.message, true);
            if (reply.error.code !== SEARCH_UNAVAILABLE) throw err;
            retryErr = err;
          } else {
            return reply;
          }
        } catch (e) {
          if (e instanceof InFlightDisconnectError) {
            if (!repeatable) throw new UnknownError('disconnected');
            retryErr = new ClosedError('disconnected');
          } else if (e instanceof ClosedError && !this.closed) {
            retryErr = e;
          } else {
            throw e;
          }
        }
      }
      if (this.closed) throw new ClosedError('the client is closed');
      if (nowMs() + wait > deadline) {
        throw retryErr ?? new ClosedError('disconnected');
      }
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /** Return a lightweight handle bound to search catalog `name`. */
  catalog(name: string): Catalog {
    return new CatalogHandle(this, name);
  }

  /** Execute multiple searches (potentially across catalogs/namespaces) in one round-trip over the binary protocol. */
  async multiSearch(
    searches: readonly MultiSearchItem[],
  ): Promise<({ ok: true; result: SearchResult } | { ok: false; error: SearchError })[]> {
    const reply = await this.sendSearchOp('', sw.encodeMultiSearch(searches), true, true);
    if (reply.kind !== 'multi_search_result') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.results.map((item) =>
      item.ok
        ? { ok: true as const, result: item.result }
        : { ok: false as const, error: new SearchError(item.error.code, item.error.message, true) },
    );
  }

  /** @internal */
  async _listCollections(catalog: string): Promise<CollectionInfo[]> {
    const reply = await this.sendSearchOp(catalog, sw.encodeListCollections(catalog), true, true);
    if (reply.kind !== 'collections') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.collections;
  }

  /** @internal */
  async _getCollection(catalog: string, name: string): Promise<CollectionInfo | null> {
    try {
      const reply = await this.sendSearchOp(catalog, sw.encodeGetCollection(catalog, name), true, true);
      if (reply.kind !== 'collection') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
      return reply.collection;
    } catch (e) {
      if (e instanceof SearchError && e.notFound) return null;
      throw e;
    }
  }

  /** @internal */
  async _ensureCollection(catalog: string, name: string, spec: CollectionSpec): Promise<AppliedCollection> {
    const reply = await this.sendSearchOp(
      catalog,
      sw.encodeEnsureCollection(catalog, name, spec),
      false,
      true,
      SCHEMA_RETRY_MS,
    );
    if (reply.kind !== 'ensured') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.applied;
  }

  /** @internal */
  async _diffSchema(catalog: string, name: string, spec: CollectionSpec): Promise<SchemaDiff> {
    const reply = await this.sendSearchOp(catalog, sw.encodeDiffSchema(catalog, name, spec), true, true);
    if (reply.kind !== 'schemaDiff') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.diff;
  }

  /** @internal */
  async _deleteCollection(catalog: string, name: string): Promise<boolean> {
    const reply = await this.sendSearchOp(catalog, sw.encodeDeleteCollection(catalog, name), false, true);
    if (reply.kind !== 'deleted') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.deleted;
  }

  /** @internal */
  async _createSnapshot(catalog: string): Promise<{ id: string; idleTimeoutMs: number }> {
    const reply = await this.sendSearchOp(catalog, sw.encodeCreateSnapshot(catalog), true, true);
    if (reply.kind !== 'snapshot') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply;
  }

  /** @internal */
  async _closeSnapshot(catalog: string, id: string): Promise<boolean> {
    const reply = await this.sendSearchOp(catalog, sw.encodeCloseSnapshot(catalog, id), true, true);
    if (reply.kind !== 'deleted') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.deleted;
  }

  /** @internal */
  async _searchCollection<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    query: SearchQuery = {},
  ): Promise<SearchResult<T>> {
    const reply = await this.sendSearchOp(catalog, sw.encodeSearch(catalog, collection, query), true, true);
    if (reply.kind !== 'search_result') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.result as SearchResult<T>;
  }

  /** @internal */
  async _getDoc<T = Record<string, unknown>>(catalog: string, collection: string, id: string): Promise<T | null> {
    const reply = await this.sendSearchOp(catalog, sw.encodeGetDoc(catalog, collection, id), true, true);
    if (reply.kind !== 'doc') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    if (!reply.found) return null;
    return JSON.parse(decodeUtf8(reply.raw)) as T;
  }

  /** @internal */
  async _upsertDoc<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    doc: Uint8Array | string | object,
  ): Promise<T> {
    const reply = await this.sendSearchOp(catalog, sw.encodeUpsertDoc(catalog, collection, doc), false, false);
    if (reply.kind !== 'doc') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return JSON.parse(decodeUtf8(reply.raw)) as T;
  }

  /** @internal */
  async _patchDoc<T = Record<string, unknown>>(
    catalog: string,
    collection: string,
    id: string,
    patch: Uint8Array | string | object,
  ): Promise<T> {
    const reply = await this.sendSearchOp(catalog, sw.encodePatchDoc(catalog, collection, id, patch), false, false);
    if (reply.kind !== 'doc') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return JSON.parse(decodeUtf8(reply.raw)) as T;
  }

  /** @internal */
  async _deleteDoc(catalog: string, collection: string, id: string): Promise<boolean> {
    const reply = await this.sendSearchOp(catalog, sw.encodeDeleteDoc(catalog, collection, id), false, true);
    if (reply.kind !== 'deleted') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.deleted;
  }

  /** @internal */
  async _deleteWhere(catalog: string, collection: string, opts: DeleteWhereOptions): Promise<number> {
    const reply = await this.sendSearchOp(catalog, sw.encodeDeleteWhere(catalog, collection, opts), false, false);
    if (reply.kind !== 'deleted_count') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
    return reply.numDeleted;
  }

  /** @internal */
  async _importDocs(
    catalog: string,
    collection: string,
    docs: readonly (Uint8Array | string | object)[],
  ): Promise<ImportItemResult[]> {
    if (docs.length === 0) return [];
    const budget = Math.max(64 * 1024, this.maxPayload - 4096);
    const items: (Uint8Array | string)[] = new Array(docs.length);
    const lengths = new Int32Array(docs.length);
    for (let i = 0; i < docs.length; i++) {
      const d = docs[i]!;
      if (d instanceof Uint8Array) {
        items[i] = d;
        lengths[i] = d.byteLength;
      } else if (typeof d === 'string') {
        items[i] = d;
        lengths[i] = Buffer.byteLength(d, 'utf8');
      } else {
        const json = JSON.stringify(d);
        items[i] = json;
        lengths[i] = Buffer.byteLength(json, 'utf8');
      }
    }
    const all: ImportItemResult[] = [];
    const colOverhead = 64 + Buffer.byteLength(catalog, 'utf8') + Buffer.byteLength(collection, 'utf8');
    let start = 0;
    while (start < items.length) {
      let bytes = colOverhead;
      let end = start;
      while (end < items.length) {
        const next = lengths[end]! + 8;
        if (end > start && bytes + next > budget) break;
        bytes += next;
        end++;
      }
      const reply = await this.sendSearchOp(
        catalog,
        sw.encodeImportDocs(catalog, collection, items, start, end, lengths),
        false,
        false,
      );
      if (reply.kind !== 'import_result') throw new SearchError(500, `unexpected search reply: ${reply.kind}`);
      for (let i = 0; i < reply.results.length; i++) all.push(reply.results[i]!);
      start = end;
    }
    return all;
  }

  // --- Namespace Resource Management (KV stores, Queues, Databases) ---

  /**
   * Raw namespace resource management call (`ADMIN_REQ` / `ADMIN_RESP`) against
   * `/kv-stores`, `/queues`, or `/databases` under this connection's namespace.
   * Retries transient 503/disconnects for up to 10 s (operations are idempotent).
   */
  adminRequest(
    method: string,
    path: string,
    body?: Uint8Array | string | object,
    timeoutMs?: number,
  ): Promise<AdminAnswer> {
    if (!this.tracer) return this.adminRequestInner(method, path, body, undefined, timeoutMs);
    return runWithSpan(
      this.tracer,
      'ldp.admin',
      {
        'db.system.name': 'ldp',
        'db.namespace': this.opts.namespace,
        'http.request.method': method,
        'url.path': path,
      },
      (trace) => this.adminRequestInner(method, path, body, trace, timeoutMs),
    );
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

  private async adminRequestInner(
    method: string,
    path: string,
    body: Uint8Array | string | object | undefined,
    trace: TraceHeader | undefined,
    timeoutMs?: number,
  ): Promise<AdminAnswer> {
    const upper = method.toUpperCase();
    const repeatable =
      upper === 'GET' ||
      upper === 'HEAD' ||
      upper === 'PUT' ||
      upper === 'DELETE' ||
      (upper === 'POST' && (path.endsWith('/describe') || path.endsWith('/wait')));
    let encoded: Uint8Array | string;
    if (body === undefined || body === null) {
      encoded = EMPTY_BYTES;
    } else if (typeof body === 'string' || body instanceof Uint8Array) {
      encoded = body;
    } else {
      encoded = JSON.stringify(body);
    }
    const retryMs = timeoutMs !== undefined ? Math.max(SCHEMA_RETRY_MS, timeoutMs) : SCHEMA_RETRY_MS;
    const deadline = nowMs() + retryMs;
    let wait = 50;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      const conn = this.primary;
      let failure: Error;
      if (!conn || !conn.isOpen) {
        failure = new ClosedError('disconnected');
      } else {
        try {
          const answer = await conn.admin(method, path, encoded, trace);
          if (answer.status !== 503) return answer;
          failure = new ResourceError(answer.status, extractAdminError(answer));
        } catch (e) {
          if (this.closed) throw e;
          if (e instanceof InFlightDisconnectError && !repeatable) {
            throw new UnknownError('disconnected');
          }
          if (e instanceof InFlightDisconnectError || e instanceof ClosedError) {
            failure = e;
          } else {
            throw e;
          }
        }
      }
      if (nowMs() + wait > deadline) {
        throw failure instanceof InFlightDisconnectError ? new ClosedError(failure.message) : failure;
      }
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /**
   * Publish to `subject` later: after `opts.delay` ms, or at `opts.at`. The namespace's timers keep it
   * (durably, replicated) and publish it when due like `publishStored` (to subscribers and collecting
   * queues), with the header `ldp-tick` (when it was due). Never early; late by at most a leader
   * election. A non-empty `opts.msgId` replaces a delayed message waiting with that id (and can take it
   * back: `cancelDelayed`). Resolves once it is kept.
   */
  async publishDelayed(subject: string, payload: PayloadInput = EMPTY_BYTES, opts: DelayOptions = {}): Promise<DelayedResult> {
    if (this.closed) throw new ClosedError('the client is closed');
    const encoded = encodePayload(payload, normalizeHeaders(opts.headers));
    validateHeaders(encoded.headers);
    if (byteLengthOf(encoded.data) > this.maxPayload) {
      throw new RangeError(`payload larger than ${this.maxPayload} bytes`);
    }
    const at = opts.at === undefined ? null : toTimestampDate(opts.at);
    const reply = await this.timerRequest({
      op: 'delay',
      subject,
      reply: opts.reply ?? '',
      msgId: opts.msgId ?? '',
      headers: encoded.headers,
      payload: encoded.data,
      delayMs: Math.max(0, opts.delayMs ?? 0),
      at,
      sync: Boolean(opts.sync),
    });
    if (reply.kind !== 'delayed') throw new TimerError('unexpected reply', 0);
    return { at: reply.at, replaced: reply.replaced };
  }

  /** Take back the delayed message waiting with `msgId`: `false` if none was. */
  async cancelDelayed(msgId: string): Promise<boolean> {
    const reply = await this.timerRequest({ op: 'cancel', msgId });
    if (reply.kind !== 'cancelled') throw new TimerError('unexpected reply', 0);
    return reply.found;
  }

  private timerRequest(op: TimerOp): Promise<TimerReply> {
    if (!this.tracer) return this.timerRequestInner(op, undefined);
    return runWithSpan(
      this.tracer,
      `ldp.timer.${op.op}`,
      {
        'db.system.name': 'ldp',
        'db.namespace': this.opts.namespace,
        'db.operation.name': op.op,
      },
      (trace) => this.timerRequestInner(op, trace),
    );
  }

  private async timerRequestInner(op: TimerOp, trace: TraceHeader | undefined): Promise<TimerReply> {
    const deadline = nowMs() + SCHEMA_RETRY_MS;
    let wait = 50;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      const conn = this.primary;
      let failure: Error;
      if (!conn || !conn.isOpen) {
        failure = new ClosedError('disconnected');
      } else {
        try {
          const reply = await conn.timer(op, trace);
          if (reply.kind !== 'error') return reply;
          if (reply.code !== KV_UNAVAILABLE) throw new TimerError(reply.message, reply.code);
          failure = new TimerError(reply.message, reply.code);
        } catch (e) {
          if (this.closed) throw e;
          if (e instanceof InFlightDisconnectError && op.op === 'delay' && !op.msgId) {
            throw new UnknownError('disconnected');
          }
          if (!(e instanceof InFlightDisconnectError || e instanceof ClosedError)) throw e;
          failure = e;
        }
      }
      if (nowMs() + wait > deadline) throw failure;
      await sleepMs(wait);
      wait = Math.min(wait * 2, 500);
    }
  }

  /**
   * Open a handle to schedule `name` in this namespace: create or update it,
   * inspect it, pause and resume it, run it now, or delete it.
   */
  schedule(name: string): ScheduleHandle {
    return new ScheduleHandle(this, name);
  }

  /** List this namespace's schedules, with their state. */
  async listSchedules(): Promise<ScheduleInfo[]> {
    const answer = await this.adminRequest('GET', '/schedules');
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseScheduleList(answer.json<Record<string, unknown>>());
  }

  /** @deprecated Use `schedule(name).ensure(…)`. */
  ensureSchedule(name: string, spec: ScheduleSpec): Promise<AppliedSchedule> {
    return this.schedule(name).ensure(spec);
  }

  /** @deprecated Use `schedule(name).info()`. */
  getSchedule(name: string): Promise<ScheduleInfo | null> {
    return this.schedule(name).info();
  }

  /** @deprecated Use `schedule(name).delete()`. */
  deleteSchedule(name: string): Promise<boolean> {
    return this.schedule(name).delete();
  }

  /** @deprecated Use `schedule(name).pause()`. */
  pauseSchedule(name: string): Promise<ScheduleInfo> {
    return this.schedule(name).pause();
  }

  /** @deprecated Use `schedule(name).resume()`. */
  resumeSchedule(name: string): Promise<ScheduleInfo> {
    return this.schedule(name).resume();
  }

  /** @deprecated Use `schedule(name).run()`. */
  runSchedule(name: string): Promise<ScheduleInfo> {
    return this.schedule(name).run();
  }

  /**
   * Declaratively ensure a KV store exists in this namespace (requires namespace `admin` role).
   * Creates if missing, updates mutable settings (`ttl`, `maxBytes`, `whenFull`, `tolerance`,
   * `readReplicas`), or returns `{ applied: 'unchanged', kvStore }`. Throws `ResourceError` (409) if
   * `tier` differs from the existing KV store. Replication needs no setting: copies follow the
   * eligible nodes.
   */
  async _ensureKv(name: string, opts?: EnsureKvStoreOptions): Promise<AppliedKvStore> {
    const answer = await this.adminRequest('PUT', `/kv-stores/${pathSegment(name)}`, serializeEnsureKv(opts));
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseAppliedKv(answer.json<Record<string, unknown>>());
  }

  /** Inspect one KV store in this namespace (`null` if it does not exist). */
  async getKvStore(name: string): Promise<KvStoreInfo | null> {
    const answer = await this.adminRequest('GET', `/kv-stores/${pathSegment(name)}`);
    if (answer.ok) return parseKvInfo(answer.json<Record<string, unknown>>());
    if (answer.status === 404) return null;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /** @deprecated The older name of `getKvStore`. */
  getKv(name: string): Promise<KvStoreInfo | null> {
    return this.getKvStore(name);
  }

  /** List all KV stores in this namespace. */
  async listKvStores(): Promise<KvStoreInfo[]> {
    const answer = await this.adminRequest('GET', '/kv-stores');
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseKvList(answer.json<Record<string, unknown>>());
  }

  /** @deprecated The older name of `listKvStores`. */
  listKvs(): Promise<KvStoreInfo[]> {
    return this.listKvStores();
  }

  /**
   * Delete a KV store from this namespace (requires namespace `admin` role).
   * Returns `true` if deleted, or `false` if it did not exist.
   */
  async _deleteKv(name: string): Promise<boolean> {
    const answer = await this.adminRequest('DELETE', `/kv-stores/${pathSegment(name)}`);
    if (answer.ok) return true;
    if (answer.status === 404) return false;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /**
   * Declaratively ensure a queue exists in this namespace (requires namespace `admin` role).
   * Creates if missing, updates mutable settings (`subjects`, `tolerance`, `maxBytes`, `maxAge`,
   * `ackWait`), or returns `{ applied: 'unchanged', queue }`. Throws `ResourceError` (409) if an
   * immutable setting (`tier` or `latestPerSubject`) differs from the existing queue.
   */
  async _ensureQueue(name: string, opts: EnsureQueueOptions): Promise<AppliedQueue> {
    const answer = await this.adminRequest('PUT', `/queues/${pathSegment(name)}`, serializeEnsureQueue(opts));
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseAppliedQueue(answer.json<Record<string, unknown>>());
  }

  /** Inspect one queue in this namespace (`null` if it does not exist). */
  async getQueue(name: string): Promise<QueueInfo | null> {
    const answer = await this.adminRequest('GET', `/queues/${pathSegment(name)}`);
    if (answer.ok) return parseQueueInfo(answer.json<Record<string, unknown>>());
    if (answer.status === 404) return null;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /** List all queues in this namespace (excluding internal key-value change feeds). */
  async listQueues(): Promise<QueueInfo[]> {
    const answer = await this.adminRequest('GET', '/queues');
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseQueueList(answer.json<Record<string, unknown>>());
  }

  /**
   * Delete a queue from this namespace (requires namespace `admin` role).
   * Returns `true` if deleted, or `false` if it did not exist.
   */
  async _deleteQueue(name: string): Promise<boolean> {
    const answer = await this.adminRequest('DELETE', `/queues/${pathSegment(name)}`);
    if (answer.ok) return true;
    if (answer.status === 404) return false;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /**
   * Declaratively ensure a SQL database exists in this namespace (requires namespace `admin` role).
   * Creates if missing, updates `tolerance` and `readReplicas` if changed, or returns
   * `{ applied: 'unchanged', database }`.
   */
  async _ensureDatabase(name: string, opts?: EnsureDatabaseOptions): Promise<AppliedDatabase> {
    const answer = await this.adminRequest(
      'PUT',
      `/databases/${pathSegment(name)}`,
      serializeEnsureDatabase(opts),
    );
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseAppliedDatabase(answer.json<Record<string, unknown>>());
  }

  /** Inspect one SQL database in this namespace (`null` if it does not exist). */
  async getDatabase(name: string): Promise<DatabaseInfo | null> {
    const answer = await this.adminRequest('GET', `/databases/${pathSegment(name)}`);
    if (answer.ok) return parseDatabaseInfo(answer.json<Record<string, unknown>>());
    if (answer.status === 404) return null;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /** List all SQL databases in this namespace. */
  async listDatabases(): Promise<DatabaseInfo[]> {
    const answer = await this.adminRequest('GET', '/databases');
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseDatabaseList(answer.json<Record<string, unknown>>());
  }

  /**
   * Delete a SQL database from this namespace (requires namespace `admin` role).
   * Returns `true` if deleted, or `false` if it did not exist.
   */
  async _deleteDatabase(name: string): Promise<boolean> {
    const answer = await this.adminRequest('DELETE', `/databases/${pathSegment(name)}`);
    if (answer.ok) return true;
    if (answer.status === 404) return false;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /**
   * Declaratively ensure a search catalog exists in this namespace (requires namespace `admin` role).
   * Creates if missing, updates `tolerance` and `readReplicas` if changed, or returns
   * `{ applied: 'unchanged', catalog }`.
   */
  async _ensureCatalog(name: string, opts?: EnsureCatalogOptions): Promise<AppliedCatalog> {
    const answer = await this.adminRequest(
      'PUT',
      `/catalogs/${pathSegment(name)}`,
      serializeEnsureCatalog(opts),
    );
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseAppliedCatalog(answer.json<Record<string, unknown>>());
  }

  /** Inspect one search catalog in this namespace (`null` if it does not exist). */
  async getCatalog(name: string): Promise<CatalogInfo | null> {
    const answer = await this.adminRequest('GET', `/catalogs/${pathSegment(name)}`);
    if (answer.ok) return parseCatalogInfo(answer.json<Record<string, unknown>>());
    if (answer.status === 404) return null;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  /** List all search catalogs in this namespace. */
  async listCatalogs(): Promise<CatalogInfo[]> {
    const answer = await this.adminRequest('GET', '/catalogs');
    if (!answer.ok) throw new ResourceError(answer.status, extractAdminError(answer));
    return parseCatalogList(answer.json<Record<string, unknown>>());
  }

  /**
   * Delete a search catalog and all its collections and documents (requires namespace `admin` role).
   * Returns `true` if deleted, or `false` if it did not exist.
   */
  async _deleteCatalog(name: string): Promise<boolean> {
    const answer = await this.adminRequest('DELETE', `/catalogs/${pathSegment(name)}`);
    if (answer.ok) return true;
    if (answer.status === 404) return false;
    throw new ResourceError(answer.status, extractAdminError(answer));
  }

  // --- Locks ---

  /**
   * Acquire a distributed read/write lock on `name` with automatic background lease
   * renewal every `lease / 3` ms. Supports `await using lock = await client.lock(...)`.
   */
  async lock(name: string, opts: LockOptions = {}): Promise<Lock | null> {
    const reply = await this.lockRequest(lockAcquireOp(name, opts), false);
    if (reply.kind === 'busy') return null;
    if (reply.kind !== 'granted') throw new LockError('unexpected reply', 0);
    return this.createHeldLock(name, reply.token, reply.leaseMs, opts.onLost);
  }

  /** Acquire a write lock (alone), waiting up to `waitMs` (mirrors Rust `Client::lock_write`). */
  lockWrite(name: string, waitMs = 0): Promise<Lock | null> {
    return this.lock(name, { mode: 'write', waitMs });
  }

  /**
   * Acquire a write lock shared with up to `maxWriters - 1` other writers, waiting up to `waitMs`:
   * a counting lock, to cap how many run in parallel (mirrors Rust `Client::lock_writers`).
   */
  lockWriters(name: string, maxWriters: number, waitMs = 0): Promise<Lock | null> {
    return this.lock(name, { mode: 'write', maxWriters, waitMs });
  }

  /** Acquire a shared read lock, waiting up to `waitMs` (mirrors Rust `Client::lock_read`). */
  lockRead(name: string, waitMs = 0): Promise<Lock | null> {
    return this.lock(name, { mode: 'read', waitMs });
  }

  /** List held and waited locks in this namespace, optionally filtered by name prefix. */
  async listLocks(prefix = ''): Promise<LockInfo[]> {
    const reply = await this.lockRequest({ op: 'list', prefix }, true);
    if (reply.kind !== 'list') throw new LockError('unexpected reply', 0);
    return reply.locks;
  }

  /**
   * Open a lock session: one background renewal timer keeps every lock acquired
   * through the session alive, and `close()` / `await using` releases all of
   * them together in bounded server batches.
   */
  async lockSession(opts: LockSessionOptions = {}): Promise<LockSession> {
    const leaseMs = Math.max(1, Math.min(0xffffffff, Math.round(opts.leaseMs ?? 15_000)));
    const owner = opts.owner ?? '';
    const reply = await this.lockRequest({ op: 'openSession', leaseMs, owner }, false);
    if (reply.kind !== 'session') throw new LockError('unexpected reply', 0);
    return this.createLockSession(reply.id, reply.leaseMs, owner, opts.onLost);
  }

  private createLockSession(id: bigint, leaseMs: number, defaultOwner: string, onLost?: () => void): LockSession {
    let lost = false;
    let closed = false;
    let renewing = false;
    let expiresAt = nowMs() + leaseMs;
    const lockListeners = new Set<() => void>();

    const markLost = () => {
      if (lost) return;
      lost = true;
      clearInterval(timer);
      if (!closed) onLost?.();
      for (const fn of lockListeners) fn();
      lockListeners.clear();
    };

    const isLost = () => {
      if (!lost && nowMs() >= expiresAt) markLost();
      return lost;
    };

    const intervalMs = Math.max(1, Math.floor(leaseMs / 3));
    const timer = setInterval(async () => {
      if (closed || lost || renewing) return;
      if (nowMs() >= expiresAt) {
        markLost();
        return;
      }
      renewing = true;
      const attemptAt = nowMs();
      try {
        await this.lockRequest({ op: 'renewSession', id }, true);
        if (!lost && !closed) expiresAt = attemptAt + leaseMs;
      } catch (e) {
        if (
          (e instanceof LockError && e.code === LOCK_NOT_FOUND) ||
          this.closed ||
          nowMs() >= expiresAt
        ) {
          markLost();
        }
      } finally {
        renewing = false;
      }
    }, intervalMs);
    (timer as { unref?: () => void }).unref?.();

    const close = async (): Promise<void> => {
      if (closed) return;
      closed = true;
      markLost();
      try {
        await this.lockRequest({ op: 'closeSession', id }, true);
      } catch (e) {
        if (!(e instanceof LockError && e.code === LOCK_NOT_FOUND)) throw e;
      }
    };

    const acquire = async (name: string, opts: SessionLockOptions = {}): Promise<Lock | null> => {
      if (isLost() || closed) throw new LockError('the lock session is not active', LOCK_NOT_FOUND);
      const lockOpts: LockOptions =
        opts.mode === 'read'
          ? { mode: 'read', leaseMs, waitMs: opts.waitMs, owner: opts.owner ?? defaultOwner }
          : {
              mode: 'write',
              maxWriters: opts.maxWriters,
              leaseMs,
              waitMs: opts.waitMs,
              owner: opts.owner ?? defaultOwner,
            };
      const reply = await this.lockRequest(lockAcquireOp(name, lockOpts, id), false);
      if (reply.kind === 'busy') return null;
      if (reply.kind !== 'granted') throw new LockError('unexpected reply', 0);

      let released = false;
      const listener = () => {
        if (!released) opts.onLost?.();
      };
      if (opts.onLost) lockListeners.add(listener);

      const release = async (): Promise<void> => {
        if (released) return;
        released = true;
        if (opts.onLost) lockListeners.delete(listener);
        if (isLost()) return;
        try {
          await this.lockRequest({ op: 'release', name, token: reply.token }, true);
        } catch (e) {
          if (!(e instanceof LockError && e.code === LOCK_NOT_FOUND)) throw e;
        }
      };

      return {
        name,
        token: reply.token,
        get lost() {
          return isLost();
        },
        release,
        [Symbol.asyncDispose]: release,
      };
    };

    return {
      id,
      get lost() {
        return isLost();
      },
      lock: acquire,
      lockWrite: (name, waitMs = 0) => acquire(name, { mode: 'write', waitMs }),
      lockWriters: (name, maxWriters, waitMs = 0) => acquire(name, { mode: 'write', maxWriters, waitMs }),
      lockRead: (name, waitMs = 0) => acquire(name, { mode: 'read', waitMs }),
      close,
      [Symbol.asyncDispose]: close,
    };
  }

  private createHeldLock(name: string, token: bigint, leaseMs: number, onLost?: () => void): Lock {
    let lost = false;
    let released = false;
    let renewing = false;
    let expiresAt = nowMs() + leaseMs;

    const markLost = () => {
      if (lost || released) return;
      lost = true;
      clearInterval(timer);
      onLost?.();
    };

    const intervalMs = Math.max(1, Math.floor(leaseMs / 3));
    const timer = setInterval(async () => {
      if (released || lost || renewing) return;
      if (nowMs() >= expiresAt) {
        markLost();
        return;
      }
      renewing = true;
      const attemptAt = nowMs();
      try {
        await this.lockRequest({ op: 'renew', name, token }, true);
        if (!lost && !released) expiresAt = attemptAt + leaseMs;
      } catch (e) {
        if (
          (e instanceof LockError && e.code === LOCK_NOT_FOUND) ||
          this.closed ||
          nowMs() >= expiresAt
        ) {
          markLost();
        }
      } finally {
        renewing = false;
      }
    }, intervalMs);
    (timer as { unref?: () => void }).unref?.();

    const release = async (): Promise<void> => {
      if (released) return;
      released = true;
      clearInterval(timer);
      try {
        await this.lockRequest({ op: 'release', name, token }, true);
      } catch (e) {
        if (!(e instanceof LockError && e.code === LOCK_NOT_FOUND)) throw e;
      }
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

  private lockRequest(op: LockOp, repeatable: boolean): Promise<LockReply> {
    if (!this.tracer) return this.lockRequestInner(op, repeatable, undefined);
    return runWithSpan(
      this.tracer,
      `ldp.lock.${op.op}`,
      {
        'db.system.name': 'ldp',
        'db.namespace': this.opts.namespace,
        'db.operation.name': op.op,
      },
      (trace) => this.lockRequestInner(op, repeatable, trace),
    );
  }

  private async lockRequestInner(
    op: LockOp,
    repeatable: boolean,
    trace: TraceHeader | undefined,
  ): Promise<LockReply> {
    const canRepeat = repeatable || (op.op !== 'acquire' && op.op !== 'openSession');
    const deadline = nowMs() + LOCK_RETRY_MS;
    let backoff = 50;
    let hops = 0;
    for (;;) {
      if (this.closed) throw new ClosedError('the client is closed');
      let retryErr: Error;
      try {
        const maybe = this.connFor(ROUTE_LOCKS, '', false);
        const conn = maybe instanceof Promise ? await maybe : maybe;
        if (!conn) throw new ClosedError('disconnected');
        const reply = await conn.lock(op, trace);
        if (reply.kind !== 'error') return reply;
        if (reply.code === LOCK_MOVED) {
          this.moved(ROUTE_LOCKS, '', reply.message);
          if (++hops <= MAX_MOVED_HOPS && reply.message.length > 0) continue;
          retryErr = new LockError(`the locks moved to ${reply.message}`, LOCK_UNAVAILABLE);
        } else if (reply.code === LOCK_UNAVAILABLE) {
          retryErr = new LockError(reply.message, reply.code);
        } else {
          throw new LockError(reply.message, reply.code);
        }
      } catch (e) {
        if (e instanceof InFlightDisconnectError && !canRepeat) {
          throw new UnknownError('disconnected');
        }
        if (!(e instanceof ClosedError) || this.closed) throw e;
        retryErr = e;
      }
      if (nowMs() + backoff > deadline) throw retryErr;
      await sleepMs(backoff);
      backoff = Math.min(backoff * 2, 500);
    }
  }

  // --- Lifecycle ---

  /** Gracefully flush pending frames, close primary and peer connections, and reject in-flight operations. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;

    const closeErr = new ClosedError('the client is closed');
    this.failOfflineFlushes(closeErr);
    this.offlineQueue = [];
    this.offlineBytes = 0;

    for (const waiting of [...this.replies.values()]) waiting.reject(closeErr);
    this.replies.clear();

    for (const sub of this.subs.values()) sub.close();
    this.subs.clear();

    const peers = [...this.peers.values()];
    this.peers.clear();
    this.peerAddrs.clear();
    const primary = this.primary;
    this.primary = null;

    await Promise.all([
      ...peers.map((p) => p.closeGraceful()),
      primary ? primary.closeGraceful() : Promise.resolve(),
    ]);

    this.opts.onStatus?.('closed');
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  // --- Routing & Peer Management ---

  // Note: the server's `Routes.epoch` is a per-node in-memory sequence that
  // resets to 0 on node restart, so we always apply routes from the primary
  // connection without comparing epochs across nodes (matching Rust `ldp-client`).
  private applyRoutes(routes: Route[]): void {
    const prev = new Map(this.routes);
    this.routes.clear();
    for (let i = 0; i < routes.length; i++) {
      const r = routes[i]!;
      let byName = this.routes.get(r.component);
      if (!byName) {
        byName = new Map();
        this.routes.set(r.component, byName);
      }
      const old = prev.get(r.component)?.get(r.name);
      byName.set(r.name, { route: r, rr: old ? old.rr : 0 });
    }
  }

  /** Immediate route hint from a `KV_MOVED` / `LOCK_MOVED` answer (mirrors Rust `Client::moved`). */
  private moved(component: number, name: string, leader: string): void {
    let byName = this.routes.get(component);
    if (!byName) {
      byName = new Map();
      this.routes.set(component, byName);
    }
    const existing = byName.get(name);
    if (existing) {
      existing.route.leader = leader;
    } else {
      byName.set(name, { route: { component, name, leader, readers: [] }, rr: 0 });
    }
  }

  private applyNodes(nodes: NodeAddr[]): void {
    this.known = nodes;
    prefetchDns(nodes);
    // Prune peer sockets for nodes removed from the cluster or whose endpoint changed.
    if (this.peers.size > 0) {
      const liveAddrs = new Map<string, string>();
      for (let i = 0; i < nodes.length; i++) {
        const n = nodes[i]!;
        liveAddrs.set(n.name, n.addrs.join(','));
      }
      for (const [name, peer] of this.peers) {
        const nextAddr = liveAddrs.get(name);
        if (nextAddr === undefined || this.peerAddrs.get(name) !== nextAddr) {
          this.peers.delete(name);
          this.peerAddrs.delete(name);
          peer.terminate();
        }
      }
    }
  }

  private pickTargetNode(component: number, name: string, preferReader: boolean): string | null {
    const entry = this.routes.get(component)?.get(name);
    if (!entry) return null;
    const r = entry.route;
    if (!preferReader) return r.leader || null;
    if (r.readers.length > 0) {
      const idx = (entry.rr++ >>> 0) % r.readers.length;
      return r.readers[idx] ?? null;
    }
    return r.leader || null;
  }

  /**
   * Resolve the best connection for `(component, name, preferReader)`.
   * Hot path (target is local primary or already-open pinned peer) returns a
   * resolved value without extra dialing; only the first request to a new peer
   * awaits the pinned handshake (falling back to primary if unreachable).
   */
  private connFor(component: number, name: string, preferReader: boolean): Promise<TcpConn | null> | TcpConn | null {
    if (this.closed) return null;
    if (!this.opts.pinned) {
      const target = this.pickTargetNode(component, name, preferReader);
      if (target && target !== this.node) {
        const existing = this.peers.get(target);
        if (existing?.isOpen) return existing;
        return this.dialPeerOrPrimary(target);
      }
    }
    return this.primary?.isOpen ? this.primary : null;
  }

  private async dialPeerOrPrimary(nodeName: string): Promise<TcpConn | null> {
    const peer = await this.dialPeer(nodeName);
    if (peer?.isOpen) return peer;
    return this.primary?.isOpen ? this.primary : null;
  }

  private dialPeer(nodeName: string): Promise<TcpConn | null> {
    if (this.closed) return Promise.resolve(null);
    const existing = this.peers.get(nodeName);
    if (existing?.isOpen) return Promise.resolve(existing);
    const inflight = this.dialing.get(nodeName);
    if (inflight) return inflight;

    const node = this.known.find((n) => n.name === nodeName);
    if (!node || node.addrs.length === 0) return Promise.resolve(null);
    const endpoint = node.addrs.join(',');
    // The address that worked last for this node first, then the others in order.
    const good = this.peerGood.get(nodeName);
    const order = good && node.addrs.includes(good) ? [good, ...node.addrs.filter((a) => a !== good)] : node.addrs;

    const auth = this.resolveAuth();
    const p = (async (): Promise<TcpConn | null> => {
      try {
        let conn: TcpConn | null = null;
        for (let i = 0; i < order.length && !conn; i++) {
          try {
            conn = await TcpConn.connect(
              order[i]!,
              this.opts.namespace,
              auth,
              this.opts.name ?? '',
              this.connectTimeoutMs,
              this.keepAliveMs,
              this.opts.pin!,
              {
                onClose: (closedConn) => {
                  if (this.peers.get(nodeName) === closedConn) {
                    this.peers.delete(nodeName);
                    this.peerAddrs.delete(nodeName);
                  }
                },
              },
            );
            this.peerGood.set(nodeName, order[i]!);
          } catch (e) {
            if (e instanceof RefusedError) throw e;
          }
        }
        if (!conn) return null;
        const current = this.known.find((n) => n.name === nodeName);
        if (this.closed || !current || current.addrs.join(',') !== endpoint) {
          conn.terminate();
          return null;
        }
        this.peers.set(nodeName, conn);
        this.peerAddrs.set(nodeName, endpoint);
        return conn;
      } catch {
        return null;
      } finally {
        this.dialing.delete(nodeName);
      }
    })();
    this.dialing.set(nodeName, p);
    return p;
  }

  // --- Primary Connection Lifecycle & Auto-Reconnect ---

  private resolveAuth(): Auth {
    const { token, user, password } = this.opts;
    if (token) return { token };
    if (user && password != null) return { user, password };
    throw new Error('give a token, or a user and password');
  }

  private async establish(): Promise<TcpConn> {
    const candidates = connectOrder(this.opts.seeds, this.opts.pinned ? [] : this.known, !!this.opts.pinned, this.lastGood);

    const auth = this.resolveAuth();
    let last = 'no nodes';
    let rateLimited: string | null = null;
    let incompatible: string | null = null;
    for (let i = 0; i < candidates.length; i++) {
      const addr = candidates[i]!;
      try {
        const conn = await TcpConn.connect(
          addr,
          this.opts.namespace,
          auth,
          this.opts.name ?? '',
          this.connectTimeoutMs,
          this.keepAliveMs,
          this.opts.pin!,
        );
        this.lastGood = addr;
        return conn;
      } catch (e) {
        if (e instanceof RefusedError) throw e;
        if (e instanceof RateLimitedError) rateLimited = `${addr}: ${e.message}`;
        else if (e instanceof IncompatibleVersionError) incompatible = `${addr}: ${e.message}`;
        else last = `${addr}: ${e instanceof Error ? e.message : String(e)}`;
      }
    }
    if (rateLimited) throw new RateLimitedError(rateLimited);
    if (incompatible) throw new IncompatibleVersionError(incompatible);
    throw new UnreachableError(`no node could be reached: ${last}`);
  }

  private attachPrimary(conn: TcpConn): void {
    this._info = conn.info;
    this.cluster = conn.cluster;
    this.node = conn.node;
    this.role = conn.role;
    this.maxPayload = conn.maxPayload;
    this.primary = conn;

    this.applyNodes(conn.info.nodes);
    if (conn.initialRoutes) {
      this.applyRoutes(conn.initialRoutes.routes);
    }

    conn.setHooks({
      onMsg: (sid, subject, reply, headers, payload) => {
        const entry = this.subs.get(sid);
        if (entry) {
          entry.deliver(new MessageImpl(this, subject, reply, headers, payload));
        }
      },
      onNodes: (nodes) => this.applyNodes(nodes),
      onRoutes: (_epoch, routes) => this.applyRoutes(routes),
      onServerErr: (code, message) => {
        this.lastError = message;
        if (code === ERR_PERMISSION || code === ERR_SUBJECT) {
          this.opts.onError?.(message);
        }
      },
      onClose: (closedConn) => this.handlePrimaryLost(closedConn),
    });

    // Re-subscribe all active subscriptions before flushing queued publishes.
    for (const [sid, sub] of this.subs) {
      if (sub.draining) continue;
      conn.sendSub(sid, sub.pattern);
    }

    // Drain offline queued publishes and flushes in exact original order.
    if (this.offlineQueue.length > 0) {
      const queued = this.offlineQueue;
      const flushes = this.offlineFlushes;
      this.offlineQueue = [];
      this.offlineBytes = 0;
      this.offlineFlushes = [];
      let flushIdx = 0;
      for (let i = 0; i < queued.length; i++) {
        const frame = queued[i]!;
        if (frame === PING) {
          const pending = flushes[flushIdx++];
          if (pending) {
            conn.flush().then(pending.resolve, pending.reject);
          }
        } else {
          conn.writeRaw(frame);
        }
      }
    }
  }

  private failOfflineFlushes(err: Error): void {
    if (this.offlineFlushes.length === 0) return;
    const flushes = this.offlineFlushes;
    this.offlineFlushes = [];
    for (let i = 0; i < flushes.length; i++) flushes[i]!.reject(err);
    // Strip queued PING frames so they aren't re-sent after failing.
    let nextBytes = 0;
    const kept: Uint8Array[] = [];
    for (let i = 0; i < this.offlineQueue.length; i++) {
      const f = this.offlineQueue[i]!;
      if (f !== PING) {
        kept.push(f);
        nextBytes += f.length;
      }
    }
    this.offlineQueue = kept;
    this.offlineBytes = nextBytes;
  }

  private handlePrimaryLost(conn: TcpConn): void {
    if (this.primary !== conn || this.closed) return;
    this.primary = null;
    this.failOfflineFlushes(new ClosedError('disconnected'));
    this.opts.onStatus?.('reconnecting', this.lastError ?? undefined);
    if (!this.reconnecting) {
      this.reconnecting = true;
      void this.reconnectLoop();
    }
  }

  private async reconnectLoop(): Promise<void> {
    let backoff = 100;
    try {
      while (!this.closed) {
        try {
          const conn = await this.establish();
          if (this.closed) {
            conn.terminate();
            return;
          }
          this.attachPrimary(conn);
          this.opts.onStatus?.('connected');
          return;
        } catch (e) {
          if (e instanceof RefusedError || e instanceof IncompatibleVersionError) {
            this.closed = true;
            this.lastError = e.message;
            const closeErr = new ClosedError(e.message);
            this.failOfflineFlushes(closeErr);
            for (const w of [...this.replies.values()]) w.reject(closeErr);
            this.replies.clear();
            for (const sub of this.subs.values()) sub.close();
            this.subs.clear();
            for (const peer of this.peers.values()) peer.terminate();
            this.peers.clear();
            this.peerAddrs.clear();
            this.opts.onStatus?.('closed', e.message);
            return;
          }
          if (e instanceof RateLimitedError) {
            backoff = Math.max(backoff, 500);
            backoff += backoff * Math.random() * 0.5;
          }
          await sleepMs(backoff);
          backoff = Math.min(backoff * 2, 2000);
        }
      }
    } finally {
      this.reconnecting = false;
    }
  }
}

/** Lightweight handle bound to one search catalog in the client's namespace. */
export class CatalogHandle implements Catalog {
  constructor(
    private readonly client: Client,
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
      return new CollectionHandle(this.client, this.name, nameOrDef);
    }
    return new CollectionHandle(this.client, this.name, nameOrDef.name, nameOrDef.toSpec());
  }
}

/** Lightweight handle bound to one search collection in a catalog of the client's namespace. */
export class CollectionHandle<Doc = Record<string, unknown>> implements Collection<Doc> {
  constructor(
    private readonly client: Client,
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

function extractAdminError(answer: AdminAnswer): string {
  const txt = answer.text();
  try {
    const parsed = JSON.parse(txt) as { error?: unknown };
    if (typeof parsed?.error === 'string') return parsed.error;
  } catch {
    // Non-JSON body
  }
  return txt;
}

export const connect = Client.connect;
