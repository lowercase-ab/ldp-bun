// Shared protocol constants, headers helpers, and public types for both the
// Bun-native TCP client and the browser/Bun HTTP client. Keep runtime-neutral
// (no `Bun` or `Buffer` references here) so `browser.ts` imports cleanly.

import type { Bound } from './bind.ts';
import type { OtelTracer } from './otel.ts';
import type { CollectionDef } from './schema.ts';
import type {
  DefaultDatabase,
  IntMode,
  QueryParamsArgs,
  TypedSql,
} from './typed.ts';

/** Newest binary protocol version this client speaks. */
export const VERSION = 21;
/** Oldest binary protocol version this client still speaks. */
export const MIN_VERSION = 21;

/** Input accepted when specifying a point in time (`Date`, RFC 3339 string, or epoch ms). */
export type TimestampInput = Date | string | number;

/**
 * Decode an LDP timestamp from RFC 3339 text or signed Unix microsecond integer into a `Date`.
 */
export function parseTimestamp(value: unknown): Date {
  if (value instanceof Date) return value;
  if (typeof value === 'string') {
    const s = value.trim();
    if (s.length === 0) return new Date(0);
    if (/^-?\d+$/.test(s)) {
      const n = BigInt(s);
      const ms = n >= 0n ? n / 1000n : (n - 999n) / 1000n;
      return new Date(Number(ms));
    }
    const ms = Date.parse(s);
    return Number.isNaN(ms) ? new Date(0) : new Date(ms);
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return new Date(0);
    return new Date(Math.floor(value / 1000));
  }
  if (typeof value === 'bigint') {
    const ms = value >= 0n ? value / 1000n : (value - 999n) / 1000n;
    return new Date(Number(ms));
  }
  return new Date(0);
}

/** Decode an optional LDP timestamp (`null` / `undefined` / `""` / `0` becomes `null`). */
export function parseOptTimestamp(value: unknown): Date | null {
  if (value === null || value === undefined || value === '' || value === 0 || value === 0n) {
    return null;
  }
  const d = parseTimestamp(value);
  return Number.isNaN(d.getTime()) ? null : d;
}

/** Validate and normalize a user-supplied `TimestampInput` (`Date`, RFC 3339 string, or epoch ms) into a `Date`. */
export function toTimestampDate(input: TimestampInput): Date {
  if (input instanceof Date) {
    if (Number.isNaN(input.getTime())) throw new RangeError('invalid timestamp');
    return input;
  }
  if (typeof input === 'string') {
    const ms = Date.parse(input);
    if (Number.isNaN(ms)) throw new RangeError(`invalid timestamp: ${input}`);
    return new Date(ms);
  }
  if (typeof input === 'number') {
    if (!Number.isFinite(input)) throw new RangeError(`invalid timestamp: ${input}`);
    return new Date(Math.trunc(input));
  }
  throw new RangeError('invalid timestamp');
}

/** Convert a `TimestampInput` to signed UTC microseconds since `1970-01-01T00:00:00Z`. */
export function toUnixMicros(input: TimestampInput): bigint {
  if (typeof input === 'string') {
    const ms = Date.parse(input);
    if (Number.isNaN(ms)) throw new RangeError(`invalid timestamp: ${input}`);
    const m = /\.(\d+)(?:Z|[+-]\d{2}:?\d{2})?$/i.exec(input.trim());
    let subMsUs = 0;
    if (m && m[1] && m[1].length > 3) {
      subMsUs = Number(m[1].slice(3, 6).padEnd(3, '0'));
    }
    return BigInt(Math.floor(ms)) * 1000n + BigInt(subMsUs);
  }
  return BigInt(Math.trunc(toTimestampDate(input).getTime())) * 1000n;
}

/** Format a `TimestampInput` as a UTC RFC 3339 string. */
export function toRfc3339(input: TimestampInput): string {
  return toTimestampDate(input).toISOString();
}
/** Capability bit: server supports `SQL_FLAG_BEGIN` (piggybacked `BEGIN` on first SQL statement). */
export const FEAT_SQL_BEGIN = 1n;
/** Capability bit: server accepts `T_TRACE` (`0x07`) W3C traceparent prefix frames. */
export const FEAT_TRACE = 2n;
/** Optional capability flags this client supports. */
export const FEATURES = FEAT_SQL_BEGIN | FEAT_TRACE;
/** High bit on KV/queue write op bytes: force WAL `fdatasync` on leader and all in-sync replicas. */
export const OP_SYNC = 0x80;
/** Where inboxes live: `_INBOX.<unique>.` and a token per request. */
export const INBOX_PREFIX = '_INBOX.';
/** The header that names the payload's media type (MIME type). */
export const CONTENT_TYPE = 'content-type';
/** Synthetic status header sent on a reply subject when a request fails immediately on the broker. */
export const STATUS_HEADER = 'ldp-status';
/** Value of `STATUS_HEADER` when nobody subscribes to the subject and no queue collects it. */
export const STATUS_NO_RESPONDERS = '503';

/** Largest payload a server accepts by default (4 MiB). */
export const DEFAULT_MAX_PAYLOAD = 4 * 1024 * 1024;
/** At most this many headers per message. */
export const MAX_HEADERS = 64;
/** At most this many bytes of headers per message, as encoded. */
export const MAX_HEADERS_SIZE = 16 * 1024;
/** Room for the frame type, subject, sid and headers on top of the payload. */
export const FRAME_OVERHEAD = 1024 + MAX_HEADERS_SIZE;
/** Maximum key length accepted by the server. */
export const MAX_KEY = 1024;

// Wire frame type tags
export const T_CONNECT = 0x01;
export const T_PUB = 0x02;
export const T_SUB = 0x03;
export const T_UNSUB = 0x04;
export const T_PING = 0x05;
export const T_PONG = 0x06;
export const T_TRACE = 0x07;
export const T_CONNECTED = 0x10;
export const T_MSG = 0x11;
export const T_NODES = 0x12;
export const T_ERR = 0x13;
export const T_ROUTES = 0x14;
export const T_KV_REQ = 0x20;
export const T_KV_RESP = 0x21;
export const T_Q_REQ = 0x22;
export const T_Q_RESP = 0x23;
export const T_SEARCH_REQ = 0x24;
export const T_SEARCH_RESP = 0x25;
export const T_LOCK_REQ = 0x26;
export const T_LOCK_RESP = 0x27;
export const T_TIMER_REQ = 0x2f;
export const T_TIMER_RESP = 0x30;
export const T_SQL_REQ = 0x28;
export const T_SQL_RESP = 0x29;
export const T_SQL_CHUNK = 0x2a;
export const T_SQL_CANCEL = 0x2b;
export const T_ADMIN_REQ = 0x2c;
export const T_ADMIN_RESP = 0x2d;
export const T_SEARCH_CHUNK = 0x2e;

/** `T_SEARCH_CHUNK` flag bit 0: final chunk of a streamed search reply. */
export const SEARCH_CHUNK_FINAL = 1;

/** Native binary Search error codes (`searchwire.rs`). */
export const SEARCH_INVALID = 1;
export const SEARCH_NOT_FOUND = 2;
export const SEARCH_PERMISSION = 3;
export const SEARCH_CONFLICT = 4;
export const SEARCH_UNAVAILABLE = 5;
export const SEARCH_MEMORY_FULL = 6;
export const SEARCH_INTERNAL = 7;
export const SEARCH_PAYLOAD_TOO_LARGE = 8;
export const SEARCH_UNKNOWN = 9;
export const SEARCH_UNAUTHENTICATED = 10;

/** Node roles bitmask in `NodeAddr.roles`. */
export const ROLE_KV = 1;
export const ROLE_QUEUE = 2;
export const ROLE_SEARCH = 4;
export const ROLE_DB = 8;

/** Components in ROUTES. */
export const ROUTE_KV = 1;
export const ROUTE_QUEUE = 2;
export const ROUTE_LOCKS = 3;
export const ROUTE_DB = 4;
export const ROUTE_SEARCH = 5;

/** SQL request flags. */
export const SQL_FLAG_SESSION = 1;
export const SQL_FLAG_STALE = 2;
export const SQL_FLAG_MIN_LSN = 4;
/** Request flag: start a transaction (`BEGIN`) before executing `sql` and return its session. */
export const SQL_FLAG_BEGIN = 8;
/** SQL 2xx answer flag: a big-endian u64 copy LSN follows the optional session. */
export const SQL_ANSWER_FLAG_LSN = 2;

/** `T_SQL_CHUNK` kinds (`sqlwire.rs`). */
export const SQL_CHUNK_RESULT_HEAD = 1;
export const SQL_CHUNK_ROWS = 2;
export const SQL_CHUNK_ROW_PART = 3;
export const SQL_CHUNK_END = 4;
export const SQL_CHUNK_ERR = 5;
/** `SQL_CHUNK_ROW_PART` flag bit 0: final piece of an oversized row. */
export const SQL_ROW_PART_FINAL = 1;

/** SQL binary wire value tags (`sqlwire.rs`). */
export const V_NULL = 0;
export const V_FALSE = 1;
export const V_TRUE = 2;
export const V_INT = 3;
export const V_FLOAT = 4;
export const V_TEXT = 5;
export const V_BYTES = 6;
export const V_JSON = 7;
export const V_DATE = 8;
export const V_TIMESTAMP = 9;
export const V_TIMESTAMPTZ = 10;
export const V_ARRAY = 11;

/** KV store / queue / lock reply error codes. */
export const KV_NOT_FOUND = 1;
export const KV_PERMISSION = 2;
export const KV_CONFLICT = 3;
export const KV_UNAVAILABLE = 4;
export const KV_UNKNOWN = 5;
export const KV_INVALID = 6;
export const KV_FULL = 7;
export const KV_MOVED = 8;

export const LOCK_NOT_FOUND = KV_NOT_FOUND;
export const LOCK_PERMISSION = KV_PERMISSION;
export const LOCK_UNAVAILABLE = KV_UNAVAILABLE;
export const LOCK_UNKNOWN = KV_UNKNOWN;
export const LOCK_INVALID = KV_INVALID;
export const LOCK_FULL = KV_FULL;
export const LOCK_MOVED = KV_MOVED;

/** Connection-level ERR frame codes. */
export const ERR_AUTH = 1;
export const ERR_PERMISSION = 2;
export const ERR_SUBJECT = 3;
export const ERR_PROTOCOL = 4;
export const ERR_SLOW_CONSUMER = 5;
export const ERR_ACCESS_CHANGED = 6;
export const ERR_UNAVAILABLE = 7;
export const ERR_RATE_LIMITED = 8;
export const ERR_VERSION = 9;

export type Role = 'read_only' | 'read_write' | 'admin';

export interface NodeAddr {
  name: string;
  /** Its client addresses (`host:port`), in order of preference: tried in turn. */
  addrs: string[];
  /** What the node runs: bits 1 KV stores, 2 queues, 4 search, 8 db. */
  roles: number;
}

export interface ConnectedInfo {
  /** Protocol version negotiated for this connection. */
  version: number;
  /** Capability flags enabled for this connection (`client & server`). */
  features: bigint;
  cluster: string;
  node: string;
  role: Role;
  maxPayload: number;
  nodes: NodeAddr[];
  /** Cluster-wide active format generation (`0` on servers that predate it). */
  activeFormat: number;
}

export interface Route {
  component: number;
  name: string;
  leader: string;
  readers: string[];
}

export type Auth = { token: string } | { user: string; password: string };

/** Message metadata: name/value pairs, in order; a name may repeat. */
export type Headers = Array<[name: string, value: string]>;

/** Input accepted anywhere message or KV headers can be passed. */
export type HeadersInput = Record<string, string> | Headers | LdpHeaders;

/**
 * Plain JSON object or array accepted as a payload and automatically serialized
 * with `JSON.stringify` (adding `content-type: application/json` if unset).
 * Rejects common non-plain objects (`Promise`, `Map`, `Set`, `Blob`) at compile
 * time and all non-plain objects at runtime.
 */
export type JsonPayload =
  | {
      readonly [key: string]: unknown;
      readonly then?: never;
      readonly [Symbol.toStringTag]?: never;
      readonly arrayBuffer?: never;
    }
  | ({
      readonly then?: never;
      readonly [Symbol.toStringTag]?: never;
      readonly arrayBuffer?: never;
    } & object)
  | readonly unknown[];

/**
 * Payload accepted by publish, request, respond, and KV put methods:
 * - `Uint8Array` / `ArrayBufferView` / `ArrayBuffer` — sent as raw bytes.
 * - `string` — sent as raw UTF-8 bytes.
 * - Plain object or array (`JsonPayload`) — serialized with `JSON.stringify`
 *   and given `content-type: application/json` if no `content-type` header was set.
 */
export type PayloadInput = Uint8Array | ArrayBufferView | ArrayBuffer | string | JsonPayload;

export const EMPTY_BYTES: Uint8Array = new Uint8Array(0);
export const EMPTY_HEADERS: Headers = [];
const JSON_HEADERS: Headers = [[CONTENT_TYPE, 'application/json']];

const INBOX_CHARS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';

/** A new inbox prefix, unique to its caller: `_INBOX.<22 random characters>`. */
export function newInbox(): string {
  const random = crypto.getRandomValues(new Uint8Array(22));
  let out = INBOX_PREFIX;
  for (let i = 0; i < 22; i++) {
    out += INBOX_CHARS[random[i]! % INBOX_CHARS.length];
  }
  return out;
}

/**
 * Ergonomic headers builder/container mirroring Rust `ldp_client::Headers`:
 * preserves order, allows repeated names, and compares names case-insensitively.
 */
export class LdpHeaders implements Iterable<[string, string]> {
  private readonly pairs: Headers;

  constructor(initial?: HeadersInput) {
    if (!initial) {
      this.pairs = [];
    } else if (initial instanceof LdpHeaders) {
      this.pairs = initial.pairs.map(([n, v]) => [n, v]);
    } else if (Array.isArray(initial)) {
      this.pairs = initial.map(([n, v]) => [n, v]);
    } else {
      this.pairs = Object.entries(initial);
    }
  }

  /** Append a header and return `this` for chaining (like Rust `Headers::with`). */
  with(name: string, value: string): this {
    this.pairs.push([name, value]);
    return this;
  }

  /** Append a header after any others of the same name. */
  append(name: string, value: string): void {
    this.pairs.push([name, value]);
  }

  /** Replace every header of `name` (case-insensitive) with a single value. */
  insert(name: string, value: string): void {
    this.remove(name);
    this.pairs.push([name, value]);
  }

  /** Remove all headers matching `name` (case-insensitive). */
  remove(name: string): void {
    const lower = name.toLowerCase();
    for (let i = this.pairs.length - 1; i >= 0; i--) {
      if (this.pairs[i]![0].toLowerCase() === lower) {
        this.pairs.splice(i, 1);
      }
    }
  }

  /** The first value of `name` (case-insensitive). */
  get(name: string): string | undefined {
    return findHeader(this.pairs, name);
  }

  /** Every value of `name` (case-insensitive), in order. */
  getAll(name: string): string[] {
    return findAllHeaders(this.pairs, name);
  }

  /** The `content-type` header, if present. */
  get contentType(): string | undefined {
    return this.get(CONTENT_TYPE);
  }

  get length(): number {
    return this.pairs.length;
  }

  get isEmpty(): boolean {
    return this.pairs.length === 0;
  }

  /** Validate against the server's limits (`MAX_HEADERS`, `MAX_HEADERS_SIZE`, ASCII names, no control chars). */
  validate(): void {
    validateHeaders(this.pairs);
  }

  toPairs(): Headers {
    return this.pairs.slice();
  }

  [Symbol.iterator](): Iterator<[string, string]> {
    return this.pairs[Symbol.iterator]();
  }
}

/** Case-insensitive lookup for the first header value. */
export function findHeader(headers: Headers, name: string): string | undefined {
  if (headers.length === 0) return undefined;
  const lower = name.toLowerCase();
  for (let i = 0; i < headers.length; i++) {
    const pair = headers[i]!;
    if (pair[0].toLowerCase() === lower) return pair[1];
  }
  return undefined;
}

/** Case-insensitive lookup for all header values of `name`, in order. */
export function findAllHeaders(headers: Headers, name: string): string[] {
  if (headers.length === 0) return [];
  const lower = name.toLowerCase();
  const out: string[] = [];
  for (let i = 0; i < headers.length; i++) {
    const pair = headers[i]!;
    if (pair[0].toLowerCase() === lower) out.push(pair[1]);
  }
  return out;
}

/** Normalize record / pairs / `LdpHeaders` to wire `Headers` pairs without allocating when empty. */
export function normalizeHeaders(h?: HeadersInput): Headers {
  if (!h) return EMPTY_HEADERS;
  if (h instanceof LdpHeaders) return h.length === 0 ? EMPTY_HEADERS : h.toPairs();
  if (Array.isArray(h)) return h;
  const entries = Object.entries(h);
  return entries.length === 0 ? EMPTY_HEADERS : entries;
}

/**
 * Encode a `PayloadInput` to wire bytes/string and attach
 * `content-type: application/json` when auto-serializing a plain object or array
 * without an existing `content-type` header.
 */
export function encodePayload(
  payload: PayloadInput,
  headers: Headers,
): { data: Uint8Array | string; headers: Headers } {
  if (typeof payload === 'string' || payload instanceof Uint8Array) {
    return { data: payload, headers };
  }
  if (ArrayBuffer.isView(payload)) {
    return {
      data: new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength),
      headers,
    };
  }
  if (payload instanceof ArrayBuffer) {
    return { data: new Uint8Array(payload), headers };
  }
  if (typeof payload === 'object' && payload !== null) {
    const isPlain =
      Array.isArray(payload) ||
      Object.getPrototypeOf(payload) === Object.prototype ||
      Object.getPrototypeOf(payload) === null;
    if (isPlain) {
      const nextHeaders: Headers =
        headers.length === 0
          ? JSON_HEADERS
          : findHeader(headers, CONTENT_TYPE) !== undefined
            ? headers
            : [...headers, [CONTENT_TYPE, 'application/json']];
      return { data: JSON.stringify(payload), headers: nextHeaders };
    }
    const ctor = (payload as { constructor?: { name?: string } }).constructor?.name;
    if (typeof (payload as { then?: unknown }).then === 'function') {
      throw new TypeError(
        `payload cannot be a ${ctor ?? 'thenable'} (did you forget await?); pass a Uint8Array, ArrayBuffer, string, plain object, or array`,
      );
    }
    throw new TypeError(
      `payload cannot be a ${ctor ?? 'class'} instance; pass a Uint8Array, ArrayBuffer, string, plain object, or array`,
    );
  }
  throw new TypeError(
    `payload must be a Uint8Array, ArrayBuffer, string, plain object, or array (got ${payload === null ? 'null' : typeof payload})`,
  );
}

const utf8ByteLen =
  typeof Buffer !== 'undefined' && typeof Buffer.byteLength === 'function'
    ? (s: string) => Buffer.byteLength(s, 'utf8')
    : (() => {
        const te = new TextEncoder();
        return (s: string) => te.encode(s).length;
      })();

/**
 * Validate headers identically to Rust `Headers::validate`:
 * - at most `MAX_HEADERS` (64) entries
 * - encoded size at most `MAX_HEADERS_SIZE` (16 KiB)
 * - names: 1..=255 visible ASCII characters (`0x21..=0x7e`) excluding `:`
 * - values: no control characters other than `\t`
 */
export function validateHeaders(headers: Headers): void {
  if (headers.length === 0) return;
  if (headers.length > MAX_HEADERS) {
    throw new RangeError('too many headers');
  }
  let encodedLen = 2;
  for (let i = 0; i < headers.length; i++) {
    const [name, value] = headers[i]!;
    if (name.length === 0 || name.length > 255) {
      throw new RangeError("a header name has 1 to 255 visible ASCII characters, and no ':'");
    }
    for (let j = 0; j < name.length; j++) {
      const c = name.charCodeAt(j);
      if (c < 0x21 || c > 0x7e || c === 0x3a) {
        throw new RangeError("a header name has 1 to 255 visible ASCII characters, and no ':'");
      }
    }
    for (let j = 0; j < value.length; j++) {
      const c = value.charCodeAt(j);
      if ((c < 0x20 && c !== 0x09) || c === 0x7f || (c >= 0x80 && c <= 0x9f)) {
        throw new RangeError('a header value has no control characters');
      }
    }
    encodedLen += 4 + name.length + utf8ByteLen(value);
    if (encodedLen > MAX_HEADERS_SIZE) {
      throw new RangeError('the headers are too large');
    }
  }
}

// --- Client options & Pub/Sub ---

/** Minimal structured logger accepted by `Options.logger` (compatible with pino, console, etc.). */
export interface LdpLogger {
  info?: (...args: unknown[]) => void;
  warn?: (...args: unknown[]) => void;
}

export interface Options {
  /**
   * Connection string (`'host1:7423,host2:7423?pin=…'`) or an array of
   * `host:port` seed addresses (last carrying `?pin=`, or pass `pin` separately).
   * More nodes are discovered automatically after connecting.
   */
  seeds: string | readonly string[];
  /** The cluster's certificate fingerprint, when it is not on the last seed as `?pin=`. */
  pin?: string;
  namespace: string;
  /** An API token (`ldp_…`), or `user` and `password`. */
  token?: string;
  user?: string;
  password?: string;
  /** Optional default SQL database for typed `client.query*()` and `client.transaction(fn)` calls. */
  database?: string;
  /** Default runtime representation for SQL `int` columns (`'number' | 'bigint' | 'string'`, default `'number'`). */
  intMode?: IntMode;
  /** Shown in the server's logs. */
  name?: string;
  /** Per-node connect & handshake timeout in ms. Default 3000. */
  connectTimeoutMs?: number;
  /**
   * Maximum bytes of pub/sub frames queued while disconnected or backpressured.
   * Default `4 * 1024 * 1024` (4 MiB, matching Rust `MAX_PENDING`).
   */
  maxPendingBytes?: number;
  /** Legacy cap on queued pub/sub frame count while disconnected. */
  maxPending?: number;
  /** TCP keep-alive initial delay in ms (`0` disables). Default 30000. */
  keepAliveMs?: number;
  /** Stay on seed nodes only (do not discover or dial other nodes). Default false. */
  pinned?: boolean;
  /**
   * Optional structured logger (pino / console compatible) wired to `onStatus`
   * (`info`) and `onError` (`warn`) when those callbacks are not explicitly set.
   */
  logger?: LdpLogger;
  /** Connection lifecycle hook: `reconnecting`, `connected`, or `closed` (access revoked / closed). */
  onStatus?: (status: 'connected' | 'reconnecting' | 'closed', detail?: string) => void;
  /** Non-fatal server refusal (e.g. publishing with a read-only token or invalid subject). */
  onError?: (message: string) => void;
  /**
   * Optional OpenTelemetry tracer (e.g. `trace.getTracer('my-app')` from `@opentelemetry/api`).
   * When set, emits `CLIENT` spans on SQL, KV, queue, search, lock, timer, admin, and publish calls
   * and propagates W3C `traceparent` / `tracestate` to the server over the binary protocol.
   * Zero overhead when omitted.
   */
  tracer?: OtelTracer;
  /**
   * Whether to attach raw SQL query text as `db.query.text` on OpenTelemetry spans.
   * Defaults to `false` so query text is not leaked to trace backends unintentionally.
   */
  recordSqlText?: boolean;
}

export interface PublishOptions {
  /** Headers to send with the message, such as `content-type`. */
  headers?: HeadersInput;
  /** Subject receivers should publish replies on. */
  reply?: string;
}

export interface StoredPublishOptions extends PublishOptions {
  /** Optional message id; a kept message with the same id is replaced (makes retries idempotent). */
  msgId?: string;
  /** Force an immediate WAL `fdatasync` on leader and all in-sync replicas of durable collecting queues. */
  sync?: boolean;
}

export interface StoredPublishResult {
  queues: number;
  reached: number;
}

export interface RequestOptions {
  headers?: HeadersInput;
  /** Milliseconds to wait for a reply. Default 5000. */
  timeoutMs?: number;
  /** Optional cancellation signal. */
  signal?: AbortSignal;
}

export interface Message {
  subject: string;
  reply?: string;
  headers: Headers;
  payload: Uint8Array;
  /** The payload decoded as UTF-8 text. */
  text(): string;
  /** The payload parsed as JSON. */
  json<T = unknown>(): T;
  /** First value of a header (case-insensitive). */
  header(name: string): string | undefined;
  /** All values of a header (case-insensitive), in order. */
  headersOf(name: string): string[];
  /** Value of `content-type`, if present. */
  readonly contentType: string | undefined;
  /** Publish an answer on the message's reply subject; returns false if it has none. */
  respond(payload?: PayloadInput, opts?: PublishOptions): boolean;
}

export interface Subscription extends AsyncIterable<Message>, Disposable {
  /** Unsubscribe and end any active async iterator. */
  unsubscribe(): void;
  /**
   * Unsubscribe without losing messages already on their way: messages the
   * server sent before it took the unsubscribe are still delivered, then the
   * subscription ends.
   */
  drain(): Promise<void>;
  /** Receive the next message (when created without a callback), or `null` when closed/unsubscribed. */
  recv(signal?: AbortSignal): Promise<Message | null>;
}

// --- KV Stores & Change Feeds ---

export interface KvEntry {
  version: bigint;
  /** UTC timestamp when this entry was written. */
  time: Date;
  headers: Headers;
  value: Uint8Array;
}

export interface KvValue extends KvEntry {
  text(): string;
  json<T = unknown>(): T;
  header(name: string): string | undefined;
  headersOf(name: string): string[];
  readonly contentType: string | undefined;
}

export interface KvPutOptions {
  /** Only write if the key is currently at this version (`0n`: must not exist). */
  expect?: bigint;
  /** Time to live in seconds (`0`: forever; omitted: KV store default). */
  ttlSecs?: number;
  headers?: HeadersInput;
  /** Force an immediate WAL `fdatasync` on leader and every in-sync replica before confirming. */
  sync?: boolean;
}

export interface KvDeleteOptions {
  /** Only delete if the key is currently at this version. */
  expect?: bigint;
  /** Force an immediate WAL `fdatasync` on leader and every in-sync replica before confirming. */
  sync?: boolean;
}

export interface KvIncrOptions {
  /** Time to live in seconds (`0`: forever; omitted: KV store default). Same rule as `put`. */
  ttlSecs?: number;
  /** Force an immediate WAL `fdatasync` on leader and every in-sync replica before confirming. */
  sync?: boolean;
}

export interface KvIncrResult {
  /** The new signed 64-bit counter value after applying the delta. */
  value: bigint;
  /** The shard version written for this update. */
  version: bigint;
}

export interface KvBatchItem {
  kv: string;
  key: Uint8Array;
  headers?: Headers;
  /** `undefined` or `null` deletes the key. */
  value?: Uint8Array | null;
  expect?: bigint;
  ttlSecs?: number;
}

/** One write of `KvStore.batch`: a value for a key, or its delete. */
export interface KvWrite {
  key: Uint8Array | string;
  /** Omit or pass `null` to delete the key. */
  value?: PayloadInput | null;
  headers?: HeadersInput;
  expect?: bigint;
  ttlSecs?: number;
}

/** @deprecated A write of the older `client.kvBatch`; `KvStore.batch` takes {@link KvWrite}. */
export interface KvBatchWrite extends KvWrite {
  /** The KV store, the same in every write of a batch. */
  kv: string;
}

export interface KvScanOptions {
  start?: Uint8Array | string;
  end?: Uint8Array | string;
  limit?: number;
  /** Allow serving the scan from any in-sync or async read replica. */
  stale?: boolean;
}

export interface KvScanItem {
  key: Uint8Array;
  keyText(): string;
  entry: KvValue;
}

export interface KvScanResult {
  items: KvScanItem[];
  more: boolean;
}

export type KvOp =
  | { op: 'get'; key: Uint8Array; stale?: boolean }
  | { op: 'put'; key: Uint8Array; headers: Headers; value: Uint8Array; expect?: bigint; ttl?: number; sync?: boolean }
  | { op: 'delete'; key: Uint8Array; expect?: bigint; sync?: boolean }
  | { op: 'scan'; start: Uint8Array; end: Uint8Array; limit: number; stale?: boolean }
  | { op: 'batch'; items: KvBatchItem[]; sync?: boolean }
  | { op: 'incr'; key: Uint8Array; delta: bigint; ttl?: number; sync?: boolean };

export type KvReply =
  | { kind: 'error'; code: number; message: string }
  | { kind: 'value'; entry: KvEntry | null }
  | { kind: 'version'; version: bigint }
  | { kind: 'versions'; versions: bigint[] }
  | { kind: 'entries'; items: Array<{ key: Uint8Array; entry: KvEntry }>; more: boolean }
  | { kind: 'incr'; value: bigint; version: bigint };

/** Header carrying the source KV store name on a KV-published message. */
export const KV_HEADER = 'ldp-kv';
/** Header carrying the UTF-8 key on a KV-published message (omitted if binary/control; see `KEY_BASE64_HEADER`). */
export const KEY_HEADER = 'ldp-key';
/** Header carrying the standard base64-encoded key when the key is not header-safe UTF-8. */
export const KEY_BASE64_HEADER = 'ldp-key-base64';
/** Header carrying the KV mutation op (`put`, `delete`, `expire`, `evict`). */
export const OP_HEADER = 'ldp-op';
/** Header carrying the monotonic KV entry version (u64 as base-10 string). */
export const VERSION_HEADER = 'ldp-version';
/** Header carrying the mutation timestamp (UTC RFC 3339 string, or legacy Unix seconds/microseconds). */
export const TIME_HEADER = 'ldp-time';

/** What happened to a key in a KV-published message (`<prefix>.<op>`). */
export type KvEventOp = 'put' | 'delete' | 'expire' | 'evict';

/** Metadata decoded from the `ldp-*` headers of a KV-published pub/sub or queue message. */
export interface KvEvent {
  /** The KV store the entry is in. */
  kvStore: string;
  /** @deprecated The older name of `kvStore`. */
  kv: string;
  key: Uint8Array;
  keyText(): string;
  op: KvEventOp;
  version: bigint;
  /** UTC timestamp when the mutation occurred. */
  time: Date;
}

const kvEventTextEncoder = new TextEncoder();
const kvEventTextDecoder = new TextDecoder();

export function decodeBase64(input: string): Uint8Array {
  const clean = input.trim();
  if (clean.length === 0) return EMPTY_BYTES;
  if (typeof Buffer !== 'undefined') {
    if (!/^[A-Za-z0-9+/]*={0,2}$/.test(clean) || clean.length % 4 !== 0) {
      throw new Error('invalid base64');
    }
    return new Uint8Array(Buffer.from(clean, 'base64'));
  }
  const bin = atob(clean);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

/**
 * Parse the `ldp-*` KV event headers from a pub/sub `Message`, a queue
 * `DeliveredMessage`, or a raw `Headers` array. Returns `null` if the message
 * is not a valid KV update event.
 */
export function parseKvEvent(msg: { headers: Headers } | Headers): KvEvent | null {
  const headers = Array.isArray(msg) ? msg : msg.headers;
  const kv = findHeader(headers, KV_HEADER);
  const op = findHeader(headers, OP_HEADER);
  const versionRaw = findHeader(headers, VERSION_HEADER);
  const timeRaw = findHeader(headers, TIME_HEADER);
  if (kv === undefined || op === undefined || versionRaw === undefined || timeRaw === undefined) {
    return null;
  }
  if (op !== 'put' && op !== 'delete' && op !== 'expire' && op !== 'evict') {
    return null;
  }
  if (!/^\d+$/.test(versionRaw)) {
    return null;
  }
  const version = BigInt(versionRaw);
  const timeTrimmed = timeRaw.trim();
  if (timeTrimmed.length === 0) return null;
  let time: Date;
  if (/^-?\d+$/.test(timeTrimmed)) {
    time = parseTimestamp(timeTrimmed);
  } else {
    const ms = Date.parse(timeTrimmed);
    if (Number.isNaN(ms)) return null;
    time = new Date(ms);
  }
  let key: Uint8Array;
  const keyTextVal = findHeader(headers, KEY_HEADER);
  if (keyTextVal !== undefined) {
    key = kvEventTextEncoder.encode(keyTextVal);
  } else {
    const keyB64 = findHeader(headers, KEY_BASE64_HEADER);
    if (keyB64 === undefined) return null;
    try {
      key = decodeBase64(keyB64);
    } catch {
      return null;
    }
  }
  return {
    kvStore: kv,
    kv,
    key,
    keyText: () => kvEventTextDecoder.decode(key),
    op,
    version,
    time,
  };
}

// --- Dead-letter provenance headers ---

export const DLQ_QUEUE_HEADER = 'ldp-dlq-queue';
export const DLQ_CONSUMER_HEADER = 'ldp-dlq-consumer';
export const DLQ_SUBJECT_HEADER = 'ldp-dlq-subject';
export const DLQ_SEQ_HEADER = 'ldp-dlq-seq';
export const DLQ_DELIVERIES_HEADER = 'ldp-dlq-deliveries';
export const DLQ_MSG_ID_HEADER = 'ldp-dlq-msg-id';

export interface DeadLetterMeta {
  originQueue: string;
  consumer: string;
  subject: string;
  seq?: bigint;
  deliveries?: number;
  msgId?: string;
}

/**
 * Parse dead-letter provenance headers (`ldp-dlq-*`) from a queue message or
 * raw headers array. Returns `null` when none of the core provenance headers
 * are present.
 */
export function parseDeadLetterHeaders(msg: { headers: Headers } | Headers): DeadLetterMeta | null {
  const headers = Array.isArray(msg) ? msg : msg.headers;
  const originQueue = findHeader(headers, DLQ_QUEUE_HEADER);
  const consumer = findHeader(headers, DLQ_CONSUMER_HEADER);
  const subject = findHeader(headers, DLQ_SUBJECT_HEADER);
  if (originQueue === undefined && consumer === undefined && subject === undefined) {
    return null;
  }
  const seqRaw = findHeader(headers, DLQ_SEQ_HEADER);
  const deliveriesRaw = findHeader(headers, DLQ_DELIVERIES_HEADER);
  const msgId = findHeader(headers, DLQ_MSG_ID_HEADER);
  const out: DeadLetterMeta = {
    originQueue: originQueue ?? '',
    consumer: consumer ?? '',
    subject: subject ?? '',
  };
  if (seqRaw !== undefined && /^\d+$/.test(seqRaw)) out.seq = BigInt(seqRaw);
  if (deliveriesRaw !== undefined && /^\d+$/.test(deliveriesRaw)) out.deliveries = Number(deliveriesRaw);
  if (msgId !== undefined && msgId.length > 0) out.msgId = msgId;
  return out;
}

// --- Queues ---

export interface Delivered {
  seq: bigint;
  /** UTC timestamp when the message was stored. */
  time: Date;
  deliveries: number;
  subject: string;
  reply?: string;
  headers: Headers;
  payload: Uint8Array;
}

export interface DeliveredMessage extends Delivered {
  text(): string;
  json<T = unknown>(): T;
  header(name: string): string | undefined;
  headersOf(name: string): string[];
  readonly contentType: string | undefined;
  respond(payload?: PayloadInput, opts?: PublishOptions): boolean;
  deadLetter(): DeadLetterMeta | null;
}

export interface PeekedMessage {
  seq: bigint;
  /** UTC timestamp when the message was stored. */
  time: Date;
  subject: string;
  reply?: string;
  msgId: string;
  headers: Headers;
  payload: Uint8Array;
}

/** Kept message inspected read-only via `queue.peek()` or `queue.get()`. */
export interface PeekedQueueMessage extends PeekedMessage {
  text(): string;
  json<T = unknown>(): T;
  header(name: string): string | undefined;
  headersOf(name: string): string[];
  readonly contentType: string | undefined;
  deadLetter(): DeadLetterMeta | null;
}

export interface PeekOptions {
  after?: bigint | number;
  before?: bigint | number;
  limit?: number;
  subject?: string;
  newestFirst?: boolean;
  includePayload?: boolean;
}

export interface PeekResult {
  first: bigint;
  last: bigint;
  total: bigint;
  bytes: bigint;
  more: boolean;
  messages: PeekedQueueMessage[];
}

export interface DeleteResult {
  deleted: bigint;
  freedBytes: bigint;
}

export interface PurgeOptions {
  beforeSeq?: bigint | number;
  subject?: string;
  all?: boolean;
  limit?: number;
}

export interface PurgeResult {
  deleted: bigint;
  freedBytes: bigint;
  more: boolean;
}

export interface RequeueOptions {
  targetQueue?: string;
  targetSubject?: string;
  keep?: boolean;
  subject?: string;
  limit?: number;
}

export interface RequeueError {
  seq: bigint;
  error: string;
}

export interface RequeueResult {
  requeued: bigint;
  deleted: bigint;
  skipped: bigint;
  more: boolean;
  errors: RequeueError[];
}

export type Delivery =
  | { kind: 'missed'; from: bigint; to: bigint }
  | { kind: 'message'; message: DeliveredMessage };

export interface KeepAliveOptions {
  /** Lease duration requested on each renewal in ms (default: 30_000, clamped to `[1_000, 3_600_000]`). */
  leaseMs?: number;
  /** Renewal cadence in ms (default: `Math.max(250, Math.floor(lease / 3))`). */
  intervalMs?: number;
  /** Optional callback invoked if a background `extend` fails. */
  onError?: (err: unknown) => void;
}

export interface MessageLease extends Disposable, AsyncDisposable {
  /** Stop renewing the lease immediately (idempotent). */
  stop(): void;
  /** True once `stop()` or disposal has been called. */
  readonly stopped: boolean;
}

export interface StoredRequestOptions extends RequestOptions {
  /** Idempotency / replacement id; replaces a kept message with this id. */
  msgId?: string;
  /** Force WAL `fdatasync` on every in-sync replica before confirming storage. */
  sync?: boolean;
}

export type QueueOp =
  | { op: 'publish'; subject: string; reply?: string; msgId?: string; headers: Headers; payload: Uint8Array; sync?: boolean }
  | { op: 'fetch'; consumer: string; max: number; waitMs: number; fromNew?: boolean; filter?: string }
  | { op: 'ack'; consumer: string; seqs: bigint[]; sync?: boolean }
  | { op: 'nack'; consumer: string; seqs: bigint[]; delayMs: number }
  | { op: 'extend'; consumer: string; seqs: bigint[]; extendMs: number }
  | { op: 'peek'; after: bigint; before: bigint; limit: number; subjectFilter: string; newestFirst: boolean; includePayload: boolean }
  | { op: 'get'; seq: bigint }
  | { op: 'delete'; seqs: bigint[] }
  | { op: 'purge'; beforeSeq: bigint; subjectFilter: string; limit: number }
  | { op: 'requeue'; seqs: bigint[]; all: boolean; limit: number; subjectFilter: string; targetQueue: string; targetSubject: string; keep: boolean };

export type QueueReply =
  | { kind: 'error'; code: number; message: string }
  | { kind: 'stored'; queues: number; reached: number }
  | { kind: 'messages'; missed?: [from: bigint, to: bigint]; messages: Delivered[] }
  | { kind: 'ok' }
  | { kind: 'peeked'; first: bigint; last: bigint; total: bigint; bytes: bigint; more: boolean; messages: PeekedMessage[] }
  | { kind: 'message'; message?: PeekedMessage }
  | { kind: 'deleted'; deleted: bigint; freedBytes: bigint }
  | { kind: 'purged'; deleted: bigint; freedBytes: bigint; more: boolean }
  | { kind: 'requeued'; requeued: bigint; deleted: bigint; skipped: bigint; more: boolean; errors: RequeueError[] };

// --- SQL ---

export type SqlParam =
  | null
  | undefined
  | boolean
  | number
  | bigint
  | string
  | Date
  | Uint8Array
  | unknown[]
  | { [key: string]: unknown };

export type SqlValue = unknown;

/** A canonical ldp SQL scalar type name (aliases are not accepted). */
export type SqlScalarType =
  | 'bool'
  | 'int'
  | 'float'
  | 'decimal'
  | 'text'
  | 'bytes'
  | 'uuid'
  | 'date'
  | 'time'
  | 'timestamp'
  | 'timestamptz'
  | 'interval'
  | 'json';

/**
 * A canonical ldp SQL type: a scalar, a `decimal(precision[, scale])`, or a
 * one-dimensional array such as `text[]` or `int[]`.
 */
export type SqlType =
  | SqlScalarType
  | `decimal(${number})`
  | `decimal(${number},${number})`
  | `${SqlScalarType}[]`;

export interface SqlColumn {
  name: string;
  /** `int`, `text`, `decimal(10,2)`, `timestamptz`, … */
  type: SqlType;
}

export interface SqlResult {
  columns: SqlColumn[];
  rows: SqlValue[][];
  /** The command tag: `select 3`, `insert 1`, … */
  tag: string;
  rowsAffected: number;
  /** Map rows to keyed objects using column names (lazy; zero cost when unused). */
  objects<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T[];
  /** Map the first row to a keyed object using column names, or `null` if empty. */
  first<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T | null;
  /** First cell of the first row, or `undefined` if empty. */
  scalar<T = SqlValue>(): T | undefined;
}

export interface SqlOptions {
  /** Continue the transaction this session id names (from an earlier answer). */
  session?: string;
  /** Start a transaction (`BEGIN`) before executing `sql` and return its session. */
  begin?: boolean;
  /** Allow read-only statements to run on any read replica (voters or async read replicas). */
  stale?: boolean;
  /** Minimum database LSN required on stale reads (read-your-writes). */
  minLsn?: number | bigint;
  /** Optional abort signal (supported by HTTP client). */
  signal?: AbortSignal;
}

export interface SqlAnswer {
  results: SqlResult[];
  /** Set while a transaction is open (after `begin`): pass it back in `session`. */
  session?: string;
  /** Visible copy LSN when the query completed (pass back as `minLsn` on stale reads). */
  lsn?: number;
  /** `rowsAffected` of the first result (or `0` when empty). */
  readonly rowsAffected: number;
  /** Map rows of the first result to keyed objects (or `[]` when empty). */
  objects<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T[];
  /** Map the first row of the first result to a keyed object (or `null` when empty). */
  first<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T | null;
  /** First cell of the first row of the first result (or `undefined` when empty). */
  scalar<T = SqlValue>(): T | undefined;
}

/** Monomorphic `SqlAnswer` implementation keeping convenience accessors on the prototype. */
export class SqlAnswerImpl implements SqlAnswer {
  session?: string;
  lsn?: number;

  constructor(
    public results: SqlResult[],
    session?: string,
    lsn?: number,
  ) {
    if (session !== undefined) this.session = session;
    if (lsn !== undefined) this.lsn = lsn;
  }

  get rowsAffected(): number {
    return this.results[0]?.rowsAffected ?? 0;
  }

  objects<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T[] {
    return this.results[0]?.objects<T>() ?? [];
  }

  first<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T | null {
    return this.results[0]?.first<T>() ?? null;
  }

  scalar<T = SqlValue>(): T | undefined {
    return this.results[0]?.scalar<T>();
  }
}

export function makeSqlAnswer(results: SqlResult[], session?: string, lsn?: number): SqlAnswer {
  return new SqlAnswerImpl(results, session, lsn);
}

/** One batch of rows yielded from a streaming SQL query (`sqlStream`). */
export interface SqlRowBatch {
  /** 0-based statement index in a multi-statement batch. */
  readonly resultIndex: number;
  readonly columns: SqlColumn[];
  readonly rows: SqlValue[][];
  /** The statement's command tag: `select 3`, `insert 1`, … */
  readonly tag: string;
  readonly rowsAffected: number;
  /** Map this batch's rows to keyed objects using column names (lazy; zero cost when unused). */
  objects<T extends Record<string, SqlValue> = Record<string, SqlValue>>(): T[];
}

/**
 * Row-batch stream for a SQL query (`db.sqlStream`, `tx.sqlStream`).
 * Yields complete row batches (~512 KiB per wire frame; oversized single rows
 * arrive as 1-row batches). Breaking out of `for await` or calling `cancel()`
 * sends `T_SQL_CANCEL` so the server stops streaming immediately.
 */
export interface SqlStream extends AsyncIterable<SqlRowBatch> {
  /** Open transaction session id, populated once the stream finishes. */
  readonly session: string | undefined;
  /** Visible copy LSN, populated once the stream finishes. */
  readonly lsn: number | undefined;
  /** Cancel the stream early and ask the server to stop sending chunks. */
  cancel(): void;
}

export type SqlWireAnswer =
  | { ok: true; status: number; session?: string; lsn?: number; results: SqlResult[] }
  | { ok: false; status: number; session?: string; code: string; message: string };

export interface TransactionOptions {
  /** How many times to retry on OCC serialization conflict (`40001`). Default 3. */
  retries?: number;
}

/** Lifecycle state of a SQL transaction's server session. */
export type TxSession =
  | { readonly state: 'idle' }
  | { readonly state: 'starting' }
  | { readonly state: 'open'; readonly id: string }
  | { readonly state: 'closed' };

export interface SqlTransaction<Db extends string = DefaultDatabase> {
  readonly session: TxSession;
  readonly database: Db;
  /** Run raw SQL (text, or bind`…`) inside this transaction returning the full `SqlAnswer`. */
  sql(sql: string | Bound, params?: readonly SqlParam[]): Promise<SqlAnswer>;
  /** Stream row batches from raw SQL inside this transaction. */
  sqlStream(sql: string | Bound, params?: readonly SqlParam[]): SqlStream;
  /** Execute a verified query (`sql(...)` or `.sql` import) inside this transaction and return all typed rows. */
  query<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R[]>;
  /** Stream verified typed row batches inside this transaction. */
  queryStream<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): AsyncIterable<R[]>;
  /** Execute a verified query inside this transaction and return exactly one typed row. */
  queryOne<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R>;
  /** Execute a verified query inside this transaction and return 0 or 1 typed row. */
  queryOptional<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R | null>;
  /** Execute a verified single-column query inside this transaction and return its scalar value. */
  queryScalar<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: [S] extends [never] ? never : TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<S>;
  /** Execute a verified statement inside this transaction and return `rowsAffected`. */
  execute<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<number>;
}

// --- Search ---

/** Generic HTTP-shaped reply used by namespace admin requests (`T_ADMIN_RESP`). */
export interface AdminAnswer {
  status: number;
  body: Uint8Array;
  /** A 2xx status. */
  ok: boolean;
  text(): string;
  json<T = any>(): T;
  jsonl<T = any>(): T[];
}

export type CollationStrength = 'primary' | 'secondary' | 'tertiary' | 'quaternary';

export interface CollationSpec {
  strength?: CollationStrength;
  numeric?: boolean;
}

/** A single-valued search field type (before adding `[]`). */
export type FieldScalarType =
  | 'text'
  | 'keyword'
  | 'int'
  | 'float'
  | 'bool'
  | 'timestamptz'
  | 'geopoint';

/** The embedding sizes a `vector(dims)` field may declare. */
export type FieldVectorDimensions = 128 | 256 | 384 | 512 | 768 | 1024 | 1536 | 2048 | 3072 | 4096;

/**
 * A declared search field type, exactly as the server accepts it: the scalar
 * types, their arrays (for example `keyword[]`), correlated `json[]` objects,
 * and `vector(dims)` with one of the supported dimensions.
 */
export type FieldType =
  | FieldScalarType
  | `${FieldScalarType}[]`
  | 'json[]'
  | `vector(${FieldVectorDimensions})`;

/** Declaration of one indexed field in a collection schema (SQL-aligned types). */
export interface FieldSpec {
  name: string;
  /** A server-accepted field type; completion and typos are checked by TypeScript. */
  type: FieldType;
  required?: boolean;
  facet?: boolean;
  sort?: boolean;
  caseInsensitive?: boolean;
  reference?: string;
  locale?: string;
  collation?: CollationSpec;
  stem?: boolean;
  foldAccents?: boolean;
  /** Sub-fields indexed inside a `json[]` object array. */
  fields?: readonly FieldSpec[];
}

export interface CollectionSpec {
  fields: readonly FieldSpec[];
}

export interface CollectionInfo {
  name: string;
  /** UTC creation timestamp. */
  createdAt: Date;
  fields: FieldSpec[];
  documents: number;
  segments: number;
  indexBytes: number;
  schemaVersion: number;
  reindexing: boolean;
  unfitDocuments: number;
  unfitExample?: string;
}

export interface AppliedCollection {
  applied: ResourceApplied;
  collection: CollectionInfo;
}

export interface FieldChange {
  name: string;
  before: FieldSpec;
  after: FieldSpec;
}

export interface SchemaDiff {
  exists: boolean;
  inSync: boolean;
  schemaVersion: number;
  added: FieldSpec[];
  removed: FieldSpec[];
  changed: FieldChange[];
  unchanged: string[];
  reindexRequired: boolean;
}

export type SearchParam =
  | null
  | undefined
  | boolean
  | number
  | bigint
  | string
  | Date
  | readonly SearchParam[];

export interface VectorQuery {
  field: string;
  values: readonly number[] | Float32Array;
}

export type IncludeSpec =
  | string
  | {
      field: string;
      where?: string | Bound;
      fields?: readonly string[];
    };

export interface JoinSpec {
  collection: string;
  where?: string | Bound;
  fields?: readonly string[];
}

/**
 * Post-page cross-catalog result linking: fetches matching documents from
 * `catalog.collection` for the returned page of hits and embeds them on each hit.
 */
export interface LinkSpec {
  /** Target catalog name in the same namespace. */
  catalog: string;
  /** Target collection name in `catalog`. */
  collection: string;
  /** Field path on each primary hit document holding the linking key (scalar or array). */
  from: string;
  /** Field on the target collection to match against (defaults to `'id'`). */
  to?: string;
  /** Output key embedded on each hit (defaults to `collection`). */
  as?: string;
  /** Optional `where` filter applied to linked documents. */
  where?: string | Bound;
  /** Fields to include from each linked document (empty or `['*']` includes all). */
  fields?: readonly string[];
}

export interface FacetSpec {
  field: string;
  collection?: string;
  selected?: readonly SearchParam[];
  limit?: number;
  prefix?: string;
  returnParent?: boolean;
}

export interface SearchQuery {
  q?: string;
  queryBy?: readonly string[];
  where?: string | Bound;
  params?: readonly SearchParam[];
  sort?: readonly (string | Bound)[];
  vector?: VectorQuery;
  include?: readonly IncludeSpec[];
  exclude?: readonly string[];
  join?: readonly (string | JoinSpec)[];
  link?: readonly LinkSpec[];
  facets?: readonly (string | FacetSpec)[];
  limit?: number;
  offset?: number;
  /** Search the catalog as it was in this snapshot (`catalog.snapshot(…)` sets it). */
  snapshot?: string;
}

export interface MultiSearchItem extends SearchQuery {
  namespace?: string;
  catalog: string;
  collection: string;
}

export interface SearchHit<T = Record<string, unknown>> {
  document: T;
  score?: number;
  vectorDistance?: number;
  geoDistanceMeters?: Record<string, number>;
}

export interface FacetCount {
  value: string | number | boolean;
  count: number;
  selected?: boolean;
  parent?: Record<string, unknown>;
}

export interface FacetStats {
  min: number;
  max: number;
  sum: number;
  avg: number;
}

export interface FacetResult {
  counts: FacetCount[];
  stats?: FacetStats;
}

export interface SearchResult<T = Record<string, unknown>> {
  found: number;
  searchTimeMs: number;
  hits: SearchHit<T>[];
  facets: Record<string, FacetResult>;
}

export interface ImportItemResult {
  ok: boolean;
  id: string;
  error?: string;
}

export interface SearchWireError {
  code: number;
  message: string;
}

export interface DeleteWhereOptions {
  where?: string | Bound;
  params?: readonly SearchParam[];
  q?: string;
  queryBy?: readonly string[];
}

type NoInferInput<T> = [T][T extends unknown ? 0 : never];
type CollectionDocInput<Doc> = Record<string, unknown> extends Doc ? object : Doc;
type CollectionPatchInput<Doc> = Record<string, unknown> extends Doc ? object : Partial<Doc>;

/** Handle to one search catalog in the client's namespace. */
export interface Catalog {
  readonly name: string;
  listCollections(): Promise<CollectionInfo[]>;
  getCollection(name: string): Promise<CollectionInfo | null>;
  ensureCollection(name: string, spec: CollectionSpec): Promise<AppliedCollection>;
  diffSchema(name: string, spec: CollectionSpec): Promise<SchemaDiff>;
  deleteCollection(name: string): Promise<boolean>;
  collection<Doc = Record<string, unknown>>(name: string): Collection<Doc>;
  collection<Def extends CollectionDef<string, any, any>>(def: Def): Collection<Def['_doc']>;
  /**
   * Run `fn` with this catalog's collections as they are now: every search in
   * the snapshot sees the same documents, whatever is written meanwhile. To
   * read a whole collection, page through it by `id` until a page is empty.
   *
   * The snapshot lives in the memory of one node. It ends when `fn` does,
   * after 60 seconds without a search, when that node runs short of memory,
   * and when it restarts. Searches in it then fail with `404`, and the
   * reading starts over in a new one.
   */
  snapshot<T>(fn: (snap: CatalogSnapshot) => Promise<T>): Promise<T>;
}

/** A catalog as it was at one moment ({@link Catalog.snapshot}). */
export interface CatalogSnapshot {
  /** What `SearchQuery.snapshot` takes. */
  readonly id: string;
  /** How long it stays open without a search. */
  readonly idleTimeoutMs: number;
  collection<Doc = Record<string, unknown>>(name: string): Pick<Collection<Doc>, 'catalog' | 'name' | 'search'>;
  collection<Def extends CollectionDef<string, any, any>>(
    def: Def,
  ): Pick<Collection<Def['_doc']>, 'catalog' | 'name' | 'search'>;
}

export interface Collection<Doc = Record<string, unknown>> {
  readonly catalog: string;
  readonly name: string;
  ensure(spec?: CollectionSpec): Promise<AppliedCollection>;
  diffSchema(spec?: CollectionSpec): Promise<SchemaDiff>;
  info(): Promise<CollectionInfo | null>;
  waitReady(opts?: WaitReadyOptions): Promise<CollectionInfo>;
  search<T = Doc>(query?: SearchQuery): Promise<SearchResult<T>>;
  get<T = Doc>(id: string): Promise<T | null>;
  upsert<T = Doc>(doc: Uint8Array | string | CollectionDocInput<NoInferInput<T>>): Promise<T>;
  patch<T = Doc>(id: string, patch: Uint8Array | string | CollectionPatchInput<NoInferInput<T>>): Promise<T>;
  delete(id: string): Promise<boolean>;
  deleteWhere(opts: DeleteWhereOptions): Promise<number>;
  import<T = Doc>(docs: readonly (Uint8Array | string | CollectionDocInput<NoInferInput<T>>)[]): Promise<ImportItemResult[]>;
}

// --- Namespace Resource Management (KV stores, Queues, Databases) ---

export type ResourceApplied = 'created' | 'updated' | 'unchanged';
export type ResourceTier = 'durable' | 'memory';
export type KvStoreWhenFull = 'reject' | 'evict';
export type ReadReplicasSetting = number | 'all';

export interface EnsureKvStoreOptions {
  /** Storage tier (`'durable'` default on create; immutable once created). */
  tier?: ResourceTier;
  /** Node failures to survive (`1` or `2`; default: the namespace's, else `1`). Refused when the eligible nodes cannot hold it. */
  tolerance?: number;
  /** Extra async read replicas (a number or `'all'`; default: the namespace's, else none). Only where nodes are left over. */
  readReplicas?: ReadReplicasSetting;
  /** Default key time-to-live in seconds (`0` disables TTL). */
  ttlSecs?: number;
  /** Size limit in bytes (`0` disables limit). */
  maxBytes?: number;
  /** Behavior when size limit is reached: `'reject'` or `'evict'`. */
  whenFull?: KvStoreWhenFull;
  /**
   * Subject prefix to publish key updates to (`<prefix>.put`, `<prefix>.delete`,
   * `<prefix>.expire`, `<prefix>.evict`). Pass `null` (or `''`) to stop publishing;
   * omit (`undefined`) to leave the existing setting unchanged.
   */
  publishTo?: string | null;
}

export interface KvStoreInfo {
  name: string;
  tier: ResourceTier;
  /** Set on the KV store itself (`null`: inherited). */
  tolerance: number | null;
  /** Set on the KV store itself (`null`: inherited). */
  readReplicas: ReadReplicasSetting | null;
  ttlSecs: number;
  maxBytes: number;
  whenFull: KvStoreWhenFull;
  /** Subject prefix this KV store publishes updates to (`null`: none). */
  publishTo: string | null;
  createdAt: Date;
  createdBy: string;
}

export interface AppliedKvStore {
  applied: ResourceApplied;
  kvStore: KvStoreInfo;
  /** @deprecated The older name of `kvStore`. */
  kv: KvStoreInfo;
}

/** @deprecated The older name of {@link KvStoreWhenFull}. */
export type KvWhenFull = KvStoreWhenFull;
/** @deprecated The older name of {@link EnsureKvStoreOptions}. */
export type EnsureKvOptions = EnsureKvStoreOptions;
/** @deprecated The older name of {@link KvStoreInfo}. */
export type KvInfo = KvStoreInfo;
/** @deprecated The older name of {@link AppliedKvStore}. */
export type AppliedKv = AppliedKvStore;

export interface RateLimit {
  /** Maximum deliveries per `perMs` interval. */
  max: number;
  /** Window duration in milliseconds. */
  perMs: number;
  /** Optional token bucket burst capacity (defaults to `max`). */
  burst?: number;
}

export interface QueueControls {
  paused?: boolean;
  /** Pass `null` to clear an active rate limit. */
  rateLimit?: RateLimit | null;
  /** `0` clears the max in-flight limit. */
  maxInFlight?: number;
}

export interface ConsumerInfo {
  name: string;
  acked: number;
  leased: number;
  lag: number;
  filter: string | null;
  oldestLeased: number | null;
  delayed: number;
  deadLettered: number;
  paused: boolean;
  rateLimit: RateLimit | null;
  maxInFlight: number;
  activeFetchers: number;
  lastActiveAt: Date | null;
}

export type QueueHealth = 'in_sync' | 'catching_up' | 'no_leader' | (string & {});

export interface EnsureQueueOptions {
  /** Subject pattern(s) this queue collects (at least one required). */
  subjects: readonly string[];
  /** Storage tier (`'durable'` default on create; immutable once created). */
  tier?: ResourceTier;
  /** Node failures to survive (`1` or `2`; default: the namespace's, else `1`). Refused when the eligible nodes cannot hold it. */
  tolerance?: number;
  /** Size retention limit in bytes (`0` = unlimited). */
  maxBytes?: number;
  /** Age retention limit in seconds (`0` = unlimited). */
  maxAgeSecs?: number;
  /** Seconds before an unacknowledged message is redelivered (`1..=86400`, default `30`). */
  ackWaitSecs?: number;
  /** Keep only the newest message per subject (immutable once created). */
  latestPerSubject?: boolean;
  /** Maximum deliveries per message per consumer before dead-lettering or dropping (`0` = unlimited). */
  maxDeliveries?: number;
  /** Concrete subject for exhausted messages (`''` or `null` clears it). */
  deadLetterSubject?: string | null;
  /** Pause consumer deliveries on the queue. */
  paused?: boolean;
  /** Optional delivery rate limit (`null` clears it). */
  rateLimit?: RateLimit | null;
  /** Optional cap on unacked in-flight deliveries (`0` = unlimited). */
  maxInFlight?: number;
}

export interface QueueInfo {
  name: string;
  subjects: string[];
  tier: ResourceTier;
  /** Set on the queue itself (`null`: inherited). */
  tolerance: number | null;
  maxBytes: number;
  maxAgeSecs: number;
  ackWaitSecs: number;
  latestPerSubject: boolean;
  /** Maximum deliveries per message per consumer (`0` = unlimited). */
  maxDeliveries: number;
  /** Concrete subject for exhausted messages (`''` = drop on exhaustion). */
  deadLetterSubject: string;
  paused: boolean;
  rateLimit: RateLimit | null;
  maxInFlight: number;
  health: QueueHealth;
  statsAvailable: boolean;
  messages: number;
  bytes: number;
  first: number;
  last: number;
  consumers: ConsumerInfo[];
  createdAt: Date;
  createdBy: string;
}

export interface AppliedQueue {
  applied: ResourceApplied;
  queue: QueueInfo;
}

export interface EnsureDatabaseOptions {
  /** Node failures to survive (`1` or `2`; default: the namespace's, else `1`). Refused when the eligible nodes cannot hold it. */
  tolerance?: number;
  /** Extra non-voting read replicas (a number or `'all'`; default: the namespace's, else none). */
  readReplicas?: ReadReplicasSetting;
  /** Whether this database participates in cluster-wide continuous backups (`undefined`: keep existing or default `true`). */
  backup?: boolean;
}

export interface DatabaseInfo {
  name: string;
  /** Set on the database itself (`null`: inherited). */
  tolerance: number | null;
  /** Set on the database itself (`null`: inherited). */
  readReplicas: ReadReplicasSetting | null;
  /** Whether continuous backups are enabled for this database. */
  backup: boolean;
  views?: boolean;
  createdAt: Date;
  createdBy: string;
}

export interface AppliedDatabase {
  applied: ResourceApplied;
  database: DatabaseInfo;
}

export interface EnsureCatalogOptions {
  /** Node failures to survive (`1` or `2`; default: the namespace's, else `1`). Refused when the eligible nodes cannot hold it. */
  tolerance?: number;
  /** Extra non-voting read replicas (a number or `'all'`; default: the namespace's, else none). */
  readReplicas?: ReadReplicasSetting;
}

export interface CatalogInfo {
  name: string;
  /** Set on the catalog itself (`null`: inherited). */
  tolerance: number | null;
  /** Set on the catalog itself (`null`: inherited). */
  readReplicas: ReadReplicasSetting | null;
  createdAt: Date;
  createdBy: string;
}

export interface AppliedCatalog {
  applied: ResourceApplied;
  catalog: CatalogInfo;
}

// --- Locks ---

export type LockMode = 'read' | 'write';

interface LockCommonOptions {
  /** Milliseconds the lock lasts without renewal (renewed every third of it). Default 15000. */
  leaseMs?: number;
  /** Milliseconds to wait for the lock; 0 (default): only if free now. */
  waitMs?: number;
  /** Shown to operators inspecting locks. */
  owner?: string;
  /** Called once if the lock is lost while held (lease ran out before renewal succeeded). */
  onLost?: () => void;
}

/**
 * How to take a lock. `read` is shared with other readers and takes no `maxWriters`; `write` (the
 * default) is alone, or with up to `maxWriters - 1` other writers (default 1). Every writer of a lock
 * names the same `maxWriters`; one that differs is refused with a `LockError`.
 */
export type LockOptions = LockCommonOptions &
  (
    | { mode: 'read'; maxWriters?: never }
    | { mode?: 'write'; maxWriters?: number }
  );

export interface Lock extends AsyncDisposable {
  readonly name: string;
  /** Fencing token: every grant of this lock name receives a strictly higher one. */
  readonly token: bigint;
  readonly lost: boolean;
  release(): Promise<void>;
}

/** One active holder of a distributed lock returned by `listLocks`. */
export interface LockHolderInfo {
  token: bigint;
  write: boolean;
  owner: string;
  since: Date;
  leaseLeftMs: number;
  /** `0n` for standalone locks; non-zero when held under a lock session. */
  session: bigint;
}

/** A held or waited lock returned by `listLocks`. */
export interface LockInfo {
  name: string;
  holders: LockHolderInfo[];
  waiting: number;
  /** Maximum simultaneous writers; `0` while only readers hold/wait. */
  maxWriters: number;
}

export interface LockSessionOptions {
  /** Shared lease length in ms (default 15_000); renewed every lease/3 in one timer. */
  leaseMs?: number;
  /** Shown to operators inspecting locks acquired through this session. */
  owner?: string;
  /** Called once if the session is lost while open (lease ran out before renewal succeeded). */
  onLost?: () => void;
}

export type SessionLockOptions = {
  /** Milliseconds to wait for the lock; 0 (default): only if free now. */
  waitMs?: number;
  /** Optional per-lock owner override (defaults to the session's owner). */
  owner?: string;
  /** Called once if the parent session is lost while this lock is held. */
  onLost?: () => void;
} & ({ mode: 'read'; maxWriters?: never } | { mode?: 'write'; maxWriters?: number });

export interface LockSession extends AsyncDisposable {
  readonly id: bigint;
  readonly lost: boolean;
  lock(name: string, opts?: SessionLockOptions): Promise<Lock | null>;
  lockWrite(name: string, waitMs?: number): Promise<Lock | null>;
  lockWriters(name: string, maxWriters: number, waitMs?: number): Promise<Lock | null>;
  lockRead(name: string, waitMs?: number): Promise<Lock | null>;
  close(): Promise<void>;
}

/** The acquire op for `opts`: `maxWriters` only goes with write mode (the types forbid it for `read`). */
export function lockAcquireOp(name: string, opts: LockOptions, session = 0n): LockOp {
  const common = {
    op: 'acquire' as const,
    name,
    leaseMs: Math.max(1, Math.min(0xffffffff, Math.round(opts.leaseMs ?? 15_000))),
    waitMs: Math.max(0, Math.min(0xffffffff, Math.round(opts.waitMs ?? 0))),
    owner: opts.owner ?? '',
    session,
  };
  if (opts.mode === 'read') {
    if (opts.maxWriters !== undefined) throw new TypeError('maxWriters is for write locks, not read locks');
    return { ...common, write: false };
  }
  const maxWriters = opts.maxWriters ?? 1;
  if (!Number.isInteger(maxWriters) || maxWriters < 1 || maxWriters > 10_000) {
    throw new RangeError('maxWriters is an integer from 1 to 10000');
  }
  return { ...common, write: true, maxWriters };
}

export type LockOp =
  | ({ op: 'acquire'; name: string; leaseMs: number; waitMs: number; owner: string; session?: bigint } & (
      | { write: false; maxWriters?: never }
      | { write: true; maxWriters: number }
    ))
  | { op: 'renew' | 'release'; name: string; token: bigint }
  | { op: 'openSession'; leaseMs: number; owner: string }
  | { op: 'renewSession' | 'closeSession'; id: bigint }
  | { op: 'list'; prefix: string };

export type LockReply =
  | { kind: 'error'; code: number; message: string }
  | { kind: 'granted'; token: bigint; leaseMs: number }
  | { kind: 'busy' }
  | { kind: 'ok' }
  | { kind: 'session'; id: bigint; leaseMs: number }
  | { kind: 'list'; locks: LockInfo[] };

// --- Delayed messages and schedules ---

/** The longest a message may be delayed: 30 days. */
export const MAX_DELAY_MS = 30 * 24 * 3600 * 1000;
/** Header on a delayed message or schedule tick: UTC RFC 3339 timestamp when due (or legacy ms). */
export const TICK_HEADER = 'ldp-tick';
/** Header on a schedule tick: the schedule's name. */
export const SCHEDULE_HEADER = 'ldp-schedule';

export interface DelayOptions {
  /** Milliseconds from now (ignored with `at`). */
  delayMs?: number;
  /** Publish at this time instead (`Date`, RFC 3339 string, or epoch ms). */
  at?: TimestampInput;
  /** Replaces a delayed message waiting with this id (and is its id when sent). */
  msgId?: string;
  headers?: HeadersInput;
  reply?: string;
  /** Wait for WAL `fdatasync` on every replica before answering. */
  sync?: boolean;
}

export interface DelayedResult {
  /** When it goes out. */
  at: Date;
  /** It replaced a delayed message waiting with its id. */
  replaced: boolean;
}

export type TimerOp =
  | {
      op: 'delay';
      subject: string;
      reply: string;
      msgId: string;
      headers: Headers;
      payload: Uint8Array | string;
      delayMs: number;
      at: Date | null;
      sync: boolean;
    }
  | { op: 'cancel'; msgId: string };

export type TimerReply =
  | { kind: 'error'; code: number; message: string }
  | { kind: 'delayed'; at: Date; replaced: boolean }
  | { kind: 'cancelled'; found: boolean };

/** What a schedule does with ticks it could not fire on time. */
export type ScheduleMissed = 'skip' | 'latest' | 'all';

/** A schedule's settings: give `everyMs` or `cron`. */
export interface ScheduleSpec {
  subject: string;
  everyMs?: number;
  /** Cron expression (5 fields, or 6 with seconds first; `@daily`, …). */
  cron?: string;
  /** IANA time zone for `cron` (default UTC). */
  timezone?: string;
  /** Default `'skip'`: a late tick fires only within a tenth of the interval (at most 30 s). */
  missed?: ScheduleMissed;
  headers?: HeadersInput;
  payload?: Uint8Array | string;
  /** Unset keeps what it was (a new schedule runs). */
  paused?: boolean;
}

export interface ScheduleInfo {
  name: string;
  subject: string;
  /** 0 for a cron schedule. */
  everyMs: number;
  cron: string;
  timezone: string;
  missed: ScheduleMissed;
  paused: boolean;
  /** When it fires next, or null. */
  nextAt: Date | null;
  fired: number;
  missedTicks: number;
  lastFiredAt: Date | null;
  lastError: string | null;
  createdAt: Date;
  createdBy: string;
}

export interface AppliedSchedule {
  applied: ResourceApplied;
  schedule: ScheduleInfo;
}

// --- Wire Frame Union (for standalone `decode`) ---

export type Frame =
  | ({ type: 'connected' } & ConnectedInfo)
  | { type: 'msg'; sid: number; subject: string; reply?: string; headers: Headers; payload: Uint8Array }
  | { type: 'nodes'; nodes: NodeAddr[] }
  | { type: 'routes'; epoch: bigint; routes: Route[] }
  | { type: 'err'; code: number; message: string }
  | { type: 'kv'; id: number; reply: KvReply }
  | { type: 'queue'; id: number; reply: QueueReply }
  | { type: 'search'; id: number; body: Uint8Array }
  | { type: 'search_chunk'; id: number; flags: number; body: Uint8Array }
  | { type: 'admin'; id: number; status: number; body: Uint8Array }
  | { type: 'lock'; id: number; reply: LockReply }
  | { type: 'timer'; id: number; reply: TimerReply }
  | { type: 'sql'; id: number; status: number; body: Uint8Array }
  | { type: 'sql_chunk'; id: number; kind: number; body: Uint8Array }
  | { type: 'ping' }
  | { type: 'pong' }
  | { type: 'trace'; traceparent: string; tracestate: string };

// --- HTTP Client Options & Types ---

export interface HttpOptions {
  /** One or more data-port base URLs (e.g. `'http://127.0.0.1:7422'` or `['http://n1:7422', 'http://n2:7422']`). */
  endpoints: string | string[];
  namespace: string;
  /** API token (`ldp_…`). */
  token: string;
  /** Optional default SQL database for typed `client.query*()` and `client.transaction(fn)` calls. */
  database?: string;
  /** Default runtime representation for SQL `int` columns (`'number' | 'bigint' | 'string'`, default `'number'`). */
  intMode?: IntMode;
  /** Default per-request timeout in ms (optional). */
  timeoutMs?: number;
  /** Custom `fetch` implementation (defaults to `Bun.FetchSession` on Bun 1.4+, or `globalThis.fetch` in browsers). */
  fetch?: typeof globalThis.fetch;
  /** Extra options passed to `new Bun.FetchSession(...)` on Bun 1.4+ (for example `{ tls, proxy }`). Ignored in browsers. */
  sessionOptions?: Record<string, unknown>;
  /**
   * Optional OpenTelemetry tracer (e.g. `trace.getTracer('my-app')` from `@opentelemetry/api`).
   * When set, emits `CLIENT` spans and sends W3C `traceparent` / `tracestate` HTTP headers.
   * Zero overhead when omitted.
   */
  tracer?: OtelTracer;
  /**
   * Whether to attach raw SQL query text as `db.query.text` on OpenTelemetry spans.
   * Defaults to `false`.
   */
  recordSqlText?: boolean;
}

export interface HttpIngestResult {
  ok: boolean;
  reached: number;
  stored: number;
}

export interface HttpReply {
  headers: Headers;
  payload: Uint8Array;
  text(): string;
  json<T = unknown>(): T;
  header(name: string): string | undefined;
  headersOf(name: string): string[];
  readonly contentType: string | undefined;
}

// --- SQL Outbox & Sync Introspection / Wait Types ---

export interface OutboxLaneStatus {
  kind: string;
  target: string;
  targetDb?: string;
  targetSync?: string;
  inFlight: number;
  retrying: number;
  pending: boolean;
  waitingS: number;
  delivered: number;
  dropped: number;
  lastLsn: number;
  lastRemoteLsn?: number;
  lastError: string;
  lastDropError: string;
}

export interface OutboxDrop {
  lsn: number;
  lane: string;
  docId?: string;
  error: string;
  at: Date;
}

export interface OutboxStatus {
  database: string;
  lsn: number;
  pending: number;
  waiting: number;
  waitingS: number;
  oldestPendingLsn?: number;
  scannedLsn: number;
  drainedLsn: number;
  dropped: number;
  error?: string;
  dropError?: string;
  lanes: OutboxLaneStatus[];
  recentDrops: OutboxDrop[];
}

export interface WaitOutboxOptions {
  lsn?: number | bigint;
  target?: string;
  follow?: boolean;
  timeoutMs?: number;
}

export interface FollowedOutboxResult {
  database: string;
  reached: boolean;
  timedOut: boolean;
  lsn: number;
  targetLsn: number;
  drainedLsn: number;
  pending: number;
  dropped: number;
  error?: string;
}

export interface WaitOutboxResult {
  reached: boolean;
  timedOut: boolean;
  lsn: number;
  targetLsn: number;
  drainedLsn: number;
  pending: number;
  dropped: number;
  error?: string;
  followed: FollowedOutboxResult[];
}

export interface WaitSyncOptions {
  lsn?: number | bigint;
  follow?: boolean;
  timeoutMs?: number;
}

export interface SyncDep {
  table: string;
  via: string;
}

export interface SyncColumn {
  name: string;
  type: string;
  nullable: boolean;
  typeOverride?: string;
}

export interface SyncTargetStatus {
  exists: boolean;
  health: string;
  documents: number;
  schemaVersion: number;
  reindexing: boolean;
  unfitDocuments: number;
}

export interface SyncDiagnostic {
  level: 'warning' | 'error' | string;
  code: string;
  field?: string;
  message: string;
}

export interface SyncStatus {
  name: string;
  targetKind: string;
  target: string;
  catalog?: string;
  collection?: string;
  rootTable: string;
  alias: string;
  filter?: string;
  deps: SyncDep[];
  columns: SyncColumn[];
  trackedRoots: number;
  trackedDocuments: number;
  lane?: OutboxLaneStatus;
  targetStatus?: SyncTargetStatus;
  diagnostics: SyncDiagnostic[];
  ok: boolean;
}

export interface SyncsStatus {
  database: string;
  lsn: number;
  syncs: SyncStatus[];
}

export interface WaitReadyOptions {
  timeoutMs?: number;
  pollIntervalMs?: number;
}

// --- SQL migrations (`migrate.ts`) ---

export interface LoadedMigration {
  readonly id: string;
  readonly checksum: string;
  readonly upSql: string;
  readonly downSql: string;
  readonly upTransactional: boolean;
  readonly downTransactional: boolean;
  readonly downDestructive: boolean;
  readonly downDestructiveReason?: string;
}

export interface MigrateOptions {
  /** Directory containing paired `.up.sql` / `.down.sql` files. */
  dir?: string;
  /** Pre-loaded migrations (alternative to `dir`). */
  migrations?: readonly LoadedMigration[];
  /**
   * Migration scope within the target database (default `'default'`).
   * Allows multiple independent migration streams (for example `'service'` and
   * `'management'`) to share the same database without colliding.
   */
  scope?: string;
  /** How long (ms) to wait for the distributed lock `migrations/<db>` (default `30000`). */
  lockWaitMs?: number;
  /** Lease duration (ms) for the distributed lock, renewed in the background (default `15000`). */
  lockLeaseMs?: number;
  /** Diagnostic owner tag on the distributed lock (default `'ldp-migrate'`). */
  lockOwner?: string;
}

export interface MigrateDownOptions extends MigrateOptions {
  /** Number of latest applied migrations to revert (default `1` unless `to` or `all` is set). */
  steps?: number;
  /** Revert all applied migrations strictly newer than this ID (keeping `to` applied). */
  to?: string;
  /** Revert every applied migration. */
  all?: boolean;
  /**
   * Whether destructive `down` migrations are allowed to execute (default `false`, fail-closed).
   * Pass `allowDestructiveDown: !isProduction` when calling from dev tooling.
   * When `false`, throws `MigrationError('destructive_down')` before executing any step.
   * When `true`, logs a warning and runs the rollback.
   */
  allowDestructiveDown?: boolean;
  /** Optional hook called whenever a destructive `down` runs under `allowDestructiveDown: true`. */
  onWarning?: (message: string, info: { id: string; reason?: string }) => void;
}

export interface AppliedMigration {
  id: string;
  checksum: string;
  durationMs: number;
}

export interface MigrateReport {
  applied: AppliedMigration[];
  alreadyApplied: number;
}

export interface RevertedMigration {
  id: string;
  destructive: boolean;
  durationMs: number;
}

export interface MigrateDownReport {
  reverted: RevertedMigration[];
}

export type MigrationState = 'applied' | 'pending' | 'modified' | 'missing';

export interface MigrationStatus {
  id: string;
  checksum: string;
  state: MigrationState;
  destructiveDown: boolean;
  appliedAt?: string;
  durationMs?: number;
}
