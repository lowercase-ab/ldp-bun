// Bun-native binary wire codec for ldp (VERSION = 16).
// Reference: `ldp/crates/client/src/proto.rs` and `sqlwire.rs`.
//
// Optimizations for Bun 1.4+:
// - Uses `Buffer.allocUnsafe` + native `read*BE`/`write*BE` and `utf8Write`/`utf8Slice`
//   (zero `DataView` or `TextEncoder`/`TextDecoder` allocations on hot paths).
// - `FrameWriter` encodes frames directly into a connection's reusable staging buffer,
//   encoding string keys/values/subjects directly into wire bytes without intermediate
//   `Uint8Array` copies.
// - `FrameReader` slices complete frames in-place from incoming `Buffer` chunks with
//   zero allocations or copies on the common path.
// - Direct slice decoders decode `KV_RESP`, `Q_RESP`, `SQL_RESP`, `SQL_CHUNK`,
//   `SEARCH_RESP`, `LOCK_RESP`, and `MSG` straight out of the incoming socket chunk
//   without constructing intermediate `Frame` wrapper objects or copying SQL response bodies.

import {
  type Auth,
  type ConnectedInfo,
  type Delivered,
  EMPTY_BYTES,
  FEATURES,
  type Frame,
  type Headers,
  type KvBatchItem,
  type KvBatchWrite,
  type KvEntry,
  type KvOp,
  type KvReply,
  type LockHolderInfo,
  type LockInfo,
  type LockOp,
  type LockReply,
  MAX_HEADERS,
  MIN_VERSION,
  type NodeAddr,
  OP_SYNC,
  type PeekedMessage,
  type QueueOp,
  type QueueReply,
  type RequeueError,
  type Role,
  type Route,
  SQL_ANSWER_FLAG_LSN,
  SQL_CHUNK_END,
  SQL_CHUNK_ERR,
  SQL_CHUNK_RESULT_HEAD,
  SQL_CHUNK_ROW_PART,
  SQL_CHUNK_ROWS,
  SQL_FLAG_BEGIN,
  SQL_FLAG_MIN_LSN,
  SQL_FLAG_SESSION,
  SQL_FLAG_STALE,
  SQL_ROW_PART_FINAL,
  type SqlColumn,
  type SqlParam,
  type SqlResult,
  type SqlRowBatch,
  type SqlValue,
  type SqlWireAnswer,
  T_ADMIN_REQ,
  T_ADMIN_RESP,
  T_CONNECT,
  T_CONNECTED,
  T_ERR,
  T_KV_REQ,
  T_KV_RESP,
  T_LOCK_REQ,
  T_LOCK_RESP,
  T_MSG,
  T_TIMER_REQ,
  T_TIMER_RESP,
  type TimerOp,
  type TimerReply,
  T_NODES,
  T_PING,
  T_PONG,
  T_PUB,
  T_Q_REQ,
  T_Q_RESP,
  T_ROUTES,
  T_SEARCH_CHUNK,
  T_SEARCH_REQ,
  T_SEARCH_RESP,
  T_SQL_CANCEL,
  T_SQL_CHUNK,
  T_SQL_REQ,
  T_SQL_RESP,
  T_SUB,
  T_TRACE,
  T_UNSUB,
  V_ARRAY,
  V_BYTES,
  V_DATE,
  V_FALSE,
  V_FLOAT,
  V_INT,
  V_JSON,
  V_NULL,
  V_TEXT,
  V_TIMESTAMP,
  V_TIMESTAMPTZ,
  V_TRUE,
  VERSION,
  VERSION_TIMESTAMPS_US,
  findHeader,
  normalizeHeaders,
} from './types.ts';

const ROLES: readonly Role[] = ['read_only', 'read_write', 'admin'];
const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;
const SAFE_INT_MIN = -9007199254740991n;
const SAFE_INT_MAX = 9007199254740991n;
const MAX_ARRAY_DEPTH = 16;
const SHRINK_THRESHOLD = 1024 * 1024;
const DEFAULT_WRITER_CAP = 64 * 1024;

const DATE_CACHE_SIZE = 4096;
const DATE_CACHE_MASK = DATE_CACHE_SIZE - 1;
let dateCacheKey: Int32Array | null = null;
let dateCacheVal: Array<string | undefined> | null = null;

/** Format days since 1970-01-01 as `YYYY-MM-DD` (exact mirror of `sqlwire::write_date`). */
function formatDateDays(days: number): string {
  if (dateCacheKey === null) {
    dateCacheKey = new Int32Array(DATE_CACHE_SIZE);
    dateCacheVal = new Array<string | undefined>(DATE_CACHE_SIZE);
  }
  const slot = days & DATE_CACHE_MASK;
  if (dateCacheKey[slot] === days) {
    const cached = dateCacheVal![slot];
    if (cached !== undefined) return cached;
  }

  const z = days + 719468;
  const era = Math.floor(z / 146097);
  const doe = z - era * 146097; // [0, 146096]
  const yoe = ((doe - ((doe / 1460) | 0) + ((doe / 36524) | 0) - ((doe / 146096) | 0)) / 365) | 0; // [0, 399]
  let y = yoe + era * 400;
  const doy = doe - (365 * yoe + (yoe >> 2) - ((yoe / 100) | 0)); // [0, 365]
  const mp = ((5 * doy + 2) / 153) | 0; // [0, 11]
  const d = doy - (((153 * mp + 2) / 5) | 0) + 1; // [1, 31]
  const m = mp < 10 ? mp + 3 : mp - 9; // [1, 12]
  if (m <= 2) y += 1;

  let formatted: string;
  if (y >= 0 && y <= 9999) {
    formatted = String.fromCharCode(
      48 + ((y / 1000) | 0),
      48 + (((y / 100) | 0) % 10),
      48 + (((y / 10) | 0) % 10),
      48 + (y % 10),
      45,
      48 + ((m / 10) | 0),
      48 + (m % 10),
      45,
      48 + ((d / 10) | 0),
      48 + (d % 10),
    );
  } else {
    const ms = m < 10 ? `0${m}` : String(m);
    const ds = d < 10 ? `0${d}` : String(d);
    formatted = `${y}-${ms}-${ds}`;
  }

  dateCacheKey[slot] = days;
  dateCacheVal![slot] = formatted;
  return formatted;
}

/** Copy `[start, end)` from a `Buffer` into an owned standalone `Uint8Array` using `Bun.allocUnsafe`. */
function copyBytes(src: Buffer, start: number, end: number): Uint8Array {
  const n = end - start;
  if (n <= 0) return EMPTY_BYTES;
  const out = Bun.allocUnsafe(n);
  src.copy(out, 0, start, end);
  return out;
}

/** Bun `Buffer` with native zero-dispatch UTF-8 intrinsics (`utf8Write`/`utf8Slice`). */
interface FastBuffer extends Buffer {
  utf8Write(str: string, offset: number): number;
  utf8Slice(start: number, end: number): string;
}

/** Decode UTF-8 bytes from a `Uint8Array` (works for both `Buffer` and plain `Uint8Array`). */
export function decodeUtf8(bytes: Uint8Array): string {
  if (bytes.length === 0) return '';
  if (Buffer.isBuffer(bytes)) return (bytes as FastBuffer).utf8Slice(0, bytes.length);
  return (Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength) as FastBuffer).utf8Slice(0, bytes.byteLength);
}

/** Monomorphic `SqlResult` implementation keeping `objects()` on the prototype (zero per-result closure). */
export class SqlResultImpl implements SqlResult {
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

export class SqlRowBatchImpl implements SqlRowBatch {
  constructor(
    readonly resultIndex: number,
    readonly columns: SqlColumn[],
    readonly rows: SqlValue[][],
    readonly tag: string,
    readonly rowsAffected: number,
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
}

/**
 * Reusable growable binary encoder backed by `Buffer.allocUnsafe`.
 * Owned by each TCP connection to coalesce frames directly into one send buffer
 * with zero per-frame allocations on the hot path.
 */
export class FrameWriter {
  buf: FastBuffer;
  len = 0;
  private readonly baseCap: number;

  constructor(initialCapacity = DEFAULT_WRITER_CAP) {
    this.baseCap = initialCapacity;
    this.buf = Buffer.allocUnsafe(initialCapacity) as FastBuffer;
  }

  ensure(extra: number): void {
    const needed = this.len + extra;
    if (needed <= this.buf.length) return;
    let next = this.buf.length * 2;
    while (next < needed) next *= 2;
    const grown = Buffer.allocUnsafe(next) as FastBuffer;
    this.buf.copy(grown, 0, 0, this.len);
    this.buf = grown;
  }

  /** Reserve 4-byte BE frame length prefix; pass the returned offset to `endFrame`. */
  beginFrame(): number {
    this.ensure(4);
    this.len += 4;
    return this.len;
  }

  /** Backfill frame length prefix written by `beginFrame`. Returns body byte length. */
  endFrame(bodyStart: number): number {
    const bodyLen = this.len - bodyStart;
    this.buf.writeUInt32BE(bodyLen, bodyStart - 4);
    return bodyLen;
  }

  /** Roll back to a saved offset if encoding threw mid-frame. */
  truncate(mark: number): void {
    this.len = mark;
  }

  /** Clear after flushing to the socket; shrink if the buffer grew past 1 MiB. */
  reset(): void {
    this.len = 0;
    if (this.buf.length > SHRINK_THRESHOLD) {
      this.buf = Buffer.allocUnsafe(this.baseCap) as FastBuffer;
    }
  }

  /** Copy `[start, end)` into a standalone `Buffer` (used on socket backpressure or standalone encode). */
  copyRange(start: number, end: number): Buffer {
    const n = end - start;
    const out = Buffer.allocUnsafe(n);
    this.buf.copy(out, 0, start, end);
    return out;
  }

  u8(v: number): this {
    this.ensure(1);
    this.buf[this.len++] = v;
    return this;
  }

  u16(v: number): this {
    this.ensure(2);
    this.buf.writeUInt16BE(v, this.len);
    this.len += 2;
    return this;
  }

  u32(v: number): this {
    this.ensure(4);
    this.buf.writeUInt32BE(v, this.len);
    this.len += 4;
    return this;
  }

  i32(v: number): this {
    this.ensure(4);
    this.buf.writeInt32BE(v, this.len);
    this.len += 4;
    return this;
  }

  /** Unsigned LEB128 `u32` (1 byte for `< 128`, at most 5 bytes). */
  varuint(v: number): this {
    let n = v >>> 0;
    if (n < 0x80) {
      this.ensure(1);
      this.buf[this.len++] = n;
      return this;
    }
    this.ensure(5);
    let at = this.len;
    while (n >= 0x80) {
      this.buf[at++] = (n & 0x7f) | 0x80;
      n >>>= 7;
    }
    this.buf[at++] = n;
    this.len = at;
    return this;
  }

  u64(v: bigint): this {
    this.ensure(8);
    this.buf.writeBigUInt64BE(v, this.len);
    this.len += 8;
    return this;
  }

  i64(v: bigint): this {
    this.ensure(8);
    this.buf.writeBigInt64BE(v, this.len);
    this.len += 8;
    return this;
  }

  f64(v: number): this {
    this.ensure(8);
    this.buf.writeDoubleBE(v, this.len);
    this.len += 8;
    return this;
  }

  /** `u16 length | UTF-8 bytes`. Encodes directly into `buf` without intermediate `Uint8Array`. */
  str(s: string): this {
    if (s.length === 0) {
      this.u16(0);
      return this;
    }
    if (s.length > 0xffff) throw new RangeError('string too long for a frame');
    const maxBytes = s.length < 1024 ? s.length * 3 : Buffer.byteLength(s, 'utf8');
    if (maxBytes > 0xffff && Buffer.byteLength(s, 'utf8') > 0xffff) {
      throw new RangeError('string too long for a frame');
    }
    this.ensure(2 + maxBytes);
    const written = this.buf.utf8Write(s, this.len + 2);
    if (written > 0xffff) throw new RangeError('string too long for a frame');
    this.buf.writeUInt16BE(written, this.len);
    this.len += 2 + written;
    return this;
  }

  /** `u32 length | UTF-8 bytes`. */
  lstr(s: string): this {
    if (s.length === 0) {
      this.u32(0);
      return this;
    }
    const maxBytes = s.length < 1024 ? s.length * 3 : Buffer.byteLength(s, 'utf8');
    this.ensure(4 + maxBytes);
    const written = this.buf.utf8Write(s, this.len + 4);
    this.buf.writeUInt32BE(written, this.len);
    this.len += 4 + written;
    return this;
  }

  /** `varuint length | UTF-8 bytes` (single-pass 1-byte varint fast path for short strings). */
  vstr(s: string): this {
    if (s.length === 0) {
      this.ensure(1);
      this.buf[this.len++] = 0;
      return this;
    }
    if (s.length <= 42) {
      this.ensure(1 + s.length * 3);
      const written = this.buf.utf8Write(s, this.len + 1);
      this.buf[this.len] = written;
      this.len += 1 + written;
      return this;
    }
    const byteLen = Buffer.byteLength(s, 'utf8');
    this.varuint(byteLen);
    this.ensure(byteLen);
    this.buf.utf8Write(s, this.len);
    this.len += byteLen;
    return this;
  }

  /** `varuint length | raw bytes`. */
  vbytes(bytes: Uint8Array): this {
    return this.varuint(bytes.length).raw(bytes);
  }

  /** Raw bytes (no length prefix). */
  raw(bytes: Uint8Array): this {
    const n = bytes.length;
    if (n === 0) return this;
    this.ensure(n);
    this.buf.set(bytes, this.len);
    this.len += n;
    return this;
  }

  /** Raw UTF-8 bytes of `string` or `Uint8Array` (no length prefix). Returns byte length written. */
  rawData(data: Uint8Array | string): number {
    if (typeof data === 'string') {
      if (data.length === 0) return 0;
      const maxBytes = data.length < 1024 ? data.length * 3 : Buffer.byteLength(data, 'utf8');
      this.ensure(maxBytes);
      const written = this.buf.utf8Write(data, this.len);
      this.len += written;
      return written;
    }
    const n = data.length;
    if (n === 0) return 0;
    this.ensure(n);
    this.buf.set(data, this.len);
    this.len += n;
    return n;
  }

  /** `u16 length | bytes` (for keys & scan bounds); accepts `string` or `Uint8Array` directly. */
  shortData(data: Uint8Array | string): this {
    if (typeof data === 'string') {
      return this.str(data);
    }
    if (data.length > 0xffff) throw new RangeError('key too long for a frame');
    return this.u16(data.length).raw(data);
  }

  /** `u32 length | bytes` (for KV values, payloads, search/SQL bodies); accepts `string` or `Uint8Array`. */
  lbytesData(data: Uint8Array | string): number {
    if (typeof data === 'string') {
      if (data.length === 0) {
        this.u32(0);
        return 0;
      }
      const maxBytes = data.length < 1024 ? data.length * 3 : Buffer.byteLength(data, 'utf8');
      this.ensure(4 + maxBytes);
      const written = this.buf.utf8Write(data, this.len + 4);
      this.buf.writeUInt32BE(written, this.len);
      this.len += 4 + written;
      return written;
    }
    this.u32(data.length).raw(data);
    return data.length;
  }

  headers(headers: Headers): this {
    const n = headers.length;
    if (n > 0xffff) throw new RangeError('too many headers');
    this.u16(n);
    for (let i = 0; i < n; i++) {
      const pair = headers[i]!;
      this.str(pair[0]).str(pair[1]);
    }
    return this;
  }

  expect(expect?: bigint): this {
    if (expect === undefined) {
      this.ensure(9);
      this.buf[this.len++] = 0;
      this.buf.writeBigUInt64BE(0n, this.len);
      this.len += 8;
    } else {
      this.ensure(9);
      this.buf[this.len++] = 1;
      this.buf.writeBigUInt64BE(expect, this.len);
      this.len += 8;
    }
    return this;
  }

  ttl(ttl?: number): this {
    if (ttl === undefined) {
      this.ensure(5);
      this.buf[this.len++] = 0;
      this.buf.writeUInt32BE(0, this.len);
      this.len += 4;
    } else {
      this.ensure(5);
      this.buf[this.len++] = 1;
      this.buf.writeUInt32BE(ttl >>> 0, this.len);
      this.len += 4;
    }
    return this;
  }

  startLen32(): number {
    this.ensure(4);
    this.len += 4;
    return this.len;
  }

  endLen32(start: number): this {
    this.buf.writeUInt32BE(this.len - start, start - 4);
    return this;
  }

  sqlParam(v: SqlParam, index: number, depth = 0): this {
    if (v === null || v === undefined) {
      this.u8(V_NULL);
    } else if (typeof v === 'boolean') {
      this.u8(v ? V_TRUE : V_FALSE);
    } else if (typeof v === 'number') {
      if (Number.isSafeInteger(v)) {
        this.u8(V_INT).i64(BigInt(v));
      } else {
        this.u8(V_FLOAT).f64(v);
      }
    } else if (typeof v === 'bigint') {
      if (v < I64_MIN || v > I64_MAX) {
        throw new RangeError(`parameter $${index + 1} does not fit in 64 bits`);
      }
      this.u8(V_INT).i64(v);
    } else if (typeof v === 'string') {
      this.u8(V_TEXT).vstr(v);
    } else if (v instanceof Date) {
      const ms = v.getTime();
      if (!Number.isFinite(ms)) {
        throw new RangeError(`parameter $${index + 1}: invalid Date`);
      }
      this.u8(V_TIMESTAMPTZ).i64(BigInt(ms) * 1000n);
    } else if (v instanceof Uint8Array) {
      this.u8(V_BYTES).vbytes(v);
    } else if (Array.isArray(v)) {
      if (depth >= MAX_ARRAY_DEPTH) {
        throw new RangeError(`parameter $${index + 1}: array nesting too deep`);
      }
      this.u8(V_ARRAY).varuint(v.length);
      for (let i = 0; i < v.length; i++) {
        this.sqlParam(v[i] as SqlParam, index, depth + 1);
      }
    } else if (typeof v === 'object') {
      this.u8(V_JSON).vstr(stringifySqlJson(v));
    } else {
      throw new TypeError(`parameter $${index + 1}: a ${typeof v} cannot be sent`);
    }
    return this;
  }
}

function stringifySqlJson(v: unknown): string {
  try {
    return JSON.stringify(v);
  } catch (e) {
    if (!(e instanceof TypeError)) throw e;
    return stringifyWithBigInt(v);
  }
}

function stringifyWithBigInt(v: unknown): string {
  if (v === null || v === undefined) return 'null';
  if (typeof v === 'bigint') return v.toString();
  if (typeof v === 'boolean' || typeof v === 'number' || typeof v === 'string') return JSON.stringify(v);
  if (v instanceof Date) return JSON.stringify(v.toISOString());
  if (v instanceof Uint8Array) {
    let hex = '\\x';
    for (let i = 0; i < v.length; i++) {
      hex += v[i]!.toString(16).padStart(2, '0');
    }
    return JSON.stringify(hex);
  }
  if (Array.isArray(v)) {
    let out = '[';
    for (let i = 0; i < v.length; i++) {
      if (i > 0) out += ',';
      out += stringifyWithBigInt(v[i]);
    }
    return `${out}]`;
  }
  if (typeof v === 'object') {
    let out = '{';
    let first = true;
    for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
      if (val === undefined) continue;
      if (!first) out += ',';
      first = false;
      out += `${JSON.stringify(k)}:${stringifyWithBigInt(val)}`;
    }
    return `${out}}`;
  }
  return 'null';
}

// --- Direct-into-FrameWriter hot-path encoders (zero intermediate buffer allocations) ---

export function writeConnect(
  w: FrameWriter,
  namespace: string,
  auth: Auth,
  clientName: string,
  minVersion = MIN_VERSION,
  maxVersion = VERSION,
  features = FEATURES,
): number {
  const start = w.beginFrame();
  w.u8(T_CONNECT).u16(minVersion).u16(maxVersion).u64(features).str(namespace);
  if ('token' in auth) {
    w.u8(1).str(auth.token);
  } else {
    w.u8(2).str(auth.user).str(auth.password);
  }
  w.str(clientName);
  return w.endFrame(start);
}

export function writePub(
  w: FrameWriter,
  subject: string,
  payload: Uint8Array | string,
  headers: Headers = [],
  reply = '',
): number {
  if (headers.length > 0xffff) throw new RangeError('too many headers');
  const start = w.beginFrame();
  w.u8(T_PUB).str(subject).str(reply).headers(headers);
  w.rawData(payload);
  return w.endFrame(start);
}

export function writeSub(w: FrameWriter, sid: number, pattern: string): number {
  const start = w.beginFrame();
  w.u8(T_SUB).u32(sid).str(pattern);
  return w.endFrame(start);
}

export function writeUnsub(w: FrameWriter, sid: number): number {
  const start = w.beginFrame();
  w.u8(T_UNSUB).u32(sid);
  return w.endFrame(start);
}

export function writePing(w: FrameWriter): number {
  w.ensure(5);
  w.buf.writeUInt32BE(1, w.len);
  w.buf[w.len + 4] = T_PING;
  w.len += 5;
  return 1;
}

export function writePong(w: FrameWriter): number {
  w.ensure(5);
  w.buf.writeUInt32BE(1, w.len);
  w.buf[w.len + 4] = T_PONG;
  w.len += 5;
  return 1;
}

export function writeTrace(w: FrameWriter, traceparent: string, tracestate = ''): number {
  const start = w.beginFrame();
  w.u8(T_TRACE).str(traceparent).str(tracestate);
  return w.endFrame(start);
}

export function writeKvGet(w: FrameWriter, id: number, kv: string, key: Uint8Array | string, stale = false): number {
  const start = w.beginFrame();
  w.u8(T_KV_REQ).u32(id).str(kv).u8(stale ? 7 : 1).shortData(key);
  return w.endFrame(start);
}

export function writeKvPut(
  w: FrameWriter,
  id: number,
  kv: string,
  key: Uint8Array | string,
  value: Uint8Array | string,
  headers: Headers = [],
  expect?: bigint,
  ttl?: number,
  sync = false,
): number {
  const start = w.beginFrame();
  w.u8(T_KV_REQ)
    .u32(id)
    .str(kv)
    .u8(sync ? 2 | OP_SYNC : 2)
    .shortData(key)
    .expect(expect)
    .ttl(ttl)
    .headers(headers);
  w.lbytesData(value);
  return w.endFrame(start);
}

export function writeKvDelete(
  w: FrameWriter,
  id: number,
  kv: string,
  key: Uint8Array | string,
  expect?: bigint,
  sync = false,
): number {
  const start = w.beginFrame();
  w.u8(T_KV_REQ)
    .u32(id)
    .str(kv)
    .u8(sync ? 3 | OP_SYNC : 3)
    .shortData(key)
    .expect(expect);
  return w.endFrame(start);
}

export function writeKvScan(
  w: FrameWriter,
  id: number,
  kv: string,
  startKey: Uint8Array | string,
  endKey: Uint8Array | string,
  limit: number,
  stale = false,
): number {
  const start = w.beginFrame();
  w.u8(T_KV_REQ)
    .u32(id)
    .str(kv)
    .u8(stale ? 8 : 5)
    .shortData(startKey)
    .shortData(endKey)
    .u32(limit >>> 0);
  return w.endFrame(start);
}

export interface WireKvBatchItem {
  kv: string;
  key: Uint8Array | string;
  value?: Uint8Array | string | null;
  headers?: Headers;
  expect?: bigint;
  ttlSecs?: number;
}

export function writeKvBatch(
  w: FrameWriter,
  id: number,
  kv: string,
  items: readonly (KvBatchItem | WireKvBatchItem)[],
  sync = false,
): number {
  if (items.length > 0xffff) throw new RangeError('too many batch items');
  const start = w.beginFrame();
  w.u8(T_KV_REQ)
    .u32(id)
    .str(kv)
    .u8(sync ? 6 | OP_SYNC : 6)
    .u16(items.length);
  for (let i = 0; i < items.length; i++) {
    const item = items[i]!;
    w.str(item.kv).shortData(item.key);
    const isDelete = item.value === undefined || item.value === null;
    w.u8(isDelete ? 1 : 0).expect(item.expect).ttl(item.ttlSecs);
    if (isDelete) {
      w.u16(0).u32(0);
    } else {
      w.headers(normalizeHeaders(item.headers));
      w.lbytesData(item.value!);
    }
  }
  return w.endFrame(start);
}

export function writeKvIncr(
  w: FrameWriter,
  id: number,
  kv: string,
  key: Uint8Array | string,
  delta: bigint,
  ttl?: number,
  sync = false,
): number {
  const start = w.beginFrame();
  w.u8(T_KV_REQ)
    .u32(id)
    .str(kv)
    .u8(sync ? 9 | OP_SYNC : 9)
    .shortData(key)
    .i64(delta)
    .ttl(ttl);
  return w.endFrame(start);
}

export function writeKvOp(w: FrameWriter, id: number, kv: string, op: KvOp): number {
  switch (op.op) {
    case 'get':
      return writeKvGet(w, id, kv, op.key, op.stale);
    case 'put':
      return writeKvPut(w, id, kv, op.key, op.value, op.headers, op.expect, op.ttl, op.sync);
    case 'delete':
      return writeKvDelete(w, id, kv, op.key, op.expect, op.sync);
    case 'scan':
      return writeKvScan(w, id, kv, op.start, op.end, op.limit, op.stale);
    case 'batch':
      return writeKvBatch(w, id, kv, op.items, op.sync);
    case 'incr':
      return writeKvIncr(w, id, kv, op.key, op.delta, op.ttl, op.sync);
  }
}

export function writeQueuePublish(
  w: FrameWriter,
  id: number,
  subject: string,
  payload: Uint8Array | string,
  headers: Headers = [],
  reply = '',
  msgId = '',
  sync = false,
): number {
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .u16(0) // empty queue name
    .u8(sync ? 1 | OP_SYNC : 1)
    .str(subject)
    .str(reply)
    .str(msgId)
    .headers(headers);
  w.lbytesData(payload);
  return w.endFrame(start);
}

export function writeQueueFetch(
  w: FrameWriter,
  id: number,
  queue: string,
  consumer: string,
  max: number,
  waitMs: number,
  fromNew = false,
  filter = '',
): number {
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .str(queue)
    .u8(2)
    .str(consumer)
    .u16(max)
    .u32(waitMs >>> 0)
    .u8(fromNew ? 1 : 0)
    .str(filter);
  return w.endFrame(start);
}

export function writeQueueAck(
  w: FrameWriter,
  id: number,
  queue: string,
  consumer: string,
  seqs: readonly bigint[],
  sync = false,
): number {
  if (seqs.length > 0xffff) throw new RangeError('too many ack sequences');
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .str(queue)
    .u8(sync ? 3 | OP_SYNC : 3)
    .str(consumer)
    .u16(seqs.length);
  for (let i = 0; i < seqs.length; i++) w.u64(seqs[i]!);
  return w.endFrame(start);
}

export function writeQueueNack(
  w: FrameWriter,
  id: number,
  queue: string,
  consumer: string,
  seqs: readonly bigint[],
  delayMs = 0,
): number {
  if (seqs.length > 0xffff) throw new RangeError('too many nack sequences');
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .str(queue)
    .u8(4)
    .str(consumer)
    .u32(delayMs >>> 0)
    .u16(seqs.length);
  for (let i = 0; i < seqs.length; i++) w.u64(seqs[i]!);
  return w.endFrame(start);
}

export function writeQueueExtend(
  w: FrameWriter,
  id: number,
  queue: string,
  consumer: string,
  seqs: readonly bigint[],
  extendMs = 0,
): number {
  if (seqs.length > 0xffff) throw new RangeError('too many extend sequences');
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .str(queue)
    .u8(5)
    .str(consumer)
    .u32(extendMs >>> 0)
    .u16(seqs.length);
  for (let i = 0; i < seqs.length; i++) w.u64(seqs[i]!);
  return w.endFrame(start);
}

export function writeQueuePeek(
  w: FrameWriter,
  id: number,
  queue: string,
  after: bigint,
  before: bigint,
  limit: number,
  subjectFilter: string,
  newestFirst: boolean,
  includePayload: boolean,
): number {
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .str(queue)
    .u8(6)
    .u64(after)
    .u64(before)
    .u32(limit >>> 0)
    .str(subjectFilter)
    .u8(newestFirst ? 1 : 0)
    .u8(includePayload ? 1 : 0);
  return w.endFrame(start);
}

export function writeQueueGet(w: FrameWriter, id: number, queue: string, seq: bigint): number {
  const start = w.beginFrame();
  w.u8(T_Q_REQ).u32(id).str(queue).u8(7).u64(seq);
  return w.endFrame(start);
}

export function writeQueueDelete(w: FrameWriter, id: number, queue: string, seqs: readonly bigint[]): number {
  if (seqs.length > 0xffff) throw new RangeError('too many delete sequences');
  const start = w.beginFrame();
  w.u8(T_Q_REQ).u32(id).str(queue).u8(8).u16(seqs.length);
  for (let i = 0; i < seqs.length; i++) w.u64(seqs[i]!);
  return w.endFrame(start);
}

export function writeQueuePurge(
  w: FrameWriter,
  id: number,
  queue: string,
  beforeSeq: bigint,
  subjectFilter: string,
  limit: number,
): number {
  const start = w.beginFrame();
  w.u8(T_Q_REQ)
    .u32(id)
    .str(queue)
    .u8(9)
    .u64(beforeSeq)
    .str(subjectFilter)
    .u32(limit >>> 0);
  return w.endFrame(start);
}

export function writeQueueRequeue(
  w: FrameWriter,
  id: number,
  queue: string,
  seqs: readonly bigint[],
  all: boolean,
  limit: number,
  subjectFilter: string,
  targetQueue: string,
  targetSubject: string,
  keep: boolean,
): number {
  if (seqs.length > 0xffff) throw new RangeError('too many requeue sequences');
  const start = w.beginFrame();
  w.u8(T_Q_REQ).u32(id).str(queue).u8(10).u16(seqs.length);
  for (let i = 0; i < seqs.length; i++) w.u64(seqs[i]!);
  w.u8(all ? 1 : 0)
    .u32(limit >>> 0)
    .str(subjectFilter)
    .str(targetQueue)
    .str(targetSubject)
    .u8(keep ? 1 : 0);
  return w.endFrame(start);
}

export function writeQueueOp(w: FrameWriter, id: number, queue: string, op: QueueOp): number {
  switch (op.op) {
    case 'publish':
      return writeQueuePublish(w, id, op.subject, op.payload, op.headers, op.reply ?? '', op.msgId ?? '', op.sync);
    case 'fetch':
      return writeQueueFetch(w, id, queue, op.consumer, op.max, op.waitMs, op.fromNew, op.filter ?? '');
    case 'ack':
      return writeQueueAck(w, id, queue, op.consumer, op.seqs, op.sync);
    case 'nack':
      return writeQueueNack(w, id, queue, op.consumer, op.seqs, op.delayMs);
    case 'extend':
      return writeQueueExtend(w, id, queue, op.consumer, op.seqs, op.extendMs);
    case 'peek':
      return writeQueuePeek(
        w,
        id,
        queue,
        op.after,
        op.before,
        op.limit,
        op.subjectFilter,
        op.newestFirst,
        op.includePayload,
      );
    case 'get':
      return writeQueueGet(w, id, queue, op.seq);
    case 'delete':
      return writeQueueDelete(w, id, queue, op.seqs);
    case 'purge':
      return writeQueuePurge(w, id, queue, op.beforeSeq, op.subjectFilter, op.limit);
    case 'requeue':
      return writeQueueRequeue(
        w,
        id,
        queue,
        op.seqs,
        op.all,
        op.limit,
        op.subjectFilter,
        op.targetQueue,
        op.targetSubject,
        op.keep,
      );
  }
}

export function writeSearch(
  w: FrameWriter,
  id: number,
  body: Uint8Array,
): number {
  const start = w.beginFrame();
  w.u8(T_SEARCH_REQ).u32(id).raw(body);
  return w.endFrame(start);
}

export function writeAdmin(
  w: FrameWriter,
  id: number,
  method: string,
  path: string,
  body: Uint8Array | string = EMPTY_BYTES,
): number {
  const start = w.beginFrame();
  w.u8(T_ADMIN_REQ).u32(id).str(method).str(path);
  w.lbytesData(body);
  return w.endFrame(start);
}

export function writeSql(
  w: FrameWriter,
  id: number,
  database: string,
  sql: string,
  params: readonly SqlParam[] = [],
  session?: string,
  stale = false,
  minLsn?: number | bigint,
  begin = false,
): number {
  const hasMinLsn = minLsn !== undefined;
  const start = w.beginFrame();
  w.u8(T_SQL_REQ).u32(id).str(database);
  const body = w.startLen32();
  const flags =
    (session ? SQL_FLAG_SESSION : 0) |
    (stale ? SQL_FLAG_STALE : 0) |
    (hasMinLsn ? SQL_FLAG_MIN_LSN : 0) |
    (begin ? SQL_FLAG_BEGIN : 0);
  w.u8(flags);
  if (session) w.lstr(session);
  if (hasMinLsn) w.u64(BigInt(minLsn));
  w.lstr(sql).u32(params.length);
  for (let i = 0; i < params.length; i++) {
    w.sqlParam(params[i], i);
  }
  w.endLen32(body);
  return w.endFrame(start);
}

/** Write a `SQL_CANCEL` frame hinting the server to stop streaming chunks for `id`. */
export function writeSqlCancel(w: FrameWriter, id: number): number {
  const start = w.beginFrame();
  w.u8(T_SQL_CANCEL).u32(id);
  return w.endFrame(start);
}

export function writeLock(w: FrameWriter, id: number, op: LockOp): number {
  const start = w.beginFrame();
  w.u8(T_LOCK_REQ).u32(id);
  if (op.op === 'acquire') {
    w.u8(1)
      .str(op.name)
      .u8(op.write ? 2 : 1);
    if (op.write) w.u32(op.maxWriters >>> 0);
    w.u32(op.leaseMs >>> 0)
      .u32(op.waitMs >>> 0)
      .str(op.owner)
      .u64(op.session ?? 0n);
  } else if (op.op === 'renew' || op.op === 'release') {
    w.u8(op.op === 'renew' ? 2 : 3)
      .str(op.name)
      .u64(op.token);
  } else if (op.op === 'openSession') {
    w.u8(4)
      .u32(op.leaseMs >>> 0)
      .str(op.owner);
  } else if (op.op === 'renewSession') {
    w.u8(5).u64(op.id);
  } else if (op.op === 'closeSession') {
    w.u8(6).u64(op.id);
  } else if (op.op === 'list') {
    w.u8(7).str(op.prefix);
  }
  return w.endFrame(start);
}

export function writeTimer(w: FrameWriter, id: number, op: TimerOp, protoVersion = VERSION): number {
  const start = w.beginFrame();
  w.u8(T_TIMER_REQ).u32(id);
  if (op.op === 'delay') {
    w.u8(op.sync ? 1 | OP_SYNC : 1)
      .str(op.subject)
      .str(op.reply)
      .str(op.msgId)
      .headers(op.headers);
    w.lbytesData(op.payload);
    w.u64(BigInt(Math.max(0, Math.floor(op.delayMs))));
    let rawAt = 0n;
    if (op.at !== null) {
      const ms = Math.trunc(op.at.getTime());
      if (protoVersion >= VERSION_TIMESTAMPS_US) {
        const us = BigInt(ms) * 1000n;
        rawAt = us === 0n ? 1n : BigInt.asUintN(64, us);
      } else {
        rawAt = BigInt(Math.max(1, ms));
      }
    }
    w.u64(rawAt);
  } else {
    w.u8(2).str(op.msgId);
  }
  return w.endFrame(start);
}

// --- Standalone encoders (return owned `Buffer` / `Uint8Array`) ---

const SCRATCH_WRITER = new FrameWriter(4096);

function finishScratch(): Buffer {
  const out = SCRATCH_WRITER.copyRange(0, SCRATCH_WRITER.len);
  SCRATCH_WRITER.reset();
  return out;
}

export function encodeConnect(
  namespace: string,
  auth: Auth,
  clientName: string,
  minVersion = MIN_VERSION,
  maxVersion = VERSION,
  features = FEATURES,
): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeConnect(SCRATCH_WRITER, namespace, auth, clientName, minVersion, maxVersion, features);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodePub(subject: string, payload: Uint8Array | string, headers: Headers = [], reply = ''): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writePub(SCRATCH_WRITER, subject, payload, headers, reply);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeSub(sid: number, pattern: string): Buffer {
  SCRATCH_WRITER.len = 0;
  writeSub(SCRATCH_WRITER, sid, pattern);
  return finishScratch();
}

export function encodeUnsub(sid: number): Buffer {
  SCRATCH_WRITER.len = 0;
  writeUnsub(SCRATCH_WRITER, sid);
  return finishScratch();
}

export function encodeTrace(traceparent: string, tracestate = ''): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeTrace(SCRATCH_WRITER, traceparent, tracestate);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeKv(id: number, kv: string, op: KvOp): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeKvOp(SCRATCH_WRITER, id, kv, op);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeQueue(id: number, queue: string, op: QueueOp): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeQueueOp(SCRATCH_WRITER, id, queue, op);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeSearch(id: number, body: Uint8Array): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeSearch(SCRATCH_WRITER, id, body);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeAdmin(id: number, method: string, path: string, body: Uint8Array | string): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeAdmin(SCRATCH_WRITER, id, method, path, body);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeSql(
  id: number,
  database: string,
  sql: string,
  params: readonly SqlParam[] = [],
  session?: string,
  stale = false,
  minLsn?: number | bigint,
  begin = false,
): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeSql(SCRATCH_WRITER, id, database, sql, params, session, stale, minLsn, begin);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeSqlCancel(id: number): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeSqlCancel(SCRATCH_WRITER, id);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeLock(id: number, op: LockOp): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeLock(SCRATCH_WRITER, id, op);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export function encodeTimer(id: number, op: TimerOp, protoVersion = VERSION): Buffer {
  SCRATCH_WRITER.len = 0;
  try {
    writeTimer(SCRATCH_WRITER, id, op, protoVersion);
    return finishScratch();
  } catch (e) {
    SCRATCH_WRITER.reset();
    throw e;
  }
}

export const PING: Buffer = Buffer.from([0, 0, 0, 1, T_PING]);
export const PONG: Buffer = Buffer.from([0, 0, 0, 1, T_PONG]);

/** Zero-alloc KV entry decoded straight from the wire: converts `_timeMs` into `Date` lazily on first `.time` access. */
export class DecodedKvEntry implements KvEntry {
  readonly version: bigint;
  /** @internal */
  readonly _timeMs: number;
  readonly headers: Headers;
  readonly value: Uint8Array;
  private _timeDate?: Date;

  constructor(version: bigint, timeMs: number, headers: Headers, value: Uint8Array) {
    this.version = version;
    this._timeMs = timeMs;
    this.headers = headers;
    this.value = value;
  }

  get time(): Date {
    return (this._timeDate ??= new Date(this._timeMs));
  }

  static {
    const desc = Object.getOwnPropertyDescriptor(DecodedKvEntry.prototype, 'time');
    if (desc) Object.defineProperty(DecodedKvEntry.prototype, 'time', { ...desc, enumerable: true });
  }
}

/** Zero-alloc queue message decoded straight from the wire: converts `_timeMs` into `Date` lazily on first `.time` access. */
export class DecodedDelivered implements Delivered {
  readonly seq: bigint;
  /** @internal */
  readonly _timeMs: number;
  readonly deliveries: number;
  readonly subject: string;
  readonly reply?: string;
  readonly headers: Headers;
  readonly payload: Uint8Array;
  private _timeDate?: Date;

  constructor(
    seq: bigint,
    timeMs: number,
    deliveries: number,
    subject: string,
    reply: string | undefined,
    headers: Headers,
    payload: Uint8Array,
  ) {
    this.seq = seq;
    this._timeMs = timeMs;
    this.deliveries = deliveries;
    this.subject = subject;
    if (reply !== undefined) this.reply = reply;
    this.headers = headers;
    this.payload = payload;
  }

  get time(): Date {
    return (this._timeDate ??= new Date(this._timeMs));
  }

  static {
    const desc = Object.getOwnPropertyDescriptor(DecodedDelivered.prototype, 'time');
    if (desc) Object.defineProperty(DecodedDelivered.prototype, 'time', { ...desc, enumerable: true });
  }
}

// --- Zero-copy `Buffer` slice reader ---

class SliceReader {
  buf: FastBuffer = PING as FastBuffer;
  at = 0;
  end = 0;

  reset(buf: Buffer, start: number, end: number): this {
    this.buf = buf as FastBuffer;
    this.at = start;
    this.end = end;
    return this;
  }

  private need(n: number): void {
    if (this.at + n > this.end) throw new Error('truncated frame');
  }

  u8(): number {
    this.need(1);
    return this.buf[this.at++]!;
  }

  u16(): number {
    this.need(2);
    const v = this.buf.readUInt16BE(this.at);
    this.at += 2;
    return v;
  }

  u32(): number {
    this.need(4);
    const v = this.buf.readUInt32BE(this.at);
    this.at += 4;
    return v;
  }

  i32(): number {
    this.need(4);
    const v = this.buf.readInt32BE(this.at);
    this.at += 4;
    return v;
  }

  /** Unsigned LEB128 `u32`. */
  varuint(): number {
    const first = this.u8();
    if (first < 0x80) return first;
    let val = first & 0x7f;
    let shift = 7;
    for (;;) {
      const byte = this.u8();
      if (shift === 28 && byte > 0x0f) throw new Error('varint overflow');
      val |= (byte & 0x7f) << shift;
      if (byte < 0x80) return val >>> 0;
      shift += 7;
    }
  }

  u64(): bigint {
    this.need(8);
    const v = this.buf.readBigUInt64BE(this.at);
    this.at += 8;
    return v;
  }

  i64(): bigint {
    this.need(8);
    const v = this.buf.readBigInt64BE(this.at);
    this.at += 8;
    return v;
  }

  /** Decode a BE `i64` microsecond timestamp straight into a JS `Date` (zero BigInt on 1685..2255). */
  timestampDate(): Date {
    this.need(8);
    const hi = this.buf.readInt32BE(this.at);
    const lo = this.buf.readUInt32BE(this.at + 4);
    this.at += 8;
    if (hi >= -2097151 && hi <= 2097151) {
      return new Date(Math.floor((hi * 4294967296 + lo) / 1000));
    }
    const us = (BigInt(hi) << 32n) | BigInt(lo);
    const ms = us >= 0n ? Number(us / 1000n) : Number((us - 999n) / 1000n);
    return new Date(ms);
  }

  /**
   * Decode a versioned wire timestamp directly into JS epoch milliseconds without allocating a `Date`.
   * On `>= v21`, reads signed `i64` microseconds; on `< v21`, reads unsigned legacy `u64`
   * (`legacyIsMs = false` seconds or `legacyIsMs = true` ms, auto-scaling transition `>= 1e14` µs).
   */
  timestampMs(protoVersion = VERSION, legacyIsMs = false): number {
    this.need(8);
    if (protoVersion >= VERSION_TIMESTAMPS_US) {
      const hi = this.buf.readInt32BE(this.at);
      const lo = this.buf.readUInt32BE(this.at + 4);
      this.at += 8;
      if (hi >= -2097151 && hi <= 2097151) {
        return Math.floor((hi * 4294967296 + lo) / 1000);
      }
      const us = (BigInt(hi) << 32n) | BigInt(lo);
      return us >= 0n ? Number(us / 1000n) : Number((us - 999n) / 1000n);
    }
    const hi = this.buf.readUInt32BE(this.at);
    const lo = this.buf.readUInt32BE(this.at + 4);
    this.at += 8;
    if (hi <= 0x1fffff) {
      const raw = hi * 4294967296 + lo;
      if (raw >= 100_000_000_000_000) return Math.floor(raw / 1000);
      return legacyIsMs ? raw : raw * 1000;
    }
    const raw = (BigInt(hi) << 32n) | BigInt(lo);
    if (raw >= 100_000_000_000_000n) return Number(raw / 1000n);
    return Number(legacyIsMs ? raw : raw * 1000n);
  }

  /** Decode a versioned wire timestamp into a `Date`. */
  timestampDateVersion(protoVersion = VERSION, legacyIsMs = false): Date {
    return new Date(this.timestampMs(protoVersion, legacyIsMs));
  }

  f64(): number {
    this.need(8);
    const v = this.buf.readDoubleBE(this.at);
    this.at += 8;
    return v;
  }

  str(): string {
    const n = this.u16();
    if (n === 0) return '';
    this.need(n);
    const s = this.buf.utf8Slice(this.at, this.at + n);
    this.at += n;
    return s;
  }

  lstr(): string {
    const n = this.u32();
    if (n === 0) return '';
    this.need(n);
    const s = this.buf.utf8Slice(this.at, this.at + n);
    this.at += n;
    return s;
  }

  vstr(): string {
    const n = this.varuint();
    if (n === 0) return '';
    this.need(n);
    const s = this.buf.utf8Slice(this.at, this.at + n);
    this.at += n;
    return s;
  }

  shortBytes(): Uint8Array {
    const n = this.u16();
    this.need(n);
    const out = copyBytes(this.buf, this.at, this.at + n);
    this.at += n;
    return out;
  }

  lbytes(): Uint8Array {
    const n = this.u32();
    this.need(n);
    const out = copyBytes(this.buf, this.at, this.at + n);
    this.at += n;
    return out;
  }

  vbytes(): Uint8Array {
    const n = this.varuint();
    this.need(n);
    const out = copyBytes(this.buf, this.at, this.at + n);
    this.at += n;
    return out;
  }

  rest(): Uint8Array {
    const out = copyBytes(this.buf, this.at, this.end);
    this.at = this.end;
    return out;
  }

  count(min: number): number {
    const n = this.u32();
    if (n * (min > 1 ? min : 1) > this.end - this.at) {
      throw new Error('count larger than the frame');
    }
    return n;
  }

  count16(min: number): number {
    const n = this.u16();
    if (n * (min > 1 ? min : 1) > this.end - this.at) {
      throw new Error('truncated frame');
    }
    return n;
  }

  headers(): Headers {
    const n = this.u16();
    if (n === 0) return [];
    if (n > MAX_HEADERS) throw new Error('too many headers');
    const out: Headers = new Array(n);
    for (let i = 0; i < n; i++) out[i] = [this.str(), this.str()];
    return out;
  }

  nodes(): NodeAddr[] {
    const n = this.count16(7);
    if (n === 0) return [];
    const out: NodeAddr[] = new Array(n);
    for (let i = 0; i < n; i++) {
      const name = this.str();
      const k = this.u8();
      const addrs: string[] = new Array(k);
      for (let j = 0; j < k; j++) addrs[j] = this.str();
      out[i] = { name, addrs, roles: this.u8() };
    }
    return out;
  }

  kvEntry(protoVersion = VERSION): KvEntry {
    return new DecodedKvEntry(
      this.u64(),
      this.timestampMs(protoVersion, false),
      this.headers(),
      this.lbytes(),
    );
  }

  sqlValue(depth = 0): SqlValue {
    switch (this.u8()) {
      case V_NULL:
        return null;
      case V_FALSE:
        return false;
      case V_TRUE:
        return true;
      case V_INT: {
        const v = this.i64();
        return v >= SAFE_INT_MIN && v <= SAFE_INT_MAX ? Number(v) : v;
      }
      case V_FLOAT:
        return this.f64();
      case V_TEXT:
        return this.vstr();
      case V_BYTES:
        return this.vbytes();
      case V_JSON:
        return JSON.parse(this.vstr());
      case V_DATE:
        return formatDateDays(this.i32());
      case V_TIMESTAMP:
      case V_TIMESTAMPTZ:
        return this.timestampDate();
      case V_ARRAY: {
        if (depth >= MAX_ARRAY_DEPTH) throw new Error('array nesting too deep');
        const n = this.varuint();
        if (n > this.end - this.at) throw new Error('count larger than the frame');
        const arr: SqlValue[] = new Array(n);
        for (let i = 0; i < n; i++) arr[i] = this.sqlValue(depth + 1);
        return arr;
      }
      default:
        throw new Error('unknown SQL value kind');
    }
  }
}

// Reusable reader for synchronous internal frame decoding (zero allocations per frame).
const SHARED_READER = new SliceReader();

function asBuffer(bytes: Uint8Array): Buffer {
  return Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

// --- Direct hot-path slice decoders (called straight from socket `data` loop) ---

export function decodeConnectedSlice(buf: Buffer, bodyStart: number, bodyEnd: number): ConnectedInfo {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const version = r.u16();
  const features = r.u64();
  const cluster = r.str();
  const node = r.str();
  const role = ROLES[r.u8() - 1];
  if (!role) throw new Error('unknown role');
  const maxPayload = r.u32();
  const nodes = r.nodes();
  const activeFormat = r.end - r.at >= 4 ? r.u32() : 0;
  return { version, features, cluster, node, role, maxPayload, nodes, activeFormat };
}

export function decodeNodesSlice(buf: Buffer, bodyStart: number, bodyEnd: number): NodeAddr[] {
  return SHARED_READER.reset(buf, bodyStart, bodyEnd).nodes();
}

export function decodeRoutesSlice(buf: Buffer, bodyStart: number, bodyEnd: number): { epoch: bigint; routes: Route[] } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const epoch = r.u64();
  const count = r.count16(7);
  const routes: Route[] = new Array(count);
  for (let i = 0; i < count; i++) {
    const component = r.u8();
    const name = r.str();
    const leader = r.str();
    const rcount = r.count16(2);
    const readers: string[] = new Array(rcount);
    for (let k = 0; k < rcount; k++) readers[k] = r.str();
    routes[i] = { component, name, leader, readers };
  }
  return { epoch, routes };
}

export function decodeErrSlice(buf: Buffer, bodyStart: number, bodyEnd: number): { code: number; message: string } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  return { code: r.u16(), message: r.str() };
}

export function decodeMsgSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
): { sid: number; subject: string; reply?: string; headers: Headers; payload: Uint8Array } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const sid = r.u32();
  const subject = r.str();
  const reply = r.str();
  const headers = r.headers();
  const payload = r.rest();
  return reply ? { sid, subject, reply, headers, payload } : { sid, subject, headers, payload };
}

export function decodeKvRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
  protoVersion = VERSION,
): { id: number; reply: KvReply } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const id = r.u32();
  const kind = r.u8();
  let reply: KvReply;
  if (kind === 0) {
    reply = { kind: 'error', code: r.u8(), message: r.str() };
  } else if (kind === 1) {
    reply = { kind: 'value', entry: r.u8() !== 0 ? r.kvEntry(protoVersion) : null };
  } else if (kind === 2) {
    reply = { kind: 'version', version: r.u64() };
  } else if (kind === 3) {
    const n = r.count16(8);
    const versions: bigint[] = new Array(n);
    for (let i = 0; i < n; i++) versions[i] = r.u64();
    reply = { kind: 'versions', versions };
  } else if (kind === 5) {
    const more = r.u8() !== 0;
    const n = r.count(24);
    const items: Array<{ key: Uint8Array; entry: KvEntry }> = new Array(n);
    for (let i = 0; i < n; i++) items[i] = { key: r.shortBytes(), entry: r.kvEntry(protoVersion) };
    reply = { kind: 'entries', items, more };
  } else if (kind === 6) {
    reply = { kind: 'incr', value: r.i64(), version: r.u64() };
  } else {
    throw new Error('unknown kv reply');
  }
  return { id, reply };
}

export function decodeQueueRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
  protoVersion = VERSION,
): { id: number; reply: QueueReply } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const id = r.u32();
  const kind = r.u8();
  let reply: QueueReply;
  if (kind === 0) {
    reply = { kind: 'error', code: r.u8(), message: r.str() };
  } else if (kind === 1) {
    reply = { kind: 'stored', queues: r.u16(), reached: r.u32() };
  } else if (kind === 2) {
    const hasMissed = r.u8() !== 0;
    const from = r.u64();
    const to = r.u64();
    const n = r.count16(28);
    const messages: Delivered[] = new Array(n);
    for (let i = 0; i < n; i++) {
      const seq = r.u64();
      const timeMs = r.timestampMs(protoVersion, false);
      const deliveries = r.u32();
      const subject = r.str();
      const replyTo = r.str();
      const headers = r.headers();
      const payload = r.lbytes();
      messages[i] = new DecodedDelivered(seq, timeMs, deliveries, subject, replyTo || undefined, headers, payload);
    }
    reply = hasMissed ? { kind: 'messages', missed: [from, to], messages } : { kind: 'messages', messages };
  } else if (kind === 3) {
    reply = { kind: 'ok' };
  } else if (kind === 4) {
    const first = r.u64();
    const last = r.u64();
    const total = r.u64();
    const bytes = r.u64();
    const more = r.u8() !== 0;
    const n = r.count16(24);
    const messages: PeekedMessage[] = new Array(n);
    for (let i = 0; i < n; i++) messages[i] = readPeekedMessage(r, protoVersion);
    reply = { kind: 'peeked', first, last, total, bytes, more, messages };
  } else if (kind === 5) {
    const present = r.u8() !== 0;
    reply = { kind: 'message', message: present ? readPeekedMessage(r, protoVersion) : undefined };
  } else if (kind === 6) {
    reply = { kind: 'deleted', deleted: r.u64(), freedBytes: r.u64() };
  } else if (kind === 7) {
    reply = { kind: 'purged', deleted: r.u64(), freedBytes: r.u64(), more: r.u8() !== 0 };
  } else if (kind === 8) {
    const requeued = r.u64();
    const deleted = r.u64();
    const skipped = r.u64();
    const more = r.u8() !== 0;
    const n = r.count16(10);
    const errors: RequeueError[] = new Array(n);
    for (let i = 0; i < n; i++) errors[i] = { seq: r.u64(), error: r.str() };
    reply = { kind: 'requeued', requeued, deleted, skipped, more, errors };
  } else {
    throw new Error('unknown queue reply');
  }
  return { id, reply };
}

function readPeekedMessage(r: SliceReader, protoVersion: number): PeekedMessage {
  const seq = r.u64();
  const time = r.timestampDateVersion(protoVersion, false);
  const subject = r.str();
  const replyTo = r.str();
  const msgId = r.str();
  const headers = r.headers();
  const payload = r.lbytes();
  const msg: PeekedMessage = { seq, time, subject, msgId, headers, payload };
  if (replyTo) msg.reply = replyTo;
  return msg;
}

export function decodeLockRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
  protoVersion = VERSION,
): { id: number; reply: LockReply } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const id = r.u32();
  const kind = r.u8();
  let reply: LockReply;
  if (kind === 0) {
    reply = { kind: 'error', code: r.u8(), message: r.str() };
  } else if (kind === 1) {
    reply = { kind: 'granted', token: r.u64(), leaseMs: r.u32() };
  } else if (kind === 2) {
    reply = { kind: 'busy' };
  } else if (kind === 3) {
    reply = { kind: 'ok' };
  } else if (kind === 4) {
    reply = { kind: 'session', id: r.u64(), leaseMs: r.u32() };
  } else if (kind === 5) {
    const count = r.u32();
    const locks: LockInfo[] = new Array(count);
    for (let i = 0; i < count; i++) {
      const name = r.str();
      const waiting = r.u32();
      const maxWriters = r.u32();
      const holderCount = r.u16();
      const holders: LockHolderInfo[] = new Array(holderCount);
      for (let j = 0; j < holderCount; j++) {
        holders[j] = {
          token: r.u64(),
          write: r.u8() !== 0,
          owner: r.str(),
          since: r.timestampDateVersion(protoVersion, true),
          leaseLeftMs: Number(r.u64()),
          session: r.u64(),
        };
      }
      locks[i] = { name, holders, waiting, maxWriters };
    }
    reply = { kind: 'list', locks };
  } else {
    throw new Error('unknown lock reply');
  }
  return { id, reply };
}

export function decodeTimerRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
  protoVersion = VERSION,
): { id: number; reply: TimerReply } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const id = r.u32();
  const kind = r.u8();
  let reply: TimerReply;
  if (kind === 0) {
    reply = { kind: 'error', code: r.u8(), message: r.str() };
  } else if (kind === 1) {
    reply = { kind: 'delayed', at: r.timestampDateVersion(protoVersion, true), replaced: r.u8() !== 0 };
  } else if (kind === 2) {
    reply = { kind: 'cancelled', found: r.u8() !== 0 };
  } else {
    throw new Error('unknown timer reply');
  }
  return { id, reply };
}

export function decodeAdminRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
): { id: number; status: number; body: Uint8Array } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  return { id: r.u32(), status: r.u16(), body: r.lbytes() };
}

export function decodeSearchRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
): { id: number; body: Uint8Array } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  return { id: r.u32(), body: r.rest() };
}

/** Borrow `(id, bodyView)` from a `T_SEARCH_RESP` frame without copying `bodyView` (caller must decode synchronously). */
export function borrowSearchRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
): { id: number; body: Uint8Array } {
  if (bodyEnd - bodyStart < 4) throw new Error('truncated frame');
  return { id: buf.readUInt32BE(bodyStart), body: buf.subarray(bodyStart + 4, bodyEnd) };
}

export function decodeSearchChunkSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
): { id: number; flags: number; body: Uint8Array } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  return { id: r.u32(), flags: r.u8(), body: r.rest() };
}

function decodeSqlAnswerFromReader(r: SliceReader, status: number): SqlWireAnswer {
  if (status < 200 || status >= 300) {
    const code = r.lstr();
    const message = r.lstr();
    const s = r.u8() & 1 ? r.lstr() : undefined;
    return s === undefined ? { ok: false, status, code, message } : { ok: false, status, session: s, code, message };
  }
  const flags = r.u8();
  const s = flags & 1 ? r.lstr() : undefined;
  const lsn = flags & SQL_ANSWER_FLAG_LSN ? Number(r.u64()) : undefined;
  const n = r.count(17);
  const results: SqlResult[] = new Array(n);
  for (let i = 0; i < n; i++) {
    const tag = r.lstr();
    const rowsAffected = Number(r.u64());
    const ncols = r.count(8);
    const columns: SqlColumn[] = new Array(ncols);
    for (let c = 0; c < ncols; c++) {
      columns[c] = { name: r.lstr(), type: r.lstr() as SqlColumn['type'] };
    }
    const nrows = r.count(ncols);
    const rows: SqlValue[][] = new Array(nrows);
    for (let k = 0; k < nrows; k++) {
      const row: SqlValue[] = new Array(ncols);
      for (let c = 0; c < ncols; c++) row[c] = r.sqlValue();
      rows[k] = row;
    }
    results[i] = new SqlResultImpl(columns, rows, tag, rowsAffected);
  }
  const out: { ok: true; status: number; session?: string; lsn?: number; results: SqlResult[] } = {
    ok: true,
    status,
    results,
  };
  if (s !== undefined) out.session = s;
  if (lsn !== undefined) out.lsn = lsn;
  return out;
}

/** Decode a `SQL_RESP` frame directly from the incoming socket slice without copying the body blob. */
export function decodeSqlRespSlice(
  buf: Buffer,
  bodyStart: number,
  bodyEnd: number,
): { id: number; answer: SqlWireAnswer } {
  const r = SHARED_READER.reset(buf, bodyStart, bodyEnd);
  const id = r.u32();
  const status = r.u16();
  const bodyLen = r.u32();
  if (r.at + bodyLen > bodyEnd) throw new Error('truncated frame');
  const innerEnd = r.at + bodyLen;
  r.end = innerEnd;
  const answer = decodeSqlAnswerFromReader(r, status);
  return { id, answer };
}

/** Decode a standalone `SQL_RESP` body from its status and bytes. */
export function decodeSqlAnswer(status: number, body: Uint8Array): SqlWireAnswer {
  const b = asBuffer(body);
  const r = new SliceReader().reset(b, 0, b.length);
  return decodeSqlAnswerFromReader(r, status);
}

export type SqlChunkEvent =
  | { type: 'head'; resultIndex: number; tag: string; rowsAffected: number; columns: SqlColumn[] }
  | { type: 'rows'; resultIndex: number; rows: SqlValue[][] }
  | { type: 'done'; session?: string; lsn?: number }
  | { type: 'error'; status: number; code: string; message: string; session?: string };

/** Stateful decoder for `T_SQL_CHUNK` frames sharing one `req_id`. */
export class SqlChunkDecoder {
  private resultIndex = -1;
  private ncols = 0;
  private rowParts: Buffer[] | null = null;
  private rowPartsLen = 0;

  decodeSlice(kind: number, buf: Buffer, start: number, end: number): SqlChunkEvent | null {
    const r = SHARED_READER.reset(buf, start, end);
    switch (kind) {
      case SQL_CHUNK_RESULT_HEAD: {
        if (this.rowParts !== null) throw new Error('incomplete split SQL row before next result');
        const tag = r.lstr();
        const rowsAffected = Number(r.u64());
        const ncols = r.count(8);
        const columns: SqlColumn[] = new Array(ncols);
        for (let c = 0; c < ncols; c++) {
          columns[c] = { name: r.lstr(), type: r.lstr() as SqlColumn['type'] };
        }
        this.resultIndex += 1;
        this.ncols = ncols;
        return { type: 'head', resultIndex: this.resultIndex, tag, rowsAffected, columns };
      }
      case SQL_CHUNK_ROWS: {
        if (this.resultIndex < 0) throw new Error('SQL row chunk before result header');
        if (this.rowParts !== null) throw new Error('incomplete split SQL row before row batch');
        const ncols = this.ncols;
        const nrows = ncols === 0 ? r.u32() : r.count(ncols);
        if (ncols === 0 && nrows > 0) throw new Error('non-empty rows for 0-column result');
        if (nrows === 0) return null;
        const rows: SqlValue[][] = new Array(nrows);
        for (let k = 0; k < nrows; k++) {
          const row: SqlValue[] = new Array(ncols);
          for (let c = 0; c < ncols; c++) row[c] = r.sqlValue();
          rows[k] = row;
        }
        return { type: 'rows', resultIndex: this.resultIndex, rows };
      }
      case SQL_CHUNK_ROW_PART: {
        if (this.resultIndex < 0) throw new Error('SQL split row before result header');
        if (this.ncols === 0) throw new Error('SQL split row for 0-column result');
        const flags = r.u8();
        const len = r.u32();
        if (r.at + len > end) throw new Error('truncated frame');
        const part = Buffer.allocUnsafe(len);
        buf.copy(part, 0, r.at, r.at + len);
        if (this.rowParts === null) {
          this.rowParts = [part];
          this.rowPartsLen = len;
        } else {
          this.rowParts.push(part);
          this.rowPartsLen += len;
        }
        if ((flags & SQL_ROW_PART_FINAL) === 0) return null;
        const merged = this.rowParts.length === 1 ? this.rowParts[0]! : Buffer.concat(this.rowParts, this.rowPartsLen);
        this.rowParts = null;
        this.rowPartsLen = 0;
        const rr = new SliceReader().reset(merged, 0, merged.length);
        const row: SqlValue[] = new Array(this.ncols);
        for (let c = 0; c < this.ncols; c++) row[c] = rr.sqlValue();
        if (rr.at !== merged.length) throw new Error('trailing bytes in split SQL row');
        return { type: 'rows', resultIndex: this.resultIndex, rows: [row] };
      }
      case SQL_CHUNK_END: {
        if (this.rowParts !== null) throw new Error('incomplete split SQL row at end of stream');
        const flags = r.u8();
        const session = flags & 1 ? r.lstr() : undefined;
        const lsn = flags & SQL_ANSWER_FLAG_LSN ? Number(r.u64()) : undefined;
        const out: { type: 'done'; session?: string; lsn?: number } = { type: 'done' };
        if (session !== undefined) out.session = session;
        if (lsn !== undefined) out.lsn = lsn;
        return out;
      }
      case SQL_CHUNK_ERR: {
        const status = r.u16();
        const code = r.lstr();
        const message = r.lstr();
        const session = r.u8() & 1 ? r.lstr() : undefined;
        const out: { type: 'error'; status: number; code: string; message: string; session?: string } = {
          type: 'error',
          status,
          code,
          message,
        };
        if (session !== undefined) out.session = session;
        return out;
      }
      default:
        throw new Error(`unknown SQL chunk kind ${kind}`);
    }
  }
}

/** Reassembles `T_SQL_CHUNK` frames into a complete `SqlWireAnswer`. */
export class SqlAnswerBuilder {
  private readonly decoder = new SqlChunkDecoder();
  private readonly results: SqlResultImpl[] = [];

  pushSlice(kind: number, buf: Buffer, start: number, end: number): SqlWireAnswer | null {
    const ev = this.decoder.decodeSlice(kind, buf, start, end);
    if (ev === null) return null;
    switch (ev.type) {
      case 'head':
        this.results.push(new SqlResultImpl(ev.columns, [], ev.tag, ev.rowsAffected));
        return null;
      case 'rows': {
        const cur = this.results[this.results.length - 1];
        if (!cur) throw new Error('SQL rows without result header');
        for (let i = 0; i < ev.rows.length; i++) cur.rows.push(ev.rows[i]!);
        return null;
      }
      case 'done': {
        const out: { ok: true; status: number; session?: string; lsn?: number; results: SqlResult[] } = {
          ok: true,
          status: 200,
          results: this.results,
        };
        if (ev.session !== undefined) out.session = ev.session;
        if (ev.lsn !== undefined) out.lsn = ev.lsn;
        return out;
      }
      case 'error':
        return ev.session === undefined
          ? { ok: false, status: ev.status, code: ev.code, message: ev.message }
          : { ok: false, status: ev.status, session: ev.session, code: ev.code, message: ev.message };
    }
  }
}

/** Decode a complete server frame (type byte + body) into a tagged `Frame` union. */
export function decode(frame: Uint8Array, protoVersion = VERSION): Frame {
  const b = asBuffer(frame);
  if (b.length === 0) throw new Error('truncated frame');
  const type = b[0]!;
  switch (type) {
    case T_CONNECTED:
      return { type: 'connected', ...decodeConnectedSlice(b, 1, b.length) };
    case T_MSG:
      return { type: 'msg', ...decodeMsgSlice(b, 1, b.length) };
    case T_NODES:
      return { type: 'nodes', nodes: decodeNodesSlice(b, 1, b.length) };
    case T_ROUTES:
      return { type: 'routes', ...decodeRoutesSlice(b, 1, b.length) };
    case T_ERR:
      return { type: 'err', ...decodeErrSlice(b, 1, b.length) };
    case T_KV_RESP:
      return { type: 'kv', ...decodeKvRespSlice(b, 1, b.length, protoVersion) };
    case T_Q_RESP:
      return { type: 'queue', ...decodeQueueRespSlice(b, 1, b.length, protoVersion) };
    case T_SEARCH_RESP:
      return { type: 'search', ...decodeSearchRespSlice(b, 1, b.length) };
    case T_SEARCH_CHUNK:
      return { type: 'search_chunk', ...decodeSearchChunkSlice(b, 1, b.length) };
    case T_ADMIN_RESP:
      return { type: 'admin', ...decodeAdminRespSlice(b, 1, b.length) };
    case T_SQL_RESP: {
      const r = SHARED_READER.reset(b, 1, b.length);
      return { type: 'sql', id: r.u32(), status: r.u16(), body: r.lbytes() };
    }
    case T_SQL_CHUNK: {
      const r = SHARED_READER.reset(b, 1, b.length);
      return { type: 'sql_chunk', id: r.u32(), kind: r.u8(), body: r.rest() };
    }
    case T_LOCK_RESP:
      return { type: 'lock', ...decodeLockRespSlice(b, 1, b.length, protoVersion) };
    case T_TIMER_RESP:
      return { type: 'timer', ...decodeTimerRespSlice(b, 1, b.length, protoVersion) };
    case T_PING:
      return { type: 'ping' };
    case T_PONG:
      return { type: 'pong' };
    case T_TRACE: {
      const r = SHARED_READER.reset(b, 1, b.length);
      return { type: 'trace', traceparent: r.str(), tracestate: r.str() };
    }
    default:
      throw new Error(`unknown frame type 0x${type.toString(16)}`);
  }
}

/**
 * Zero-copy frame reassembler for Bun's `SocketHandler.data(socket, chunk: Buffer)`.
 * When no partial frame is buffered, dispatches complete frames directly from
 * `chunk` by `(chunk, offset, length)` without allocating arrays or copying bytes.
 */
export class FrameReader {
  private buf: Buffer = EMPTY_BUF;
  private start = 0;
  private end = 0;
  maxFrame: number;

  constructor(maxFrame = 64 * 1024 * 1024) {
    this.maxFrame = maxFrame;
  }

  /**
   * Feed a received `Buffer` chunk and invoke `onFrame(buf, offset, length)` for
   * each complete frame (type + body, excluding the 4-byte length prefix).
   */
  push(chunk: Buffer, onFrame: (buf: Buffer, offset: number, length: number) => void): void {
    const chunkLen = chunk.length;
    if (chunkLen === 0) return;

    if (this.start === this.end) {
      let pos = 0;
      while (chunkLen - pos >= 4) {
        const len = chunk.readUInt32BE(pos);
        if (len === 0 || len > this.maxFrame) throw new Error(`frame of ${len} bytes refused`);
        if (chunkLen - pos < 4 + len) break;
        onFrame(chunk, pos + 4, len);
        pos += 4 + len;
      }
      const rem = chunkLen - pos;
      if (rem > 0) {
        if (this.buf.length < rem) {
          let cap = 4096;
          while (cap < rem) cap *= 2;
          this.buf = Buffer.allocUnsafe(cap);
        }
        chunk.copy(this.buf, 0, pos, chunkLen);
        this.start = 0;
        this.end = rem;
      }
      return;
    }

    const rem = this.end - this.start;
    const needed = rem + chunkLen;
    if (this.end + chunkLen <= this.buf.length) {
      chunk.copy(this.buf, this.end, 0, chunkLen);
      this.end += chunkLen;
    } else if (needed <= this.buf.length) {
      this.buf.copy(this.buf, 0, this.start, this.end);
      chunk.copy(this.buf, rem, 0, chunkLen);
      this.start = 0;
      this.end = needed;
    } else {
      let cap = Math.max(4096, this.buf.length * 2);
      while (cap < needed) cap *= 2;
      const next = Buffer.allocUnsafe(cap);
      this.buf.copy(next, 0, this.start, this.end);
      chunk.copy(next, rem, 0, chunkLen);
      this.buf = next;
      this.start = 0;
      this.end = needed;
    }

    while (this.end - this.start >= 4) {
      const i = this.start;
      const len = this.buf.readUInt32BE(i);
      if (len === 0 || len > this.maxFrame) throw new Error(`frame of ${len} bytes refused`);
      if (this.end - i < 4 + len) break;
      this.start = i + 4 + len;
      onFrame(this.buf, i + 4, len);
    }

    if (this.start === this.end) {
      this.start = 0;
      this.end = 0;
      if (this.buf.length > 64 * 1024) {
        this.buf = EMPTY_BUF;
      }
    }
  }
}

const EMPTY_BUF = Buffer.alloc(0);

/** Convenience frame splitter returning owned `Uint8Array[]` frames (mirrors `clients/ts`). */
export class FrameSplitter {
  private readonly reader: FrameReader;

  constructor(maxFrame = 64 * 1024 * 1024) {
    this.reader = new FrameReader(maxFrame);
  }

  push(chunk: Uint8Array): Uint8Array[] {
    const out: Uint8Array[] = [];
    this.reader.push(asBuffer(chunk), (buf, offset, length) => {
      out.push(copyBytes(buf, offset, offset + length));
    });
    return out;
  }
}
