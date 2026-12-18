// Bun-native TCP connection layer built directly on `Bun.connect()`.
//
// Performance design:
// - Single module-level `Bun.SocketHandler<TcpConn>` shared across every primary
//   and peer socket (zero EventEmitter or per-socket callback closures).
// - Reusable `FrameWriter` staging buffer per socket: concurrent requests in the
//   same JS turn encode directly into one contiguous `Buffer` and flush in one
//   `socket.write(buf, 0, len)` syscall via `queueMicrotask` (or immediately once
//   >= 32 KiB is buffered).
// - Full backpressure handling: partial writes spill only the unsent tail into a
//   backlog queue drained by the native `drain` callback.
// - Direct zero-copy frame dispatch from `FrameReader` without intermediate
//   `Frame` wrapper objects or SQL response body copies.
import { rootFor, SERVER_NAME } from './tls.ts';

import {
  ClosedError,
  IncompatibleVersionError,
  RateLimitedError,
  RefusedError,
  SqlError,
  UnreachableError,
} from './errors.ts';
import {
  FrameReader,
  FrameWriter,
  SqlAnswerBuilder,
  SqlChunkDecoder,
  SqlRowBatchImpl,
  decodeAdminRespSlice,
  decodeConnectedSlice,
  decodeErrSlice,
  decodeKvRespSlice,
  decodeLockRespSlice,
  decodeTimerRespSlice,
  decodeMsgSlice,
  decodeNodesSlice,
  decodeQueueRespSlice,
  decodeRoutesSlice,
  decodeSearchChunkSlice,
  borrowSearchRespSlice,
  decodeSqlRespSlice,
  decodeUtf8,
  writeAdmin,
  writeConnect,
  type WireKvBatchItem,
  writeKvBatch,
  writeKvDelete,
  writeKvGet,
  writeKvIncr,
  writeKvPut,
  writeKvScan,
  writeLock,
  writeTimer,
  writePing,
  writePong,
  writePub,
  writeQueueAck,
  writeQueueDelete,
  writeQueueExtend,
  writeQueueFetch,
  writeQueueGet,
  writeQueueNack,
  writeQueuePeek,
  writeQueuePublish,
  writeQueuePurge,
  writeQueueRequeue,
  writeSearch,
  writeSql,
  writeSqlCancel,
  writeSub,
  writeTrace,
  writeUnsub,
} from './proto.ts';
import { type TraceHeader, isSampledTraceparent } from './otel.ts';
import { type DecodedSearchReply, decodeSearchReply } from './searchwire.ts';
import {
  type AdminAnswer,
  type Auth,
  type ConnectedInfo,
  DEFAULT_MAX_PAYLOAD,
  EMPTY_BYTES,
  ERR_AUTH,
  ERR_PERMISSION,
  ERR_RATE_LIMITED,
  ERR_SUBJECT,
  ERR_VERSION,
  FEAT_TRACE,
  FEATURES,
  FRAME_OVERHEAD,
  type Headers,
  type KvBatchItem,
  type KvBatchWrite,
  type KvReply,
  type LockOp,
  type LockReply,
  type TimerOp,
  type TimerReply,
  MIN_VERSION,
  type NodeAddr,
  type QueueReply,
  type Role,
  type Route,
  SEARCH_CHUNK_FINAL,
  makeSqlAnswer,
  type SqlAnswer,
  type SqlColumn,
  type SqlParam,
  type SqlRowBatch,
  type SqlStream,
  T_ADMIN_RESP,
  T_CONNECTED,
  T_ERR,
  T_KV_RESP,
  T_LOCK_RESP,
  T_TIMER_RESP,
  T_MSG,
  T_NODES,
  T_PING,
  T_PONG,
  T_Q_RESP,
  T_ROUTES,
  T_SEARCH_CHUNK,
  T_SEARCH_RESP,
  T_SQL_CHUNK,
  T_SQL_RESP,
  VERSION,
} from './types.ts';

const FLUSH_IMMEDIATE_BYTES = 32 * 1024;
const BACKLOG_CHUNK_BYTES = 64 * 1024;
const HANDSHAKE_MAX_FRAME = 1024 * 1024;

/** Parse `host:port` or `[ipv6]:port`. */
export function parseAddr(addr: string): { hostname: string; port: number } {
  const trimmed = addr.trim();
  let hostname: string;
  let portStr: string;
  if (trimmed.startsWith('[')) {
    const close = trimmed.indexOf(']');
    if (close < 0 || trimmed[close + 1] !== ':') {
      throw new UnreachableError(`invalid address '${addr}'`);
    }
    hostname = trimmed.slice(1, close);
    portStr = trimmed.slice(close + 2);
  } else {
    const at = trimmed.lastIndexOf(':');
    if (at <= 0) throw new UnreachableError(`invalid address '${addr}'`);
    hostname = trimmed.slice(0, at);
    portStr = trimmed.slice(at + 1);
  }
  const port = Number(portStr);
  if (!hostname || !Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new UnreachableError(`invalid address '${addr}'`);
  }
  return { hostname, port };
}

/** Monomorphic `AdminAnswer` implementation using Bun 1.4's native `Bun.JSONL.parse`. */
export class AdminAnswerImpl implements AdminAnswer {
  readonly ok: boolean;

  constructor(
    readonly status: number,
    readonly body: Uint8Array,
  ) {
    this.ok = status >= 200 && status < 300;
  }

  text(): string {
    return decodeUtf8(this.body);
  }

  json<T = any>(): T {
    return JSON.parse(decodeUtf8(this.body)) as T;
  }

  jsonl<T = any>(): T[] {
    if (this.body.length === 0) return [];
    return Bun.JSONL.parse(this.body) as T[];
  }
}

export interface ConnHooks {
  onMsg?: (sid: number, subject: string, reply: string | undefined, headers: Headers, payload: Uint8Array) => void;
  onNodes?: (nodes: NodeAddr[]) => void;
  onRoutes?: (epoch: bigint, routes: Route[]) => void;
  onServerErr?: (code: number, message: string) => void;
  onClose?: (conn: TcpConn) => void;
}

interface Pending<T> {
  resolve: (value: T) => void;
  reject: (err: Error) => void;
}

interface SqlPending extends Pending<SqlAnswer> {
  builder?: SqlAnswerBuilder;
}

interface SearchPending extends Pending<DecodedSearchReply> {
  chunks?: Uint8Array[];
}

interface StreamMeta {
  resultIndex: number;
  tag: string;
  rowsAffected: number;
  columns: SqlColumn[];
}

/** AsyncIterable row-batch stream controller bound to one in-flight SQL request. */
export class TcpSqlStream implements SqlStream {
  readonly decoder = new SqlChunkDecoder();
  current: StreamMeta | null = null;
  private queue: SqlRowBatch[] = [];
  private head = 0;
  private waiter: Pending<IteratorResult<SqlRowBatch>> | null = null;
  private finished = false;
  private err: Error | null = null;
  private _session: string | undefined;
  private _lsn: number | undefined;
  private readonly onCancel: (() => void) | null;

  constructor(onCancel: (() => void) | null) {
    this.onCancel = onCancel;
  }

  get session(): string | undefined {
    return this._session;
  }

  get lsn(): number | undefined {
    return this._lsn;
  }

  pushBatch(batch: SqlRowBatch): void {
    if (this.finished) return;
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w.resolve({ value: batch, done: false });
      return;
    }
    this.queue.push(batch);
  }

  finish(session?: string, lsn?: number): void {
    if (this.finished) return;
    this.finished = true;
    this._session = session;
    this._lsn = lsn;
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w.resolve({ value: undefined, done: true });
    }
  }

  fail(err: Error): void {
    if (this.finished) return;
    this.finished = true;
    this.err = err;
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w.reject(err);
    }
  }

  cancel(): void {
    if (this.finished) return;
    this.finished = true;
    this.queue.length = 0;
    this.head = 0;
    this.onCancel?.();
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w.resolve({ value: undefined, done: true });
    }
  }

  next(): Promise<IteratorResult<SqlRowBatch>> {
    if (this.head < this.queue.length) {
      const batch = this.queue[this.head++]!;
      if (this.head === this.queue.length) {
        this.queue.length = 0;
        this.head = 0;
      } else if (this.head > 64) {
        this.queue = this.queue.slice(this.head);
        this.head = 0;
      }
      return Promise.resolve({ value: batch, done: false });
    }
    if (this.err) {
      const e = this.err;
      this.err = null;
      return Promise.reject(e);
    }
    if (this.finished) {
      return Promise.resolve({ value: undefined, done: true });
    }
    return new Promise((resolve, reject) => {
      this.waiter = { resolve, reject };
    });
  }

  [Symbol.asyncIterator](): AsyncIterator<SqlRowBatch> {
    return {
      next: () => this.next(),
      return: () => {
        this.cancel();
        return Promise.resolve({ value: undefined, done: true });
      },
      throw: (e: unknown) => {
        this.cancel();
        return Promise.reject(e);
      },
    };
  }
}

/**
 * ClosedError subtype marking a request that was already transmitted (or queued
 * onto an active socket) when the connection dropped — callers must treat write
 * outcomes as unknown instead of blindly retrying.
 */
export class InFlightDisconnectError extends ClosedError {
  readonly inFlight = true;
  constructor(message = 'disconnected') {
    super(message);
  }
}

/** Single shared socket handler table for all `Bun.connect()` TCP connections. */
const SHARED_SOCKET_HANDLER: Bun.SocketHandler<TcpConn> = {
  open(socket) {
    socket.data._onOpen(socket);
  },
  handshake(socket, success, authorizationError) {
    socket.data._onTlsHandshake(socket, success, authorizationError);
  },
  data(socket, chunk) {
    socket.data._onData(chunk);
  },
  drain(socket) {
    socket.data._onDrain();
  },
  close(socket) {
    socket.data._onClose();
  },
  end(socket) {
    socket.data._onEnd();
  },
  error(_socket, err) {
    _socket.data._onError(err);
  },
  connectError(_socket, err) {
    _socket.data._onConnectError(err);
  },
  timeout(socket) {
    socket.data._onTimeout();
  },
};

export class TcpConn {
  private socket: Bun.Socket<TcpConn> | null = null;
  private phase: 'handshaking' | 'live' | 'closed' = 'handshaking';
  private ending = false;

  readonly writer = new FrameWriter(64 * 1024);
  private readonly reader = new FrameReader(HANDSHAKE_MAX_FRAME);

  // Backpressure write backlog (only used when kernel send buffer fills).
  private backlog: Buffer[] = [];
  private backlogHead = 0;
  private backlogOffset = 0;
  private _backlogBytes = 0;
  private flushScheduled = false;
  private readonly flushBound: () => void;
  private readonly frameBound: (buf: Buffer, offset: number, length: number) => void;

  // Handshake state
  private handshakeTimer: ReturnType<typeof setTimeout> | null = null;
  private handshakeResolve: ((conn: TcpConn) => void) | null = null;
  private handshakeReject: ((err: Error) => void) | null = null;
  private justConnected = false;

  // Graceful close waiters
  private closeResolvers: Array<() => void> = [];

  // Connection metadata populated by CONNECTED
  info!: ConnectedInfo;
  private _protocolVersion = VERSION;
  cluster = '';
  node = '';
  role: Role = 'read_only';
  maxPayload = DEFAULT_MAX_PAYLOAD;
  supportsTrace = false;
  initialRoutes: { epoch: bigint; routes: Route[] } | null = null;

  get protocolVersion(): number {
    return this._protocolVersion;
  }

  // Request tracking (wrapping non-zero u32 IDs)
  private nextId = 0;
  private readonly kvPending = new Map<number, Pending<KvReply>>();
  private readonly queuePending = new Map<number, Pending<QueueReply>>();
  private readonly sqlPending = new Map<number, SqlPending>();
  private readonly sqlStreams = new Map<number, TcpSqlStream>();
  private readonly searchPending = new Map<number, SearchPending>();
  private readonly adminPending = new Map<number, Pending<AdminAnswer>>();
  private readonly lockPending = new Map<number, Pending<LockReply>>();
  private readonly timerPending = new Map<number, Pending<TimerReply>>();
  private flushes: Array<Pending<void>> = [];
  private flushHead = 0;

  private hooks: ConnHooks;
  private readonly namespace: string;
  private readonly auth: Auth;
  private readonly clientName: string;
  private readonly keepAliveMs: number;

  private constructor(
    namespace: string,
    auth: Auth,
    clientName: string,
    keepAliveMs: number,
    hooks: ConnHooks,
  ) {
    this.namespace = namespace;
    this.auth = auth;
    this.clientName = clientName;
    this.keepAliveMs = keepAliveMs;
    this.hooks = hooks;
    this.flushBound = () => this.flushNow();
    this.frameBound = (buf, offset, length) => this._onFrame(buf, offset, length);
  }

  /** Dial `addr` (`host:port`), complete the `CONNECT`/`CONNECTED` handshake, and apply any initial `ROUTES`. */
  static connect(
    addr: string,
    namespace: string,
    auth: Auth,
    clientName: string,
    connectTimeoutMs: number,
    keepAliveMs: number,
    pin: string,
    hooks: ConnHooks = {},
  ): Promise<TcpConn> {
    let parsed: { hostname: string; port: number };
    try {
      parsed = parseAddr(addr);
    } catch (e) {
      return Promise.reject(e);
    }
    const deadline = Date.now() + connectTimeoutMs;
    return rootFor(parsed.hostname, parsed.port, pin, connectTimeoutMs).then(
      (ca) => {
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
          return Promise.reject(new UnreachableError(`connect to ${addr} timed out`));
        }
        return TcpConn.dial(parsed, ca, namespace, auth, clientName, remaining, keepAliveMs, hooks);
      },
      (e: unknown) => Promise.reject(new UnreachableError(e instanceof Error ? e.message : String(e))),
    );
  }

  private static dial(
    parsed: { hostname: string; port: number },
    ca: string,
    namespace: string,
    auth: Auth,
    clientName: string,
    connectTimeoutMs: number,
    keepAliveMs: number,
    hooks: ConnHooks,
  ): Promise<TcpConn> {
    const conn = new TcpConn(namespace, auth, clientName, keepAliveMs, hooks);
    return new Promise<TcpConn>((resolve, reject) => {
      conn.handshakeResolve = resolve;
      conn.handshakeReject = reject;
      conn.handshakeTimer = setTimeout(() => {
        conn._failHandshake(new UnreachableError('timed out'));
      }, connectTimeoutMs);
      (conn.handshakeTimer as { unref?: () => void }).unref?.();

      Bun.connect<TcpConn>({
        hostname: parsed.hostname,
        port: parsed.port,
        tls: { ca, serverName: SERVER_NAME, rejectUnauthorized: true },
        data: conn,
        socket: SHARED_SOCKET_HANDLER,
      }).catch((err: unknown) => {
        conn._failHandshake(new UnreachableError(err instanceof Error ? err.message : String(err)));
      });
    });
  }

  /** Attach or update lifecycle hooks (typically right after `TcpConn.connect` resolves). */
  setHooks(hooks: ConnHooks): void {
    this.hooks = hooks;
  }

  get isOpen(): boolean {
    return this.phase === 'live' && !this.ending;
  }

  get isClosed(): boolean {
    return this.phase === 'closed';
  }

  /** Total bytes currently staged or backpressured in memory for this socket. */
  get pendingWriteBytes(): number {
    return this.writer.len + this._backlogBytes;
  }

  private allocId(): number {
    let id = (this.nextId + 1) >>> 0;
    if (id === 0) id = 1;
    this.nextId = id;
    return id;
  }

  // --- Shared SocketHandler callbacks ---

  _onOpen(socket: Bun.Socket<TcpConn>): void {
    if (this.phase === 'closed') {
      socket.terminate();
      return;
    }
    this.socket = socket;
    socket.setNoDelay(true);
    if (this.keepAliveMs > 0) {
      socket.setKeepAlive(true, this.keepAliveMs);
    }
  }

  /** TLS is up (and the node's certificate checked): say CONNECT. */
  _onTlsHandshake(socket: Bun.Socket<TcpConn>, success: boolean, authorizationError: Error | null): void {
    if (this.phase === 'closed') return;
    if (!success || authorizationError) {
      this._failHandshake(new UnreachableError(`TLS: ${authorizationError?.message ?? 'handshake failed'}`));
      socket.terminate();
      return;
    }
    try {
      writeConnect(this.writer, this.namespace, this.auth, this.clientName);
      this.flushNow();
    } catch (e) {
      this._failHandshake(e instanceof Error ? e : new UnreachableError(String(e)));
    }
  }

  _onData(chunk: Buffer): void {
    if (this.phase === 'closed') return;
    try {
      this.reader.push(chunk, this.frameBound);
    } catch (e) {
      if (this.phase === 'handshaking') {
        this._failHandshake(e instanceof Error ? e : new UnreachableError(String(e)));
      } else {
        this.terminate();
      }
      return;
    }
    if (this.justConnected) {
      this.justConnected = false;
      const resolve = this.handshakeResolve;
      this._clearHandshake();
      resolve?.(this);
    }
  }

  _onDrain(): void {
    if (this.phase === 'closed') return;
    this.flushNow();
    if (this.ending && this._backlogBytes === 0 && this.writer.len === 0 && this.socket) {
      this.socket.end();
    }
  }

  _onEnd(): void {
    if (this.phase === 'handshaking') {
      this._failHandshake(new UnreachableError('closed during the handshake'));
    } else if (this.phase === 'live') {
      this.terminate();
    }
  }

  _onError(err: Error): void {
    if (this.phase === 'handshaking') {
      this._failHandshake(new UnreachableError(err.message));
    } else if (this.phase === 'live') {
      this.terminate();
    }
  }

  _onConnectError(err: Error): void {
    this._failHandshake(new UnreachableError(err.message));
  }

  _onTimeout(): void {
    if (this.phase === 'handshaking') {
      this._failHandshake(new UnreachableError('timed out'));
    } else {
      this.terminate();
    }
  }

  _onClose(): void {
    if (this.phase === 'closed') return;
    const wasHandshaking = this.phase === 'handshaking';
    this.phase = 'closed';
    this.socket = null;
    this.flushScheduled = false;
    this.writer.reset();
    this.backlog = [];
    this.backlogHead = 0;
    this.backlogOffset = 0;
    this._backlogBytes = 0;

    if (wasHandshaking) {
      const reject = this.handshakeReject;
      this._clearHandshake();
      reject?.(new UnreachableError('closed during the handshake'));
    } else {
      const err = new InFlightDisconnectError('disconnected');
      this._rejectAllPending(err);
      this.hooks.onClose?.(this);
    }

    if (this.closeResolvers.length > 0) {
      const list = this.closeResolvers;
      this.closeResolvers = [];
      for (let i = 0; i < list.length; i++) list[i]!();
    }
  }

  private _clearHandshake(): void {
    if (this.handshakeTimer) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = null;
    }
    this.handshakeResolve = null;
    this.handshakeReject = null;
  }

  private _failHandshake(err: Error): void {
    if (this.phase !== 'handshaking') return;
    this.phase = 'closed';
    const reject = this.handshakeReject;
    this._clearHandshake();
    const sock = this.socket;
    this.socket = null;
    if (sock) sock.terminate();
    reject?.(err);
  }

  private _rejectAllPending(err: Error): void {
    if (this.kvPending.size > 0) {
      for (const p of this.kvPending.values()) p.reject(err);
      this.kvPending.clear();
    }
    if (this.queuePending.size > 0) {
      for (const p of this.queuePending.values()) p.reject(err);
      this.queuePending.clear();
    }
    if (this.sqlPending.size > 0) {
      for (const p of this.sqlPending.values()) p.reject(err);
      this.sqlPending.clear();
    }
    if (this.sqlStreams.size > 0) {
      for (const s of this.sqlStreams.values()) s.fail(err);
      this.sqlStreams.clear();
    }
    if (this.searchPending.size > 0) {
      for (const p of this.searchPending.values()) p.reject(err);
      this.searchPending.clear();
    }
    if (this.adminPending.size > 0) {
      for (const p of this.adminPending.values()) p.reject(err);
      this.adminPending.clear();
    }
    if (this.lockPending.size > 0) {
      for (const p of this.lockPending.values()) p.reject(err);
      this.lockPending.clear();
    }
    if (this.timerPending.size > 0) {
      for (const p of this.timerPending.values()) p.reject(err);
      this.timerPending.clear();
    }
    if (this.flushHead < this.flushes.length) {
      const pending = this.flushes;
      const head = this.flushHead;
      this.flushes = [];
      this.flushHead = 0;
      for (let i = head; i < pending.length; i++) pending[i]!.reject(err);
    }
  }

  // --- Frame Dispatch ---

  private _onFrame(buf: Buffer, offset: number, length: number): void {
    if (this.phase === 'closed' || length === 0) return;
    const tag = buf[offset]!;
    const bodyStart = offset + 1;
    const bodyEnd = offset + length;

    if (this.phase === 'handshaking') {
      if (tag === T_CONNECTED) {
        const info = decodeConnectedSlice(buf, bodyStart, bodyEnd);
        if (info.version < MIN_VERSION || info.version > VERSION) {
          this._failHandshake(
            new IncompatibleVersionError(
              `server negotiated unsupported protocol version ${info.version} (client supports ${MIN_VERSION}..=${VERSION})`,
            ),
          );
          return;
        }
        if ((info.features & ~FEATURES) !== 0n) {
          this._failHandshake(
            new IncompatibleVersionError(
              `server negotiated unsupported feature bits 0x${info.features.toString(16)} (client supports 0x${FEATURES.toString(16)})`,
            ),
          );
          return;
        }
        this.info = info;
        this._protocolVersion = info.version;
        this.cluster = info.cluster;
        this.node = info.node;
        this.role = info.role;
        this.maxPayload = info.maxPayload;
        this.supportsTrace = (info.features & FEAT_TRACE) !== 0n;
        this.reader.maxFrame = info.maxPayload + FRAME_OVERHEAD;
        this.phase = 'live';
        this.justConnected = true;
        return;
      }
      if (tag === T_ERR) {
        const { code, message } = decodeErrSlice(buf, bodyStart, bodyEnd);
        if (code === ERR_AUTH) this._failHandshake(new RefusedError(message));
        else if (code === ERR_RATE_LIMITED) this._failHandshake(new RateLimitedError(message));
        else if (code === ERR_VERSION) this._failHandshake(new IncompatibleVersionError(message));
        else this._failHandshake(new UnreachableError(message));
        return;
      }
      this._failHandshake(new UnreachableError('unexpected answer to CONNECT'));
      return;
    }

    switch (tag) {
      case T_KV_RESP: {
        const { id, reply } = decodeKvRespSlice(buf, bodyStart, bodyEnd, this._protocolVersion);
        const p = this.kvPending.get(id);
        if (p) {
          this.kvPending.delete(id);
          p.resolve(reply);
        }
        return;
      }
      case T_Q_RESP: {
        const { id, reply } = decodeQueueRespSlice(buf, bodyStart, bodyEnd, this._protocolVersion);
        const p = this.queuePending.get(id);
        if (p) {
          this.queuePending.delete(id);
          p.resolve(reply);
        }
        return;
      }
      case T_SQL_RESP: {
        const { id, answer } = decodeSqlRespSlice(buf, bodyStart, bodyEnd);
        const p = this.sqlPending.get(id);
        if (p) {
          this.sqlPending.delete(id);
          if (answer.ok) {
            p.resolve(makeSqlAnswer(answer.results, answer.session, answer.lsn));
          } else {
            p.reject(new SqlError(answer.message, answer.code, answer.status, answer.session));
          }
          return;
        }
        const s = this.sqlStreams.get(id);
        if (s) {
          this.sqlStreams.delete(id);
          if (answer.ok) {
            for (let i = 0; i < answer.results.length; i++) {
              const r = answer.results[i]!;
              if (r.rows.length > 0) {
                s.pushBatch(new SqlRowBatchImpl(i, r.columns, r.rows, r.tag, r.rowsAffected));
              }
            }
            s.finish(answer.session, answer.lsn);
          } else {
            s.fail(new SqlError(answer.message, answer.code, answer.status, answer.session));
          }
        }
        return;
      }
      case T_SQL_CHUNK: {
        if (bodyEnd - bodyStart < 5) throw new Error('truncated frame');
        const id = buf.readUInt32BE(bodyStart);
        const kind = buf[bodyStart + 4]!;
        const chunkStart = bodyStart + 5;

        const p = this.sqlPending.get(id);
        if (p) {
          let builder = p.builder;
          if (!builder) {
            builder = new SqlAnswerBuilder();
            p.builder = builder;
          }
          let answer;
          try {
            answer = builder.pushSlice(kind, buf, chunkStart, bodyEnd);
          } catch (e) {
            this.sqlPending.delete(id);
            p.reject(e instanceof Error ? e : new Error(String(e)));
            return;
          }
          if (answer !== null) {
            this.sqlPending.delete(id);
            if (answer.ok) {
              p.resolve(makeSqlAnswer(answer.results, answer.session, answer.lsn));
            } else {
              p.reject(new SqlError(answer.message, answer.code, answer.status, answer.session));
            }
          }
          return;
        }

        const s = this.sqlStreams.get(id);
        if (s) {
          let ev;
          try {
            ev = s.decoder.decodeSlice(kind, buf, chunkStart, bodyEnd);
          } catch (e) {
            this.sqlStreams.delete(id);
            s.fail(e instanceof Error ? e : new Error(String(e)));
            return;
          }
          if (ev === null) return;
          switch (ev.type) {
            case 'head':
              s.current = {
                resultIndex: ev.resultIndex,
                tag: ev.tag,
                rowsAffected: ev.rowsAffected,
                columns: ev.columns,
              };
              break;
            case 'rows': {
              const meta = s.current;
              if (!meta) {
                this.sqlStreams.delete(id);
                s.fail(new Error('SQL rows without result header'));
                return;
              }
              s.pushBatch(new SqlRowBatchImpl(ev.resultIndex, meta.columns, ev.rows, meta.tag, meta.rowsAffected));
              break;
            }
            case 'done':
              this.sqlStreams.delete(id);
              s.finish(ev.session, ev.lsn);
              break;
            case 'error':
              this.sqlStreams.delete(id);
              s.fail(new SqlError(ev.message, ev.code, ev.status, ev.session));
              break;
          }
        }
        return;
      }
      case T_SEARCH_RESP: {
        const { id, body } = borrowSearchRespSlice(buf, bodyStart, bodyEnd);
        const p = this.searchPending.get(id);
        if (p) {
          this.searchPending.delete(id);
          try {
            p.resolve(decodeSearchReply(body, this._protocolVersion));
          } catch (e) {
            p.reject(e instanceof Error ? e : new Error(String(e)));
          }
        }
        return;
      }
      case T_SEARCH_CHUNK: {
        const { id, flags, body } = decodeSearchChunkSlice(buf, bodyStart, bodyEnd);
        const p = this.searchPending.get(id);
        if (p) {
          if (!p.chunks) p.chunks = [];
          p.chunks.push(body);
          if ((flags & SEARCH_CHUNK_FINAL) !== 0) {
            this.searchPending.delete(id);
            const parts = p.chunks;
            p.chunks = undefined;
            let full: Uint8Array;
            if (parts.length === 1) {
              full = parts[0]!;
            } else {
              let total = 0;
              for (let i = 0; i < parts.length; i++) total += parts[i]!.length;
              full = new Uint8Array(total);
              let off = 0;
              for (let i = 0; i < parts.length; i++) {
                full.set(parts[i]!, off);
                off += parts[i]!.length;
              }
            }
            try {
              p.resolve(decodeSearchReply(full, this._protocolVersion));
            } catch (e) {
              p.reject(e instanceof Error ? e : new Error(String(e)));
            }
          }
        }
        return;
      }
      case T_ADMIN_RESP: {
        const { id, status, body } = decodeAdminRespSlice(buf, bodyStart, bodyEnd);
        const p = this.adminPending.get(id);
        if (p) {
          this.adminPending.delete(id);
          p.resolve(new AdminAnswerImpl(status, body));
        }
        return;
      }
      case T_LOCK_RESP: {
        const { id, reply } = decodeLockRespSlice(buf, bodyStart, bodyEnd, this._protocolVersion);
        const p = this.lockPending.get(id);
        if (p) {
          this.lockPending.delete(id);
          p.resolve(reply);
        }
        return;
      }
      case T_TIMER_RESP: {
        const { id, reply } = decodeTimerRespSlice(buf, bodyStart, bodyEnd, this._protocolVersion);
        const p = this.timerPending.get(id);
        if (p) {
          this.timerPending.delete(id);
          p.resolve(reply);
        }
        return;
      }
      case T_MSG: {
        const msg = decodeMsgSlice(buf, bodyStart, bodyEnd);
        this.hooks.onMsg?.(msg.sid, msg.subject, msg.reply, msg.headers, msg.payload);
        return;
      }
      case T_PONG: {
        if (this.flushHead < this.flushes.length) {
          const p = this.flushes[this.flushHead++]!;
          if (this.flushHead === this.flushes.length) {
            this.flushes.length = 0;
            this.flushHead = 0;
          } else if (this.flushHead > 64) {
            this.flushes = this.flushes.slice(this.flushHead);
            this.flushHead = 0;
          }
          p.resolve();
        }
        return;
      }
      case T_PING: {
        if (this.isOpen) {
          writePong(this.writer);
          this.scheduleFlush();
        }
        return;
      }
      case T_ROUTES: {
        const routes = decodeRoutesSlice(buf, bodyStart, bodyEnd);
        this.initialRoutes = routes;
        this.hooks.onRoutes?.(routes.epoch, routes.routes);
        return;
      }
      case T_NODES: {
        const nodes = decodeNodesSlice(buf, bodyStart, bodyEnd);
        this.hooks.onNodes?.(nodes);
        return;
      }
      case T_ERR: {
        const { code, message } = decodeErrSlice(buf, bodyStart, bodyEnd);
        this.hooks.onServerErr?.(code, message);
        if (code !== ERR_PERMISSION && code !== ERR_SUBJECT) {
          this.terminate();
        }
        return;
      }
      default:
        this.terminate();
    }
  }

  // --- Coalesced Write Path & Backpressure ---

  private scheduleFlush(): void {
    if (this.phase === 'closed') return;
    if (this._backlogBytes > 0) {
      // Socket is backpressured; keep writer bounded by spilling large chunks to backlog.
      if (this.writer.len >= BACKLOG_CHUNK_BYTES) {
        const chunk = this.writer.copyRange(0, this.writer.len);
        this.writer.reset();
        this.backlog.push(chunk);
        this._backlogBytes += chunk.length;
      }
      return;
    }
    if (this.writer.len >= FLUSH_IMMEDIATE_BYTES) {
      this.flushNow();
      return;
    }
    if (!this.flushScheduled) {
      this.flushScheduled = true;
      queueMicrotask(this.flushBound);
    }
  }

  flushNow(): void {
    this.flushScheduled = false;
    const socket = this.socket;
    if (!socket || this.phase === 'closed') return;

    // 1. Drain backpressured chunks first (FIFO order).
    while (this.backlogHead < this.backlog.length) {
      const chunk = this.backlog[this.backlogHead]!;
      const rem = chunk.length - this.backlogOffset;
      const wrote = socket.write(chunk, this.backlogOffset, rem);
      if (wrote < 0) {
        this.terminate();
        return;
      }
      this._backlogBytes -= wrote;
      if (wrote < rem) {
        this.backlogOffset += wrote;
        return; // Kernel send buffer full; wait for `drain`.
      }
      this.backlogHead++;
      this.backlogOffset = 0;
    }
    if (this.backlogHead > 0) {
      this.backlog.length = 0;
      this.backlogHead = 0;
    }

    // 2. Write the coalesced staging buffer in one syscall.
    const len = this.writer.len;
    if (len === 0) return;
    const wrote = socket.write(this.writer.buf, 0, len);
    if (wrote < 0) {
      this.terminate();
      return;
    }
    if (wrote === len) {
      this.writer.reset();
      return;
    }
    // Partial write: move only the unsent tail into backlog and free `writer`.
    const tail = this.writer.copyRange(wrote, len);
    this.writer.reset();
    this.backlog.push(tail);
    this._backlogBytes += tail.length;
  }

  // --- Wire Operations ---

  private writeTracePrefix(trace?: TraceHeader): void {
    if (trace !== undefined && this.supportsTrace && isSampledTraceparent(trace.traceparent)) {
      writeTrace(this.writer, trace.traceparent, trace.tracestate ?? '');
    }
  }

  /** Append pre-encoded raw bytes (used for flushing queued offline frames on reconnect). */
  writeRaw(frame: Uint8Array): void {
    if (!this.isOpen) throw new ClosedError('disconnected');
    this.writer.raw(frame);
    this.scheduleFlush();
  }

  sendPub(
    subject: string,
    payload: Uint8Array | string,
    headers: Headers,
    reply: string,
    trace?: TraceHeader,
  ): void {
    if (!this.isOpen) throw new ClosedError('disconnected');
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writePub(this.writer, subject, payload, headers, reply);
    } catch (e) {
      this.writer.truncate(mark);
      throw e;
    }
    this.scheduleFlush();
  }

  sendSub(sid: number, pattern: string): void {
    if (!this.isOpen) return;
    const mark = this.writer.len;
    try {
      writeSub(this.writer, sid, pattern);
    } catch (e) {
      this.writer.truncate(mark);
      throw e;
    }
    this.scheduleFlush();
  }

  sendUnsub(sid: number): void {
    if (!this.isOpen) return;
    writeUnsub(this.writer, sid);
    this.scheduleFlush();
  }

  flush(): Promise<void> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    return new Promise((resolve, reject) => {
      this.flushes.push({ resolve, reject });
      writePing(this.writer);
      this.scheduleFlush();
    });
  }

  kvGet(kv: string, key: Uint8Array | string, stale: boolean, trace?: TraceHeader): Promise<KvReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeKvGet(this.writer, id, kv, key, stale);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.kvPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  kvPut(
    kv: string,
    key: Uint8Array | string,
    value: Uint8Array | string,
    headers: Headers,
    expect: bigint | undefined,
    ttl: number | undefined,
    sync: boolean,
    trace?: TraceHeader,
  ): Promise<KvReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeKvPut(this.writer, id, kv, key, value, headers, expect, ttl, sync);
      if (bodyLen > this.maxPayload + FRAME_OVERHEAD) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`payload larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.kvPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  kvDelete(
    kv: string,
    key: Uint8Array | string,
    expect: bigint | undefined,
    sync: boolean,
    trace?: TraceHeader,
  ): Promise<KvReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeKvDelete(this.writer, id, kv, key, expect, sync);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.kvPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  kvIncr(
    kv: string,
    key: Uint8Array | string,
    delta: bigint,
    ttl: number | undefined,
    sync: boolean,
    trace?: TraceHeader,
  ): Promise<KvReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeKvIncr(this.writer, id, kv, key, delta, ttl, sync);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.kvPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  kvScan(
    kv: string,
    start: Uint8Array | string,
    end: Uint8Array | string,
    limit: number,
    stale: boolean,
    trace?: TraceHeader,
  ): Promise<KvReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeKvScan(this.writer, id, kv, start, end, limit, stale);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.kvPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  kvBatch(
    firstKv: string,
    items: readonly (KvBatchItem | WireKvBatchItem)[],
    sync: boolean,
    trace?: TraceHeader,
  ): Promise<KvReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeKvBatch(this.writer, id, firstKv, items, sync);
      if (bodyLen > this.maxPayload + FRAME_OVERHEAD) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`request larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.kvPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queuePublish(
    subject: string,
    payload: Uint8Array | string,
    headers: Headers,
    reply: string,
    msgId: string,
    sync: boolean,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeQueuePublish(this.writer, id, subject, payload, headers, reply, msgId, sync);
      if (bodyLen > this.maxPayload + FRAME_OVERHEAD) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`payload larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueFetch(
    queue: string,
    consumer: string,
    max: number,
    waitMs: number,
    fromNew: boolean,
    filter = '',
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueFetch(this.writer, id, queue, consumer, max, waitMs, fromNew, filter);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueAck(
    queue: string,
    consumer: string,
    seqs: readonly bigint[],
    sync: boolean,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueAck(this.writer, id, queue, consumer, seqs, sync);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueNack(
    queue: string,
    consumer: string,
    seqs: readonly bigint[],
    delayMs: number,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueNack(this.writer, id, queue, consumer, seqs, delayMs);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueExtend(
    queue: string,
    consumer: string,
    seqs: readonly bigint[],
    extendMs: number,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueExtend(this.writer, id, queue, consumer, seqs, extendMs);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queuePeek(
    queue: string,
    after: bigint,
    before: bigint,
    limit: number,
    subjectFilter: string,
    newestFirst: boolean,
    includePayload: boolean,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueuePeek(this.writer, id, queue, after, before, limit, subjectFilter, newestFirst, includePayload);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueGet(queue: string, seq: bigint, trace?: TraceHeader): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueGet(this.writer, id, queue, seq);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueDelete(queue: string, seqs: readonly bigint[], trace?: TraceHeader): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueDelete(this.writer, id, queue, seqs);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queuePurge(
    queue: string,
    beforeSeq: bigint,
    subjectFilter: string,
    limit: number,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueuePurge(this.writer, id, queue, beforeSeq, subjectFilter, limit);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  queueRequeue(
    queue: string,
    seqs: readonly bigint[],
    all: boolean,
    limit: number,
    subjectFilter: string,
    targetQueue: string,
    targetSubject: string,
    keep: boolean,
    trace?: TraceHeader,
  ): Promise<QueueReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeQueueRequeue(
        this.writer,
        id,
        queue,
        seqs,
        all,
        limit,
        subjectFilter,
        targetQueue,
        targetSubject,
        keep,
      );
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.queuePending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  sql(
    database: string,
    sql: string,
    params: readonly SqlParam[],
    session: string | undefined,
    stale: boolean,
    minLsn: number | bigint | undefined,
    begin = false,
    trace?: TraceHeader,
  ): Promise<SqlAnswer> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeSql(this.writer, id, database, sql, params, session, stale, minLsn, begin);
      if (bodyLen > this.maxPayload) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`request larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.sqlPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  sqlStream(
    database: string,
    sql: string,
    params: readonly SqlParam[],
    session: string | undefined,
    stale: boolean,
    minLsn: number | bigint | undefined,
    trace?: TraceHeader,
  ): TcpSqlStream {
    if (!this.isOpen) {
      const s = new TcpSqlStream(null);
      s.fail(new ClosedError('disconnected'));
      return s;
    }
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeSql(this.writer, id, database, sql, params, session, stale, minLsn);
      if (bodyLen > this.maxPayload) {
        this.writer.truncate(mark);
        const s = new TcpSqlStream(null);
        s.fail(new RangeError(`request larger than ${this.maxPayload} bytes`));
        return s;
      }
    } catch (e) {
      this.writer.truncate(mark);
      const s = new TcpSqlStream(null);
      s.fail(e instanceof Error ? e : new Error(String(e)));
      return s;
    }
    const stream = new TcpSqlStream(() => this.sendSqlCancel(id));
    this.sqlStreams.set(id, stream);
    this.scheduleFlush();
    return stream;
  }

  sendSqlCancel(id: number): void {
    this.sqlStreams.delete(id);
    if (!this.isOpen) return;
    writeSqlCancel(this.writer, id);
    this.scheduleFlush();
  }

  searchOp(body: Uint8Array, trace?: TraceHeader): Promise<DecodedSearchReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeSearch(this.writer, id, body);
      if (bodyLen > this.maxPayload + FRAME_OVERHEAD) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`request larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.searchPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  admin(
    method: string,
    path: string,
    body: Uint8Array | string = EMPTY_BYTES,
    trace?: TraceHeader,
  ): Promise<AdminAnswer> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const bodyLen = writeAdmin(this.writer, id, method, path, body);
      if (bodyLen > this.maxPayload + FRAME_OVERHEAD) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`request larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.adminPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  lock(op: LockOp, trace?: TraceHeader): Promise<LockReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      writeLock(this.writer, id, op);
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.lockPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  timer(op: TimerOp, trace?: TraceHeader): Promise<TimerReply> {
    if (!this.isOpen) return Promise.reject(new ClosedError('disconnected'));
    const id = this.allocId();
    const mark = this.writer.len;
    try {
      this.writeTracePrefix(trace);
      const len = writeTimer(this.writer, id, op, this._protocolVersion);
      if (len > this.maxPayload + FRAME_OVERHEAD) {
        this.writer.truncate(mark);
        return Promise.reject(new RangeError(`request larger than ${this.maxPayload} bytes`));
      }
    } catch (e) {
      this.writer.truncate(mark);
      return Promise.reject(e);
    }
    return new Promise((resolve, reject) => {
      this.timerPending.set(id, { resolve, reject });
      this.scheduleFlush();
    });
  }

  // --- Closing ---

  terminate(): void {
    if (this.phase === 'closed') return;
    const sock = this.socket;
    if (sock) {
      sock.terminate();
    }
    // Ensure closed state even if terminate() did not fire close synchronously.
    this._onClose();
  }

  /** Flush buffered frames and send TCP FIN cleanly, terminating after a short cap if the peer stalls. */
  async closeGraceful(timeoutMs = 300): Promise<void> {
    if (this.isClosed) return;
    this.ending = true;
    this.flushNow();
    if (this.isClosed) return;
    const sock = this.socket;
    if (!sock) {
      this._onClose();
      return;
    }
    const closed = new Promise<void>((resolve) => {
      this.closeResolvers.push(resolve);
    });
    if (this._backlogBytes === 0 && this.writer.len === 0) {
      sock.end();
    }
    const timer = setTimeout(() => this.terminate(), timeoutMs);
    (timer as { unref?: () => void }).unref?.();
    await closed;
    clearTimeout(timer);
  }
}
