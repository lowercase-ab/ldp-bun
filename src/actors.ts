// Virtual actors built into the client (opt-in: `import … from 'ldp-bun/actors'`).
//
// Implements the v1 wire contract in `ldp/docs/actors-workflows.md`, shared
// with the Rust client's `actors` feature: a Bun caller can call actors hosted
// by a Rust process and the other way around. Nothing here is server-side;
// it is built from locks, request/reply, queues and delayed publishes.
//
// The host owns placement (shard locks), one turn at a time per actor,
// deactivation and reminders. State is the application's: an actor kind is
// defined with an activation function, which loads the actor with whatever
// the application has (a database handle, a KV store, config) and writes it
// back in `handle` or `flush`, carrying `ctx.fencingToken` into the write
// (`where fencing_token <= $token`) so a host that lost the shard cannot
// overwrite a newer owner.

import { hostname } from 'node:os';
import type { Client } from './client.ts';
import { nowMs } from './env.ts';
import { LdpError, NoRespondersError } from './errors.ts';
import { checkQueueFor } from './queuecheck.ts';
import type { EnsureQueueOptions, Lock, LockSession, Message } from './types.ts';

/** The contract's major version, part of every subject, lock and key below. */
export const ACTORS_VERSION = 'v1';
/** Shards per actor kind (fixed for v1). */
export const NUM_SHARDS = 64;
/** Default queue collecting durable mailboxes (`actors.v1.q.>`). */
export const DEFAULT_MAILBOX_QUEUE = 'actor_mailboxes';
/** Subjects the mailbox queue collects. */
export const MAILBOX_SUBJECTS = `actors.${ACTORS_VERSION}.q.>`;

// --- Names (the wire contract) ---

const encoder = new TextEncoder();
const KIND_RE = /^[a-z][a-z0-9_]{0,31}$/;
const BAD_ID_CHAR_RE = /[\s\p{Cc}*>]/u;

/** MurmurHash3 (x86, 32-bit, seed 0) of `bytes`. */
export function murmur3(bytes: Uint8Array): number {
  const c1 = 0xcc9e2d51;
  const c2 = 0x1b873593;
  const n = bytes.length;
  const blocks = n & ~3;
  let h = 0;
  let k: number;
  for (let i = 0; i < blocks; i += 4) {
    k = bytes[i]! | (bytes[i + 1]! << 8) | (bytes[i + 2]! << 16) | (bytes[i + 3]! << 24);
    k = Math.imul(k, c1);
    k = (k << 15) | (k >>> 17);
    k = Math.imul(k, c2);
    h ^= k;
    h = (h << 13) | (h >>> 19);
    h = (Math.imul(h, 5) + 0xe6546b64) | 0;
  }
  k = 0;
  switch (n & 3) {
    case 3:
      k ^= bytes[blocks + 2]! << 16;
    // falls through
    case 2:
      k ^= bytes[blocks + 1]! << 8;
    // falls through
    case 1:
      k ^= bytes[blocks]!;
      k = Math.imul(k, c1);
      k = (k << 15) | (k >>> 17);
      k = Math.imul(k, c2);
      h ^= k;
  }
  h ^= n;
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

/** The shard of an actor id: MurmurHash3 (x86, 32-bit, seed 0) of its UTF-8 bytes, mod 64. */
export function shardFor(id: string): number {
  return murmur3(encoder.encode(id)) % NUM_SHARDS;
}

/** Throws unless `kind` is 1–32 of `a-z 0-9 _`, starting with a letter. */
export function validateKind(kind: string): void {
  if (!KIND_RE.test(kind)) {
    throw new LdpError(`invalid actor kind '${kind}': use 1-32 of a-z 0-9 _, starting with a letter`, 'invalid');
  }
}

/** Throws unless `id` is a valid actor id (see the contract). */
export function validateActorId(id: string): void {
  const len = encoder.encode(id).length;
  if (len === 0 || len > 128) throw new LdpError('invalid actor id: must be 1-128 bytes', 'invalid');
  if (BAD_ID_CHAR_RE.test(id)) {
    throw new LdpError(`invalid actor id '${id}': no whitespace, control characters, '*' or '>'`, 'invalid');
  }
  if (id.startsWith('.') || id.endsWith('.') || id.includes('..')) {
    throw new LdpError(`invalid actor id '${id}': no empty dot-separated part`, 'invalid');
  }
}

/** The live (`durable = false`) or durable subject of an actor. */
export function actorSubject(kind: string, id: string, durable = false): string {
  return `actors.${ACTORS_VERSION}.${durable ? 'q' : 's'}.${kind}.${shardFor(id)}.${id}`;
}

/** The lock a host holds while it hosts shard `shard` of `kind`. */
export function shardLockName(kind: string, shard: number): string {
  return `actors/${ACTORS_VERSION}/${kind}/shard/${shard}`;
}

/** The mailbox consumer of shard `shard` of `kind`. */
export function mailboxConsumer(kind: string, shard: number): string {
  return `actors_${ACTORS_VERSION}_${kind}_${shard}`;
}

/** The delayed-message id of an actor's reminder `name`. */
export function reminderMsgId(kind: string, id: string, name: string): string {
  return `actors.${ACTORS_VERSION}:${kind}:${id}:${name}`;
}

/** The stored message id of a durable command. */
export function commandMsgId(kind: string, id: string, commandId: string): string {
  return `actors.${ACTORS_VERSION}:${kind}:${id}:cmd:${commandId}`;
}

/** Reply envelope on the wire. */
export type WireReply<R> = { status: 'ok'; value: R } | { status: 'retry' } | { status: 'error'; message: string };

// --- Errors ---

/** A newer host owns this actor: throw it when a fenced write finds a newer token; the host stops serving the shard. */
export class ActorFencedError extends LdpError {
  constructor(message = 'fenced by a newer shard owner') {
    super(message, 'conflict');
  }
}

/** The actor's handler (or activation) failed on its host. */
export class ActorCallError extends LdpError {
  constructor(
    message: string,
    readonly actorKind: string,
    readonly actorId: string,
  ) {
    super(message, 'internal');
  }
}

// --- Actor definitions ---

/** What `handle` answers, and when it is sent: `Reply.send(v)` or `Reply.sendAfterFlush(v)`. */
export type Reply<R> =
  | { readonly kind: 'send'; readonly value: R }
  | { readonly kind: 'sendAfterFlush'; readonly value: R };

export const Reply = {
  /** Send the reply now. */
  send<R>(value: R): Reply<R> {
    return { kind: 'send', value };
  },
  /** Send the reply once `flush` has saved this request's changes (write-behind kinds; others flush at once). */
  sendAfterFlush<R>(value: R): Reply<R> {
    return { kind: 'sendAfterFlush', value };
  },
};

/** What an actor sees: its identity, its shard's fencing token, and reminders. */
export interface ActorCtx {
  readonly client: Client;
  readonly kind: string;
  readonly id: string;
  readonly shard: number;
  /** The shard lock's fencing token: carry it into writes (`where fencing_token <= $token`) and throw `ActorFencedError` when a newer one is stored. */
  readonly fencingToken: bigint;
  /** True once this host no longer owns the shard. */
  readonly lost: boolean;
  /** Send `payload` to this actor after `delayMs`; scheduling `name` again replaces the pending one. */
  scheduleReminder(name: string, delayMs: number, payload: unknown): Promise<void>;
  /** Cancel a pending reminder; true if one was waiting. */
  cancelReminder(name: string): Promise<boolean>;
}

/** An activated actor: one request at a time (a *turn*), in arrival order. */
export interface Actor<Req = any, Res = any> {
  handle(ctx: ActorCtx, req: Req): Promise<Reply<Res>> | Reply<Res>;
  /** Write-behind kinds: persist pending changes; held `sendAfterFlush` replies go out when it resolves. */
  flush?(ctx: ActorCtx): Promise<void>;
}

/**
 * Makes an actor on its first request (or the first after it was
 * deactivated). A closure, so it can capture what the application loads
 * state with: `(ctx) => Tickets.load(db, ctx)`.
 */
export type Activate<Req = any, Res = any> = (ctx: ActorCtx) => Promise<Actor<Req, Res>> | Actor<Req, Res>;

type ActorOf<F> = F extends (ctx: ActorCtx) => infer A ? Awaited<A> : never;
/** The request type of an activation function. */
export type ReqOf<F> = ActorOf<F> extends Actor<infer Q, any> ? Q : never;
/** The reply value type of an activation function. */
export type ResOf<F> = ActorOf<F> extends Actor<any, infer R> ? R : never;

export interface ActorOptions {
  /** Also take requests through the durable mailbox (`callDurable`), and send reminders there. */
  durable?: boolean;
  /** Hold `sendAfterFlush` replies and call `flush` every `flushIntervalMs` or every `batchSize` held replies. */
  writeBehind?: { flushIntervalMs?: number; batchSize?: number };
  /** Deactivate (after a flush) an actor without turns for this long. Default 5 minutes. */
  idleTimeoutMs?: number;
}

export interface CallOptions {
  /** Overall time to wait, retries included. Default 10 000 ms. */
  timeoutMs?: number;
  signal?: AbortSignal;
}

/**
 * An actor kind by name and types, not connected yet: `connect(client)` gives
 * the `ConnectedActor` that calls it. Needs only the types, not the implementation.
 */
export interface ActorRef<Req, Res> {
  readonly kind: string;
  /** Calls this kind over `client`. */
  connect(client: Client): ConnectedActor<Req, Res>;
}

/** Actors of one kind, connected to a client: call them by id. */
export interface ConnectedActor<Req, Res> {
  readonly kind: string;
  readonly client: Client;
  /** Request/reply over the live subject, retrying while the shard is between owners. */
  call(id: string, req: Req, opts?: CallOptions): Promise<Res>;
  /**
   * Stored request through the durable mailbox: kept until the actor took it,
   * and stored once per `commandId`. The kind must be registered `durable`.
   */
  callDurable(id: string, commandId: string, req: Req, opts?: CallOptions): Promise<Res>;
  /** Fire-and-forget to the live subject (no reply, no retry). */
  send(id: string, req: Req): void;
}

/** An actor kind with its implementation, for hosts; `connect(client)` to call it. */
export interface ActorDefinition<Req = any, Res = any> extends ActorRef<Req, Res> {
  readonly activate: Activate<Req, Res>;
  readonly options: ActorOptions;
}

/** A reference to actors of `kind`, for callers that do not have the implementation. */
export function actorRef<Req, Res>(kind: string): ActorRef<Req, Res> {
  validateKind(kind);
  return {
    kind,
    connect: (client) => ({
      kind,
      client,
      call: (id, req, opts) => callActor<Res>(client, kind, id, req, opts),
      callDurable: (id, commandId, req, opts) => callActorDurable<Res>(client, kind, id, commandId, req, opts),
      send: (id, req) => {
        validateActorId(id);
        client.publish(actorSubject(kind, id), JSON.stringify(req ?? null));
      },
    }),
  };
}

/**
 * Define an actor kind: register it on a host, and `connect(client)` to call
 * it (types inferred from what `activate` returns).
 */
export function defineActor<F extends Activate>(
  kind: string,
  activate: F,
  options: ActorOptions = {},
): ActorDefinition<ReqOf<F>, ResOf<F>> {
  if (options.durable && options.writeBehind) {
    throw new LdpError(`actor kind '${kind}': durable and writeBehind cannot be combined`, 'invalid');
  }
  return { ...actorRef<ReqOf<F>, ResOf<F>>(kind), activate, options };
}

// --- Calling ---

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

function unwrapReply<R>(msg: Message, kind: string, id: string): { retry: true } | { retry: false; value: R } {
  const wire = msg.json<WireReply<R>>();
  if (wire.status === 'ok') return { retry: false, value: wire.value };
  if (wire.status === 'retry') return { retry: true };
  if (wire.status === 'error') throw new ActorCallError(wire.message, kind, id);
  throw new LdpError(`unexpected actor reply status '${(wire as { status?: unknown }).status}'`, 'invalid');
}

async function callActor<R>(client: Client, kind: string, id: string, req: unknown, opts?: CallOptions): Promise<R> {
  validateActorId(id);
  const subject = actorSubject(kind, id);
  const body = JSON.stringify(req ?? null);
  const deadline = nowMs() + (opts?.timeoutMs ?? 10_000);
  for (let attempt = 0; ; attempt++) {
    const left = deadline - nowMs();
    let retryReason: string;
    try {
      const msg = await client.request(subject, body, { timeoutMs: Math.max(1, left), signal: opts?.signal });
      const out = unwrapReply<R>(msg, kind, id);
      if (!out.retry) return out.value;
      retryReason = 'the actor moved between hosts';
    } catch (err) {
      if (!(err instanceof NoRespondersError)) throw err;
      retryReason = `no host serves actor ${kind}/${id}`;
    }
    const wait = Math.min(50 * 2 ** Math.min(attempt, 4), 500);
    if (nowMs() + wait >= deadline) throw new LdpError(`${retryReason} (gave up)`, 'unavailable');
    await sleep(wait);
  }
}

async function callActorDurable<R>(
  client: Client,
  kind: string,
  id: string,
  commandId: string,
  req: unknown,
  opts?: CallOptions,
): Promise<R> {
  validateActorId(id);
  const msg = await client.requestStored(actorSubject(kind, id, true), JSON.stringify(req ?? null), {
    msgId: commandMsgId(kind, id, commandId),
    timeoutMs: opts?.timeoutMs ?? 10_000,
    signal: opts?.signal,
  });
  const out = unwrapReply<R>(msg, kind, id);
  if (out.retry) throw new LdpError('the actor moved between hosts', 'unavailable');
  return out.value;
}

// --- Hosting ---

export interface ActorHostOptions {
  /** The actor kinds this host runs. */
  actors: readonly ActorDefinition[];
  /** Shown on the shard locks. Default `<hostname>:<pid>`. */
  owner?: string;
  /** Queue collecting durable mailboxes. Default `actor_mailboxes`. */
  mailboxQueue?: string;
  /** At most this many shards per kind on this host. Default all 64. */
  maxShardsPerKind?: number;
  /** Lock session lease. Default 15 000 ms. */
  leaseMs?: number;
  /** How often to try to take unowned shards. Default 1 000 ms. */
  acquireIntervalMs?: number;
  /** Stops the host when aborted. Without one, SIGINT and SIGTERM stop it. */
  signal?: AbortSignal;
}

/** A running actor host. */
export class ActorHost {
  private readonly stopCtl = new AbortController();
  private readonly shards = new Map<string, ShardRunner>();
  /**
   * Resolves once the host has stopped and released its shards; rejects if it
   * could not start (durable kinds without a fitting mailbox queue).
   */
  readonly done: Promise<void>;

  constructor(
    private readonly client: Client,
    private readonly opts: ActorHostOptions,
  ) {
    const kinds = new Set<string>();
    for (const def of opts.actors) {
      validateKind(def.kind);
      if (kinds.has(def.kind)) throw new LdpError(`actor kind '${def.kind}' registered twice`, 'invalid');
      kinds.add(def.kind);
    }
    if (opts.signal) {
      if (opts.signal.aborted) this.stopCtl.abort();
      else opts.signal.addEventListener('abort', () => this.stopCtl.abort(), { once: true });
    }
    this.done = this.run();
  }

  /** `kind/shard` of every shard this host owns now. */
  get ownedShards(): string[] {
    return [...this.shards.keys()].sort();
  }

  /** Stop taking requests, finish and flush running turns, then release every shard. */
  async stop(): Promise<void> {
    this.stopCtl.abort();
    await this.done.catch(() => {});
  }

  private async run(): Promise<void> {
    if (this.opts.actors.some((def) => def.options.durable)) {
      const queue = this.opts.mailboxQueue ?? DEFAULT_MAILBOX_QUEUE;
      await checkQueueFor(this.client, queue, MAILBOX_SUBJECTS, false, 'durable actors');
    }
    const stop = this.stopCtl.signal;
    const owner = this.opts.owner ?? `${hostname()}:${process.pid}`;
    while (!stop.aborted) {
      let session: LockSession;
      try {
        session = await this.client.lockSession({ leaseMs: this.opts.leaseMs ?? 15_000, owner });
      } catch {
        await abortableSleep(1_000, stop);
        continue;
      }
      const lost = new AbortController();
      const sessionTimer = setInterval(() => {
        if (session.lost) lost.abort();
      }, 200);
      try {
        while (!stop.aborted && !lost.signal.aborted) {
          await this.acquirePass(session);
          await abortableSleep(this.opts.acquireIntervalMs ?? 1_000, stop, lost.signal);
        }
      } finally {
        clearInterval(sessionTimer);
        // Stop every shard: flushing while the locks are still ours.
        await Promise.allSettled([...this.shards.values()].map((s) => s.stop()));
        this.shards.clear();
        await session.close().catch(() => {});
      }
      if (!stop.aborted) await abortableSleep(1_000, stop);
    }
  }

  private async acquirePass(session: LockSession): Promise<void> {
    const max = Math.min(NUM_SHARDS, this.opts.maxShardsPerKind ?? NUM_SHARDS);
    for (const def of this.opts.actors) {
      let owned = 0;
      for (const key of this.shards.keys()) if (key.startsWith(`${def.kind}/`)) owned++;
      for (let shard = 0; shard < NUM_SHARDS && owned < max; shard++) {
        if (this.stopCtl.signal.aborted || session.lost) return;
        const key = `${def.kind}/${shard}`;
        if (this.shards.has(key)) continue;
        let lock: Lock | null;
        try {
          lock = await session.lock(shardLockName(def.kind, shard), { mode: 'write', waitMs: 0 });
        } catch {
          return;
        }
        if (!lock) continue;
        const runner = new ShardRunner(this.client, this.opts, def, shard, lock, () => {
          if (this.shards.get(key) === runner) this.shards.delete(key);
        });
        this.shards.set(key, runner);
        owned++;
      }
    }
  }
}

/**
 * The mailbox queue durable actors need: it collects `actors.v1.q.>` and keeps
 * every message (never `latestPerSubject`, which would drop commands). For an
 * admin manifest: `{ queues: { [DEFAULT_MAILBOX_QUEUE]: mailboxQueueSpec() } }`.
 */
export function mailboxQueueSpec(): EnsureQueueOptions {
  return { subjects: [MAILBOX_SUBJECTS], tier: 'durable' };
}

/** Start an actor host; it runs until `stop()` (or its signal, or SIGINT/SIGTERM without one). */
export function startActorHost(client: Client, opts: ActorHostOptions): ActorHost {
  const host = new ActorHost(client, opts);
  if (!opts.signal) {
    const onSignal = () => void host.stop();
    process.once('SIGINT', onSignal);
    process.once('SIGTERM', onSignal);
    void host.done
      .catch(() => {})
      .finally(() => {
        process.off('SIGINT', onSignal);
        process.off('SIGTERM', onSignal);
      });
  }
  return host;
}

/** Run an actor host until it is stopped (its signal, or SIGINT/SIGTERM without one). */
export async function runActorHost(client: Client, opts: ActorHostOptions): Promise<void> {
  await startActorHost(client, opts).done;
}

function abortableSleep(ms: number, ...signals: AbortSignal[]): Promise<void> {
  return new Promise((resolve) => {
    if (signals.some((s) => s.aborted)) return resolve();
    const done = () => {
      clearTimeout(t);
      for (const s of signals) s.removeEventListener('abort', done);
      resolve();
    };
    const t = setTimeout(done, ms);
    for (const s of signals) s.addEventListener('abort', done, { once: true });
  });
}

type Answer = (wire: WireReply<unknown>) => void;
type Outcome = 'done' | 'fenced';

interface Slot {
  ctx: ActorCtx;
  actor?: Actor;
  held: Array<{ answer: Answer; value: unknown }>;
  chain: Promise<unknown>;
  pending: number;
  lastUsed: number;
}

/** Everything one host does for one shard of one kind while it holds the shard lock. */
class ShardRunner {
  private readonly slots = new Map<string, Slot>();
  private readonly timers: ReturnType<typeof setInterval>[] = [];
  private readonly stopCtl = new AbortController();
  private readonly sub;
  private readonly mailbox: Promise<void> | null;
  private stopping: Promise<void> | null = null;

  constructor(
    private readonly client: Client,
    private readonly hostOpts: ActorHostOptions,
    private readonly def: ActorDefinition,
    private readonly shard: number,
    private readonly lock: Lock,
    private readonly onStopped: () => void,
  ) {
    const kind = def.kind;
    const live = `actors.${ACTORS_VERSION}.s.${kind}.${shard}.`;
    this.sub = client.subscribe(`${live}>`, (msg) => {
      if (!msg.subject.startsWith(live)) return;
      const answer: Answer = (wire) => {
        msg.respond(JSON.stringify(wire));
      };
      if (this.stopCtl.signal.aborted) return answer({ status: 'retry' });
      let req: unknown;
      try {
        req = msg.payload.length === 0 ? null : msg.json();
      } catch {
        return answer({ status: 'error', message: 'request is not JSON' });
      }
      void this.dispatch(msg.subject.slice(live.length), req, answer).then((outcome) => {
        if (outcome === 'fenced') answer({ status: 'retry' });
      });
    });
    this.mailbox = def.options.durable ? this.runMailbox() : null;
    const wb = def.options.writeBehind;
    if (wb) {
      this.timers.push(
        setInterval(() => {
          for (const [id, slot] of this.slots) {
            if (slot.held.length > 0) void this.enqueue(id, slot, () => this.flushSlot(slot));
          }
        }, wb.flushIntervalMs ?? 250),
      );
    }
    const idleMs = def.options.idleTimeoutMs ?? 5 * 60_000;
    this.timers.push(setInterval(() => this.evictIdle(idleMs), Math.min(idleMs, 30_000)));
    this.timers.push(
      setInterval(() => {
        if (this.lock.lost) void this.stop();
      }, 200),
    );
  }

  private makeCtx(id: string): ActorCtx {
    const { client, def, shard, lock } = this;
    const kind = def.kind;
    return {
      client,
      kind,
      id,
      shard,
      fencingToken: lock.token,
      get lost() {
        return lock.lost;
      },
      async scheduleReminder(name: string, delayMs: number, payload: unknown) {
        await client.publishDelayed(actorSubject(kind, id, Boolean(def.options.durable)), JSON.stringify(payload ?? null), {
          delayMs,
          msgId: reminderMsgId(kind, id, name),
        });
      },
      cancelReminder(name: string) {
        return client.cancelDelayed(reminderMsgId(kind, id, name));
      },
    };
  }

  private enqueue<T>(id: string, slot: Slot, fn: () => Promise<T>): Promise<T> {
    slot.pending++;
    const next = slot.chain.then(fn).finally(() => {
      slot.pending--;
      slot.lastUsed = nowMs();
    });
    slot.chain = next.catch(() => {});
    return next;
  }

  /** Run one turn. Resolves `fenced`, unanswered, when this host no longer owns the actor. */
  private dispatch(id: string, req: unknown, answer: Answer): Promise<Outcome> {
    try {
      validateActorId(id);
    } catch (err) {
      answer({ status: 'error', message: (err as Error).message });
      return Promise.resolve('done');
    }
    let slot = this.slots.get(id);
    if (!slot) {
      slot = { ctx: this.makeCtx(id), held: [], chain: Promise.resolve(), pending: 0, lastUsed: nowMs() };
      this.slots.set(id, slot);
    }
    const s = slot;
    return this.enqueue(id, s, async (): Promise<Outcome> => {
      if (this.lock.lost) return 'fenced';
      try {
        s.actor ??= await this.def.activate(s.ctx);
        const turn = await s.actor.handle(s.ctx, req);
        if (turn.kind === 'sendAfterFlush' && this.def.options.writeBehind) {
          s.held.push({ answer, value: turn.value });
          if (s.held.length >= (this.def.options.writeBehind.batchSize ?? 200)) await this.flushSlot(s);
        } else if (turn.kind === 'sendAfterFlush' && s.actor.flush) {
          await s.actor.flush(s.ctx);
          answer({ status: 'ok', value: turn.value });
        } else {
          answer({ status: 'ok', value: turn.value });
        }
        return 'done';
      } catch (err) {
        if (err instanceof ActorFencedError) {
          this.fenced();
          return 'fenced';
        }
        answer({ status: 'error', message: err instanceof Error ? err.message : String(err) });
        // Its in-memory state may be half-changed: deactivate (after flushing what was confirmed).
        await this.flushSlot(s).catch(() => {});
        if (this.slots.get(id) === s) this.slots.delete(id);
        return 'done';
      }
    });
  }

  private async flushSlot(slot: Slot): Promise<void> {
    const held = slot.held.splice(0);
    try {
      if (slot.actor?.flush) await slot.actor.flush(slot.ctx);
      for (const h of held) h.answer({ status: 'ok', value: h.value });
    } catch (err) {
      if (err instanceof ActorFencedError) {
        for (const h of held) h.answer({ status: 'retry' });
        this.fenced();
        return;
      }
      slot.held.unshift(...held);
      throw err;
    }
  }

  private evictIdle(idleMs: number): void {
    const now = nowMs();
    for (const [id, slot] of this.slots) {
      if (slot.pending > 0 || now - slot.lastUsed < idleMs) continue;
      void this.enqueue(id, slot, async () => {
        if (slot.pending > 1) return;
        await this.flushSlot(slot);
        if (this.slots.get(id) === slot && slot.pending <= 1) this.slots.delete(id);
      }).catch(() => {});
    }
  }

  private fenced(): void {
    // A newer owner wrote with a higher token: this shard is no longer ours.
    for (const slot of this.slots.values()) {
      for (const h of slot.held.splice(0)) h.answer({ status: 'retry' });
    }
    void this.stop(false);
  }

  private async runMailbox(): Promise<void> {
    const durablePrefix = `actors.${ACTORS_VERSION}.q.${this.def.kind}.${this.shard}.`;
    const consumer = this.client
      .queue(this.hostOpts.mailboxQueue ?? DEFAULT_MAILBOX_QUEUE)
      .consumer(mailboxConsumer(this.def.kind, this.shard))
      .filter(`${durablePrefix}>`)
      .batch(32);
    const inflight = new Set<Promise<void>>();
    while (!this.stopCtl.signal.aborted && !this.lock.lost) {
      let d;
      try {
        d = await consumer.poll(500);
      } catch {
        await abortableSleep(500, this.stopCtl.signal);
        continue;
      }
      if (!d || d.kind !== 'message') continue;
      const m = d.message;
      if (!m.subject.startsWith(durablePrefix)) {
        await consumer.ack([m.seq]).catch(() => {});
        continue;
      }
      const answer: Answer = (wire) => {
        if (m.reply) this.client.publish(m.reply, JSON.stringify(wire));
      };
      let req: unknown;
      try {
        req = m.payload.length === 0 ? null : m.json();
      } catch {
        answer({ status: 'error', message: 'request is not JSON' });
        await consumer.ack([m.seq]).catch(() => {});
        continue;
      }
      const p = this.dispatch(m.subject.slice(durablePrefix.length), req, answer).then(async (outcome) => {
        // Fenced: neither answered nor acknowledged, so the next owner gets it.
        if (outcome === 'done') await consumer.ack([m.seq]).catch(() => {});
      });
      const tracked = p.finally(() => inflight.delete(tracked));
      inflight.add(tracked);
      if (inflight.size >= 64) await Promise.race(inflight);
    }
    await Promise.allSettled(inflight);
  }

  /** Stop: answer `retry` to new requests, finish turns, flush (if still owned), release the lock. */
  stop(flush = true): Promise<void> {
    this.stopping ??= (async () => {
      // New live requests are answered `retry` while turns finish; the
      // subscription stays until then, so none is dropped unanswered.
      this.stopCtl.abort();
      for (const t of this.timers) clearInterval(t);
      await this.mailbox;
      await Promise.allSettled([...this.slots.values()].map((s) => s.chain));
      if (flush && !this.lock.lost) {
        await Promise.allSettled(
          [...this.slots.entries()].map(([id, slot]) => this.enqueue(id, slot, () => this.flushSlot(slot))),
        );
      }
      for (const slot of this.slots.values()) {
        for (const h of slot.held.splice(0)) h.answer({ status: 'retry' });
      }
      this.slots.clear();
      await this.sub.drain();
      await this.lock.release().catch(() => {});
      this.onStopped();
    })();
    return this.stopping;
  }
}
