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
import { FencedError, LdpError, NoRespondersError } from './errors.ts';
import { checkQueueFor } from './queuecheck.ts';
import type { EnsureQueueOptions, Lock, LockSession, Message, Subscription } from './types.ts';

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

/** The presence lock a healthy host holds for `kind` on its lock session. */
export function hostLockName(kind: string, sessionId: bigint | number): string {
  return `actors/${ACTORS_VERSION}/${kind}/host/${sessionId}`;
}

/** Subject used for fire-and-forget shard release hints for `kind`. */
export function releaseHintSubject(kind: string): string {
  return `actors.${ACTORS_VERSION}.released.${kind}`;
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

function isFencedError(err: unknown): boolean {
  return err instanceof ActorFencedError || err instanceof FencedError;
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

/** Why an activated actor is being deactivated. */
export type DeactivateReason = 'idle' | 'requested' | 'shutdown' | 'rebalance' | 'fenced' | 'failed';

/** What an actor sees: its identity, its shard's fencing token, lifecycle hooks, and reminders. */
export interface ActorCtx {
  readonly client: Client;
  readonly kind: string;
  readonly id: string;
  readonly shard: number;
  /** The shard lock's fencing token: carry it into writes (`where fencing_token <= $token`) and throw `ActorFencedError` / `FencedError` when a newer one is stored. */
  readonly fencingToken: bigint;
  /** True once this host no longer owns the shard. */
  readonly lost: boolean;
  /** True once `host.beginDrain()` has been called. */
  readonly draining: boolean;
  /** Aborted once `host.beginDrain()` is called. */
  readonly drainSignal: AbortSignal;
  /** Aborted once this actor activation begins deactivating. */
  readonly signal: AbortSignal;
  /**
   * Spawn a background task tied to this actor activation. On deactivation,
   * `signal` aborts and all spawned tasks are awaited (up to `backgroundStopTimeoutMs`)
   * before `onDeactivate` and `flush`.
   */
  spawnBackground(fn: (signal: AbortSignal) => Promise<void> | void): void;
  /** Reset this actor's idle timer (for example from a pub/sub-driven background loop). */
  touch(): void;
  /** Request deactivation of this actor after the current turn (or immediately if idle). */
  deactivate(): void;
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
  /** Called when the actor deactivates (after background tasks stop and before `flush`, and even when fenced or failed). */
  onDeactivate?(ctx: ActorCtx, reason: DeactivateReason): Promise<void> | void;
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
  /** Deactivate (after a flush) an actor without turns or `touch()` for this long. `0` disables automatic idle deactivation. Default 5 minutes. */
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
  /** How often to check for cooperative shard rebalancing across healthy hosts. `0` disables. Default 5 000 ms. */
  rebalanceIntervalMs?: number;
  /** How long to wait for `spawnBackground` tasks to exit on deactivation before continuing. Default 5 000 ms. */
  backgroundStopTimeoutMs?: number;
  /** Stops the host when aborted. Without one, SIGINT and SIGTERM stop it. */
  signal?: AbortSignal;
}

interface ClusterKindView {
  healthyHosts: bigint[];
  heldShards: Set<number>;
  peerCounts: Map<bigint, number>;
}

function fairShareTarget(hostIndex: number, hostCount: number): number {
  if (hostCount <= 0) return NUM_SHARDS;
  const base = Math.floor(NUM_SHARDS / hostCount);
  const rem = NUM_SHARDS % hostCount;
  return base + (hostIndex < rem ? 1 : 0);
}

async function publishReleaseHints(client: Client, byKind: Map<string, number[]>): Promise<void> {
  for (const [kind, shards] of byKind) {
    if (shards.length === 0) continue;
    const unique = [...new Set(shards)].sort((a, b) => a - b);
    try {
      client.publish(releaseHintSubject(kind), JSON.stringify({ shards: unique }));
    } catch {
      // ignore if client is closing
    }
  }
}

async function inspectKindLocks(
  client: Client,
  kind: string,
  mySession: bigint,
  hasPresence: boolean,
): Promise<ClusterKindView | null> {
  const prefix = `actors/${ACTORS_VERSION}/${kind}/`;
  let infos;
  try {
    infos = await client.listLocks(prefix);
  } catch {
    return null;
  }
  const hostPrefix = `${prefix}host/`;
  const shardPrefix = `${prefix}shard/`;
  const hostSet = new Set<bigint>();
  const heldShards = new Set<number>();
  const peerCounts = new Map<bigint, number>();
  for (const info of infos) {
    if (info.holders.length === 0) continue;
    if (info.name.startsWith(hostPrefix)) {
      const rest = info.name.slice(hostPrefix.length);
      if (/^[0-9]+$/.test(rest)) hostSet.add(BigInt(rest));
    } else if (info.name.startsWith(shardPrefix)) {
      const shard = Number(info.name.slice(shardPrefix.length));
      if (Number.isInteger(shard) && shard >= 0 && shard < NUM_SHARDS) {
        heldShards.add(shard);
        const holder = info.holders[0];
        if (holder && holder.session !== 0n) {
          peerCounts.set(holder.session, (peerCounts.get(holder.session) ?? 0) + 1);
        }
      }
    }
  }
  if (hasPresence) hostSet.add(mySession);
  const healthyHosts = [...hostSet].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return { healthyHosts, heldShards, peerCounts };
}

/** A running actor host. */
export class ActorHost {
  private readonly stopCtl = new AbortController();
  private readonly drainCtl = new AbortController();
  private readonly shards = new Map<string, ShardRunner>();
  private readonly stateListeners = new Set<() => void>();
  private hintWakeCtl = new AbortController();
  private activeWakeCtl = new AbortController();
  private readonly pendingHints = new Map<string, Set<number>>();
  private _activeActors = 0;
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

  /** Number of currently activated actors across all shards on this host. */
  get activeActors(): number {
    return this._activeActors;
  }

  /** True once `beginDrain()` has been called. */
  get draining(): boolean {
    return this.drainCtl.signal.aborted;
  }

  /**
   * Begin graceful drain: stop acquiring new shards, drop host presence locks,
   * flip `ctx.draining` to `true`, immediately shed empty shards, and shed
   * remaining shards as their actors deactivate.
   */
  beginDrain(): void {
    if (!this.drainCtl.signal.aborted) {
      this.drainCtl.abort();
      this.notifyStateChanged();
    }
  }

  /**
   * Begin draining and wait up to `timeoutMs` until all actors have deactivated
   * and all shards have been shed. Returns `true` if fully drained.
   */
  async waitDrained(timeoutMs: number): Promise<boolean> {
    this.beginDrain();
    if (this._activeActors === 0 && this.shards.size === 0) return true;
    const deadline = nowMs() + Math.max(0, timeoutMs);
    return new Promise<boolean>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const onState = () => {
        if (this._activeActors === 0 && this.shards.size === 0) {
          cleanup();
          resolve(true);
        }
      };
      const cleanup = () => {
        if (timer !== undefined) clearTimeout(timer);
        this.stateListeners.delete(onState);
      };
      this.stateListeners.add(onState);
      const left = deadline - nowMs();
      if (left <= 0) {
        cleanup();
        resolve(this._activeActors === 0 && this.shards.size === 0);
        return;
      }
      timer = setTimeout(() => {
        cleanup();
        resolve(this._activeActors === 0 && this.shards.size === 0);
      }, left);
    });
  }

  /** Stop taking requests, finish and flush running turns, then release every shard. */
  async stop(): Promise<void> {
    this.stopCtl.abort();
    await this.done.catch(() => {});
  }

  private notifyStateChanged(): void {
    this.activeWakeCtl.abort();
    for (const cb of this.stateListeners) cb();
  }

  private adjustActiveActors(delta: number): void {
    this._activeActors = Math.max(0, this._activeActors + delta);
    this.notifyStateChanged();
  }

  private async run(): Promise<void> {
    if (this.opts.actors.some((def) => def.options.durable)) {
      const queue = this.opts.mailboxQueue ?? DEFAULT_MAILBOX_QUEUE;
      await checkQueueFor(this.client, queue, MAILBOX_SUBJECTS, false, 'durable actors');
    }
    const stop = this.stopCtl.signal;
    const owner = this.opts.owner ?? `${hostname()}:${process.pid}`;
    const acquireMs = this.opts.acquireIntervalMs ?? 1_000;
    const rebalanceMs = this.opts.rebalanceIntervalMs ?? 5_000;
    const rebalanceEnabled = rebalanceMs > 0;
    const cooldownMs = Math.max(acquireMs * 3, 2_000);

    const hintSubs: Subscription[] = [];
    for (const def of this.opts.actors) {
      const kind = def.kind;
      hintSubs.push(
        this.client.subscribe(releaseHintSubject(kind), (msg) => {
          if (this.drainCtl.signal.aborted || stop.aborted) return;
          try {
            const parsed = msg.json<{ shards?: unknown }>();
            if (!Array.isArray(parsed.shards)) return;
            let set = this.pendingHints.get(kind);
            let added = false;
            for (const s of parsed.shards) {
              if (typeof s === 'number' && Number.isInteger(s) && s >= 0 && s < NUM_SHARDS) {
                const key = `${kind}/${s}`;
                if (!this.shards.has(key)) {
                  if (!set) {
                    set = new Set<number>();
                    this.pendingHints.set(kind, set);
                  }
                  set.add(s);
                  added = true;
                }
              }
            }
            if (added) this.hintWakeCtl.abort();
          } catch {
            // ignore malformed hints
          }
        }),
      );
    }

    try {
      while (!stop.aborted) {
        let session: LockSession;
        try {
          session = await this.client.lockSession({ leaseMs: this.opts.leaseMs ?? 15_000, owner });
        } catch {
          await abortableSleep(1_000, stop);
          continue;
        }

        const presenceLocks = new Map<string, Lock>();
        if (!this.drainCtl.signal.aborted) {
          for (const def of this.opts.actors) {
            if (stop.aborted || this.drainCtl.signal.aborted || session.lost) break;
            try {
              const lock = await session.lock(hostLockName(def.kind, session.id), { mode: 'write', waitMs: 0 });
              if (lock) presenceLocks.set(def.kind, lock);
            } catch {
              break;
            }
          }
        }

        const shedCooldown = new Map<string, number>();
        const recentlyShed = new Set<string>();
        const unownedStreak = new Map<string, number>();
        const shedPausedFor = new Map<string, string>();
        let knownMultiHost = false;
        let lastRebalance = nowMs();

        const lost = new AbortController();
        const sessionTimer = setInterval(() => {
          if (session.lost) lost.abort();
        }, 200);

        try {
          while (!stop.aborted && !lost.signal.aborted) {
            const now = nowMs();
            for (const [k, until] of shedCooldown) {
              if (until <= now) shedCooldown.delete(k);
            }

            if (this.drainCtl.signal.aborted) {
              if (presenceLocks.size > 0) {
                const locks = [...presenceLocks.values()];
                presenceLocks.clear();
                await Promise.allSettled(locks.map((l) => l.release()));
              }
              const emptyKeys: string[] = [];
              for (const [key, runner] of this.shards) {
                if (runner.activeActors === 0) emptyKeys.push(key);
              }
              if (emptyKeys.length > 0) {
                const released = new Map<string, number[]>();
                await Promise.allSettled(
                  emptyKeys.map(async (key) => {
                    const runner = this.shards.get(key);
                    if (!runner) return;
                    this.shards.delete(key);
                    const clean = await runner.stop('rebalance');
                    if (clean) {
                      const list = released.get(runner.kind) ?? [];
                      list.push(runner.shardIndex);
                      released.set(runner.kind, list);
                    }
                  }),
                );
                this.notifyStateChanged();
                await publishReleaseHints(this.client, released);
              }
            } else {
              const doRebalance = rebalanceEnabled && now - lastRebalance >= rebalanceMs;
              if (doRebalance) lastRebalance = now;

              const toShed: string[] = [];
              const maxCap = Math.min(NUM_SHARDS, this.opts.maxShardsPerKind ?? NUM_SHARDS);

              for (const def of this.opts.actors) {
                if (stop.aborted || this.drainCtl.signal.aborted || session.lost) break;
                const kind = def.kind;
                let myOwned = 0;
                for (const key of this.shards.keys()) if (key.startsWith(`${kind}/`)) myOwned++;

                const view = rebalanceEnabled
                  ? await inspectKindLocks(this.client, kind, session.id, presenceLocks.has(kind))
                  : null;

                let myTarget = maxCap;
                const hostSig = view ? view.healthyHosts.join(',') : '';
                if (view) {
                  knownMultiHost = view.healthyHosts.length > 1;
                  if (shedPausedFor.get(kind) !== undefined && shedPausedFor.get(kind) !== hostSig) {
                    shedPausedFor.delete(kind);
                  }
                  const idx = view.healthyHosts.indexOf(session.id);
                  if (idx >= 0) myTarget = Math.min(maxCap, fairShareTarget(idx, view.healthyHosts.length));
                  for (let s = 0; s < NUM_SHARDS; s++) {
                    const sk = `${kind}/${s}`;
                    if (view.heldShards.has(s)) unownedStreak.delete(sk);
                    else unownedStreak.set(sk, (unownedStreak.get(sk) ?? 0) + 1);
                  }
                }

                // Candidate order: hinted shards first, then rotated 0..64.
                const hinted = this.pendingHints.get(kind);
                this.pendingHints.delete(kind);
                const start = Number((session.id * 17n) % BigInt(NUM_SHARDS));
                const seen = new Uint8Array(NUM_SHARDS);
                const order: number[] = [];
                if (hinted) {
                  for (const s of hinted) {
                    if (!seen[s]) {
                      seen[s] = 1;
                      order.push(s);
                    }
                  }
                }
                for (let offset = 0; offset < NUM_SHARDS; offset++) {
                  const s = (start + offset) % NUM_SHARDS;
                  if (!seen[s]) order.push(s);
                }

                const passLimit = view ? 2 : 1;
                for (let pass = 0; pass < passLimit; pass++) {
                  const cap = pass === 0 ? myTarget : maxCap;
                  if (myOwned >= cap) continue;
                  for (const shard of order) {
                    if (myOwned >= cap || stop.aborted || this.drainCtl.signal.aborted || session.lost) break;
                    const key = `${kind}/${shard}`;
                    if (this.shards.has(key) || shedCooldown.has(key)) continue;
                    if (view) {
                      if (view.heldShards.has(shard)) continue;
                      if (pass === 1 && view.healthyHosts.length > 1 && (unownedStreak.get(key) ?? 0) < 2) {
                        continue;
                      }
                    }
                    let lock: Lock | null;
                    try {
                      lock = await session.lock(shardLockName(kind, shard), { mode: 'write', waitMs: 0 });
                    } catch {
                      break;
                    }
                    if (!lock) continue;
                    if (pass === 1 && recentlyShed.delete(key) && view) {
                      shedPausedFor.set(kind, hostSig);
                    } else {
                      recentlyShed.delete(key);
                    }
                    unownedStreak.delete(key);
                    const runner = new ShardRunner(
                      this.client,
                      this.opts,
                      def,
                      shard,
                      lock,
                      this.drainCtl.signal,
                      (delta) => this.adjustActiveActors(delta),
                      () => {
                        if (this.shards.get(key) === runner) {
                          this.shards.delete(key);
                          this.notifyStateChanged();
                        }
                      },
                    );
                    this.shards.set(key, runner);
                    this.notifyStateChanged();
                    myOwned++;
                  }
                }

                if (
                  doRebalance &&
                  view &&
                  view.healthyHosts.length > 1 &&
                  shedPausedFor.get(kind) !== hostSig &&
                  myOwned > myTarget
                ) {
                  const peerNeeds = view.healthyHosts.some((hid, idx) => {
                    if (hid === session.id) return false;
                    return (view.peerCounts.get(hid) ?? 0) < fairShareTarget(idx, view.healthyHosts.length);
                  });
                  if (peerNeeds) {
                    const excess = myOwned - myTarget;
                    const mine: Array<{ active: number; shard: number; key: string }> = [];
                    for (const [k, r] of this.shards) {
                      if (r.kind === kind) mine.push({ active: r.activeActors, shard: r.shardIndex, key: k });
                    }
                    mine.sort((a, b) => a.active - b.active || a.shard - b.shard);
                    let activeShed = 0;
                    let totalShed = 0;
                    for (const item of mine) {
                      if (totalShed >= Math.min(excess, 16)) break;
                      if (item.active > 0 && activeShed >= 4) break;
                      toShed.push(item.key);
                      totalShed++;
                      if (item.active > 0) activeShed++;
                    }
                  }
                }
              }

              if (toShed.length > 0) {
                const released = new Map<string, number[]>();
                const cdUntil = nowMs() + cooldownMs;
                await Promise.allSettled(
                  toShed.map(async (key) => {
                    const runner = this.shards.get(key);
                    if (!runner) return;
                    this.shards.delete(key);
                    const clean = await runner.stop('rebalance');
                    if (clean) {
                      const list = released.get(runner.kind) ?? [];
                      list.push(runner.shardIndex);
                      released.set(runner.kind, list);
                    }
                    shedCooldown.set(key, cdUntil);
                    recentlyShed.add(key);
                  }),
                );
                this.notifyStateChanged();
                await publishReleaseHints(this.client, released);
              }
            }

            if (stop.aborted || lost.signal.aborted) break;
            if (this.drainCtl.signal.aborted) {
              let hasEmpty = false;
              for (const r of this.shards.values()) {
                if (r.activeActors === 0) {
                  hasEmpty = true;
                  break;
                }
              }
              if (hasEmpty) continue;
            }
            const sleepMs =
              rebalanceEnabled && !this.drainCtl.signal.aborted
                ? Math.min(acquireMs, Math.max(0, rebalanceMs - (nowMs() - lastRebalance)))
                : acquireMs;
            this.hintWakeCtl = new AbortController();
            this.activeWakeCtl = new AbortController();
            const wakeSignals: AbortSignal[] = [stop, lost.signal];
            if (this.drainCtl.signal.aborted) {
              wakeSignals.push(this.activeWakeCtl.signal);
            } else {
              wakeSignals.push(this.drainCtl.signal, this.hintWakeCtl.signal);
            }
            if (this.pendingHints.size > 0 && !this.drainCtl.signal.aborted) {
              // Hints arrived while we were mid-pass; loop right away (with tiny jitter if multi-host).
              if (knownMultiHost) await abortableSleep(5 + Math.floor(Math.random() * 21), stop, lost.signal, this.drainCtl.signal);
            } else {
              await abortableSleep(sleepMs, ...wakeSignals);
              if (this.hintWakeCtl.signal.aborted && knownMultiHost && !this.drainCtl.signal.aborted) {
                await abortableSleep(5 + Math.floor(Math.random() * 21), stop, lost.signal, this.drainCtl.signal);
              }
            }
          }
        } finally {
          clearInterval(sessionTimer);
          const locks = [...presenceLocks.values()];
          presenceLocks.clear();
          await Promise.allSettled(locks.map((l) => l.release()));
          const released = new Map<string, number[]>();
          await Promise.allSettled(
            [...this.shards.values()].map(async (s) => {
              const clean = await s.stop('shutdown');
              if (clean) {
                const list = released.get(s.kind) ?? [];
                list.push(s.shardIndex);
                released.set(s.kind, list);
              }
            }),
          );
          this.shards.clear();
          this.notifyStateChanged();
          await session.close().catch(() => {});
          await publishReleaseHints(this.client, released);
        }
        if (!stop.aborted) await abortableSleep(1_000, stop);
      }
    } finally {
      await Promise.allSettled(hintSubs.map((s) => s.drain()));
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

interface ActivationState {
  ctx: ActorCtx;
  stopCtl: AbortController;
  bgTasks: Set<Promise<void>>;
  closed: boolean;
  deactivateRequested: boolean;
  inTurn: boolean;
}

interface Slot {
  actor?: Actor;
  activation?: ActivationState;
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
  private stopping: Promise<boolean> | null = null;
  private wasFenced = false;
  private _activeActors = 0;

  constructor(
    private readonly client: Client,
    private readonly hostOpts: ActorHostOptions,
    private readonly def: ActorDefinition,
    private readonly shard: number,
    private readonly lock: Lock,
    private readonly drainSignal: AbortSignal,
    private readonly onActiveChanged: (delta: number) => void,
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
            if (slot.held.length > 0 && slot.actor && slot.activation) {
              const a = slot.actor;
              const act = slot.activation;
              void this.enqueue(id, slot, () => this.flushSlot(slot, a, act.ctx));
            }
          }
        }, wb.flushIntervalMs ?? 250),
      );
    }
    const idleMs = def.options.idleTimeoutMs ?? 5 * 60_000;
    if (idleMs > 0) {
      this.timers.push(setInterval(() => this.evictIdle(idleMs), Math.min(idleMs, 30_000)));
    }
    this.timers.push(
      setInterval(() => {
        if (this.lock.lost) void this.stop('shutdown', false);
      }, 200),
    );
  }

  get kind(): string {
    return this.def.kind;
  }

  get shardIndex(): number {
    return this.shard;
  }

  get activeActors(): number {
    return this._activeActors;
  }

  private makeActivation(id: string, slot: Slot): ActivationState {
    const { client, def, shard, lock, drainSignal } = this;
    const kind = def.kind;
    const stopCtl = new AbortController();
    const bgTasks = new Set<Promise<void>>();
    const act: ActivationState = {
      ctx: undefined as unknown as ActorCtx,
      stopCtl,
      bgTasks,
      closed: false,
      deactivateRequested: false,
      inTurn: false,
    };
    act.ctx = {
      client,
      kind,
      id,
      shard,
      fencingToken: lock.token,
      get lost() {
        return lock.lost;
      },
      get draining() {
        return drainSignal.aborted;
      },
      drainSignal,
      signal: stopCtl.signal,
      spawnBackground(fn: (signal: AbortSignal) => Promise<void> | void) {
        if (act.closed || stopCtl.signal.aborted) return;
        const p = Promise.resolve()
          .then(() => fn(stopCtl.signal))
          .catch(() => {})
          .finally(() => {
            bgTasks.delete(p);
          });
        bgTasks.add(p);
      },
      touch() {
        slot.lastUsed = nowMs();
      },
      deactivate: () => {
        if (act.deactivateRequested) return;
        act.deactivateRequested = true;
        if (!act.inTurn) {
          void this.enqueue(id, slot, async () => {
            if (slot.activation === act) {
              await this.deactivateSlot(id, slot, 'requested');
              if (this.slots.get(id) === slot && slot.pending <= 1) this.slots.delete(id);
            }
          }).catch(() => {});
        }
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
    return act;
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
      slot = { held: [], chain: Promise.resolve(), pending: 0, lastUsed: nowMs() };
      this.slots.set(id, slot);
    }
    const s = slot;
    return this.enqueue(id, s, async (): Promise<Outcome> => {
      if (this.lock.lost || this.wasFenced) return 'fenced';
      if (!s.actor || !s.activation) {
        const act = this.makeActivation(id, s);
        s.activation = act;
        act.inTurn = true;
        try {
          s.actor = await this.def.activate(act.ctx);
          this._activeActors++;
          this.onActiveChanged(1);
        } catch (err) {
          await this.stopBgTasks(act);
          s.activation = undefined;
          if (isFencedError(err)) {
            this.fenced();
            return 'fenced';
          }
          answer({ status: 'error', message: err instanceof Error ? err.message : String(err) });
          if (this.slots.get(id) === s && s.pending <= 1) this.slots.delete(id);
          return 'done';
        } finally {
          act.inTurn = false;
        }
      }
      const act = s.activation;
      const actor = s.actor;
      act.inTurn = true;
      try {
        const turn = await actor.handle(act.ctx, req);
        if (turn.kind === 'sendAfterFlush' && this.def.options.writeBehind) {
          s.held.push({ answer, value: turn.value });
          if (s.held.length >= (this.def.options.writeBehind.batchSize ?? 200)) await this.flushSlot(s, actor, act.ctx);
        } else if (turn.kind === 'sendAfterFlush' && actor.flush) {
          await actor.flush(act.ctx);
          answer({ status: 'ok', value: turn.value });
        } else {
          answer({ status: 'ok', value: turn.value });
        }
        if (act.deactivateRequested) {
          await this.deactivateSlot(id, s, 'requested');
          if (this.slots.get(id) === s && s.pending <= 1) this.slots.delete(id);
        }
        return 'done';
      } catch (err) {
        if (isFencedError(err)) {
          await this.deactivateSlot(id, s, 'fenced');
          this.fenced();
          return 'fenced';
        }
        answer({ status: 'error', message: err instanceof Error ? err.message : String(err) });
        await this.deactivateSlot(id, s, 'failed');
        if (this.slots.get(id) === s && s.pending <= 1) this.slots.delete(id);
        return 'done';
      } finally {
        act.inTurn = false;
      }
    });
  }

  private async stopBgTasks(act: ActivationState): Promise<void> {
    act.closed = true;
    act.stopCtl.abort();
    if (act.bgTasks.size === 0) return;
    const timeoutMs = this.hostOpts.backgroundStopTimeoutMs ?? 5_000;
    await Promise.race([Promise.allSettled([...act.bgTasks]), sleep(timeoutMs)]);
  }

  private async deactivateSlot(id: string, slot: Slot, reason: DeactivateReason): Promise<void> {
    const act = slot.activation;
    const actor = slot.actor;
    if (!act && !actor) return;
    slot.actor = undefined;
    slot.activation = undefined;
    try {
      if (act) await this.stopBgTasks(act);
      if (actor && act) {
        try {
          await actor.onDeactivate?.(act.ctx, reason);
        } catch {
          // never let user onDeactivate block cleanup/flush
        }
        if (reason !== 'fenced' && !this.wasFenced && !this.lock.lost) {
          await this.flushSlot(slot, actor, act.ctx).catch(() => {});
        }
      }
    } finally {
      if (actor) {
        this._activeActors = Math.max(0, this._activeActors - 1);
        this.onActiveChanged(-1);
      }
    }
    if (this.slots.get(id) === slot && slot.pending === 0) this.slots.delete(id);
  }

  private async flushSlot(slot: Slot, actor: Actor, ctx: ActorCtx): Promise<void> {
    const held = slot.held.splice(0);
    try {
      if (actor.flush) await actor.flush(ctx);
      for (const h of held) h.answer({ status: 'ok', value: h.value });
    } catch (err) {
      if (isFencedError(err)) {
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
        if (slot.pending > 1 || nowMs() - slot.lastUsed < idleMs) return;
        await this.deactivateSlot(id, slot, 'idle');
        if (this.slots.get(id) === slot && slot.pending <= 1) this.slots.delete(id);
      }).catch(() => {});
    }
  }

  private fenced(): void {
    this.wasFenced = true;
    // A newer owner wrote with a higher token: this shard is no longer ours.
    for (const slot of this.slots.values()) {
      for (const h of slot.held.splice(0)) h.answer({ status: 'retry' });
    }
    void this.stop('fenced', false);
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

  /** Stop: answer `retry` to new requests, finish turns, deactivate & flush (if still owned), release the lock. */
  stop(reason: 'shutdown' | 'rebalance' | 'fenced' = 'shutdown', flush = true): Promise<boolean> {
    this.stopping ??= (async () => {
      // New live requests are answered `retry` while turns finish; the
      // subscription stays until then, so none is dropped unanswered.
      this.stopCtl.abort();
      for (const t of this.timers) clearInterval(t);
      await this.mailbox;
      await Promise.allSettled([...this.slots.values()].map((s) => s.chain));
      const deactReason: DeactivateReason =
        !flush || this.wasFenced || this.lock.lost ? 'fenced' : reason;
      await Promise.allSettled(
        [...this.slots.entries()].map(([id, slot]) =>
          this.enqueue(id, slot, () => this.deactivateSlot(id, slot, deactReason)),
        ),
      );
      for (const slot of this.slots.values()) {
        for (const h of slot.held.splice(0)) h.answer({ status: 'retry' });
      }
      this.slots.clear();
      await this.sub.drain();
      const clean = !this.lock.lost && !this.wasFenced;
      await this.lock.release().catch(() => {});
      this.onStopped();
      return clean;
    })();
    return this.stopping;
  }
}
