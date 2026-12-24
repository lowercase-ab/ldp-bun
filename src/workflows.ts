// Durable workflows built into the client (opt-in: `import … from 'ldp-bun/workflows'`).
//
// Implements the v1 contract in `ldp/docs/actors-workflows.md`, shared with
// the Rust client's `workflows` feature: a Bun service can start and signal
// runs that Rust workers execute and the other way around. Nothing here is
// server-side; it is built from SQL (the `_workflows` journal and its
// triggers), a `latest_per_subject` wake queue, SQL timers and locks.

import { hostname } from 'node:os';
import type { Client } from './client.ts';
import { LdpError, SqlError } from './errors.ts';
import { type LoadedMigration, sqlMigration } from './migrate.ts';
import type { MigrationSetup } from './setup.ts';
import type { DatabaseHandle } from './typed.ts';
import { checkQueueFor } from './queuecheck.ts';
import type {
  DeliveredMessage,
  EnsureQueueOptions,
  Lock,
  LockSession,
  SqlAnswer,
  SqlParam,
  SqlValue,
  SqlTransaction,
} from './types.ts';

/** The contract's major version, part of every subject, lock and timer id below. */
export const WORKFLOWS_VERSION = 'v1';
/** The SQL schema holding the journal, and the migration scope that creates it. */
export const WORKFLOWS_SCHEMA = '_workflows';
/** Default wake queue (`wf.v1.wake.>`, `latest_per_subject`). */
export const DEFAULT_WAKE_QUEUE = 'wf_wake';
/** Subjects the wake queue collects. */
export const WAKE_SUBJECTS = `wf.${WORKFLOWS_VERSION}.wake.>`;

// --- The `_workflows` schema (byte-identical to clients/contract/workflows-v1) ---

/** `0001_init.up.sql` of migration scope `_workflows`. */
export const WORKFLOWS_INIT_UP_SQL = `-- ldp workflows v1: the \`_workflows\` schema (migration scope \`_workflows\`).
-- Contract: ldp/docs/actors-workflows.md. Both clients ship these exact bytes.
create schema _workflows;

create table _workflows.runs (
  id text primary key,
  kind text not null,
  status text not null default 'running'
    check (status in ('running', 'waiting', 'completed', 'failed', 'cancelled')),
  input json not null,
  output json,
  error text,
  -- The run lock's token of the worker that last claimed the run (fencing).
  fencing_token int not null default 0,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table _workflows.steps (
  run_id text not null references _workflows.runs (id) on delete cascade,
  step_key text not null,
  output json not null,
  created_at timestamptz not null default now(),
  primary key (run_id, step_key)
);

create table _workflows.signals (
  run_id text not null references _workflows.runs (id) on delete cascade,
  kind text not null,
  name text not null,
  payload json not null,
  created_at timestamptz not null default now(),
  primary key (run_id, name)
);

-- Wake a run after the transaction that starts it commits.
create trigger _workflows_runs_wake after insert on _workflows.runs
  select kind, id as "runId" from new
  into subject 'wf.v1.wake.' || kind || '.' || "runId";

-- Wake a run after the transaction that signals it commits.
create trigger _workflows_signals_wake after insert on _workflows.signals
  select kind, run_id as "runId", name from new
  into subject 'wf.v1.wake.' || kind || '.' || "runId";

-- A signal cancels the pending timeout of a wait for it, in the same transaction.
create trigger _workflows_signals_cancel_timeout after insert on _workflows.signals
  delete delayed where id = 'wf.v1:' || new.run_id || ':timeout:' || new.name;
`;

/** `0001_init.down.sql` of migration scope `_workflows`. */
export const WORKFLOWS_INIT_DOWN_SQL = `-- @destructive: drops every workflow run, step and signal
drop trigger _workflows_signals_cancel_timeout on _workflows.signals;
drop trigger _workflows_signals_wake on _workflows.signals;
drop trigger _workflows_runs_wake on _workflows.runs;
drop table _workflows.signals;
drop table _workflows.steps;
drop table _workflows.runs;
drop schema _workflows;
`;

/** The highest `_workflows` migration this client ships; workers require at least this one applied. */
export const WORKFLOWS_SCHEMA_VERSION = 1;

/** The migrations of scope `_workflows`, for `client.setup` or your own migration runner. */
export function workflowMigrations(): LoadedMigration[] {
  return [
    sqlMigration('0001_init', WORKFLOWS_INIT_UP_SQL, WORKFLOWS_INIT_DOWN_SQL),
  ];
}

/**
 * The `client.setup` entry that applies the `_workflows` schema to `database`
 * (default: the client's default database):
 * `await client.setup({ queues: ['wf_wake'], migrations: [workflowsSetup({ database: 'main' })] })`.
 */
export function workflowsSetup(opts: { database?: string } = {}): MigrationSetup {
  return {
    ...(opts.database !== undefined ? { database: opts.database } : {}),
    scope: WORKFLOWS_SCHEMA,
    migrations: workflowMigrations(),
  };
}

// --- Names (the wire contract) ---

const encoder = new TextEncoder();
const KIND_RE = /^[a-z][a-z0-9_]{0,31}$/;
const SIGNAL_RE = /^[A-Za-z0-9_.-]{1,64}$/;
const BAD_ID_CHAR_RE = /[\s\p{Cc}*>]/u;

/** Throws unless `kind` is 1–32 of `a-z 0-9 _`, starting with a letter. */
export function validateWorkflowKind(kind: string): void {
  if (!KIND_RE.test(kind)) {
    throw new LdpError(`invalid workflow kind '${kind}': use 1-32 of a-z 0-9 _, starting with a letter`, 'invalid');
  }
}

/** Throws unless `runId` is a valid run id (the actor id rules: 1–128 bytes, a valid subject tail). */
export function validateRunId(runId: string): void {
  const len = encoder.encode(runId).length;
  if (len === 0 || len > 128) throw new LdpError('invalid workflow run id: must be 1-128 bytes', 'invalid');
  if (BAD_ID_CHAR_RE.test(runId)) {
    throw new LdpError(`invalid workflow run id '${runId}': no whitespace, control characters, '*' or '>'`, 'invalid');
  }
  if (runId.startsWith('.') || runId.endsWith('.') || runId.includes('..')) {
    throw new LdpError(`invalid workflow run id '${runId}': no empty dot-separated part`, 'invalid');
  }
}

/** Throws unless `name` is 1–64 of `A-Z a-z 0-9 _ . -`. */
export function validateSignalName(name: string): void {
  if (!SIGNAL_RE.test(name)) {
    throw new LdpError(`invalid signal name '${name}': use 1-64 of A-Z a-z 0-9 _ . -`, 'invalid');
  }
}

/** Throws unless `key` is a valid step or sleep key: 1–256 bytes, not starting with `$` (reserved). */
export function validateStepKey(key: string): void {
  const len = encoder.encode(key).length;
  if (len === 0 || len > 256) throw new LdpError('invalid step key: must be 1-256 bytes', 'invalid');
  if (key.startsWith('$')) throw new LdpError(`invalid step key '${key}': keys starting with '$' are reserved`, 'invalid');
}

/** The subject that wakes run `runId` of `kind`. */
export function wakeSubject(kind: string, runId: string): string {
  return `wf.${WORKFLOWS_VERSION}.wake.${kind}.${runId}`;
}

/** The wake-queue consumer of the workers of `kind`. */
export function workerConsumer(kind: string): string {
  return `workflows_${WORKFLOWS_VERSION}_${kind}`;
}

/** The lock a worker holds while it executes run `runId`. */
export function runLockName(runId: string): string {
  return `workflows/${WORKFLOWS_VERSION}/runs/${runId}`;
}

/** The SQL timer id of `ctx.sleep(key, …)`. */
export function sleepTimerId(runId: string, key: string): string {
  return `wf.${WORKFLOWS_VERSION}:${runId}:sleep:${key}`;
}

/** The SQL timer id of `ctx.waitSignalOrTimeout(name, …)`. */
export function timeoutTimerId(runId: string, name: string): string {
  return `wf.${WORKFLOWS_VERSION}:${runId}:timeout:${name}`;
}

/** The idempotency key of step `stepKey` of run `runId`, for external APIs. */
export function idempotencyKey(runId: string, stepKey: string): string {
  return `${runId}:${stepKey}`;
}

// --- Errors ---

/** Thrown by a workflow to fail its run for good (no retry). */
export class WorkflowFailedError extends LdpError {
  constructor(message: string) {
    super(message, 'invalid');
  }
}

/**
 * Thrown by `ctx.sleep` and the signal waits to suspend the run until its
 * next wake. Never catch it in workflow code (rethrow it if you must catch).
 */
export class WorkflowSuspended extends Error {
  constructor() {
    super('workflow suspended until its next wake');
    this.name = 'WorkflowSuspended';
  }
}

/**
 * This worker lost the run's lock and another one took the run over: the
 * context throws it to stop the run at once. Let it propagate.
 */
export class WorkflowFencedError extends Error {
  constructor() {
    super('workflow run taken over by another worker');
    this.name = 'WorkflowFencedError';
  }
}

/**
 * True for the errors a workflow must let through: `WorkflowSuspended` (a
 * wait) and `WorkflowFencedError` (another worker took the run over). A
 * `catch` in workflow code rethrows them:
 * `catch (err) { if (isWorkflowControl(err)) throw err; … }`.
 */
export function isWorkflowControl(err: unknown): boolean {
  return err instanceof WorkflowSuspended || err instanceof WorkflowFencedError;
}

// --- Runs ---

export type WorkflowStatus = 'running' | 'waiting' | 'completed' | 'failed' | 'cancelled';

/** One row of `_workflows.runs`. */
export interface WorkflowRun<I = unknown, O = unknown> {
  id: string;
  kind: string;
  status: WorkflowStatus;
  input: I;
  /** Set once `completed`. */
  output: O | null;
  /** Why it `failed` or was `cancelled`; while `running`, the last retried error. */
  error: string | null;
}

/**
 * What a workflow sees while it runs. There is deliberately no database or
 * client handle: everything a workflow does goes through a step, so that a
 * replay never repeats it. Domain SQL belongs in `stepTx`, which hands you
 * the transaction.
 */
export interface WorkflowCtx {
  readonly kind: string;
  readonly runId: string;
  /** Delivery attempt of the current wake (1 on the first). */
  readonly attempt: number;
  /** The run lock's fencing token. Steps are fenced already; carry it into external systems that accept one. */
  readonly fencingToken: bigint;
  /** `<runId>:<stepKey>`: pass it to external APIs a step calls. */
  idempotencyKey(stepKey: string): string;
  /** Run `fn` once per run and remember its JSON result; replays return the remembered result. */
  step<T>(key: string, fn: () => Promise<T> | T): Promise<T>;
  /** Run `fn` in a serializable transaction that also records the step: exactly once. */
  stepTx<T>(key: string, fn: (tx: SqlTransaction<string>) => Promise<T>): Promise<T>;
  /** Suspend the run for `ms` (database time) using a SQL timer (up to 100 years). */
  sleep(key: string, ms: number): Promise<void>;
  /** The payload of signal `name`; suspends the run until it arrives. */
  waitSignal<T>(name: string): Promise<T>;
  /** The payload of signal `name`, or `null` once `timeoutMs` passed without it. */
  waitSignalOrTimeout<T>(name: string, timeoutMs: number): Promise<T | null>;
}

export type WorkflowFn<I, O> = (ctx: WorkflowCtx, input: I) => Promise<O>;

/** Options for `start`, `signal`, `get` and `cancel`. */
export interface WorkflowTxOptions {
  /** Run inside this transaction (it must be on the workflow database). */
  tx?: SqlTransaction<string>;
}

/** A workflow kind by name, usable from code that does not have its implementation. */
export interface WorkflowRef<I, O> {
  readonly kind: string;
  /** Bind to a client and the database holding `_workflows` (default: the client's default database). */
  connect(client: Client, opts?: { database?: string }): ConnectedWorkflow<I, O>;
}

/** A workflow kind bound to a client: start, signal, inspect and cancel runs. */
export interface ConnectedWorkflow<I, O> {
  readonly kind: string;
  readonly client: Client;
  readonly db: DatabaseHandle<string>;
  /** Start run `runId`. `false` if a run with that id already exists (then nothing changed). */
  start(runId: string, input: I, opts?: WorkflowTxOptions): Promise<boolean>;
  /** Record signal `name` for `runId` and wake it. `false` if that signal was already recorded. */
  signal<P>(runId: string, name: string, payload: P, opts?: WorkflowTxOptions): Promise<boolean>;
  /** The run, or `null` if there is no run of this kind with that id. */
  get(runId: string, opts?: WorkflowTxOptions): Promise<WorkflowRun<I, O> | null>;
  /** Cancel a `running` or `waiting` run. `false` if it had already ended (or does not exist). */
  cancel(runId: string, opts?: WorkflowTxOptions & { reason?: string }): Promise<boolean>;
}

/** A workflow kind with its implementation; workers run these. */
export interface WorkflowDefinition<I = any, O = any> extends WorkflowRef<I, O> {
  readonly run: WorkflowFn<I, O>;
}

/** Name a workflow kind implemented elsewhere (another service, or Rust workers). */
export function workflowRef<I, O>(kind: string): WorkflowRef<I, O> {
  validateWorkflowKind(kind);
  return {
    kind,
    connect: (client, opts) => new ConnectedWorkflowImpl<I, O>(kind, client, opts?.database),
  };
}

/** Define workflow `kind`: `export const orders = defineWorkflow('order', async (ctx, input) => …)`. */
export function defineWorkflow<I, O>(kind: string, run: WorkflowFn<I, O>): WorkflowDefinition<I, O> {
  return { ...workflowRef<I, O>(kind), run };
}

function dbFor(client: Client, database: string | undefined): DatabaseHandle<string> {
  return database === undefined ? client.db() : client.db(database);
}

function exec(db: DatabaseHandle<string>, tx: SqlTransaction<string> | undefined) {
  if (!tx) return db;
  if (tx.database !== db.database) {
    throw new LdpError(
      `the transaction is on database '${tx.database}' but the workflows are on '${db.database}'`,
      'invalid',
    );
  }
  return tx;
}

function json(value: unknown): string {
  return JSON.stringify(value) ?? 'null';
}

class ConnectedWorkflowImpl<I, O> implements ConnectedWorkflow<I, O> {
  readonly db: DatabaseHandle<string>;

  constructor(
    readonly kind: string,
    readonly client: Client,
    database: string | undefined,
  ) {
    this.db = dbFor(client, database);
  }

  async start(runId: string, input: I, opts?: WorkflowTxOptions): Promise<boolean> {
    validateRunId(runId);
    const ans = await exec(this.db, opts?.tx).sql(
      'insert into _workflows.runs (id, kind, input) values ($1, $2, $3::json) on conflict do nothing',
      [runId, this.kind, json(input)],
    );
    return ans.rowsAffected === 1;
  }

  async signal<P>(runId: string, name: string, payload: P, opts?: WorkflowTxOptions): Promise<boolean> {
    validateRunId(runId);
    validateSignalName(name);
    let ans: SqlAnswer;
    try {
      ans = await exec(this.db, opts?.tx).sql(
        'insert into _workflows.signals (run_id, kind, name, payload) values ($1, $2, $3, $4::json) on conflict do nothing',
        [runId, this.kind, name, json(payload)],
      );
    } catch (err) {
      if (err instanceof SqlError && err.code === '23503') {
        throw new LdpError(`no workflow run '${runId}' to signal`, 'notFound');
      }
      throw err;
    }
    return ans.rowsAffected === 1;
  }

  async get(runId: string, opts?: WorkflowTxOptions): Promise<WorkflowRun<I, O> | null> {
    validateRunId(runId);
    const ans = await exec(this.db, opts?.tx).sql(
      'select id, kind, status, input, output, error from _workflows.runs where id = $1 and kind = $2',
      [runId, this.kind],
    );
    return ans.first<WorkflowRun<I, O> & Record<string, unknown>>();
  }

  async cancel(runId: string, opts?: WorkflowTxOptions & { reason?: string }): Promise<boolean> {
    validateRunId(runId);
    const ans = await exec(this.db, opts?.tx).sql(
      `update _workflows.runs set status = 'cancelled', error = $3, updated_at = now()
       where id = $1 and kind = $2 and status in ('running', 'waiting')`,
      [runId, this.kind, opts?.reason ?? 'cancelled'],
    );
    return ans.rowsAffected === 1;
  }
}

// --- The context a run executes with ---

class Ctx implements WorkflowCtx {
  readonly fencingToken: bigint;
  /** Step and sleep keys this execution used, to catch one used twice. */
  private readonly used = new Set<string>();

  constructor(
    private readonly db: DatabaseHandle<string>,
    readonly kind: string,
    readonly runId: string,
    readonly attempt: number,
    private readonly lock: Lock,
    /** Every step row of the run, read once per wake and kept up to date. */
    private readonly steps: Map<string, unknown>,
  ) {
    this.fencingToken = lock.token;
  }

  /** Throws if this execution already used `key`: the second step would silently get the first one's result. */
  private claimKey(key: string): void {
    if (this.used.has(key)) {
      throw new LdpError(
        `step key '${key}' is used twice in one run: give each step its own key (in a loop, include the index)`,
        'invalid',
      );
    }
    this.used.add(key);
  }

  /** Throws `WorkflowFencedError` once this worker's run lock is lost: another worker may own the run now. */
  private checkLock(): void {
    if (this.lock.lost) throw new WorkflowFencedError();
  }

  idempotencyKey(stepKey: string): string {
    return idempotencyKey(this.runId, stepKey);
  }

  async step<T>(key: string, fn: () => Promise<T> | T): Promise<T> {
    validateStepKey(key);
    this.claimKey(key);
    return this.memo(key, fn);
  }

  async stepTx<T>(key: string, fn: (tx: SqlTransaction<string>) => Promise<T>): Promise<T> {
    validateStepKey(key);
    this.claimKey(key);
    const prev = this.loadStep<T>(key);
    if (prev) return prev.output;
    this.checkLock();
    const value = await this.db.transaction(async (tx) => {
      // Serializable: a newer worker claiming the run conflicts with this transaction.
      const owner = await tx.sql('select 1 from _workflows.runs where id = $1 and fencing_token = $2', [
        this.runId,
        this.fencingToken,
      ]);
      if (!owner.first()) throw new WorkflowFencedError();
      const again = await tx.sql('select output from _workflows.steps where run_id = $1 and step_key = $2', [
        this.runId,
        key,
      ]);
      const row = again.first<{ output: T }>();
      if (row) return row.output;
      const value = await fn(tx);
      await tx.sql('insert into _workflows.steps (run_id, step_key, output) values ($1, $2, $3::json)', [
        this.runId,
        key,
        json(value),
      ]);
      return value;
    });
    this.steps.set(key, value);
    return value;
  }

  async sleep(key: string, ms: number): Promise<void> {
    if (!Number.isFinite(ms)) throw new RangeError('duration must be finite');
    validateStepKey(key);
    const sleepKey = `$sleep:${key}`;
    this.claimKey(sleepKey);
    const now = await this.dbNowMs();
    const wakeAt = await this.memo<number>(sleepKey, () => Math.min(Number.MAX_SAFE_INTEGER, now + Math.max(0, ms)));
    if (now >= wakeAt) return;
    await this.scheduleWake(wakeAt - now, sleepTimerId(this.runId, key));
    throw new WorkflowSuspended();
  }

  async waitSignal<T>(name: string): Promise<T> {
    validateSignalName(name);
    const sig = await this.loadSignal<T>(name);
    if (sig) return sig.payload;
    throw new WorkflowSuspended();
  }

  async waitSignalOrTimeout<T>(name: string, timeoutMs: number): Promise<T | null> {
    if (!Number.isFinite(timeoutMs)) throw new RangeError('duration must be finite');
    validateSignalName(name);
    const outcomeKey = `$signal:${name}:outcome`;
    const outcome = this.loadStep<{ signaled: boolean }>(outcomeKey);
    if (outcome) {
      if (!outcome.output.signaled) return null;
      const sig = await this.loadSignal<T>(name);
      if (!sig) throw new WorkflowFailedError(`signal '${name}' was recorded as received but is gone`);
      return sig.payload;
    }
    const sig = await this.loadSignal<T>(name);
    if (sig) {
      await this.saveStep(outcomeKey, { signaled: true });
      return sig.payload;
    }
    const now = await this.dbNowMs();
    const deadline = await this.memo<number>(`$signal:${name}:deadline`, () =>
      Math.min(Number.MAX_SAFE_INTEGER, now + Math.max(0, timeoutMs)),
    );
    if (now >= deadline) {
      // The signal may have committed since we looked: the outcome row decides.
      const late = await this.loadSignal<T>(name);
      await this.saveStep(outcomeKey, { signaled: Boolean(late) });
      const decided = this.loadStep<{ signaled: boolean }>(outcomeKey);
      return decided?.output.signaled && late ? late.payload : null;
    }
    await this.scheduleWake(deadline - now, timeoutTimerId(this.runId, name));
    throw new WorkflowSuspended();
  }

  private async memo<T>(key: string, fn: () => Promise<T> | T): Promise<T> {
    const prev = this.loadStep<T>(key);
    if (prev) return prev.output;
    this.checkLock();
    const value = await fn();
    await this.saveStep(key, value);
    // The first recorded value wins: saveStep leaves it in the cache.
    const won = this.loadStep<T>(key);
    return won ? won.output : value;
  }

  private async dbNowMs(): Promise<number> {
    const ans = await this.db.sql('select (extract(epoch from now()) * 1000)::int');
    return Number(ans.scalar() ?? 0);
  }

  private async scheduleWake(remainingMs: number, timerId: string): Promise<void> {
    this.checkLock();
    const delaySecs = Math.max(1, Math.ceil(remainingMs / 1_000));
    const ans = await this.db.sql(
      `select $1 as "runId", $2 as kind from _workflows.runs where id = $1 and fencing_token = $5 into subject 'wf.v1.wake.' || kind || '.' || "runId" delay $3 id $4`,
      [this.runId, this.kind, delaySecs, timerId, this.fencingToken],
    );
    if (ans.rowsAffected === 0) throw new WorkflowFencedError();
  }

  /** The recorded value of step `key`, from the rows read when the run was claimed. */
  private loadStep<T>(key: string): { output: T } | null {
    return this.steps.has(key) ? { output: this.steps.get(key) as T } : null;
  }

  /**
   * Record step `key` unless it is recorded already, leaving the recorded value
   * in the cache; throws `WorkflowFencedError` if another worker claimed the run.
   */
  private async saveStep(key: string, value: unknown): Promise<void> {
    const ans = await this.db.sql(
      `insert into _workflows.steps (run_id, step_key, output)
       select $1, $2, $3::json from _workflows.runs where id = $1 and fencing_token = $4
       on conflict do nothing`,
      [this.runId, key, json(value), this.fencingToken],
    );
    if (ans.rowsAffected === 1) {
      this.steps.set(key, JSON.parse(json(value)));
      return;
    }
    const owner = await this.db.sql('select 1 from _workflows.runs where id = $1 and fencing_token = $2', [
      this.runId,
      this.fencingToken,
    ]);
    if (!owner.first()) throw new WorkflowFencedError();
    // Recorded already (not by this execution): the first value wins.
    const row = (
      await this.db.sql('select output from _workflows.steps where run_id = $1 and step_key = $2', [this.runId, key])
    ).first<{ output: SqlValue }>();
    if (row) this.steps.set(key, row.output);
  }

  private async loadSignal<T>(name: string): Promise<{ payload: T } | null> {
    const ans = await this.db.sql('select payload from _workflows.signals where run_id = $1 and name = $2', [
      this.runId,
      name,
    ]);
    return ans.first<{ payload: T }>();
  }
}

// --- Workers ---

export interface WorkflowWorkerOptions {
  /** The workflow kinds this worker runs. */
  workflows: readonly WorkflowDefinition[];
  /** Database holding `_workflows`. Default: the client's default database. */
  database?: string;
  /** Wake queue. Default `wf_wake`. */
  queue?: string;
  /** Shown on run locks. Default `<hostname>:<pid>`. */
  owner?: string;
  /** Runs executing at once on this worker, across kinds. Default 16. */
  concurrency?: number;
  /** Lock session lease. Default 15 000 ms. */
  leaseMs?: number;
  /** Retry backoff after a thrown error: `min(maxMs, baseMs * 2^(attempt-1))`. Default 1 000 / 300 000 ms. */
  retry?: { baseMs?: number; maxMs?: number };
  /** Stops the worker when aborted. Without one, SIGINT and SIGTERM stop it. */
  signal?: AbortSignal;
}

/** A running workflow worker. */
export class WorkflowWorker {
  private readonly stopCtl = new AbortController();
  private readonly db: DatabaseHandle<string>;
  private readonly owner: string;
  private readonly inflight = new Set<Promise<void>>();
  private readonly runningRuns = new Set<string>();
  private session: LockSession | null = null;
  /** Resolves once the worker has stopped; rejects if it could not start (for example, no `_workflows` schema). */
  readonly done: Promise<void>;

  constructor(
    private readonly client: Client,
    private readonly opts: WorkflowWorkerOptions,
  ) {
    const kinds = new Set<string>();
    for (const def of opts.workflows) {
      validateWorkflowKind(def.kind);
      if (kinds.has(def.kind)) throw new LdpError(`workflow kind '${def.kind}' registered twice`, 'invalid');
      kinds.add(def.kind);
    }
    this.db = dbFor(client, opts.database);
    this.owner = opts.owner ?? `${hostname()}:${process.pid}`;
    if (opts.signal) {
      if (opts.signal.aborted) this.stopCtl.abort();
      else opts.signal.addEventListener('abort', () => this.stopCtl.abort(), { once: true });
    }
    this.done = this.run();
  }

  /** Stop taking wakes, let running runs finish, then release their locks. */
  async stop(): Promise<void> {
    this.stopCtl.abort();
    await this.done.catch(() => {});
  }

  private async run(): Promise<void> {
    await checkSchema(this.db);
    await checkQueueFor(this.client, this.opts.queue ?? DEFAULT_WAKE_QUEUE, WAKE_SUBJECTS, true, 'workflow workers');
    const slots = new Semaphore(this.opts.concurrency ?? 16);
    try {
      await Promise.all(this.opts.workflows.map((def) => this.consume(def, slots)));
      await Promise.allSettled(this.inflight);
    } finally {
      await this.session?.close().catch(() => {});
      this.session = null;
    }
  }

  private async lockSession(): Promise<LockSession> {
    if (this.session && !this.session.lost) return this.session;
    const old = this.session;
    this.session = null;
    await old?.close().catch(() => {});
    this.session = await this.client.lockSession({ leaseMs: this.opts.leaseMs ?? 15_000, owner: this.owner });
    return this.session;
  }

  private async consume(def: WorkflowDefinition, slots: Semaphore): Promise<void> {
    const stop = this.stopCtl.signal;
    const prefix = `wf.${WORKFLOWS_VERSION}.wake.${def.kind}.`;
    const consumer = this.client
      .queue(this.opts.queue ?? DEFAULT_WAKE_QUEUE)
      .consumer(workerConsumer(def.kind))
      .filter(`${prefix}>`)
      // One wake at a time, and only once a slot is free: nothing waits leased in a buffer.
      .batch(1);
    while (!stop.aborted) {
      await slots.acquire(stop);
      if (stop.aborted) {
        slots.release();
        break;
      }
      let d;
      try {
        d = await consumer.poll(500);
      } catch {
        slots.release();
        await abortableSleep(500, stop);
        continue;
      }
      if (!d || d.kind !== 'message') {
        slots.release();
        continue;
      }
      const m = d.message;
      if (stop.aborted) {
        await consumer.nack([m.seq]).catch(() => {});
        slots.release();
        break;
      }
      const p = this.handle(def, m, prefix, consumer)
        .catch(() => consumer.nack([m.seq], { delayMs: 1_000 }).catch(() => {}))
        .finally(() => slots.release());
      const tracked = p.finally(() => this.inflight.delete(tracked));
      this.inflight.add(tracked);
    }
  }

  private async handle(
    def: WorkflowDefinition,
    m: DeliveredMessage,
    prefix: string,
    consumer: ReturnType<Client['consumer']>,
  ): Promise<void> {
    const runId = m.subject.startsWith(prefix) ? m.subject.slice(prefix.length) : '';
    if (!runId) {
      await consumer.ack([m.seq]);
      return;
    }
    // A newer wake for a run this worker is executing: look again once it is done.
    if (this.runningRuns.has(runId)) {
      await consumer.nack([m.seq], { delayMs: 250 });
      return;
    }
    const session = await this.lockSession();
    const lock = await session.lock(runLockName(runId), { mode: 'write', waitMs: 0 });
    if (!lock) {
      await consumer.nack([m.seq], { delayMs: 1_000 });
      return;
    }
    this.runningRuns.add(runId);
    const lease = consumer.keepAlive(m.seq, { leaseMs: 30_000 });
    try {
      const outcome = await this.execute(def, runId, m.deliveries, lock);
      if (outcome.recheck) {
        // The lock was lost mid-run: look again shortly, under whoever holds the lock then.
        lease.stop();
        await consumer.nack([m.seq], { delayMs: 1_000 });
      } else if (outcome.retry) {
        const { baseMs = 1_000, maxMs = 300_000 } = this.opts.retry ?? {};
        const delayMs = Math.min(maxMs, baseMs * 2 ** Math.min(Math.max(0, m.deliveries - 1), 20));
        lease.stop();
        await consumer.nack([m.seq], { delayMs });
      } else {
        lease.stop();
        await consumer.ack([m.seq]);
      }
    } finally {
      lease.stop();
      this.runningRuns.delete(runId);
      await lock.release().catch(() => {});
    }
  }

  private async execute(
    def: WorkflowDefinition,
    runId: string,
    attempt: number,
    lock: Lock,
  ): Promise<{ retry?: boolean; recheck?: boolean }> {
    const run = (
      await this.db.sql('select kind, status, input from _workflows.runs where id = $1', [runId])
    ).first<{ kind: string; status: WorkflowStatus; input: unknown }>();
    if (!run || run.kind !== def.kind || (run.status !== 'running' && run.status !== 'waiting')) {
      return {};
    }
    const token = lock.token;
    // Claim the run with this lock's token. Every later write of this worker
    // checks it, so a worker that lost the lock can no longer change the run.
    const claimed = await this.db.sql(
      `update _workflows.runs set fencing_token = $2,
         status = case when status = 'waiting' then 'running' else status end, updated_at = now()
       where id = $1 and status in ('running', 'waiting') and fencing_token <= $2`,
      [runId, token],
    );
    // Ended meanwhile, or a newer token: this worker's lock is already gone.
    if (claimed.rowsAffected === 0) return { recheck: true };
    // Every step of the run in one read: replays then cost no round trip per step.
    const steps = new Map<string, unknown>();
    const rows = await this.db.sql('select step_key, output from _workflows.steps where run_id = $1', [runId]);
    for (const r of rows.objects<{ step_key: string; output: SqlValue }>()) steps.set(r.step_key, r.output);
    const ctx = new Ctx(this.db, def.kind, runId, attempt, lock, steps);
    // Every outcome is written only while this worker's token still owns the run.
    try {
      const output = await def.run(ctx, run.input);
      await this.db.sql(
        `update _workflows.runs set status = 'completed', output = $2::json, error = null, updated_at = now()
         where id = $1 and status in ('running', 'waiting') and fencing_token = $3`,
        [runId, json(output), token],
      );
      return {};
    } catch (err) {
      if (err instanceof WorkflowFencedError) return { recheck: true };
      if (err instanceof WorkflowSuspended) {
        await this.db.sql(
          `update _workflows.runs set status = 'waiting', updated_at = now()
           where id = $1 and status = 'running' and fencing_token = $2`,
          [runId, token],
        );
        return {};
      }
      if (err instanceof WorkflowFailedError) {
        await this.db.sql(
          `update _workflows.runs set status = 'failed', error = $2, updated_at = now()
           where id = $1 and status in ('running', 'waiting') and fencing_token = $3`,
          [runId, err.message, token],
        );
        return {};
      }
      const message = err instanceof Error ? err.message : String(err);
      await this.db
        .sql(
          `update _workflows.runs set error = $2, updated_at = now()
           where id = $1 and status in ('running', 'waiting') and fencing_token = $3`,
          [runId, message, token],
        )
        .catch(() => {});
      return { retry: true };
    }
  }
}

async function checkSchema(db: DatabaseHandle<string>): Promise<void> {
  let ids: string[];
  try {
    const ans = await db.sql('select id from _migrations where scope = $1', [WORKFLOWS_SCHEMA]);
    ids = ans.results[0]?.rows.map((r) => String(r[0])) ?? [];
  } catch (err) {
    if (err instanceof SqlError && err.code === '42P01') ids = [];
    else throw err;
  }
  const version = Math.max(0, ...ids.map((id) => Number.parseInt(id, 10)).filter(Number.isFinite));
  if (version < WORKFLOWS_SCHEMA_VERSION) {
    throw new LdpError(
      `database '${db.database}' has _workflows schema version ${version}, this worker needs ${WORKFLOWS_SCHEMA_VERSION}: ` +
        `apply it with client.setup({ migrations: [workflowsSetup(...)] }) or copy workflowMigrations() into your migrations`,
      'migration',
    );
  }
}

/**
 * The wake queue workers need: it collects `wf.v1.wake.>` and keeps only the
 * latest wake per run (`latestPerSubject`), so a burst of signals is one wake.
 * For an admin manifest: `{ queues: { [DEFAULT_WAKE_QUEUE]: wakeQueueSpec() } }`.
 */
export function wakeQueueSpec(): EnsureQueueOptions {
  return { subjects: [WAKE_SUBJECTS], latestPerSubject: true };
}

/** Start a workflow worker; it runs until `stop()` (or its signal, or SIGINT/SIGTERM without one). */
export function startWorkflowWorker(client: Client, opts: WorkflowWorkerOptions): WorkflowWorker {
  const worker = new WorkflowWorker(client, opts);
  if (!opts.signal) {
    const onSignal = () => void worker.stop();
    process.once('SIGINT', onSignal);
    process.once('SIGTERM', onSignal);
    void worker.done
      .catch(() => {})
      .finally(() => {
        process.off('SIGINT', onSignal);
        process.off('SIGTERM', onSignal);
      });
  }
  return worker;
}

/** Run a workflow worker until it is stopped (its signal, or SIGINT/SIGTERM without one). */
export async function runWorkflowWorker(client: Client, opts: WorkflowWorkerOptions): Promise<void> {
  await startWorkflowWorker(client, opts).done;
}

class Semaphore {
  private waiters: Array<() => void> = [];
  constructor(private free: number) {}

  acquire(signal: AbortSignal): Promise<void> {
    if (this.free > 0) {
      this.free--;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      const done = () => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      };
      const onAbort = () => {
        this.waiters = this.waiters.filter((w) => w !== done);
        this.free--; // `release` in the caller balances this
        resolve();
      };
      this.waiters.push(done);
      signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  release(): void {
    const next = this.waiters.shift();
    if (next) next();
    else this.free++;
  }
}

function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const t = setTimeout(done, ms);
    function done() {
      clearTimeout(t);
      signal.removeEventListener('abort', done);
      resolve();
    }
    signal.addEventListener('abort', done, { once: true });
  });
}
