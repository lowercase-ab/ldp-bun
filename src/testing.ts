// Testing harness for `ldp-bun` (`import { startSim, connectSim } from 'ldp-bun/testing'`).
//
// Exposed ONLY via the `"./testing"` subpath export in `package.json` so
// production application code importing `ldp-bun` never resolves or parses
// this module (zero startup or bundle overhead).
//
// Connects real `Client` and `HttpClient` instances to `ldp simulate` — the
// in-memory single-node simulator built into the `ldp` binary — and wraps its
// `/_sim/*` control endpoints for deterministic time travel, KV cache busting,
// stale-read lag, outbox control, token revocation, and fault injection.

import { randomBytes } from 'node:crypto';
import { existsSync } from 'node:fs';
import pkg from '../package.json' with { type: 'json' };
import { Client, connect } from './client.ts';
import { HttpClient, connectHttp } from './http.ts';
import type { HttpOptions, Options, Role } from './types.ts';
import { LdpError } from './errors.ts';
import type { ProvisionOptions, ProvisionReport } from './provision.ts';
import type { SetupOptions, SetupReport } from './setup.ts';
import type { ConnectedWorkflow, WorkflowRun } from './workflows.ts';

/** Default container image used when starting `ldp simulate` via Docker. */
export const DEFAULT_SIM_IMAGE = `ghcr.io/lowercase-ab/ldp:${pkg.version}`;

export type SimRuntime = 'auto' | 'binary' | 'docker';

export interface ClockStatus {
  unixMs: number;
  frozen: boolean;
  offsetMs: number;
}

export interface AdvanceReport {
  unixMs: number;
  firedDelayed: number;
  firedSchedules: number;
  expiredLocks: number;
  redeliveredQueueMsgs: number;
  expiredSessions: number;
}

/** Turns the simulator's snake_case JSON keys into camelCase, recursively. */
function camelKeys<T>(v: unknown): T {
  if (Array.isArray(v)) return v.map((x) => camelKeys(x)) as T;
  if (v !== null && typeof v === 'object') {
    const out: Record<string, unknown> = {};
    for (const [k, x] of Object.entries(v)) out[k.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase())] = camelKeys(x);
    return out as T;
  }
  return v as T;
}

export type FaultComponent = 'kv' | 'queue' | 'sql' | 'search' | 'lock' | 'timer' | 'subject' | 'admin' | 'auth' | '*';

export type FaultKind =
  | 'conflict'
  | 'unavailable'
  | 'unknown'
  | 'full'
  | 'timeout'
  | 'rate_limited'
  | 'permission'
  | 'not_found'
  | 'internal'
  | 'disconnect'
  | 'delay';

export interface FaultRuleInput {
  id?: string;
  component?: FaultComponent;
  op?: string;
  namespace?: string;
  target?: string;
  kind: FaultKind;
  delayMs?: number;
  message?: string;
  sqlstate?: string;
  remaining?: number | null;
}

export interface FaultRule extends FaultRuleInput {
  id: string;
  component: FaultComponent;
  op: string;
}

export interface SimBootstrapOptions {
  /** Target namespace (defaults to `sim.defaultNamespace`). */
  namespace?: string;
  /** Default SQL database for `setup` migrations (defaults to `sim.defaultDatabase`). */
  database?: string;
  /** Admin-level containers to provision (databases, catalogs, KV stores, queues). */
  provision?: ProvisionOptions;
  /** Application-level `client.setup(...)` plan (migrations, collections, schedules). */
  setup?: SetupOptions;
  /** Remember this bootstrap recipe so `sim.reset()` re-applies it automatically (default: `true`). */
  remember?: boolean;
}

export interface SimBootstrapReport {
  provision?: ProvisionReport;
  setup?: SetupReport;
}

export interface SimEnvOptions {
  /** Override `LDP_NAMESPACE` (defaults to `sim.defaultNamespace`). */
  namespace?: string;
  /** Override `LDP_TOKEN` (defaults to `sim.token`). */
  token?: string;
  /** Override `LDP_ADMIN_TOKEN` (defaults to `sim.token`). */
  adminToken?: string;
  /** Override `LDP_DATABASE` (defaults to `sim.defaultDatabase`, omitted if unset). */
  database?: string;
}

export interface SimEnv {
  LDP_SEEDS: string;
  LDP_NAMESPACE: string;
  LDP_TOKEN: string;
  LDP_ADMIN_TOKEN: string;
  LDP_URL: string;
  LDP_SIM_URL: string;
  LDP_DATABASE?: string;
}

export interface EnvRestore extends Disposable {
  /** Restore `process.env` to the values present before `sim.applyEnv()`. Idempotent. */
  restore(): void;
}

export interface StartSimOptions {
  /**
   * How to launch `ldp simulate`:
   * - `'auto'` (default): use local `ldp` binary if found (`bin`, `LDP_BIN`, or `PATH`),
   *   otherwise run an ephemeral Docker container with ephemeral host ports.
   * - `'binary'`: require a local `ldp` binary.
   * - `'docker'`: always launch an ephemeral Docker container.
   */
  runtime?: SimRuntime;
  /** Path to the `ldp` binary (defaults to `LDP_BIN` env var or `ldp` on `PATH`). */
  bin?: string;
  /** Docker image to run when using Docker (defaults to `LDP_SIM_IMAGE` or `DEFAULT_SIM_IMAGE`). */
  image?: string;
  /** Docker CLI binary name or path (default: `'docker'`). */
  dockerBin?: string;
  /** Default namespace pre-created and used by `sim.connect()` / `sim.kvStore()` (default: `"default"`). */
  namespace?: string;
  /** Additional namespaces to pre-create on startup. */
  namespaces?: string[];
  /** Default SQL database used by `sim.connect()`, `sim.setup()`, `sim.env()`, and `sim.applyEnv()`. */
  database?: string;
  /** Optional containers to provision immediately on startup (and re-apply on `sim.reset()`). */
  provision?: ProvisionOptions;
  /** Optional `client.setup(...)` plan to run immediately on startup (and re-apply on `sim.reset()`). */
  setup?: SetupOptions;
  /** Custom dev token (default: simulator built-in dev token). */
  token?: string;
  /** Require explicitly registered tokens/namespaces instead of auto-accepting dev tokens. */
  strictAuth?: boolean;
  /** Start with the virtual clock frozen. */
  frozen?: boolean;
  /** Maximum payload size in bytes (default: 4 MiB). */
  maxPayload?: number;
  /** Startup readiness timeout in milliseconds (default: `10_000` for binary, `30_000` for docker). */
  startupTimeoutMs?: number;
}

export interface ConnectSimOptions {
  namespace?: string;
  token?: string;
  database?: string;
  /** Override the binary client `host:port` (useful for manually port-mapped Docker containers). */
  clientAddr?: string;
  /** Shorthand to override the binary client port on `127.0.0.1` (or `httpUrl`'s hostname). */
  clientPort?: number;
  /** Optional containers to provision immediately after attaching (and re-apply on `sim.reset()`). */
  provision?: ProvisionOptions;
  /** Optional `client.setup(...)` plan to run immediately after attaching (and re-apply on `sim.reset()`). */
  setup?: SetupOptions;
}

export interface UseSimOptions extends StartSimOptions {
  /** Attach to this already-running simulator instead of spawning (overrides `LDP_SIM_URL`). */
  httpUrl?: string;
  /** Override binary client `host:port` when attaching (overrides `LDP_SIM_CLIENT_ADDR`). */
  clientAddr?: string;
  /** Override binary client port when attaching. */
  clientPort?: number;
}

/** Options for {@link isSimAvailable}. */
export interface IsSimAvailableOptions {
  /** Override `LDP_SIM_URL` when checking for an already-running simulator. */
  httpUrl?: string;
  /** Runtime to probe (`'auto'` checks either local binary or Docker; defaults to `'auto'`). */
  runtime?: 'auto' | 'binary' | 'docker';
  /** Override path/name of the `ldp` binary (overrides `LDP_BIN` and `PATH` lookup). */
  bin?: string;
  /** Override path/name of the `docker` CLI (defaults to `'docker'` on `PATH`). */
  dockerBin?: string;
}

export interface IsolatedNamespaceOptions {
  /** Explicit namespace name (defaults to `<prefix>_<random>`). */
  namespace?: string;
  /** Prefix for generated namespace name (default: `'test'`). */
  prefix?: string;
  /** Default SQL database for the scoped harness. */
  database?: string;
  /** Optional containers to provision in the isolated namespace. */
  provision?: ProvisionOptions;
  /** Optional `client.setup(...)` plan to run in the isolated namespace. */
  setup?: SetupOptions;
  /** Override token for the scoped harness (defaults to parent `sim.token`). */
  token?: string;
}

export interface SimClientOptions extends Partial<Omit<Options, 'seeds'>> {
  namespace?: string;
  token?: string;
}

export interface SimHttpOptions extends Partial<Omit<HttpOptions, 'endpoints'>> {
  namespace?: string;
  token?: string;
}

export interface SimClockController {
  get(): Promise<ClockStatus>;
  advance(ms: number): Promise<AdvanceReport>;
  set(unixMs: number): Promise<AdvanceReport>;
  freeze(unixMs?: number): Promise<ClockStatus>;
  unfreeze(): Promise<ClockStatus>;
}

/** @deprecated The older name of {@link SimKvStoreController}. */
export type SimKvController = SimKvStoreController;

export interface SimKvStoreController {
  evict(keys: readonly string[], opts?: { emitEvents?: boolean }): Promise<number>;
  evictPrefix(prefix: string, opts?: { emitEvents?: boolean }): Promise<number>;
  evictAll(opts?: { emitEvents?: boolean }): Promise<number>;
  setFull(full: boolean): Promise<void>;
  setStaleLag(enabled: boolean): Promise<void>;
}

export interface SimDbController {
  setStaleLag(enabled: boolean): Promise<void>;
}

export interface SimOutboxController {
  pause(): Promise<void>;
  resume(): Promise<void>;
  flush(): Promise<number>;
}

export interface SimFaultsController {
  list(): Promise<FaultRule[]>;
  add(rule: FaultRuleInput): Promise<string>;
  /** Convenience wrapper for `add({ ...rule, remaining: 1 })`. */
  failNext(rule: Omit<FaultRuleInput, 'remaining'>): Promise<string>;
  remove(id: string): Promise<boolean>;
  clear(): Promise<void>;
}

export interface SimTokensController {
  set(token: string, grants: Record<string, Role>): Promise<void>;
  revoke(token: string): Promise<boolean>;
}

interface ReadyPayload {
  clientAddr: string;
  pin?: string;
  /** `clientAddr?pin=…`: the simulator serves TLS with a root of its own. */
  connectionString: string;
  httpUrl: string;
  simUrl: string;
  token?: string;
  namespaces?: string[];
}

interface BootstrapRecipe {
  namespace: string;
  database?: string;
  provision?: ProvisionOptions;
  setup?: SetupOptions;
}

interface SimCleanup {
  proc?: Bun.Subprocess<'ignore', 'pipe', 'pipe'> | null;
  containerId?: string | null;
  dockerBin?: string;
}

export class SimHarness implements AsyncDisposable {
  readonly clientAddr: string;
  /** The simulator's connection string (`host:port?pin=…`). */
  readonly connectionString: string;
  readonly httpUrl: string;
  readonly simUrl: string;
  /** The web UI on the simulator's HTTP port: open it in a browser to look at
   * and change the data (SQL editor, KV stores, queues, search). No sign-in. */
  readonly uiUrl: string;
  readonly token: string;
  readonly defaultNamespace: string;
  readonly defaultDatabase?: string;

  private readonly proc: Bun.Subprocess<'ignore', 'pipe', 'pipe'> | null;
  private readonly containerId: string | null;
  private readonly dockerBin: string;
  private readonly bootstrapRecipes: BootstrapRecipe[] = [];
  private closed = false;

  readonly clock: SimClockController;
  readonly faults: SimFaultsController;
  readonly tokens: SimTokensController;

  constructor(
    info: ReadyPayload,
    defaultNamespace: string,
    token: string,
    cleanup: Bun.Subprocess<'ignore', 'pipe', 'pipe'> | SimCleanup | null = null,
    defaultDatabase?: string,
  ) {
    this.clientAddr = info.clientAddr;
    this.connectionString = info.connectionString;
    this.httpUrl = info.httpUrl.replace(/\/$/, '');
    this.simUrl = info.simUrl.replace(/\/$/, '');
    this.uiUrl = `${this.httpUrl}/`;
    this.token = token;
    this.defaultNamespace = defaultNamespace;
    this.defaultDatabase = defaultDatabase;
    if (cleanup && 'kill' in cleanup) {
      this.proc = cleanup;
      this.containerId = null;
      this.dockerBin = 'docker';
    } else {
      this.proc = cleanup?.proc ?? null;
      this.containerId = cleanup?.containerId ?? null;
      this.dockerBin = cleanup?.dockerBin ?? 'docker';
    }

    this.clock = {
      get: async () => camelKeys<ClockStatus>(await this.control('GET', '/clock')),
      advance: async (ms: number) => camelKeys<AdvanceReport>(await this.control('POST', '/clock/advance', { ms })),
      set: async (unixMs: number) =>
        camelKeys<AdvanceReport>(await this.control('POST', '/clock/set', { unixMs: unixMs })),
      freeze: async (unixMs?: number) =>
        camelKeys<ClockStatus>(await this.control('POST', '/clock/freeze', unixMs === undefined ? {} : { unixMs: unixMs })),
      unfreeze: async () => camelKeys<ClockStatus>(await this.control('POST', '/clock/unfreeze')),
    };

    this.faults = {
      list: async () => camelKeys<FaultRule[]>((await this.control<{ faults: unknown[] }>('GET', '/faults')).faults),
      add: async ({ delayMs, ...rule }: FaultRuleInput) =>
        (
          await this.control<{ id: string }>('POST', '/faults', {
            component: '*',
            op: '*',
            ...rule,
            ...(delayMs !== undefined ? { delayMs: delayMs } : {}),
          })
        ).id,
      failNext: (rule: Omit<FaultRuleInput, 'remaining'>) =>
        this.faults.add({ ...rule, remaining: 1 }),
      remove: async (id: string) =>
        (await this.control<{ removed: boolean }>('DELETE', `/faults/${encodeURIComponent(id)}`)).removed,
      clear: async () => {
        await this.control('DELETE', '/faults');
      },
    };

    this.tokens = {
      set: async (tok: string, grants: Record<string, Role>) => {
        await this.control('POST', '/tokens', { token: tok, grants });
      },
      revoke: async (tok: string) =>
        (await this.control<{ revoked: boolean }>('DELETE', `/tokens/${encodeURIComponent(tok)}`)).revoked,
    };
  }

  /** Connect a real `ldp-bun` binary TCP `Client` to the simulator. */
  connect(opts: SimClientOptions = {}): Promise<Client> {
    const namespace = opts.namespace ?? this.defaultNamespace;
    const database = opts.database ?? this.defaultDatabase;
    const { namespace: _ns, token, user, password, database: _db, ...rest } = opts;
    if (user !== undefined) {
      return connect({
        seeds: [this.connectionString],
        namespace,
        user,
        ...(password !== undefined ? { password } : {}),
        ...(database !== undefined ? { database } : {}),
        ...rest,
      });
    }
    return connect({
      seeds: [this.connectionString],
      namespace,
      token: token ?? this.token,
      ...(database !== undefined ? { database } : {}),
      ...rest,
    });
  }

  /** Create a real `ldp-bun` `HttpClient` pointed at the simulator's `/v1` data port. */
  connectHttp(opts: SimHttpOptions = {}): HttpClient {
    const namespace = opts.namespace ?? this.defaultNamespace;
    const token = opts.token ?? this.token;
    const { namespace: _ns, token: _tok, ...rest } = opts;
    return connectHttp({
      endpoints: [this.httpUrl],
      namespace,
      token,
      ...rest,
    });
  }

  /**
   * Build the standard `LDP_*` environment variables for this simulator
   * (`LDP_SEEDS`, `LDP_NAMESPACE`, `LDP_TOKEN`, `LDP_ADMIN_TOKEN`, `LDP_URL`,
   * `LDP_SIM_URL`, and `LDP_DATABASE` when configured).
   */
  env(opts: SimEnvOptions = {}): SimEnv {
    const namespace = opts.namespace ?? this.defaultNamespace;
    const token = opts.token ?? this.token;
    const adminToken = opts.adminToken ?? this.token;
    const database = opts.database ?? this.defaultDatabase;
    return {
      LDP_SEEDS: this.connectionString,
      LDP_NAMESPACE: namespace,
      LDP_TOKEN: token,
      LDP_ADMIN_TOKEN: adminToken,
      LDP_URL: this.httpUrl,
      LDP_SIM_URL: this.simUrl,
      ...(database !== undefined ? { LDP_DATABASE: database } : {}),
    };
  }

  /**
   * Apply this simulator's `LDP_*` environment variables to `process.env` so
   * unmodified application code calling `connectFromEnv()` / `connectAdminFromEnv()`
   * talks to the simulator. Returns a `Disposable` handle (`using _ = sim.applyEnv()`)
   * that restores the previous environment values.
   */
  applyEnv(opts: SimEnvOptions = {}): EnvRestore {
    const next = this.env(opts);
    const keys: Array<keyof SimEnv> = [
      'LDP_SEEDS',
      'LDP_NAMESPACE',
      'LDP_TOKEN',
      'LDP_ADMIN_TOKEN',
      'LDP_URL',
      'LDP_SIM_URL',
      'LDP_DATABASE',
    ];
    const prev = new Map<string, string | undefined>();
    for (const k of keys) {
      prev.set(k, process.env[k]);
      const v = next[k];
      if (v === undefined) {
        delete process.env[k];
      } else {
        process.env[k] = v;
      }
    }
    let restored = false;
    const restore = () => {
      if (restored) return;
      restored = true;
      for (const [k, v] of prev) {
        if (v === undefined) delete process.env[k];
        else process.env[k] = v;
      }
    };
    return {
      restore,
      [Symbol.dispose]: restore,
    };
  }

  /**
   * Idempotently provision admin-level containers (databases, catalogs, KV stores,
   * queues) using the simulator's admin token. Remembers the manifest by
   * default so `sim.reset()` re-applies it automatically.
   */
  async provision(
    manifest: ProvisionOptions,
    opts: { namespace?: string; remember?: boolean } = {},
  ): Promise<ProvisionReport> {
    const res = await this.bootstrap({
      namespace: opts.namespace,
      provision: manifest,
      remember: opts.remember,
    });
    return res.provision!;
  }

  /**
   * Run a declarative `client.setup(...)` plan (migrations, collections,
   * schedules) against the simulator. Remembers the plan by default so
   * `sim.reset()` re-applies it automatically.
   */
  async setup(
    plan: SetupOptions,
    opts: { namespace?: string; database?: string; remember?: boolean } = {},
  ): Promise<SetupReport> {
    const res = await this.bootstrap({
      namespace: opts.namespace,
      database: opts.database,
      setup: plan,
      remember: opts.remember,
    });
    return res.setup!;
  }

  /**
   * Provision containers and/or run `client.setup(...)` in one call.
   * By default (`remember: true`), the recipe is remembered and automatically
   * re-applied on `sim.reset()` so tests get a clean provisioned/migrated state
   * without restarting the simulator or Docker container.
   */
  async bootstrap(opts: SimBootstrapOptions): Promise<SimBootstrapReport> {
    const namespace = opts.namespace ?? this.defaultNamespace;
    const database = opts.database ?? this.defaultDatabase;
    const report: SimBootstrapReport = {};
    if (!opts.provision && !opts.setup) return report;

    await this.createNamespace(namespace);
    await using client = await this.connect({
      namespace,
      ...(database !== undefined ? { database } : {}),
    });
    if (opts.provision) {
      report.provision = await client.admin().provision(opts.provision);
    }
    if (opts.setup) {
      const setupOpts =
        opts.setup.containers === undefined && opts.provision !== undefined
          ? { containers: opts.provision, ...opts.setup }
          : opts.setup;
      report.setup = await client.setup(setupOpts);
    }
    if (opts.remember !== false) {
      this.bootstrapRecipes.push({
        namespace,
        ...(database !== undefined ? { database } : {}),
        ...(opts.provision !== undefined ? { provision: opts.provision } : {}),
        ...(opts.setup !== undefined ? { setup: opts.setup } : {}),
      });
    }
    return report;
  }

  /**
   * Create a fresh, isolated namespace on this running simulator (optionally
   * provisioned and/or set up) and return a scoped non-owning `SimHarness`
   * bound to it. Ideal for parallel test files sharing one simulator instance.
   */
  async isolatedNamespace(
    prefixOrOpts?: string | IsolatedNamespaceOptions,
    maybeOpts?: IsolatedNamespaceOptions,
  ): Promise<SimHarness> {
    const opts: IsolatedNamespaceOptions =
      typeof prefixOrOpts === 'string'
        ? { ...maybeOpts, prefix: prefixOrOpts }
        : (prefixOrOpts ?? {});
    const prefix = opts.prefix ?? 'test';
    const namespace = opts.namespace ?? `${prefix}_${randomBytes(6).toString('hex')}`;
    const database = opts.database ?? this.defaultDatabase;
    const token = opts.token ?? this.token;
    await this.createNamespace(namespace);
    const scoped = new SimHarness(
      {
        clientAddr: this.clientAddr,
        connectionString: this.connectionString,
        httpUrl: this.httpUrl,
        simUrl: this.simUrl,
        token,
      },
      namespace,
      token,
      null,
      database,
    );
    if (opts.provision || opts.setup) {
      await scoped.bootstrap({
        namespace,
        ...(database !== undefined ? { database } : {}),
        ...(opts.provision !== undefined ? { provision: opts.provision } : {}),
        ...(opts.setup !== undefined ? { setup: opts.setup } : {}),
      });
    }
    return scoped;
  }

  /** Cache-busting, `KV_FULL`, and stale-read lag controls for a KV store. */
  kvStore(name: string, namespace = this.defaultNamespace): SimKvStoreController {
    const base = `/namespaces/${encodeURIComponent(namespace)}/kv-stores/${encodeURIComponent(name)}`;
    return {
      evict: async (keys, opts) =>
        (
          await this.control<{ evicted: number }>('POST', `${base}/evict`, {
            keys: [...keys],
            emitEvents: Boolean(opts?.emitEvents),
          })
        ).evicted,
      evictPrefix: async (prefix, opts) =>
        (
          await this.control<{ evicted: number }>('POST', `${base}/evict`, {
            prefix,
            emitEvents: Boolean(opts?.emitEvents),
          })
        ).evicted,
      evictAll: async (opts) =>
        (
          await this.control<{ evicted: number }>('POST', `${base}/evict`, {
            all: true,
            emitEvents: Boolean(opts?.emitEvents),
          })
        ).evicted,
      setFull: async (full) => {
        await this.control('POST', `${base}/full`, { full });
      },
      setStaleLag: async (enabled) => {
        await this.control('POST', `${base}/stale_lag`, { enabled });
      },
    };
  }

  /** @deprecated The older name of `kvStore`. */
  kv(name: string, namespace = this.defaultNamespace): SimKvStoreController {
    return this.kvStore(name, namespace);
  }

  /** Stale-read lag controls for a SQL database. */
  db(name: string, namespace = this.defaultNamespace): SimDbController {
    const base = `/namespaces/${encodeURIComponent(namespace)}/databases/${encodeURIComponent(name)}`;
    return {
      setStaleLag: async (enabled) => {
        await this.control('POST', `${base}/stale_lag`, { enabled });
      },
    };
  }

  /** Pause/resume/flush controls for SQL transactional outbox delivery. */
  outbox(namespace = this.defaultNamespace): SimOutboxController {
    const base = `/namespaces/${encodeURIComponent(namespace)}/outbox`;
    return {
      pause: async () => {
        await this.control('POST', `${base}/pause`, { paused: true });
      },
      resume: async () => {
        await this.control('POST', `${base}/pause`, { paused: false });
      },
      flush: async () => (await this.control<{ delivered: number }>('POST', `${base}/flush`)).delivered,
    };
  }

  /** Pre-create a namespace explicitly. */
  async createNamespace(name: string): Promise<void> {
    await this.control('POST', '/namespaces', { name });
  }

  /** Disconnect active binary client connections (e.g. to test reconnect/resubscribe). */
  async disconnect(opts: { namespace?: string; reason?: number } = {}): Promise<number> {
    return (await this.control<{ disconnected: number }>('POST', '/disconnect', opts)).disconnected;
  }

  /**
   * Wipe all stored data, clear all faults, and reset the virtual clock in <1ms.
   * Existing client connections stay open unless `{ disconnect: true }` is passed.
   *
   * Any `provision` / `setup` plans registered via `startSim`, `connectSim`,
   * `useSim`, `provision()`, `setup()`, or `bootstrap()` are automatically
   * re-applied unless `{ rebootstrap: false }` is passed.
   */
  async reset(opts: { disconnect?: boolean; rebootstrap?: boolean } = {}): Promise<void> {
    await this.control('POST', '/reset', { disconnect: Boolean(opts.disconnect) });
    if (opts.rebootstrap !== false && this.bootstrapRecipes.length > 0) {
      for (const recipe of this.bootstrapRecipes) {
        await this.bootstrap({ ...recipe, remember: false });
      }
    }
  }

  /** Stop the managed `ldp simulate` subprocess or Docker container (no-op if attached). */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.proc) {
      try {
        this.proc.kill();
      } catch {
        // Already exited.
      }
      await this.proc.exited;
    }
    if (this.containerId) {
      await stopDockerContainer(this.dockerBin, this.containerId);
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  private async control<T = unknown>(method: string, path: string, body?: unknown): Promise<T> {
    const init: RequestInit = { method };
    if (body !== undefined) {
      init.headers = { 'content-type': 'application/json' };
      init.body = JSON.stringify(body);
    }
    const res = await fetch(`${this.simUrl}${path}`, init);
    if (!res.ok) {
      const text = await res.text();
      throw new Error(`ldp simulator control ${method} ${path} failed (${res.status}): ${text}`);
    }
    return (await res.json()) as T;
  }
}

/** Rewrite the `host:port` portion of a simulator connection string while keeping its `?pin=…`. */
export function rewriteConnectionString(connectionString: string, clientAddr: string, fallbackPin?: string): string {
  const q = connectionString.indexOf('?');
  if (q >= 0) {
    return `${clientAddr}${connectionString.slice(q)}`;
  }
  return fallbackPin ? `${clientAddr}?pin=${fallbackPin}` : clientAddr;
}

/** Parse `docker port <id> <port>/tcp` output into a dialable `host:port` address. */
export function parseDockerPortOutput(stdout: string): string {
  const lines = stdout
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 0);
  if (lines.length === 0) {
    throw new Error('docker port returned no mapped host port');
  }
  // Prefer IPv4 binding when both IPv4 and IPv6 mappings are reported.
  const chosen = lines.find((l) => !l.startsWith('[')) ?? lines[0]!;
  if (chosen.startsWith('0.0.0.0:')) {
    return `127.0.0.1:${chosen.slice('0.0.0.0:'.length)}`;
  }
  if (chosen.startsWith('[::]:')) {
    return `127.0.0.1:${chosen.slice('[::]:'.length)}`;
  }
  return chosen;
}

function findLdpBin(explicit?: string): string | null {
  const e = explicit?.trim();
  if (e) return e;
  const envBin = process.env.LDP_BIN?.trim();
  if (envBin) return envBin;
  return Bun.which('ldp');
}

function commandOrFileExists(cmd: string): boolean {
  const trimmed = cmd.trim();
  if (!trimmed) return false;
  if (trimmed.includes('/') || trimmed.includes('\\')) {
    return existsSync(trimmed);
  }
  return Bun.which(trimmed) !== null;
}

function resolveLdpBin(explicit?: string): string {
  const bin = findLdpBin(explicit);
  if (bin) return bin;
  throw new Error(
    "could not find the 'ldp' binary on PATH; pass `{ bin: '/path/to/ldp' }`, set LDP_BIN, or use `{ runtime: 'docker' }`",
  );
}

function normalizeSimBaseUrl(url: string): string {
  return url.trim().replace(/\/+$/, '').replace(/\/_sim$/, '');
}

async function runCommandCapture(
  cmd: string[],
  label: string,
): Promise<{ stdout: string; stderr: string; exitCode: number }> {
  const proc = Bun.spawn(cmd, { stdin: 'ignore', stdout: 'pipe', stderr: 'pipe' });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  if (exitCode !== 0) {
    throw new Error(`${label} failed (exit ${exitCode}): ${stderr.trim() || stdout.trim()}`);
  }
  return { stdout, stderr, exitCode };
}

async function stopDockerContainer(dockerBin: string, containerId: string): Promise<void> {
  try {
    const proc = Bun.spawn([dockerBin, 'rm', '-f', containerId], {
      stdin: 'ignore',
      stdout: 'ignore',
      stderr: 'ignore',
    });
    await proc.exited;
  } catch {
    // Best-effort cleanup.
  }
}

async function waitForSimStatus(httpUrl: string, timeoutMs: number): Promise<ReadyPayload> {
  const deadline = Date.now() + timeoutMs;
  let delayMs = 25;
  let lastErr: unknown;
  for (;;) {
    try {
      const res = await fetch(`${httpUrl}/_sim/status`);
      if (res.ok) {
        return (await res.json()) as ReadyPayload;
      }
      lastErr = new Error(`HTTP ${res.status}`);
    } catch (err) {
      lastErr = err;
    }
    if (Date.now() >= deadline) {
      const msg = lastErr instanceof Error ? lastErr.message : String(lastErr ?? 'unknown error');
      throw new Error(`ldp simulate at ${httpUrl} did not become ready within ${timeoutMs}ms (${msg})`);
    }
    await Bun.sleep(Math.min(delayMs, Math.max(1, deadline - Date.now())));
    delayMs = Math.min(delayMs * 2, 150);
  }
}

async function readFirstLine(stream: ReadableStream<Uint8Array>, timeoutMs: number): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`ldp simulate did not become ready within ${timeoutMs}ms`)), timeoutMs);
  });
  try {
    return await Promise.race([
      (async () => {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const nl = buf.indexOf('\n');
          if (nl >= 0) return buf.slice(0, nl).trim();
        }
        return buf.trim();
      })(),
      timeout,
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    reader.releaseLock();
  }
}

function buildSimCliArgs(opts: StartSimOptions, namespaces: Set<string>, forDocker: boolean): string[] {
  const args = ['simulate'];
  if (!forDocker) {
    args.push('--client-listen', '127.0.0.1:0', '--http-listen', '127.0.0.1:0', '--print-json');
  } else {
    args.push('--client-listen', '0.0.0.0:7423', '--http-listen', '0.0.0.0:7422');
  }
  for (const ns of namespaces) {
    args.push('--namespace', ns);
  }
  if (opts.token) {
    args.push('--token', opts.token);
  }
  if (opts.strictAuth) {
    args.push('--strict-auth');
  }
  if (opts.frozen) {
    args.push('--frozen');
  }
  if (opts.maxPayload !== undefined) {
    args.push('--max-payload', String(opts.maxPayload));
  }
  return args;
}

async function startSimBinary(
  bin: string,
  opts: StartSimOptions,
  defaultNamespace: string,
  namespaces: Set<string>,
): Promise<SimHarness> {
  const args = [bin, ...buildSimCliArgs(opts, namespaces, false)];
  const proc = Bun.spawn(args, {
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  });

  try {
    const line = await readFirstLine(proc.stdout, opts.startupTimeoutMs ?? 10_000);
    if (!line) {
      const errText = await new Response(proc.stderr).text();
      throw new Error(`ldp simulate exited before printing readiness JSON: ${errText.trim()}`);
    }
    const info = JSON.parse(line) as ReadyPayload;
    const sim = new SimHarness(
      info,
      defaultNamespace,
      opts.token ?? info.token ?? 'ldp_sim_localdevtoken',
      { proc },
      opts.database,
    );
    if (opts.provision || opts.setup) {
      await sim.bootstrap({
        namespace: defaultNamespace,
        database: opts.database,
        provision: opts.provision,
        setup: opts.setup,
      });
    }
    return sim;
  } catch (err) {
    try {
      proc.kill();
    } catch {
      // ignore
    }
    await proc.exited;
    throw err;
  }
}

async function startSimDocker(
  dockerBin: string,
  opts: StartSimOptions,
  defaultNamespace: string,
  namespaces: Set<string>,
): Promise<SimHarness> {
  const image = opts.image ?? process.env.LDP_SIM_IMAGE ?? DEFAULT_SIM_IMAGE;
  const runArgs = [
    dockerBin,
    'run',
    '--rm',
    '-d',
    '-p',
    '127.0.0.1:0:7422',
    '-p',
    '127.0.0.1:0:7423',
    image,
    ...buildSimCliArgs(opts, namespaces, true),
  ];
  const { stdout } = await runCommandCapture(runArgs, 'docker run ldp simulate');
  const containerId = stdout.trim().split(/\r?\n/)[0]?.trim();
  if (!containerId) {
    throw new Error('docker run did not return a container ID');
  }

  try {
    const [httpPortOut, clientPortOut] = await Promise.all([
      runCommandCapture([dockerBin, 'port', containerId, '7422/tcp'], 'docker port 7422/tcp'),
      runCommandCapture([dockerBin, 'port', containerId, '7423/tcp'], 'docker port 7423/tcp'),
    ]);
    const httpAddr = parseDockerPortOutput(httpPortOut.stdout);
    const clientAddr = parseDockerPortOutput(clientPortOut.stdout);
    const httpUrl = `http://${httpAddr}`;

    const status = await waitForSimStatus(httpUrl, opts.startupTimeoutMs ?? 30_000);
    const connectionString = rewriteConnectionString(status.connectionString, clientAddr, status.pin);
    const sim = new SimHarness(
      {
        ...status,
        clientAddr,
        connectionString,
        httpUrl,
        simUrl: `${httpUrl}/_sim`,
      },
      defaultNamespace,
      opts.token ?? status.token ?? 'ldp_sim_localdevtoken',
      { containerId, dockerBin },
      opts.database,
    );
    if (opts.provision || opts.setup) {
      await sim.bootstrap({
        namespace: defaultNamespace,
        database: opts.database,
        provision: opts.provision,
        setup: opts.setup,
      });
    }
    return sim;
  } catch (err) {
    await stopDockerContainer(dockerBin, containerId);
    throw err;
  }
}

/**
 * Spawn an isolated, in-memory `ldp simulate` instance on ephemeral ports and
 * return a [`SimHarness`] ready to connect real `Client` / `HttpClient` instances.
 *
 * By default (`runtime: 'auto'`), uses a local `ldp` binary if found (`bin`,
 * `LDP_BIN`, or `PATH`) and otherwise launches an ephemeral Docker container
 * (`docker run --rm -d -p 127.0.0.1:0:7422 -p 127.0.0.1:0:7423 ...`).
 */
export async function startSim(opts: StartSimOptions = {}): Promise<SimHarness> {
  const defaultNamespace = opts.namespace ?? 'default';
  const namespaces = new Set<string>([defaultNamespace, ...(opts.namespaces ?? [])]);
  const dockerBin = opts.dockerBin ?? 'docker';
  const mode: SimRuntime = opts.runtime ?? (opts.bin ? 'binary' : 'auto');

  if (mode === 'binary') {
    const bin = resolveLdpBin(opts.bin);
    return startSimBinary(bin, opts, defaultNamespace, namespaces);
  }
  if (mode === 'docker') {
    return startSimDocker(dockerBin, opts, defaultNamespace, namespaces);
  }

  const bin = findLdpBin(opts.bin);
  if (bin) {
    return startSimBinary(bin, opts, defaultNamespace, namespaces);
  }
  const dockerPath = Bun.which(dockerBin);
  if (dockerPath) {
    return startSimDocker(dockerPath, opts, defaultNamespace, namespaces);
  }
  throw new Error(
    "could not find the 'ldp' binary or 'docker' on PATH; install Docker, pass `{ bin: '/path/to/ldp' }`, or set LDP_BIN",
  );
}

/**
 * Attach to an already-running `ldp simulate` instance by its HTTP base URL
 * (e.g. `http://127.0.0.1:7422`). `sim.close()` is a no-op on attached harnesses.
 */
export async function connectSim(httpUrl: string, opts: ConnectSimOptions = {}): Promise<SimHarness> {
  const base = normalizeSimBaseUrl(httpUrl);
  const res = await fetch(`${base}/_sim/status`);
  if (!res.ok) {
    throw new Error(`failed to connect to ldp simulator at ${base}: HTTP ${res.status}`);
  }
  const info = (await res.json()) as ReadyPayload;

  let clientAddr = opts.clientAddr ?? info.clientAddr;
  if (!opts.clientAddr && opts.clientPort !== undefined) {
    let host = '127.0.0.1';
    try {
      host = new URL(base).hostname || '127.0.0.1';
    } catch {
      // keep loopback fallback
    }
    clientAddr = `${host}:${opts.clientPort}`;
  }
  const connectionString =
    clientAddr !== info.clientAddr
      ? rewriteConnectionString(info.connectionString, clientAddr, info.pin)
      : info.connectionString;

  const defaultNamespace = opts.namespace ?? info.namespaces?.[0] ?? 'default';
  const sim = new SimHarness(
    {
      ...info,
      clientAddr,
      connectionString,
      httpUrl: base,
      simUrl: `${base}/_sim`,
    },
    defaultNamespace,
    opts.token ?? info.token ?? 'ldp_sim_localdevtoken',
    null,
    opts.database,
  );
  if (opts.provision || opts.setup) {
    await sim.bootstrap({
      namespace: defaultNamespace,
      database: opts.database,
      provision: opts.provision,
      setup: opts.setup,
    });
  }
  return sim;
}

/**
 * Attach to an already-running `ldp simulate` instance configured via
 * `LDP_SIM_URL` (and optional `LDP_SIM_CLIENT_ADDR`, `LDP_NAMESPACE`,
 * `LDP_TOKEN`, `LDP_DATABASE`).
 */
export function connectSimFromEnv(opts: ConnectSimOptions = {}): Promise<SimHarness> {
  const url = process.env.LDP_SIM_URL?.trim();
  if (!url) {
    throw new Error('LDP_SIM_URL environment variable is required for connectSimFromEnv()');
  }
  return connectSim(url, {
    namespace: opts.namespace ?? process.env.LDP_NAMESPACE?.trim() ?? undefined,
    token: opts.token ?? process.env.LDP_TOKEN?.trim() ?? undefined,
    database: opts.database ?? process.env.LDP_DATABASE?.trim() ?? undefined,
    clientAddr: opts.clientAddr ?? process.env.LDP_SIM_CLIENT_ADDR?.trim() ?? undefined,
    clientPort: opts.clientPort,
    provision: opts.provision,
    setup: opts.setup,
  });
}

/**
 * Return `true` when {@link useSim} has a usable simulator available (`httpUrl` / `LDP_SIM_URL`,
 * local `ldp` binary via `bin` / `LDP_BIN` / `PATH`, or `docker` CLI).
 */
export function isSimAvailable(opts: IsSimAvailableOptions = {}): boolean {
  const existingUrl = opts.httpUrl?.trim() || process.env.LDP_SIM_URL?.trim();
  if (existingUrl) return true;

  const runtime = opts.runtime ?? 'auto';
  const bin = findLdpBin(opts.bin);
  const hasBinary = bin !== null && commandOrFileExists(bin);
  if (runtime === 'binary') return hasBinary;

  const dockerCmd = opts.dockerBin?.trim();
  const hasDocker = dockerCmd ? commandOrFileExists(dockerCmd) : Bun.which('docker') !== null;
  if (runtime === 'docker') return hasDocker;

  return hasBinary || hasDocker;
}

/**
 * Attach to an already-running simulator if `opts.httpUrl` or `LDP_SIM_URL` is
 * set; otherwise spawn one via `startSim(opts)` (auto-selecting local `ldp`
 * binary or an ephemeral Docker container).
 */
export function useSim(opts: UseSimOptions = {}): Promise<SimHarness> {
  const existingUrl = opts.httpUrl?.trim() || process.env.LDP_SIM_URL?.trim();
  if (existingUrl) {
    return connectSim(existingUrl, {
      namespace: opts.namespace ?? process.env.LDP_NAMESPACE?.trim() ?? undefined,
      token: opts.token ?? process.env.LDP_TOKEN?.trim() ?? undefined,
      database: opts.database ?? process.env.LDP_DATABASE?.trim() ?? undefined,
      clientAddr: opts.clientAddr ?? process.env.LDP_SIM_CLIENT_ADDR?.trim() ?? undefined,
      clientPort: opts.clientPort,
      provision: opts.provision,
      setup: opts.setup,
    });
  }
  return startSim(opts);
}

/**
 * Poll a workflow run until it ends (`completed`, `failed` or `cancelled`) and
 * return it. Throws `timeout` after `timeoutMs` (default 30 000). A test helper:
 * applications learn that a run ended from their own domain tables or events.
 */
export async function waitForWorkflowEnd<I, O>(
  wf: ConnectedWorkflow<I, O>,
  runId: string,
  opts?: { timeoutMs?: number; pollMs?: number },
): Promise<WorkflowRun<I, O>> {
  const deadline = Date.now() + (opts?.timeoutMs ?? 30_000);
  for (;;) {
    const run = await wf.get(runId);
    if (run && (run.status === 'completed' || run.status === 'failed' || run.status === 'cancelled')) return run;
    if (Date.now() >= deadline) {
      throw new LdpError(`workflow run '${runId}' did not end in time (${run?.status ?? 'not found'})`, 'timeout');
    }
    await Bun.sleep(opts?.pollMs ?? 200);
  }
}
