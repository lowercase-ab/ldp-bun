// Declarative namespace-admin container provisioning (`NamespaceAdmin`,
// `HttpNamespaceAdmin`, `ProvisionOptions`, `ProvisionReport`).
//
// Runtime-neutral (no Node/TCP imports) so both `Client` and `HttpClient`
// (including browser builds) expose an explicit `.admin()` handle that keeps
// privileged infrastructure mutations visually and structurally separate from
// everyday `read_write` application operations.

import type {
  AppliedCatalog,
  AppliedDatabase,
  AppliedKvStore,
  AppliedQueue,
  CatalogInfo,
  DatabaseInfo,
  EnsureCatalogOptions,
  EnsureDatabaseOptions,
  EnsureKvStoreOptions,
  EnsureQueueOptions,
  KvStoreInfo,
  QueueInfo,
  ResourceApplied,
} from './types.ts';

/**
 * Declarative namespace infrastructure manifest passed to
 * `admin.admin().provision(opts)` (requires a namespace `admin` token).
 *
 * Define this once in your application so your explicit bootstrap script
 * (`admin.admin().provision(CONTAINERS)`) and your `read_write` runtime startup
 * (`client.setup({ containers: CONTAINERS, ... })`) share one source of truth.
 */
export interface ProvisionOptions {
  /** SQL databases to create/update (array of names for defaults, or map of name -> options). */
  databases?: readonly string[] | Record<string, EnsureDatabaseOptions>;
  /** Search catalogs to create/update (array of names for defaults, or map of name -> options). */
  catalogs?: readonly string[] | Record<string, EnsureCatalogOptions>;
  /** KV stores to create/update (array of names for defaults, or map of name -> options). */
  kvStores?: readonly string[] | Record<string, EnsureKvStoreOptions>;
  /** @deprecated The older name of `kvStores`. */
  kvs?: readonly string[] | Record<string, EnsureKvStoreOptions>;
  /** Queues to create/update (map of name -> options; `subjects` is required per queue). */
  queues?: Record<string, EnsureQueueOptions>;
}

export interface ProvisionReport {
  databases: Array<{ name: string; applied: ResourceApplied; database: DatabaseInfo }>;
  catalogs: Array<{ name: string; applied: ResourceApplied; catalog: CatalogInfo }>;
  kvStores: Array<{ name: string; applied: ResourceApplied; kvStore: KvStoreInfo; /** @deprecated */ kv: KvStoreInfo }>;
  /** @deprecated The older name of `kvStores` (the same array). */
  kvs: ProvisionReport['kvStores'];
  queues: Array<{ name: string; applied: ResourceApplied; queue: QueueInfo }>;
}

/** Extract all declared container names from a `ProvisionOptions` manifest. */
export function provisionContainerNames(opts: ProvisionOptions): {
  databases: string[];
  catalogs: string[];
  kvStores: string[];
  /** @deprecated The older name of `kvStores`. */
  kvs: string[];
  queues: string[];
} {
  const namesOf = (v?: readonly string[] | Record<string, unknown>): string[] =>
    !v ? [] : Array.isArray(v) ? [...v] : Object.keys(v);
  const kvStores = [...new Set([...namesOf(opts.kvStores), ...namesOf(opts.kvs)])];
  return {
    databases: namesOf(opts.databases),
    catalogs: namesOf(opts.catalogs),
    kvStores,
    kvs: kvStores,
    queues: opts.queues ? Object.keys(opts.queues) : [],
  };
}

function entriesOf<T>(
  v: readonly string[] | Record<string, T> | undefined,
): Array<[string, T | undefined]> {
  if (!v) return [];
  if (Array.isArray(v)) return v.map((name) => [name, undefined]);
  return Object.entries(v);
}

/** Structural contract for binary `Client` methods wrapped by `NamespaceAdmin`. */
export interface NamespaceAdminClient {
  readonly namespace: string;
  _ensureDatabase(name: string, opts?: EnsureDatabaseOptions): Promise<AppliedDatabase>;
  _deleteDatabase(name: string): Promise<boolean>;
  _ensureCatalog(name: string, opts?: EnsureCatalogOptions): Promise<AppliedCatalog>;
  _deleteCatalog(name: string): Promise<boolean>;
  _ensureKv(name: string, opts?: EnsureKvStoreOptions): Promise<Pick<AppliedKvStore, 'applied' | 'kv'>>;
  _deleteKv(name: string): Promise<boolean>;
  _ensureQueue(name: string, opts: EnsureQueueOptions): Promise<AppliedQueue>;
  _deleteQueue(name: string): Promise<boolean>;
}

/** Structural contract for `HttpClient` methods wrapped by `HttpNamespaceAdmin`. */
export interface HttpNamespaceAdminClient {
  readonly namespace: string;
  _ensureDatabase(name: string, opts?: EnsureDatabaseOptions, signal?: AbortSignal): Promise<AppliedDatabase>;
  _deleteDatabase(name: string, signal?: AbortSignal): Promise<boolean>;
  _ensureCatalog(name: string, opts?: EnsureCatalogOptions, signal?: AbortSignal): Promise<AppliedCatalog>;
  _deleteCatalog(name: string, signal?: AbortSignal): Promise<boolean>;
  _ensureKv(name: string, opts?: EnsureKvStoreOptions, signal?: AbortSignal): Promise<Pick<AppliedKvStore, 'applied' | 'kv'>>;
  _deleteKv(name: string, signal?: AbortSignal): Promise<boolean>;
  _ensureQueue(name: string, opts: EnsureQueueOptions, signal?: AbortSignal): Promise<AppliedQueue>;
  _deleteQueue(name: string, signal?: AbortSignal): Promise<boolean>;
}

/**
 * Idempotently create or update every container in `opts` against `client`
 * (requires a namespace `admin` token; fails fast with `ResourceError(403)`
 * otherwise).
 */
export async function runProvision(
  client: NamespaceAdminClient,
  opts: ProvisionOptions,
): Promise<ProvisionReport> {
  const kvStores: ProvisionReport['kvStores'] = [];
  const report: ProvisionReport = { databases: [], catalogs: [], kvStores, kvs: kvStores, queues: [] };

  for (const [name, spec] of entriesOf(opts.databases)) {
    const res = await client._ensureDatabase(name, spec);
    report.databases.push({ name, applied: res.applied, database: res.database });
  }
  for (const [name, spec] of entriesOf(opts.catalogs)) {
    const res = await client._ensureCatalog(name, spec);
    report.catalogs.push({ name, applied: res.applied, catalog: res.catalog });
  }
  for (const [name, spec] of [...entriesOf(opts.kvStores), ...entriesOf(opts.kvs)]) {
    const res = await client._ensureKv(name, spec);
    kvStores.push({ name, applied: res.applied, kvStore: res.kv, kv: res.kv });
  }
  for (const [name, spec] of Object.entries(opts.queues ?? {})) {
    const res = await client._ensureQueue(name, spec);
    report.queues.push({ name, applied: res.applied, queue: res.queue });
  }

  return report;
}

/**
 * Explicit namespace-admin handle obtained via `client.admin()`.
 *
 * Groups infrastructure container mutations (databases, catalogs, KV stores,
 * queues) separately from everyday `read_write` application operations so
 * bootstrap/provisioning code stays visually and structurally distinct.
 */
export class NamespaceAdmin {
  private readonly client: NamespaceAdminClient;

  constructor(client: NamespaceAdminClient) {
    this.client = client;
  }

  /** Namespace this admin handle targets. */
  get namespace(): string {
    return this.client.namespace;
  }

  /** Idempotently create or update every container in `opts` (namespace `admin`). */
  provision(opts: ProvisionOptions): Promise<ProvisionReport> {
    return runProvision(this.client, opts);
  }


  /** Delete a SQL database (`false` if absent; namespace `admin`). */
  deleteDatabase(name: string): Promise<boolean> {
    return this.client._deleteDatabase(name);
  }


  /** Delete a search catalog and all its collections (`false` if absent; namespace `admin`). */
  deleteCatalog(name: string): Promise<boolean> {
    return this.client._deleteCatalog(name);
  }


  /** Delete a KV store (`false` if absent; namespace `admin`). */
  deleteKvStore(name: string): Promise<boolean> {
    return this.client._deleteKv(name);
  }

  /** @deprecated The older name of `deleteKvStore`. */
  deleteKv(name: string): Promise<boolean> {
    return this.deleteKvStore(name);
  }


  /** Delete a queue (`false` if absent; namespace `admin`). */
  deleteQueue(name: string): Promise<boolean> {
    return this.client._deleteQueue(name);
  }
}

/**
 * Explicit namespace-admin handle obtained via `httpClient.admin()` (with
 * optional `AbortSignal` support for every call).
 */
export class HttpNamespaceAdmin {
  private readonly client: HttpNamespaceAdminClient;

  constructor(client: HttpNamespaceAdminClient) {
    this.client = client;
  }

  /** Namespace this admin handle targets. */
  get namespace(): string {
    return this.client.namespace;
  }

  /** Idempotently create or update every container in `opts` (namespace `admin`). */
  async provision(opts: ProvisionOptions, signal?: AbortSignal): Promise<ProvisionReport> {
    const kvStores: ProvisionReport['kvStores'] = [];
    const report: ProvisionReport = { databases: [], catalogs: [], kvStores, kvs: kvStores, queues: [] };

    for (const [name, spec] of entriesOf(opts.databases)) {
      const res = await this.client._ensureDatabase(name, spec, signal);
      report.databases.push({ name, applied: res.applied, database: res.database });
    }
    for (const [name, spec] of entriesOf(opts.catalogs)) {
      const res = await this.client._ensureCatalog(name, spec, signal);
      report.catalogs.push({ name, applied: res.applied, catalog: res.catalog });
    }
    for (const [name, spec] of [...entriesOf(opts.kvStores), ...entriesOf(opts.kvs)]) {
      const res = await this.client._ensureKv(name, spec, signal);
      kvStores.push({ name, applied: res.applied, kvStore: res.kv, kv: res.kv });
    }
    for (const [name, spec] of Object.entries(opts.queues ?? {})) {
      const res = await this.client._ensureQueue(name, spec, signal);
      report.queues.push({ name, applied: res.applied, queue: res.queue });
    }

    return report;
  }


  /** Delete a SQL database (`false` if absent; namespace `admin`). */
  deleteDatabase(name: string, signal?: AbortSignal): Promise<boolean> {
    return this.client._deleteDatabase(name, signal);
  }


  /** Delete a search catalog and all its collections (`false` if absent; namespace `admin`). */
  deleteCatalog(name: string, signal?: AbortSignal): Promise<boolean> {
    return this.client._deleteCatalog(name, signal);
  }


  /** Delete a KV store (`false` if absent; namespace `admin`). */
  deleteKvStore(name: string, signal?: AbortSignal): Promise<boolean> {
    return this.client._deleteKv(name, signal);
  }

  /** @deprecated The older name of `deleteKvStore`. */
  deleteKv(name: string, signal?: AbortSignal): Promise<boolean> {
    return this.deleteKvStore(name, signal);
  }


  /** Delete a queue (`false` if absent; namespace `admin`). */
  deleteQueue(name: string, signal?: AbortSignal): Promise<boolean> {
    return this.client._deleteQueue(name, signal);
  }
}
