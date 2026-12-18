// Shared runtime-neutral serializers and parsers for namespace resource
// management (`ensureKv`, `ensureQueue`, `ensureDatabase`, `list*`, `delete*`).
// Used by both `Client` (binary TCP) and `HttpClient` (data HTTP / browser).

import {
  type AppliedCatalog,
  type AppliedDatabase,
  type AppliedKv,
  type AppliedQueue,
  type AppliedSchedule,
  type CatalogInfo,
  type ConsumerInfo,
  normalizeHeaders,
  type ScheduleInfo,
  type ScheduleSpec,
  type DatabaseInfo,
  type EnsureCatalogOptions,
  type EnsureDatabaseOptions,
  type EnsureKvOptions,
  type EnsureQueueOptions,
  type KvInfo,
  type KvWhenFull,
  parseOptTimestamp,
  parseTimestamp,
  type QueueControls,
  type QueueHealth,
  type QueueInfo,
  type RateLimit,
  type ReadReplicasSetting,
  type ResourceApplied,
  type ResourceTier,
  type OutboxDrop,
  type OutboxLaneStatus,
  type OutboxStatus,
  type SyncColumn,
  type SyncDep,
  type SyncDiagnostic,
  type SyncStatus,
  type SyncTargetStatus,
  type SyncsStatus,
  type FollowedOutboxResult,
  type WaitOutboxOptions,
  type WaitOutboxResult,
  type WaitSyncOptions,
} from './types.ts';
import { wholeSecs } from './errors.ts';

/** A setting as the entity holds it: `null` (or absent) inherits. */
function parseReadReplicas(v: unknown): ReadReplicasSetting | null {
  if (v === 'all') return 'all';
  if (typeof v === 'number' && Number.isFinite(v)) return v;
  if (typeof v === 'string') {
    if (v.toLowerCase() === 'all') return 'all';
    const n = Number(v);
    if (Number.isFinite(n)) return n;
  }
  return null;
}

function parseTolerance(v: unknown): number | null {
  return typeof v === 'number' && Number.isFinite(v) ? v : null;
}

function parseApplied(v: unknown): ResourceApplied {
  if (v === 'created' || v === 'updated' || v === 'unchanged') return v;
  return 'unchanged';
}

export function serializeEnsureKv(opts?: EnsureKvOptions): string {
  if (!opts) return '{}';
  const body: Record<string, unknown> = {};
  if (opts.tier !== undefined) body.tier = opts.tier;
  if (opts.tolerance !== undefined) body.tolerance = opts.tolerance;
  if (opts.readReplicas !== undefined) body.readReplicas = opts.readReplicas;
  if (opts.ttlSecs !== undefined) body.ttlSecs = wholeSecs('ttlSecs', opts.ttlSecs);
  if (opts.maxBytes !== undefined) body.maxBytes = opts.maxBytes;
  if (opts.whenFull !== undefined) body.whenFull = opts.whenFull;
  if (opts.publishTo !== undefined) body.publishTo = opts.publishTo;
  return JSON.stringify(body);
}

function serializeRateLimit(limit: RateLimit | null | undefined): Record<string, unknown> | null | undefined {
  if (limit === undefined) return undefined;
  if (limit === null) return null;
  const obj: Record<string, unknown> = { max: limit.max, perMs: limit.perMs };
  if (limit.burst !== undefined && limit.burst > 0) obj.burst = limit.burst;
  return obj;
}

export function serializeEnsureQueue(opts: EnsureQueueOptions): string {
  const body: Record<string, unknown> = { subjects: [...opts.subjects] };
  if (opts.tier !== undefined) body.tier = opts.tier;
  if (opts.tolerance !== undefined) body.tolerance = opts.tolerance;
  if (opts.maxBytes !== undefined) body.maxBytes = opts.maxBytes;
  if (opts.maxAgeSecs !== undefined) body.maxAgeSecs = wholeSecs('maxAgeSecs', opts.maxAgeSecs);
  if (opts.ackWaitSecs !== undefined) body.ackWaitSecs = wholeSecs('ackWaitSecs', opts.ackWaitSecs);
  if (opts.latestPerSubject !== undefined) body.latestPerSubject = opts.latestPerSubject;
  if (opts.maxDeliveries !== undefined) body.maxDeliveries = opts.maxDeliveries;
  if (opts.deadLetterSubject !== undefined) body.deadLetterSubject = opts.deadLetterSubject;
  if (opts.paused !== undefined) body.paused = opts.paused;
  if (opts.rateLimit !== undefined) body.rateLimit = serializeRateLimit(opts.rateLimit);
  if (opts.maxInFlight !== undefined) body.maxInFlight = opts.maxInFlight;
  return JSON.stringify(body);
}

export function serializeQueueControls(controls: QueueControls): string {
  const body: Record<string, unknown> = {};
  if (controls.paused !== undefined) body.paused = controls.paused;
  if (controls.rateLimit !== undefined) body.rateLimit = serializeRateLimit(controls.rateLimit);
  if (controls.maxInFlight !== undefined) body.maxInFlight = controls.maxInFlight;
  return JSON.stringify(body);
}

export function serializeEnsureDatabase(opts?: EnsureDatabaseOptions): string {
  if (!opts) return '{}';
  const body: Record<string, unknown> = {};
  if (opts.tolerance !== undefined) body.tolerance = opts.tolerance;
  if (opts.readReplicas !== undefined) body.readReplicas = opts.readReplicas;
  if (opts.backup !== undefined) body.backup = opts.backup;
  return JSON.stringify(body);
}

export function serializeEnsureCatalog(opts?: EnsureCatalogOptions): string {
  if (!opts) return '{}';
  const body: Record<string, unknown> = {};
  if (opts.tolerance !== undefined) body.tolerance = opts.tolerance;
  if (opts.readReplicas !== undefined) body.readReplicas = opts.readReplicas;
  return JSON.stringify(body);
}

export function parseKvInfo(raw: Record<string, unknown>): KvInfo {
  return {
    name: String(raw.name ?? ''),
    tier: (raw.tier === 'memory' ? 'memory' : 'durable') as ResourceTier,
    tolerance: parseTolerance(raw.tolerance),
    readReplicas: parseReadReplicas(raw.readReplicas),
    ttlSecs: Number(raw.ttlSecs ?? 0),
    maxBytes: Number(raw.maxBytes ?? 0),
    whenFull: (raw.whenFull === 'evict' ? 'evict' : 'reject') as KvWhenFull,
    publishTo: typeof raw.publishTo === 'string' && raw.publishTo.length > 0 ? raw.publishTo : null,
    createdAt: parseTimestamp(raw.createdAt ?? raw.created, false),
    createdBy: String(raw.createdBy ?? ''),
  };
}

export function parseAppliedKv(raw: Record<string, unknown>): AppliedKv {
  return {
    applied: parseApplied(raw.applied),
    kv: parseKvInfo((raw.kv ?? {}) as Record<string, unknown>),
  };
}

export function parseKvList(raw: Record<string, unknown>): KvInfo[] {
  const arr = Array.isArray(raw.kvs) ? raw.kvs : [];
  return arr.map((item) => parseKvInfo((item ?? {}) as Record<string, unknown>));
}

export function parseRateLimit(v: unknown): RateLimit | null {
  if (!v || typeof v !== 'object') return null;
  const obj = v as Record<string, unknown>;
  const max = Number(obj.max ?? 0);
  const perMs = Number(obj.perMs ?? 0);
  if (!Number.isFinite(max) || !Number.isFinite(perMs) || max <= 0 || perMs <= 0) return null;
  const out: RateLimit = { max, perMs };
  const burst = obj.burst !== undefined && obj.burst !== null ? Number(obj.burst) : 0;
  if (Number.isFinite(burst) && burst > 0) out.burst = burst;
  return out;
}

export function parseConsumerInfo(raw: Record<string, unknown>): ConsumerInfo {
  const oldestRaw = raw.oldestLeased;
  const oldestLeased = typeof oldestRaw === 'number' && Number.isFinite(oldestRaw) ? oldestRaw : null;
  const filter = typeof raw.filter === 'string' && raw.filter.length > 0 ? raw.filter : null;
  return {
    name: String(raw.name ?? ''),
    acked: Number(raw.acked ?? 0),
    leased: Number(raw.leased ?? 0),
    lag: Number(raw.lag ?? 0),
    filter,
    oldestLeased,
    delayed: Number(raw.delayed ?? 0),
    deadLettered: Number(raw.deadLettered ?? 0),
    paused: Boolean(raw.paused),
    rateLimit: parseRateLimit(raw.rateLimit),
    maxInFlight: Number(raw.maxInFlight ?? 0),
    activeFetchers: Number(raw.activeFetchers ?? 0),
    lastActiveAt: parseOptTimestamp(raw.lastActiveAt ?? raw.lastActiveMs, true),
  };
}

export function parseConsumerControlsReply(raw: Record<string, unknown>): ConsumerInfo | null {
  if (!raw.consumer || typeof raw.consumer !== 'object') return null;
  return parseConsumerInfo(raw.consumer as Record<string, unknown>);
}

export function parseQueueInfo(raw: Record<string, unknown>): QueueInfo {
  const consumersRaw = Array.isArray(raw.consumers) ? raw.consumers : [];
  return {
    name: String(raw.name ?? ''),
    subjects: Array.isArray(raw.subjects) ? raw.subjects.map(String) : [],
    tier: (raw.tier === 'memory' ? 'memory' : 'durable') as ResourceTier,
    tolerance: parseTolerance(raw.tolerance),
    maxBytes: Number(raw.maxBytes ?? 0),
    maxAgeSecs: Number(raw.maxAgeSecs ?? 0),
    ackWaitSecs: Number(raw.ackWaitSecs ?? 30),
    latestPerSubject: Boolean(raw.latestPerSubject),
    maxDeliveries: Number(raw.maxDeliveries ?? 0),
    deadLetterSubject: typeof raw.deadLetterSubject === 'string' ? raw.deadLetterSubject : '',
    paused: Boolean(raw.paused),
    rateLimit: parseRateLimit(raw.rateLimit),
    maxInFlight: Number(raw.maxInFlight ?? 0),
    health: (typeof raw.health === 'string' && raw.health.length > 0 ? raw.health : 'in_sync') as QueueHealth,
    statsAvailable: Boolean(raw.statsAvailable),
    messages: Number(raw.messages ?? 0),
    bytes: Number(raw.bytes ?? 0),
    first: Number(raw.first ?? 0),
    last: Number(raw.last ?? 0),
    consumers: consumersRaw.map((c) => parseConsumerInfo((c ?? {}) as Record<string, unknown>)),
    createdAt: parseTimestamp(raw.createdAt ?? raw.created, false),
    createdBy: String(raw.createdBy ?? ''),
  };
}

export function parseAppliedQueue(raw: Record<string, unknown>): AppliedQueue {
  return {
    applied: parseApplied(raw.applied),
    queue: parseQueueInfo((raw.queue ?? {}) as Record<string, unknown>),
  };
}

export function parseQueueList(raw: Record<string, unknown>): QueueInfo[] {
  const arr = Array.isArray(raw.queues) ? raw.queues : [];
  return arr.map((item) => parseQueueInfo((item ?? {}) as Record<string, unknown>));
}

export function parseDatabaseInfo(raw: Record<string, unknown>): DatabaseInfo {
  const info: DatabaseInfo = {
    name: String(raw.name ?? ''),
    tolerance: parseTolerance(raw.tolerance),
    readReplicas: parseReadReplicas(raw.readReplicas),
    backup: typeof raw.backup === 'boolean' ? raw.backup : true,
    createdAt: parseTimestamp(raw.createdAt ?? raw.created, false),
    createdBy: String(raw.createdBy ?? ''),
  };
  if (raw.views === true) info.views = true;
  return info;
}

export function parseAppliedDatabase(raw: Record<string, unknown>): AppliedDatabase {
  return {
    applied: parseApplied(raw.applied),
    database: parseDatabaseInfo((raw.database ?? {}) as Record<string, unknown>),
  };
}

export function parseDatabaseList(raw: unknown): DatabaseInfo[] {
  if (Array.isArray(raw)) {
    return raw.map((item) => parseDatabaseInfo((item ?? {}) as Record<string, unknown>));
  }
  const obj = (raw ?? {}) as Record<string, unknown>;
  const arr = Array.isArray(obj.databases) ? obj.databases : [];
  return arr.map((item) =>
    typeof item === 'string'
      ? { name: item, tolerance: null, readReplicas: null, backup: true, createdAt: new Date(0), createdBy: '' }
      : parseDatabaseInfo((item ?? {}) as Record<string, unknown>),
  );
}

export function parseCatalogInfo(raw: Record<string, unknown>): CatalogInfo {
  return {
    name: String(raw.name ?? ''),
    tolerance: parseTolerance(raw.tolerance),
    readReplicas: parseReadReplicas(raw.readReplicas),
    createdAt: parseTimestamp(raw.createdAt ?? raw.created, false),
    createdBy: String(raw.createdBy ?? ''),
  };
}

export function parseAppliedCatalog(raw: Record<string, unknown>): AppliedCatalog {
  return {
    applied: parseApplied(raw.applied),
    catalog: parseCatalogInfo((raw.catalog ?? {}) as Record<string, unknown>),
  };
}

export function parseCatalogList(raw: unknown): CatalogInfo[] {
  if (Array.isArray(raw)) {
    return raw.map((item) => parseCatalogInfo((item ?? {}) as Record<string, unknown>));
  }
  const obj = (raw ?? {}) as Record<string, unknown>;
  const arr = Array.isArray(obj.catalogs) ? obj.catalogs : [];
  return arr.map((item) =>
    typeof item === 'string'
      ? { name: item, tolerance: null, readReplicas: null, createdAt: new Date(0), createdBy: '' }
      : parseCatalogInfo((item ?? {}) as Record<string, unknown>),
  );
}

export function serializeSchedule(spec: ScheduleSpec): string {
  const body: Record<string, unknown> = { subject: spec.subject };
  if (spec.everyMs !== undefined) body.everyMs = spec.everyMs;
  if (spec.cron !== undefined) body.cron = spec.cron;
  if (spec.timezone !== undefined) body.timezone = spec.timezone;
  if (spec.missed !== undefined) body.missed = spec.missed;
  if (spec.headers !== undefined) body.headers = normalizeHeaders(spec.headers);
  if (spec.payload !== undefined) {
    if (typeof spec.payload === 'string') body.payload = spec.payload;
    else {
      let bin = '';
      for (let i = 0; i < spec.payload.length; i++) bin += String.fromCharCode(spec.payload[i]!);
      body.payloadBase64 = btoa(bin);
    }
  }
  if (spec.paused !== undefined) body.paused = spec.paused;
  return JSON.stringify(body);
}

export function parseScheduleInfo(raw: Record<string, unknown>): ScheduleInfo {
  const missed = raw.missed === 'latest' || raw.missed === 'all' ? raw.missed : 'skip';
  return {
    name: String(raw.name ?? ''),
    subject: String(raw.subject ?? ''),
    everyMs: Number(raw.everyMs ?? 0),
    cron: String(raw.cron ?? ''),
    timezone: String(raw.timezone ?? ''),
    missed,
    paused: Boolean(raw.paused),
    nextAt: parseOptTimestamp(raw.nextAt ?? raw.nextMs, true),
    fired: Number(raw.fired ?? 0),
    missedTicks: Number(raw.missedTicks ?? 0),
    lastFiredAt: parseOptTimestamp(raw.lastFiredAt ?? raw.lastFiredMs, true),
    lastError: typeof raw.lastError === 'string' ? raw.lastError : null,
    createdAt: parseTimestamp(raw.createdAt ?? raw.created, false),
    createdBy: String(raw.createdBy ?? ''),
  };
}

export function parseAppliedSchedule(raw: Record<string, unknown>): AppliedSchedule {
  return {
    applied: parseApplied(raw.applied),
    schedule: parseScheduleInfo((raw.schedule ?? {}) as Record<string, unknown>),
  };
}

export function parseScheduleList(raw: Record<string, unknown>): ScheduleInfo[] {
  const arr = Array.isArray(raw.schedules) ? raw.schedules : [];
  return arr.map((item) => parseScheduleInfo((item ?? {}) as Record<string, unknown>));
}

function lsnParam(lsn: number | bigint): number {
  if (typeof lsn === 'bigint') {
    if (lsn < 0n) throw new RangeError('lsn must be non-negative');
    return Number(lsn);
  }
  return lsn;
}

export function serializeWaitOutbox(opts?: WaitOutboxOptions): string {
  const body: Record<string, unknown> = {};
  if (opts?.lsn !== undefined) body.lsn = lsnParam(opts.lsn);
  if (opts?.target !== undefined) body.target = opts.target;
  if (opts?.follow !== undefined) body.follow = Boolean(opts.follow);
  if (opts?.timeoutMs !== undefined) body.timeoutMs = opts.timeoutMs;
  return JSON.stringify(body);
}

export function serializeWaitSync(opts?: WaitSyncOptions): string {
  const body: Record<string, unknown> = {};
  if (opts?.lsn !== undefined) body.lsn = lsnParam(opts.lsn);
  if (opts?.follow !== undefined) body.follow = Boolean(opts.follow);
  if (opts?.timeoutMs !== undefined) body.timeoutMs = opts.timeoutMs;
  return JSON.stringify(body);
}

export function parseOutboxLane(raw: Record<string, unknown>): OutboxLaneStatus {
  const lane: OutboxLaneStatus = {
    kind: String(raw.kind ?? ''),
    target: String(raw.target ?? ''),
    inFlight: Number(raw.inFlight ?? 0),
    retrying: Number(raw.retrying ?? 0),
    pending: Boolean(raw.pending),
    waitingS: Number(raw.waitingS ?? 0),
    delivered: Number(raw.delivered ?? 0),
    dropped: Number(raw.dropped ?? 0),
    lastLsn: Number(raw.lastLsn ?? 0),
    lastError: String(raw.lastError ?? ''),
    lastDropError: String(raw.lastDropError ?? ''),
  };
  if (typeof raw.targetDb === 'string') lane.targetDb = raw.targetDb;
  if (typeof raw.targetSync === 'string') lane.targetSync = raw.targetSync;
  if (typeof raw.lastRemoteLsn === 'number') lane.lastRemoteLsn = raw.lastRemoteLsn;
  return lane;
}

function parseOutboxDrop(raw: Record<string, unknown>): OutboxDrop {
  const d: OutboxDrop = {
    lsn: Number(raw.lsn ?? 0),
    lane: String(raw.lane ?? ''),
    error: String(raw.error ?? ''),
    at: parseTimestamp(raw.at ?? raw.atMs, true),
  };
  if (typeof raw.docId === 'string') d.docId = raw.docId;
  return d;
}

export function parseOutboxStatus(raw: Record<string, unknown>): OutboxStatus {
  const out: OutboxStatus = {
    database: String(raw.database ?? ''),
    lsn: Number(raw.lsn ?? 0),
    pending: Number(raw.pending ?? 0),
    waiting: Number(raw.waiting ?? 0),
    waitingS: Number(raw.waitingS ?? 0),
    scannedLsn: Number(raw.scannedLsn ?? 0),
    drainedLsn: Number(raw.drainedLsn ?? 0),
    dropped: Number(raw.dropped ?? 0),
    lanes: Array.isArray(raw.lanes)
      ? raw.lanes.map((x) => parseOutboxLane((x ?? {}) as Record<string, unknown>))
      : [],
    recentDrops: Array.isArray(raw.recentDrops)
      ? raw.recentDrops.map((x) => parseOutboxDrop((x ?? {}) as Record<string, unknown>))
      : [],
  };
  if (typeof raw.oldestPendingLsn === 'number') out.oldestPendingLsn = raw.oldestPendingLsn;
  if (typeof raw.error === 'string') out.error = raw.error;
  if (typeof raw.dropError === 'string') out.dropError = raw.dropError;
  return out;
}

function parseFollowedOutbox(raw: Record<string, unknown>): FollowedOutboxResult {
  const f: FollowedOutboxResult = {
    database: String(raw.database ?? ''),
    reached: Boolean(raw.reached),
    timedOut: Boolean(raw.timedOut),
    lsn: Number(raw.lsn ?? 0),
    targetLsn: Number(raw.targetLsn ?? 0),
    drainedLsn: Number(raw.drainedLsn ?? 0),
    pending: Number(raw.pending ?? 0),
    dropped: Number(raw.dropped ?? 0),
  };
  if (typeof raw.error === 'string') f.error = raw.error;
  return f;
}

export function parseWaitOutboxResult(raw: Record<string, unknown>): WaitOutboxResult {
  const res: WaitOutboxResult = {
    reached: Boolean(raw.reached),
    timedOut: Boolean(raw.timedOut),
    lsn: Number(raw.lsn ?? 0),
    targetLsn: Number(raw.targetLsn ?? 0),
    drainedLsn: Number(raw.drainedLsn ?? 0),
    pending: Number(raw.pending ?? 0),
    dropped: Number(raw.dropped ?? 0),
    followed: Array.isArray(raw.followed)
      ? raw.followed.map((x) => parseFollowedOutbox((x ?? {}) as Record<string, unknown>))
      : [],
  };
  if (typeof raw.error === 'string') res.error = raw.error;
  return res;
}

function parseSyncStatus(raw: Record<string, unknown>): SyncStatus {
  const deps: SyncDep[] = Array.isArray(raw.deps)
    ? raw.deps.map((d) => {
        const o = (d ?? {}) as Record<string, unknown>;
        return { table: String(o.table ?? ''), via: String(o.via ?? '') };
      })
    : [];
  const columns: SyncColumn[] = Array.isArray(raw.columns)
    ? raw.columns.map((c) => {
        const o = (c ?? {}) as Record<string, unknown>;
        const col: SyncColumn = {
          name: String(o.name ?? ''),
          type: String(o.type ?? ''),
          nullable: typeof o.nullable === 'boolean' ? o.nullable : true,
        };
        if (typeof o.typeOverride === 'string') col.typeOverride = o.typeOverride;
        return col;
      })
    : [];
  const diagnostics: SyncDiagnostic[] = Array.isArray(raw.diagnostics)
    ? raw.diagnostics.map((d) => {
        const o = (d ?? {}) as Record<string, unknown>;
        const diag: SyncDiagnostic = {
          level: String(o.level ?? ''),
          code: String(o.code ?? ''),
          message: String(o.message ?? ''),
        };
        if (typeof o.field === 'string') diag.field = o.field;
        return diag;
      })
    : [];
  const status: SyncStatus = {
    name: String(raw.name ?? ''),
    targetKind: String(raw.targetKind ?? ''),
    target: String(raw.target ?? ''),
    rootTable: String(raw.rootTable ?? ''),
    alias: String(raw.alias ?? ''),
    deps,
    columns,
    trackedRoots: Number(raw.trackedRoots ?? 0),
    trackedDocuments: Number(raw.trackedDocuments ?? 0),
    diagnostics,
    ok: Boolean(raw.ok),
  };
  if (typeof raw.catalog === 'string') status.catalog = raw.catalog;
  if (typeof raw.collection === 'string') status.collection = raw.collection;
  if (typeof raw.filter === 'string') status.filter = raw.filter;
  if (raw.lane && typeof raw.lane === 'object') {
    status.lane = parseOutboxLane(raw.lane as Record<string, unknown>);
  }
  if (raw.targetStatus && typeof raw.targetStatus === 'object') {
    const ts = raw.targetStatus as Record<string, unknown>;
    status.targetStatus = {
      exists: Boolean(ts.exists),
      health: String(ts.health ?? ''),
      documents: Number(ts.documents ?? 0),
      schemaVersion: Number(ts.schemaVersion ?? 0),
      reindexing: Boolean(ts.reindexing),
      unfitDocuments: Number(ts.unfitDocuments ?? 0),
    } satisfies SyncTargetStatus;
  }
  return status;
}

export function parseSyncsStatus(raw: Record<string, unknown>): SyncsStatus {
  const arr = Array.isArray(raw.syncs) ? raw.syncs : [];
  return {
    database: String(raw.database ?? ''),
    lsn: Number(raw.lsn ?? 0),
    syncs: arr.map((s) => parseSyncStatus((s ?? {}) as Record<string, unknown>)),
  };
}

