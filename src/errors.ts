// Error hierarchy mirroring Rust `ldp_client::Error` while preserving
// compatibility with the TypeScript client's error class names.

import {
  KV_CONFLICT,
  KV_FULL,
  KV_INVALID,
  KV_MOVED,
  KV_NOT_FOUND,
  KV_PERMISSION,
  KV_UNAVAILABLE,
  KV_UNKNOWN,
  SEARCH_CONFLICT,
  SEARCH_INTERNAL,
  SEARCH_INVALID,
  SEARCH_MEMORY_FULL,
  SEARCH_NOT_FOUND,
  SEARCH_PAYLOAD_TOO_LARGE,
  SEARCH_PERMISSION,
  SEARCH_UNAUTHENTICATED,
  SEARCH_UNAVAILABLE,
} from './types.ts';

/**
 * What went wrong, the same for every primitive (and the same kinds as the
 * Rust client's `Error`): check `err.kind`, or the matching getter
 * (`err.conflict`, `err.unknown`, …) on any `LdpError`.
 */
export type ErrorKind =
  /** The request is malformed or refused as invalid; nothing was done. */
  | 'invalid'
  /** An expected version, lock mode or transaction snapshot no longer holds; nothing was written. For SQL (`40001`): run the transaction again. */
  | 'conflict'
  /** A fenced write found a newer fencing token already stored; nothing was written. */
  | 'fenced'
  | 'notFound'
  /** Credentials refused, or no access to the namespace or operation. */
  | 'permission'
  /** The request could not be taken now (no leader, primary changing); nothing was done. Retry later. */
  | 'unavailable'
  /** The write may or may not have happened. Never blindly retry without an idempotency check. */
  | 'unknown'
  /** A size or memory limit refuses the write; nothing was written. */
  | 'full'
  /** The request or document is larger than allowed. */
  | 'tooLarge'
  | 'timeout'
  | 'noResponders'
  | 'closed'
  | 'unreachable'
  | 'rateLimited'
  | 'incompatibleVersion'
  | 'environment'
  | 'migration'
  | 'internal';

/** Base class for all errors raised by the ldp client. */
export class LdpError extends Error {
  constructor(
    message: string,
    readonly kind: ErrorKind = 'internal',
  ) {
    super(message);
    this.name = new.target.name;
  }
  get invalid(): boolean {
    return this.kind === 'invalid';
  }
  get conflict(): boolean {
    return this.kind === 'conflict';
  }
  get fenced(): boolean {
    return this.kind === 'fenced';
  }
  get notFound(): boolean {
    return this.kind === 'notFound';
  }
  get permission(): boolean {
    return this.kind === 'permission';
  }
  get unavailable(): boolean {
    return this.kind === 'unavailable';
  }
  get unknown(): boolean {
    return this.kind === 'unknown';
  }
  get full(): boolean {
    return this.kind === 'full';
  }
  get timeout(): boolean {
    return this.kind === 'timeout';
  }
}

/** The requested transport is not available in this runtime (for example TCP in a browser). */
export class EnvironmentError extends LdpError {
  constructor(message: string) {
    super(message, 'environment');
  }
}

/** Credentials refused, revoked, or no permission for the namespace/operation. */
export class RefusedError extends LdpError {
  constructor(message: string) {
    super(message, 'permission');
  }
}

/** Too many failed logins from this user or address: back off and retry later. */
export class RateLimitedError extends LdpError {
  constructor(message: string) {
    super(message, 'rateLimited');
  }
}

/** Client and server share no supported binary protocol version. */
export class IncompatibleVersionError extends LdpError {
  constructor(message: string) {
    super(message, 'incompatibleVersion');
  }
}

/** No node could be reached. */
export class UnreachableError extends LdpError {
  constructor(message: string) {
    super(message, 'unreachable');
  }
}

/** The client is closed, or the connection dropped before the operation completed. */
export class ClosedError extends LdpError {
  constructor(message: string) {
    super(message, 'closed');
  }
}

/** No reply to a request came in time. */
export class TimeoutError extends LdpError {
  constructor(message: string) {
    super(message, 'timeout');
  }
}

/** Nobody subscribes to the request subject and no queue collects it. */
export class NoRespondersError extends LdpError {
  constructor(message: string) {
    super(message, 'noResponders');
  }
}

/**
 * The operation's outcome is unknown (for example a write or lock acquire whose
 * connection dropped after transmission, or a server `KV_UNKNOWN` reply).
 * Never blindly retry without an idempotency check or `msgId`.
 */
export class UnknownError extends LdpError {
  constructor(message: string) {
    super(message, 'unknown');
  }
}

/** The kind of a KV store, queue, lock or timer reply code (`KV_*`). */
export function kvErrorKind(code: number): ErrorKind {
  switch (code) {
    case KV_NOT_FOUND:
      return 'notFound';
    case KV_PERMISSION:
      return 'permission';
    case KV_CONFLICT:
      return 'conflict';
    case KV_UNAVAILABLE:
    case KV_MOVED:
      return 'unavailable';
    case KV_UNKNOWN:
      return 'unknown';
    case KV_INVALID:
      return 'invalid';
    case KV_FULL:
      return 'full';
    default:
      return 'internal';
  }
}

/** The kind of an HTTP status from a data-port or admin answer. */
export function statusErrorKind(status: number): ErrorKind {
  switch (status) {
    case 400:
    case 422:
      return 'invalid';
    case 401:
    case 403:
      return 'permission';
    case 404:
      return 'notFound';
    case 409:
      return 'conflict';
    case 413:
      return 'tooLarge';
    case 429:
      return 'rateLimited';
    case 503:
      return 'unavailable';
    case 507:
      return 'full';
    default:
      return status >= 400 && status < 500 ? 'invalid' : 'internal';
  }
}

/** Key-value operation error, carrying the protocol error code (`KV_*`). */
export class KvError extends LdpError {
  constructor(
    message: string,
    readonly code: number,
  ) {
    super(message, kvErrorKind(code));
  }
}

/** Queue operation error, carrying the protocol error code (`KV_*`). */
export class QueueError extends LdpError {
  constructor(
    message: string,
    readonly code: number,
  ) {
    super(message, kvErrorKind(code));
  }
}

/** Lock operation error, carrying the protocol error code (`LOCK_*`). */
export class LockError extends LdpError {
  constructor(
    message: string,
    readonly code: number,
  ) {
    super(message, kvErrorKind(code));
  }
}

/** Delayed publish error, carrying the protocol error code (`KV_*`). `full`: the namespace keeps no more delayed messages. */
export class TimerError extends LdpError {
  constructor(
    message: string,
    readonly code: number,
  ) {
    super(message, kvErrorKind(code));
  }
}

/**
 * The database refused a SQL request: its SQLSTATE `code` and HTTP `status`.
 * `conflict` (`40001`, HTTP 409): run the whole transaction again (`retry` says
 * the same); `unknown` (`40003`): the commit may or may not have happened.
 */
export class SqlError extends LdpError {
  constructor(
    message: string,
    readonly code: string,
    readonly status: number,
    /** Set when the transaction is still open (aborted: `rollback` it). */
    readonly session?: string,
  ) {
    super(`${message} (${code})`, code === '40003' ? 'unknown' : statusErrorKind(status));
  }
  /** Serialization failure (`40001`, HTTP 409): retry the whole transaction. */
  get retry(): boolean {
    return this.conflict;
  }
}

/** The search engine refused or failed a request. */
export class SearchError extends LdpError {
  readonly code: number;
  readonly status: number;

  constructor(codeOrStatus: number, message: string, isWireCode = false) {
    const status = isWireCode ? searchCodeToStatus(codeOrStatus) : codeOrStatus;
    super(message, statusErrorKind(status));
    this.status = status;
    this.code = isWireCode ? codeOrStatus : statusToSearchCode(codeOrStatus);
  }
}

export function searchCodeToStatus(code: number): number {
  switch (code) {
    case SEARCH_INVALID:
      return 400;
    case SEARCH_UNAUTHENTICATED:
      return 401;
    case SEARCH_PERMISSION:
      return 403;
    case SEARCH_NOT_FOUND:
      return 404;
    case SEARCH_CONFLICT:
      return 409;
    case SEARCH_PAYLOAD_TOO_LARGE:
      return 413;
    case SEARCH_UNAVAILABLE:
      return 503;
    case SEARCH_MEMORY_FULL:
      return 507;
    default:
      return 500;
  }
}

export function statusToSearchCode(status: number): number {
  switch (status) {
    case 400:
      return SEARCH_INVALID;
    case 401:
      return SEARCH_UNAUTHENTICATED;
    case 403:
      return SEARCH_PERMISSION;
    case 404:
      return SEARCH_NOT_FOUND;
    case 409:
      return SEARCH_CONFLICT;
    case 413:
      return SEARCH_PAYLOAD_TOO_LARGE;
    case 503:
      return SEARCH_UNAVAILABLE;
    case 507:
      return SEARCH_MEMORY_FULL;
    default:
      return SEARCH_INTERNAL;
  }
}

/** A fenced write found a newer fencing token already stored; nothing was written. */
export class FencedError extends LdpError {
  constructor(
    readonly stored: bigint,
    readonly token: bigint,
    message = `fenced: stored token ${stored} is newer than ${token}`,
  ) {
    super(message, 'fenced');
  }
}

/** A namespace admin operation (`admin().provision`, `admin().delete*`, `get*`) failed. */
export class ResourceError extends LdpError {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message, statusErrorKind(status));
  }
}

export type MigrationErrorKind =
  | 'invalid'
  | 'missing_pair'
  | 'duplicate_id'
  | 'duplicate_number'
  | 'missing_applied'
  | 'checksum_mismatch'
  | 'out_of_order'
  | 'destructive_down'
  | 'lock_busy'
  | 'lock_lost'
  | 'failed';

/** Database migration error raised by `migrate()`, `migrateDown()`, or `loadMigrationsDir()`. */
export class MigrationError extends LdpError {
  constructor(
    /** What is wrong with the migrations (`err.kind` is `'migration'`). */
    readonly reason: MigrationErrorKind,
    message: string,
    readonly migrationId?: string,
  ) {
    super(message, 'migration');
  }
}

/**
 * A `…Secs` option: the server keeps it in whole seconds, so a fraction is
 * refused here instead of being rounded (`undefined` passes through).
 */
export function wholeSecs(name: string, value: number | undefined): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isInteger(value) || value < 0) {
    throw new LdpError(`${name} must be whole seconds (a non-negative integer), got ${value}`, 'invalid');
  }
  return value;
}
