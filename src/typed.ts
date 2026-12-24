// Compile-time / build-time verified SQL query types, runtime SQL alias
// annotation stripping, column coercion (`number` | `bigint` | `string`), and
// typed `DatabaseHandle` / `SqlTransaction` wrappers.
//
// Runtime-neutral (no `Bun` or `Buffer` references) so both the Bun-native TCP
// client and the HTTP / browser client share the exact same typed SQL surface.

import { type Bound, resolveSql } from './bind.ts';
import { EnvironmentError, ResourceError, SqlError } from './errors.ts';
import { pathSegment } from './path.ts';
import { parseOutboxStatus, parseSyncsStatus, parseWaitOutboxResult, serializeWaitOutbox, serializeWaitSync } from './resources.ts';
import type {
  MigrateDownOptions,
  MigrateDownReport,
  MigrateOptions,
  MigrateReport,
  MigrationStatus,
  OutboxStatus,
  SqlAnswer,
  SqlColumn,
  SqlOptions,
  SqlParam,
  SqlResult,
  SqlStream,
  SqlTransaction,
  SqlType,
  SqlValue,
  SyncsStatus,
  TransactionOptions,
  TxSession,
  WaitOutboxOptions,
  WaitOutboxResult,
  WaitSyncOptions,
} from './types.ts';

/** How SQL `int` (64-bit) output columns are represented in JS/TS by default. */
export type IntMode = 'number' | 'bigint' | 'string';

/**
 * Module-augmentable configuration populated by `ldp-bun types` in `.ldp/queries.d.ts`.
 *
 * ```ts
 * declare module 'ldp-bun' {
 *   interface LdpConfig {
 *     defaultDatabase: 'main';
 *     defaultInt: 'number';
 *   }
 * }
 * ```
 */
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LdpConfig {}

/**
 * Module-augmentable query registry populated by `ldp-bun types` in `.ldp/queries.d.ts`.
 * Keys are database names, mapping each verified SQL literal to its
 * `{ params, row, scalar, readOnly }` descriptor.
 */
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LdpQueryRegistry {}

export type DefaultDatabase = LdpConfig extends { defaultDatabase: infer D extends string } ? D : string;

export interface QueryDescriptor {
  readonly params: readonly unknown[];
  readonly row: Record<string, unknown>;
  readonly scalar: unknown;
  readonly readOnly: boolean;
}

declare const TYPED_SQL_BRAND: unique symbol;

/** Branded SQL string returned by `sql(...)` and generated `declare module '*.sql'` declarations. */
export type TypedSql<
  Db extends string,
  Params extends readonly unknown[],
  Row extends Record<string, unknown>,
  Scalar,
  ReadOnly extends boolean,
> = string & {
  readonly [TYPED_SQL_BRAND]: {
    readonly db: Db;
    readonly params: Params;
    readonly row: Row;
    readonly scalar: Scalar;
    readonly readOnly: ReadOnly;
  };
};

export type RegisteredDatabase = keyof LdpQueryRegistry & string;

export type DbQueries<Db extends string> = Db extends keyof LdpQueryRegistry
  ? LdpQueryRegistry[Db]
  : Record<never, never>;

export type QueryKey<Db extends string> = keyof DbQueries<Db> & string;

type ReplaceAll<
  S extends string,
  From extends string,
  To extends string,
  Acc extends string = '',
> = S extends `${infer Head}${From}${infer Tail}`
  ? ReplaceAll<Tail, From, To, `${Acc}${Head}${To}`>
  : `${Acc}${S}`;

type CollapseSpaces<S extends string, Acc extends string = ''> = S extends `${infer Head}  ${infer Tail}`
  ? CollapseSpaces<` ${Tail}`, `${Acc}${Head}`>
  : `${Acc}${S}`;

type TrimSpaces<S extends string> = S extends ` ${infer Rest}`
  ? TrimSpaces<Rest>
  : S extends `${infer Rest} `
    ? TrimSpaces<Rest>
    : S;

/**
 * Type-level ASCII whitespace normalization (`[ \t\r\n]+` collapsed to a single
 * space and trimmed). Matches `normalizeSql()` in `ldp-bun types` and Rust
 * `ldp-client-macros`, so reformatting/re-indenting a `sql(...)` literal never
 * breaks type lookup while any real SQL change is still caught immediately.
 */
export type NormalizeSql<S extends string> = TrimSpaces<
  CollapseSpaces<ReplaceAll<ReplaceAll<ReplaceAll<S, '\r', ' '>, '\n', ' '>, '\t', ' '>>
>;

export type QueryEntry<Db extends string, K extends string> = Db extends keyof LdpQueryRegistry
  ? NormalizeSql<K> extends keyof LdpQueryRegistry[Db]
    ? LdpQueryRegistry[Db][NormalizeSql<K>] extends QueryDescriptor
      ? LdpQueryRegistry[Db][NormalizeSql<K>]
      : never
    : K extends keyof LdpQueryRegistry[Db]
      ? LdpQueryRegistry[Db][K] extends QueryDescriptor
        ? LdpQueryRegistry[Db][K]
        : never
      : never
  : never;

export type TypedSqlFor<Db extends string, K extends string> = QueryEntry<Db, K> extends {
  readonly params: infer P extends readonly unknown[];
  readonly row: infer R extends Record<string, unknown>;
  readonly scalar: infer S;
  readonly readOnly: infer RO extends boolean;
}
  ? TypedSql<Db, P, R, S, RO>
  : never;

/**
 * Accepts any SQL literal whose whitespace-normalized form (or exact form, for
 * older `.ldp/queries.d.ts` files) is registered for `Db`; otherwise reports
 * `QueryKey<Db>` as the expected type.
 */
export type VerifiedQueryArg<Db extends string, K extends string> = NormalizeSql<K> extends QueryKey<Db>
  ? K
  : K extends QueryKey<Db>
    ? K
    : QueryKey<Db>;

/**
 * Module-augmented by `.ldp/queries.d.ts` (generated by `ldp-bun types`).
 * Maps each `-- @type: Name` directive to its generated row object type.
 */
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LdpNamedRowRegistry {}

/**
 * Look up a named row type declared with `-- @type: Name` inside a `sql(...)`
 * query or `.sql` file.
 *
 * ```ts
 * type WaterRow = QueryRow<'WaterRow'>;
 * ```
 */
export type QueryRow<Name extends keyof LdpNamedRowRegistry & string> = LdpNamedRowRegistry[Name];

/**
 * Module-augmentable registry of SQL-to-search sync projection document types,
 * populated by `ldp-bun types` in `.ldp/queries.d.ts`.
 */
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LdpSyncRegistry {}

/** Look up the projected search document type of a SQL sync generated by `ldp-bun types`. */
export type SyncDoc<
  Db extends keyof LdpSyncRegistry & string,
  Sync extends keyof LdpSyncRegistry[Db] & string,
> = LdpSyncRegistry[Db][Sync];

/**
 * Module-augmentable registry of live search collection document types,
 * populated by `ldp-bun types` in `.ldp/queries.d.ts`.
 */
// eslint-disable-next-line @typescript-eslint/no-empty-object-type
export interface LdpCollectionRegistry {}

/** Look up the indexed document type of a search collection generated by `ldp-bun types`. */
export type CollectionDoc<
  Catalog extends keyof LdpCollectionRegistry & string,
  Col extends keyof LdpCollectionRegistry[Catalog] & string,
> = LdpCollectionRegistry[Catalog][Col];

/**
 * Mark a static SQL query literal for build-time verification and type
 * generation by `ldp-bun types`.
 *
 * - Single argument (``sql(`...`)``) targets the default database configured in
 *   `ldp.toml` (`database` / `LDP_DATABASE`).
 * - Two arguments (``sql('billing', `...`)``) target an explicit database.
 *
 * At runtime this is a zero-cost identity returning the SQL string as-is.
 */
export function sql<const K extends string>(
  query: VerifiedQueryArg<DefaultDatabase, K>,
): TypedSqlFor<DefaultDatabase, K>;
export function sql<Db extends RegisteredDatabase, const K extends string>(
  database: Db,
  query: VerifiedQueryArg<Db, K>,
): TypedSqlFor<Db, K>;
export function sql(databaseOrQuery: string, maybeQuery?: string): string {
  return maybeQuery === undefined ? databaseOrQuery : maybeQuery;
}

export type QueryParamsArgs<P extends readonly unknown[]> = P extends readonly []
  ? [params?: readonly []]
  : [params: P];

export type StaleQueryParamsArgs<P extends readonly unknown[]> = P extends readonly []
  ? [params?: readonly [], opts?: { minLsn?: number | bigint }]
  : [params: P, opts?: { minLsn?: number | bigint }];

/**
 * Shared typed-SQL executor interface satisfied by `DatabaseHandle<Db>` (from
 * `client.db()` / `http.db()`) and `SqlTransaction<Db>` (mirrors Rust `QueryExecutor`).
 *
 * Accept `exec: SqlExecutor = db` in repository/service functions so the same
 * function works both standalone and inside `db.transaction(async (tx) => ...)`.
 */
export interface SqlExecutor<Db extends string = DefaultDatabase> {
  query<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R[]>;
  queryStream<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): AsyncIterable<R[]>;
  queryOne<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R>;
  queryOptional<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R | null>;
  queryScalar<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: [S] extends [never] ? never : TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<S>;
  execute<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<number>;
}

/**
 * Extended typed-SQL executor interface for handles that also support stale
 * read-replica queries (`DatabaseHandle<Db>` — never inside transactions;
 * mirrors Rust `StaleQueryExecutor`).
 */
export interface StaleSqlExecutor<Db extends string = DefaultDatabase> extends SqlExecutor<Db> {
  queryStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<R[]>;
  queryStreamStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): AsyncIterable<R[]>;
  queryOneStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<R>;
  queryOptionalStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<R | null>;
  queryScalarStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: [S] extends [never] ? never : TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<S>;
}

/** Response shape of `POST /v1/namespaces/{ns}/databases/{db}/describe`. */
export interface DescribedParam {
  index: number;
  type: SqlType;
  /** Whether the SQL accepts `NULL` for this parameter. */
  nullable?: boolean;
}

export interface DescribedColumn {
  name: string;
  type: SqlType;
  nullable: boolean;
  typeOverride?: string;
}

export interface DescribedQuery {
  sql: string;
  params: DescribedParam[];
  columns: DescribedColumn[];
  readOnly: boolean;
}

// --- SQL alias annotation parser & stripper (exact mirror of ldp-sql) --------

export interface AliasAnnotation {
  rename: string | null;
  nullable: boolean | null;
  typeOverride: string | null;
}

export interface ColumnOverrideHint {
  /** 0-based index from left of SELECT/RETURNING list if no wildcard appeared before it. */
  fromStart?: number;
  /** 1-based offset from right of SELECT/RETURNING list if no wildcard appeared after it. */
  fromEnd?: number;
  /** Expected column output name if explicitly renamed (fallback matcher). */
  rename: string | null;
  /** Raw type override string after `:` (e.g. `'bigint'`, `'string'`, `'number'`, `'bigint[]'`). */
  typeOverride: string;
}

export interface PreparedSql {
  cleanSql: string;
  overrides: ColumnOverrideHint[];
}

const SAFE_INT_MIN = -9007199254740991n;
const SAFE_INT_MAX = 9007199254740991n;

const PREPARED_CACHE = new Map<string, PreparedSql>();
const MAX_PREPARED_CACHE = 4096;

function isIdentStart(c: number): boolean {
  return (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95;
}

function isIdentCont(c: number): boolean {
  return isIdentStart(c) || (c >= 48 && c <= 57);
}

function isAsciiWs(c: number): boolean {
  return c === 32 || c === 9 || c === 10 || c === 13 || c === 12;
}

function dollarTagLen(sql: string, start: number): number {
  if (sql.charCodeAt(start) !== 36) return 0; // '$'
  let i = start + 1;
  if (i < sql.length && sql.charCodeAt(i) === 36) return 2;
  if (i >= sql.length || !isIdentStart(sql.charCodeAt(i))) return 0;
  i++;
  while (i < sql.length && isIdentCont(sql.charCodeAt(i))) i++;
  return i < sql.length && sql.charCodeAt(i) === 36 ? i - start + 1 : 0;
}

function escapeDoubleQuoted(s: string): string {
  return s.replaceAll('"', '""');
}

/**
 * Parse a SQLx-style alias string `[name][!|?][: type]`.
 * Returns `null` for plain SQL identifiers with no `!`, `?`, or `:`.
 */
export function parseAliasAnnotation(raw: string): AliasAnnotation | null {
  const colonIdx = raw.indexOf(':');
  if (colonIdx !== -1) {
    const lhs = raw.slice(0, colonIdx).trim();
    const rhs = raw.slice(colonIdx + 1).trim();
    if (!rhs) {
      throw new SqlError(`empty type override after ':' in alias "${raw}"`, '42601', 400);
    }
    let namePart = lhs;
    let nullable: boolean | null = null;
    if (lhs.endsWith('!')) {
      namePart = lhs.slice(0, -1).trim();
      nullable = false;
    } else if (lhs.endsWith('?')) {
      namePart = lhs.slice(0, -1).trim();
      nullable = true;
    }
    return {
      rename: namePart.length > 0 ? namePart : null,
      nullable,
      typeOverride: rhs,
    };
  }
  const trimmed = raw.trim();
  if (trimmed.endsWith('!')) {
    const namePart = trimmed.slice(0, -1).trim();
    return { rename: namePart.length > 0 ? namePart : null, nullable: false, typeOverride: null };
  }
  if (trimmed.endsWith('?')) {
    const namePart = trimmed.slice(0, -1).trim();
    return { rename: namePart.length > 0 ? namePart : null, nullable: true, typeOverride: null };
  }
  return null;
}

const PROJECTION_END_WORDS = new Set([
  'from',
  'where',
  'group',
  'having',
  'window',
  'union',
  'intersect',
  'except',
  'order',
  'limit',
  'offset',
  'fetch',
  'for',
  'into',
]);

/**
 * Strip column alias annotations (`as :bigint`, `as ": bigint"`, `as "!"`,
 * `as "sid?: string"`, etc.) from `rawSql` and record positional column
 * coercion hints for runtime decoding. Cached per unique SQL string.
 */
export function preprocessSqlAnnotations(rawSql: string): PreparedSql {
  const cached = PREPARED_CACHE.get(rawSql);
  if (cached) return cached;

  // Fast path: SQL without `:` or `"` cannot contain any alias annotation.
  if (!rawSql.includes(':') && !rawSql.includes('"')) {
    const fast: PreparedSql = { cleanSql: rawSql, overrides: [] };
    if (PREPARED_CACHE.size < MAX_PREPARED_CACHE) PREPARED_CACHE.set(rawSql, fast);
    return fast;
  }

  const len = rawSql.length;
  let clean = '';
  let i = 0;
  let depth = 0;

  // Track top-level SELECT / RETURNING projection items so we know the exact
  // column index of every `:bigint` / `:string` / `:number` override even with wildcards.
  let inList = false;
  let listHasItems = false;
  interface RawItem {
    isWildcard: boolean;
    rename: string | null;
    typeOverride: string | null;
  }
  let items: RawItem[] = [];
  let curItem: RawItem = { isWildcard: false, rename: null, typeOverride: null };
  const flushList = () => {
    if (inList && listHasItems) {
      items.push(curItem);
    }
    inList = false;
    listHasItems = false;
  };
  let finalItems: RawItem[] = [];
  let seenFirstSelect = false;

  while (i < len) {
    const c = rawSql.charCodeAt(i);

    // Line comment `-- ... \n`
    if (c === 45 && i + 1 < len && rawSql.charCodeAt(i + 1) === 45) {
      const start = i;
      i += 2;
      while (i < len && rawSql.charCodeAt(i) !== 10) i++;
      clean += rawSql.slice(start, i);
      continue;
    }

    // Nested block comment `/* ... */`
    if (c === 47 && i + 1 < len && rawSql.charCodeAt(i + 1) === 42) {
      const start = i;
      i += 2;
      let nest = 1;
      while (i + 1 < len && nest > 0) {
        if (rawSql.charCodeAt(i) === 47 && rawSql.charCodeAt(i + 1) === 42) {
          nest++;
          i += 2;
        } else if (rawSql.charCodeAt(i) === 42 && rawSql.charCodeAt(i + 1) === 47) {
          nest--;
          i += 2;
        } else {
          i++;
        }
      }
      if (nest > 0) i = len;
      clean += rawSql.slice(start, i);
      continue;
    }

    // Single-quoted string `'...'`
    if (c === 39) {
      const start = i;
      const prev = start > 0 ? rawSql.charCodeAt(start - 1) : 0;
      const escaped =
        (prev === 101 || prev === 69) && (start === 1 || !isIdentCont(rawSql.charCodeAt(start - 2)));
      i++;
      while (i < len) {
        const ch = rawSql.charCodeAt(i);
        if (escaped && ch === 92 && i + 1 < len) {
          i += 2;
          continue;
        }
        if (ch === 39) {
          if (i + 1 < len && rawSql.charCodeAt(i + 1) === 39) {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      if (inList) listHasItems = true;
      clean += rawSql.slice(start, i);
      continue;
    }

    // Dollar-quoted string `$tag$...$tag$`
    if (c === 36) {
      const tlen = dollarTagLen(rawSql, i);
      if (tlen > 0) {
        const start = i;
        const tag = rawSql.slice(i, i + tlen);
        i += tlen;
        const end = rawSql.indexOf(tag, i);
        i = end === -1 ? len : end + tlen;
        if (inList) listHasItems = true;
        clean += rawSql.slice(start, i);
        continue;
      }
    }

    // Double-quoted identifier `"..."`
    if (c === 34) {
      const start = i;
      i++;
      while (i < len) {
        if (rawSql.charCodeAt(i) === 34) {
          if (i + 1 < len && rawSql.charCodeAt(i + 1) === 34) {
            i += 2;
            continue;
          }
          i++;
          break;
        }
        i++;
      }
      if (inList) listHasItems = true;
      clean += rawSql.slice(start, i);
      continue;
    }

    if (c === 40) {
      // '('
      depth++;
      if (inList) listHasItems = true;
      clean += '(';
      i++;
      continue;
    }
    if (c === 41) {
      // ')'
      if (depth > 0) depth--;
      clean += ')';
      i++;
      continue;
    }

    if (depth === 0) {
      // Top-level comma inside SELECT / RETURNING list
      if (c === 44 && inList) {
        items.push(curItem);
        curItem = { isWildcard: false, rename: null, typeOverride: null };
        listHasItems = false;
        clean += ',';
        i++;
        continue;
      }
      if (c === 59 && inList) {
        // ';'
        flushList();
        if (items.length > 0 && finalItems.length === 0) finalItems = items;
        clean += ';';
        i++;
        continue;
      }
      if (c === 42 && inList) {
        // '*' (wildcard or qualified `t.*` vs multiplication)
        // Conservative: mark wildcard if at start of item or right after `.`
        let prevIdx = clean.length - 1;
        while (prevIdx >= 0 && isAsciiWs(clean.charCodeAt(prevIdx))) prevIdx--;
        if (!listHasItems || (prevIdx >= 0 && clean.charCodeAt(prevIdx) === 46)) {
          curItem.isWildcard = true;
        }
        listHasItems = true;
        clean += '*';
        i++;
        continue;
      }

      // Identifier / keyword check at `depth === 0`
      if (isIdentStart(c) && (i === 0 || !isIdentCont(rawSql.charCodeAt(i - 1)))) {
        const wordStart = i;
        let wordEnd = i + 1;
        while (wordEnd < len && isIdentCont(rawSql.charCodeAt(wordEnd))) wordEnd++;
        const wordLower = rawSql.slice(wordStart, wordEnd).toLowerCase();

        // Top-level `AS` annotation check
        if (wordLower === 'as') {
          let j = wordEnd;
          while (j < len && isAsciiWs(rawSql.charCodeAt(j))) j++;

          // Case 1: unquoted colon shorthand `as :bigint`, `as : bigint`, `as :bigint[]`, `as :Record<string, unknown>`
          if (j < len && rawSql.charCodeAt(j) === 58 && (j + 1 >= len || rawSql.charCodeAt(j + 1) !== 58)) {
            let k = j + 1;
            while (k < len && isAsciiWs(rawSql.charCodeAt(k))) k++;
            const tyStart = k;
            if (k < len && isIdentStart(rawSql.charCodeAt(k))) {
              k++;
              let angleDepth = 0;
              while (k < len) {
                const ch = rawSql.charCodeAt(k);
                if (isIdentCont(ch)) {
                  k++;
                } else if (
                  ch === 58 &&
                  k + 2 < len &&
                  rawSql.charCodeAt(k + 1) === 58 &&
                  isIdentStart(rawSql.charCodeAt(k + 2))
                ) {
                  k += 3;
                } else if (ch === 60) {
                  // '<'
                  angleDepth++;
                  k++;
                } else if (ch === 62 && angleDepth > 0) {
                  // '>'
                  angleDepth--;
                  k++;
                } else if (
                  angleDepth > 0 &&
                  (ch === 44 || ch === 32 || ch === 9 || ch === 91 || ch === 93)
                ) {
                  k++;
                } else if (ch === 91 && k + 1 < len && rawSql.charCodeAt(k + 1) === 93) {
                  k += 2;
                } else {
                  break;
                }
              }
              if (angleDepth !== 0) {
                throw new SqlError("unclosed '<' in type override after `as :`", '42601', 400);
              }
            }
            if (k === tyStart) {
              throw new SqlError('expected a type name after `as :`', '42601', 400);
            }
            const ty = rawSql.slice(tyStart, k);
            if (inList) {
              curItem.typeOverride = ty;
            }
            // Trim trailing spaces/tabs before `as` so `id as :bigint,` -> `id,`
            while (clean.endsWith(' ') || clean.endsWith('\t')) {
              clean = clean.slice(0, -1);
            }
            if (
              clean.length > 0 &&
              isIdentCont(clean.charCodeAt(clean.length - 1)) &&
              k < len &&
              isIdentCont(rawSql.charCodeAt(k))
            ) {
              clean += ' ';
            }
            i = k;
            continue;
          }

          // Case 2: quoted alias `as "..."`
          if (j < len && rawSql.charCodeAt(j) === 34) {
            let k = j + 1;
            let rawAlias = '';
            let closed = false;
            while (k < len) {
              if (rawSql.charCodeAt(k) === 34) {
                if (k + 1 < len && rawSql.charCodeAt(k + 1) === 34) {
                  rawAlias += '"';
                  k += 2;
                  continue;
                }
                k++;
                closed = true;
                break;
              }
              rawAlias += rawSql[k];
              k++;
            }
            if (closed) {
              const ann = parseAliasAnnotation(rawAlias);
              if (ann) {
                if (inList) {
                  if (ann.rename) curItem.rename = ann.rename;
                  if (ann.typeOverride) curItem.typeOverride = ann.typeOverride;
                }
                if (ann.rename) {
                  clean += `${rawSql.slice(wordStart, wordEnd)} "${escapeDoubleQuoted(ann.rename)}"`;
                } else {
                  while (clean.endsWith(' ') || clean.endsWith('\t')) {
                    clean = clean.slice(0, -1);
                  }
                  if (
                    clean.length > 0 &&
                    isIdentCont(clean.charCodeAt(clean.length - 1)) &&
                    k < len &&
                    isIdentCont(rawSql.charCodeAt(k))
                  ) {
                    clean += ' ';
                  }
                }
                i = k;
                continue;
              }
            }
          }
        }

        // Track entering / leaving top-level SELECT / RETURNING projection list
        if (wordLower === 'select' && !seenFirstSelect) {
          seenFirstSelect = true;
          inList = true;
          listHasItems = false;
          items = [];
          curItem = { isWildcard: false, rename: null, typeOverride: null };
        } else if (wordLower === 'returning') {
          flushList();
          inList = true;
          listHasItems = false;
          items = [];
          curItem = { isWildcard: false, rename: null, typeOverride: null };
        } else if (inList && PROJECTION_END_WORDS.has(wordLower)) {
          flushList();
          if (items.length > 0 && finalItems.length === 0) finalItems = items;
        } else if (inList) {
          // `select distinct ...` does not start an item yet; everything else does.
          if (!(wordLower === 'distinct' && !listHasItems) && !(wordLower === 'all' && !listHasItems)) {
            listHasItems = true;
          }
        }

        clean += rawSql.slice(wordStart, wordEnd);
        i = wordEnd;
        continue;
      }
    }

    if (inList && !isAsciiWs(c)) listHasItems = true;
    clean += rawSql[i];
    i++;
  }

  flushList();
  if (items.length > 0 && finalItems.length === 0) finalItems = items;

  // Compute positional override hints (exact fromStart before first `*`, exact fromEnd after last `*`).
  const firstWild = finalItems.findIndex((it) => it.isWildcard);
  let lastWild = -1;
  for (let idx = finalItems.length - 1; idx >= 0; idx--) {
    if (finalItems[idx]!.isWildcard) {
      lastWild = idx;
      break;
    }
  }
  const overrides: ColumnOverrideHint[] = [];
  for (let idx = 0; idx < finalItems.length; idx++) {
    const it = finalItems[idx]!;
    if (!it.typeOverride) continue;
    const hint: ColumnOverrideHint = { rename: it.rename, typeOverride: it.typeOverride };
    if (firstWild === -1 || idx < firstWild) {
      hint.fromStart = idx;
    }
    if (lastWild !== -1 && idx > lastWild) {
      hint.fromEnd = finalItems.length - idx;
    }
    overrides.push(hint);
  }

  const prepared: PreparedSql = { cleanSql: clean, overrides };
  if (PREPARED_CACHE.size >= MAX_PREPARED_CACHE) {
    PREPARED_CACHE.clear();
  }
  PREPARED_CACHE.set(rawSql, prepared);
  return prepared;
}

// --- Runtime column coercion (keeps JS runtime values 100% aligned with TS) --

function resolveColumnIntMode(
  colIndex: number,
  colCount: number,
  colName: string,
  overrides: readonly ColumnOverrideHint[],
  defaultIntMode: IntMode,
): IntMode {
  for (let i = 0; i < overrides.length; i++) {
    const h = overrides[i]!;
    const matchesPos =
      (h.fromStart !== undefined && h.fromStart === colIndex) ||
      (h.fromEnd !== undefined && colCount - h.fromEnd === colIndex);
    const matchesName = h.fromStart === undefined && h.fromEnd === undefined && h.rename === colName;
    if (!matchesPos && !matchesName) continue;
    const raw = h.typeOverride.trim();
    const base = raw.endsWith('[]') ? raw.slice(0, -2).trim() : raw;
    if (base === 'bigint' || base === 'string' || base === 'number') {
      return base;
    }
  }
  return defaultIntMode;
}

function coerceIntScalar(val: SqlValue, mode: IntMode, colName: string): SqlValue {
  if (val === null) return null;
  if (mode === 'bigint') {
    if (typeof val === 'bigint') return val;
    if (typeof val === 'number') return BigInt(val);
    if (typeof val === 'string') return BigInt(val);
    return val;
  }
  if (mode === 'string') {
    if (typeof val === 'string') return val;
    if (typeof val === 'number' || typeof val === 'bigint') return val.toString();
    return val;
  }
  // mode === 'number'
  if (typeof val === 'number') return val;
  if (typeof val === 'bigint') {
    if (val >= SAFE_INT_MIN && val <= SAFE_INT_MAX) return Number(val);
    throw new RangeError(
      `column '${colName}' integer ${val.toString()} exceeds Number.MAX_SAFE_INTEGER; annotate with \`as :bigint\` or \`as :string\``,
    );
  }
  return val;
}

function coerceCell(
  val: SqlValue,
  col: SqlColumn,
  colIndex: number,
  colCount: number,
  overrides: readonly ColumnOverrideHint[],
  defaultIntMode: IntMode,
): SqlValue {
  if (val === null) return null;
  if (col.type === 'int') {
    const mode = resolveColumnIntMode(colIndex, colCount, col.name, overrides, defaultIntMode);
    return coerceIntScalar(val, mode, col.name);
  }
  if (col.type === 'int[]' && Array.isArray(val)) {
    const mode = resolveColumnIntMode(colIndex, colCount, col.name, overrides, defaultIntMode);
    if (mode === 'number') {
      return val.map((el) => coerceIntScalar(el as SqlValue, 'number', col.name));
    }
    return val.map((el) => coerceIntScalar(el as SqlValue, mode, col.name));
  }
  return val;
}

function needCoercion(columns: readonly SqlColumn[], overrides: readonly ColumnOverrideHint[], intMode: IntMode): boolean {
  if (intMode !== 'number' || overrides.length > 0) {
    for (let i = 0; i < columns.length; i++) {
      const t = columns[i]!.type;
      if (t === 'int' || t === 'int[]') return true;
    }
  }
  // Even in `number` mode, enforce safe-int range check for `int` / `int[]` columns (in case wire decoded a bigint > 2^53).
  for (let i = 0; i < columns.length; i++) {
    const t = columns[i]!.type;
    if (t === 'int' || t === 'int[]') return true;
  }
  return false;
}

export function decodeTypedRows<T = Record<string, unknown>>(
  res: Pick<SqlResult, 'columns' | 'rows'>,
  prepared: PreparedSql,
  intMode: IntMode,
): T[] {
  const cols = res.columns;
  const colCount = cols.length;
  const rows = res.rows;
  const out = new Array<T>(rows.length);
  const coerce = needCoercion(cols, prepared.overrides, intMode);

  for (let r = 0; r < rows.length; r++) {
    const row = rows[r]!;
    const obj: Record<string, unknown> = {};
    for (let c = 0; c < colCount; c++) {
      const col = cols[c]!;
      const raw = row[c] ?? null;
      obj[col.name] = coerce ? coerceCell(raw, col, c, colCount, prepared.overrides, intMode) : raw;
    }
    out[r] = obj as T;
  }
  return out;
}

async function* decodeTypedStream<T = Record<string, unknown>>(
  stream: SqlStream,
  prepared: PreparedSql,
  intMode: IntMode,
): AsyncIterableIterator<T[]> {
  try {
    for await (const batch of stream) {
      yield decodeTypedRows<T>(batch, prepared, intMode);
    }
  } finally {
    stream.cancel();
  }
}

export function decodeTypedScalar<T = unknown>(
  res: SqlResult,
  prepared: PreparedSql,
  intMode: IntMode,
): T {
  if (res.columns.length !== 1) {
    throw new SqlError(`queryScalar expected 1 column, got ${res.columns.length}`, '21000', 400);
  }
  if (res.rows.length === 0) {
    throw new SqlError('query returned no rows', 'P0002', 404);
  }
  if (res.rows.length > 1) {
    throw new SqlError(`expected 1 row, got ${res.rows.length}`, '21000', 400);
  }
  const col = res.columns[0]!;
  const raw = res.rows[0]![0] ?? null;
  return coerceCell(raw, col, 0, 1, prepared.overrides, intMode) as T;
}

export function extractResult(ans: SqlAnswer): SqlResult {
  const res = ans.results[ans.results.length - 1];
  if (!res) {
    return {
      columns: [],
      rows: [],
      tag: '',
      rowsAffected: 0,
      objects: () => [],
      first: () => null,
      scalar: () => undefined,
    };
  }
  return res;
}

// --- Typed DatabaseHandle & SqlTransaction -----------------------------------

export interface SqlAdminAnswer {
  readonly status: number;
  readonly ok: boolean;
  text(): string;
}

/** Internal SQL runner contract implemented by `Client` and `HttpClient`. */
export interface SqlRunner {
  sql(database: string, sql: string, params?: readonly SqlParam[], opts?: SqlOptions): Promise<SqlAnswer>;
  sqlStream(database: string, sql: string, params?: readonly SqlParam[], opts?: SqlOptions): SqlStream;
  transaction<T>(
    database: string,
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    fn: (tx: SqlTransaction<any>) => Promise<T>,
    opts?: TransactionOptions,
  ): Promise<T>;
  adminRequest?(method: string, path: string, body?: unknown, timeoutMs?: number): Promise<SqlAdminAnswer>;
  /** Migrations need the locks of the binary protocol, so only a TCP `Client` has this. */
  readonly migrations?: MigrationRunner;
  readonly closed?: boolean;
}

/** @internal Runs migrations for `DatabaseHandle` (see `migrate.ts`). */
export interface MigrationRunner {
  up(database: string, opts: MigrateOptions): Promise<MigrateReport>;
  down(database: string, opts: MigrateDownOptions): Promise<MigrateDownReport>;
  status(database: string, opts: MigrateOptions): Promise<MigrationStatus[]>;
}

const ERR_TX_PARALLEL_INIT =
  'cannot run parallel queries on a transaction before its first statement completes; await the first statement before issuing concurrent calls';
const ERR_TX_CLOSED = 'transaction is already closed';
const ERR_TX_IN_FLIGHT_COMMIT =
  'cannot commit transaction while queries are still in flight; await all transaction queries before committing';

/**
 * Execute `fn` inside a serializable transaction using deferred `BEGIN`
 * (`SQL_FLAG_BEGIN` / HTTP `begin: true`) when `deferBegin` is true, or eager
 * `begin` when talking to an older server.
 */
export async function runTypedTransaction<Db extends string, T>(
  runner: Pick<SqlRunner, 'sql' | 'sqlStream' | 'closed'>,
  database: Db,
  intMode: IntMode,
  deferBegin: boolean,
  fn: (tx: SqlTransaction<Db>) => Promise<T>,
  opts: TransactionOptions | undefined,
  sleep: (ms: number) => Promise<void>,
): Promise<T> {
  const maxRetries = Math.max(0, opts?.retries ?? 3);
  for (let attempt = 0; ; attempt++) {
    let initialSession: TxSession;
    if (deferBegin) {
      initialSession = { state: 'idle' };
    } else {
      const begun = await runner.sql(database, 'begin');
      if (!begun.session) throw new SqlError('begin did not return a session', '08P01', 500);
      initialSession = { state: 'open', id: begun.session };
    }
    // Boxed so TypeScript preserves the full `TxSession` union across closure mutations and `await`.
    const txState: { session: TxSession; inFlight: number } = {
      session: initialSession,
      inFlight: 0,
    };

    const runSql = (sql: string, params: readonly SqlParam[] = []): Promise<SqlAnswer> => {
      const cur = txState.session;
      if (cur.state === 'starting') {
        return Promise.reject(new SqlError(ERR_TX_PARALLEL_INIT, '25000', 400));
      }
      if (cur.state === 'closed') {
        return Promise.reject(new SqlError(ERR_TX_CLOSED, '25P01', 400));
      }
      if (cur.state === 'idle') {
        txState.session = { state: 'starting' };
        txState.inFlight++;
        return runner.sql(database, sql, params, { begin: true }).then(
          (ans) => {
            txState.inFlight--;
            if (txState.session.state === 'starting') {
              txState.session = ans.session ? { state: 'open', id: ans.session } : { state: 'closed' };
            } else if (ans.session) {
              // Transaction already aborted/closed while initial statement was in flight; clean up session.
              runner.sql(database, 'rollback', [], { session: ans.session }).catch(() => {});
            }
            return ans;
          },
          (err) => {
            txState.inFlight--;
            if (txState.session.state === 'starting') {
              txState.session = { state: 'closed' };
            }
            throw err;
          },
        );
      }
      const sid = cur.id;
      txState.inFlight++;
      return runner.sql(database, sql, params, { session: sid }).then(
        (ans) => {
          txState.inFlight--;
          if (!ans.session && txState.session.state === 'open') {
            txState.session = { state: 'closed' };
          }
          return ans;
        },
        (err) => {
          txState.inFlight--;
          if (err instanceof SqlError && !err.session && txState.session.state === 'open') {
            txState.session = { state: 'closed' };
          }
          throw err;
        },
      );
    };

    const runStream = (sql: string, params: readonly SqlParam[] = []): SqlStream => {
      const cur = txState.session;
      if (cur.state === 'starting') {
        throw new SqlError(ERR_TX_PARALLEL_INIT, '25000', 400);
      }
      if (cur.state === 'closed') {
        throw new SqlError(ERR_TX_CLOSED, '25P01', 400);
      }
      if (cur.state === 'open') {
        return runner.sqlStream(database, sql, params, { session: cur.id });
      }
      // First statement in the transaction is a stream: open the session via `begin`
      // so early cancellation (`break` / `cancel()`) still leaves a known session id.
      txState.session = { state: 'starting' };
      txState.inFlight++;
      const beginPromise = runner.sql(database, 'begin').then(
        (ans) => {
          txState.inFlight--;
          if (!ans.session) {
            txState.session = { state: 'closed' };
            throw new SqlError('begin did not return a session', '08P01', 500);
          }
          if (txState.session.state === 'starting') {
            txState.session = { state: 'open', id: ans.session };
          } else {
            runner.sql(database, 'rollback', [], { session: ans.session }).catch(() => {});
          }
          return ans.session;
        },
        (err) => {
          txState.inFlight--;
          if (txState.session.state === 'starting') {
            txState.session = { state: 'closed' };
          }
          throw err;
        },
      );

      let inner: SqlStream | null = null;
      let cancelled = false;
      let session: string | undefined;
      let lsn: number | undefined;
      const cancel = () => {
        cancelled = true;
        inner?.cancel();
      };
      async function* iterate() {
        const sid = await beginPromise;
        if (cancelled) return;
        inner = runner.sqlStream(database, sql, params, { session: sid });
        try {
          for await (const batch of inner) {
            yield batch;
          }
          session = inner.session;
          lsn = inner.lsn;
        } finally {
          inner.cancel();
        }
      }
      return {
        get session() {
          return session;
        },
        get lsn() {
          return lsn;
        },
        cancel,
        [Symbol.asyncIterator]() {
          return iterate();
        },
      };
    };

    const runPrepared = (rawSql: string, params: readonly unknown[] = []): Promise<[SqlResult, PreparedSql]> => {
      const prep = preprocessSqlAnnotations(rawSql);
      return runSql(prep.cleanSql, params as readonly SqlParam[]).then((ans) => [extractResult(ans), prep]);
    };

    const tx: SqlTransaction<Db> = {
      get session() {
        return txState.session;
      },
      database,
      sql: async (sql: string | Bound, params?: readonly SqlParam[]) => runSql(...resolveSql(sql, params)),
      sqlStream: (sql: string | Bound, params?: readonly SqlParam[]) => runStream(...resolveSql(sql, params)),
      query: ((sql: string, params?: readonly unknown[]) =>
        runPrepared(sql, params).then(([res, prep]) =>
          decodeTypedRows(res, prep, intMode),
        )) as unknown as SqlTransaction<Db>['query'],
      queryStream: ((sql: string, params?: readonly unknown[]) => {
        const prep = preprocessSqlAnnotations(sql);
        const stream = runStream(prep.cleanSql, (params ?? []) as readonly SqlParam[]);
        return decodeTypedStream(stream, prep, intMode);
      }) as unknown as SqlTransaction<Db>['queryStream'],
      queryOne: ((sql: string, params?: readonly unknown[]) =>
        runPrepared(sql, params).then(([res, prep]) => {
          if (res.rows.length === 0) throw new SqlError('query returned no rows', 'P0002', 404);
          if (res.rows.length > 1) throw new SqlError(`expected 1 row, got ${res.rows.length}`, '21000', 400);
          return decodeTypedRows(res, prep, intMode)[0]!;
        })) as unknown as SqlTransaction<Db>['queryOne'],
      queryOptional: ((sql: string, params?: readonly unknown[]) =>
        runPrepared(sql, params).then(([res, prep]) => {
          if (res.rows.length === 0) return null;
          if (res.rows.length > 1) throw new SqlError(`expected at most 1 row, got ${res.rows.length}`, '21000', 400);
          return decodeTypedRows(res, prep, intMode)[0]!;
        })) as unknown as SqlTransaction<Db>['queryOptional'],
      queryScalar: ((sql: string, params?: readonly unknown[]) =>
        runPrepared(sql, params).then(([res, prep]) =>
          decodeTypedScalar(res, prep, intMode),
        )) as unknown as SqlTransaction<Db>['queryScalar'],
      execute: ((sql: string, params?: readonly unknown[]) =>
        runPrepared(sql, params).then(([res]) => res.rowsAffected)) as unknown as SqlTransaction<Db>['execute'],
    };

    try {
      const out = await fn(tx);
      const after = txState.session;
      if (txState.inFlight > 0 || after.state === 'starting') {
        const sid = after.state === 'open' ? after.id : undefined;
        txState.session = { state: 'closed' };
        if (sid) {
          try {
            await runner.sql(database, 'rollback', [], { session: sid });
          } catch {
            // Ignore rollback errors after failure.
          }
        }
        throw new SqlError(ERR_TX_IN_FLIGHT_COMMIT, '25000', 400);
      }
      if (after.state === 'open') {
        const sid = after.id;
        txState.session = { state: 'closed' };
        await runner.sql(database, 'commit', [], { session: sid });
      } else {
        txState.session = { state: 'closed' };
      }
      return out;
    } catch (err) {
      const after = txState.session;
      const sid = after.state === 'open' ? after.id : undefined;
      txState.session = { state: 'closed' };
      if (sid && (!(err instanceof SqlError) || err.session)) {
        try {
          await runner.sql(database, 'rollback', [], { session: sid });
        } catch {
          // Ignore rollback errors after failure.
        }
      }
      if (err instanceof SqlError && err.retry && attempt < maxRetries && !runner.closed) {
        await sleep(Math.min(200, 10 * 2 ** attempt) + Math.random() * 15);
        continue;
      }
      throw err;
    }
  }
}

/**
 * Lightweight handle bound to a single SQL database `Db` (created via
 * `client.db()` or `client.db('billing')`). Provides both raw `.sql()` /
 * `.sqlStream()` and build-time verified `.query()` / `.queryStream()` /
 * `.queryOne()` / `.queryOptional()` / `.queryScalar()` / `.execute()` /
 * `.*Stale()` / `.transaction()` methods.
 */
export class DatabaseHandle<Db extends string = DefaultDatabase> {
  readonly database: Db;
  private readonly runner: SqlRunner;
  private readonly intMode: IntMode;

  constructor(runner: SqlRunner, database: Db, intMode: IntMode = 'number') {
    this.runner = runner;
    this.database = database;
    this.intMode = intMode;
  }

  /** Run raw SQL (text, or bind`…` with its values) returning the full `SqlAnswer`. */
  async sql(sql: string | Bound, params?: readonly SqlParam[], opts?: SqlOptions): Promise<SqlAnswer> {
    return this.runner.sql(this.database, ...resolveSql(sql, params), opts);
  }

  /** Run raw read-only SQL allowing slightly stale reads across replicas. */
  async sqlStale(sql: string | Bound, params?: readonly SqlParam[], opts?: { minLsn?: number | bigint }): Promise<SqlAnswer> {
    return this.runner.sql(this.database, ...resolveSql(sql, params), { stale: true, minLsn: opts?.minLsn });
  }

  /** Stream row batches from raw SQL (bounded per-frame memory, early cancel via `T_SQL_CANCEL`). */
  sqlStream(sql: string | Bound, params?: readonly SqlParam[], opts?: SqlOptions): SqlStream {
    return this.runner.sqlStream(this.database, ...resolveSql(sql, params), opts);
  }

  /** Stream row batches from raw read-only SQL allowing slightly stale reads across replicas. */
  sqlStreamStale(
    sql: string | Bound,
    params?: readonly SqlParam[],
    opts?: { minLsn?: number | bigint; signal?: AbortSignal },
  ): SqlStream {
    return this.runner.sqlStream(this.database, ...resolveSql(sql, params), { stale: true, minLsn: opts?.minLsn, signal: opts?.signal });
  }

  /** Run a serializable transaction bound to this database with OCC retries. */
  transaction<T>(fn: (tx: SqlTransaction<Db>) => Promise<T>, opts?: TransactionOptions): Promise<T> {
    return this.runner.transaction(this.database, fn as (tx: SqlTransaction<string>) => Promise<T>, opts);
  }

  private get migrations(): MigrationRunner {
    if (!this.runner.migrations) {
      throw new EnvironmentError('migrations need a TCP client: use connect() instead of connectHttp()');
    }
    return this.runner.migrations;
  }

  /**
   * Opt-in migration runner (TCP `Client` only): acquires distributed lock
   * `migrations/<database>`, verifies write-only SHA-256 history in
   * `_migrations`, and applies pending migrations.
   */
  async migrate(opts: MigrateOptions): Promise<MigrateReport> {
    return this.migrations.up(this.database, opts);
  }

  /**
   * Roll back applied migrations in reverse order under distributed lock
   * `migrations/<database>` (TCP `Client` only). Refuses any destructive `down`
   * by default unless `allowDestructiveDown: true` is passed.
   */
  async migrateDown(opts: MigrateDownOptions): Promise<MigrateDownReport> {
    return this.migrations.down(this.database, opts);
  }

  /** Inspect applied, pending, modified, and missing migrations for this database (TCP `Client` only). */
  async migrateStatus(opts: MigrateOptions): Promise<MigrationStatus[]> {
    return this.migrations.status(this.database, opts);
  }

  private async adminCall(method: string, path: string, body?: unknown, timeoutMs?: number): Promise<unknown> {
    if (!this.runner.adminRequest) {
      throw new ResourceError(500, 'SQL runner does not support admin introspection requests');
    }
    const answer = await this.runner.adminRequest(method, path, body, timeoutMs);
    const raw = answer.text();
    if (!answer.ok) {
      let msg = raw || `HTTP ${answer.status}`;
      try {
        const parsed = JSON.parse(raw) as { error?: unknown };
        if (typeof parsed?.error === 'string' && parsed.error.length > 0) msg = parsed.error;
      } catch {
        // use raw text
      }
      throw new ResourceError(answer.status, msg);
    }
    return raw ? JSON.parse(raw) : {};
  }

  /** Inspect live outbox backlog, lane delivery metrics, and recent drops for this database. */
  async outboxStatus(): Promise<OutboxStatus> {
    const data = (await this.adminCall('GET', `/databases/${pathSegment(this.database)}/outbox`)) as Record<string, unknown>;
    return parseOutboxStatus(data);
  }

  /** Inspect live `CREATE SYNC` status, tracked counts, target health, and schema compatibility diagnostics. */
  async syncsStatus(): Promise<SyncsStatus> {
    const data = (await this.adminCall('GET', `/databases/${pathSegment(this.database)}/syncs`)) as Record<string, unknown>;
    return parseSyncsStatus(data);
  }

  /** @deprecated Use `syncsStatus()`. */
  syncStatus(): Promise<SyncsStatus> {
    return this.syncsStatus();
  }

  /** Wait until this database's outbox has drained through `opts.lsn` (or current LSN), optionally following downstream sync targets. */
  async waitOutbox(opts?: WaitOutboxOptions): Promise<WaitOutboxResult> {
    const timeoutMs = opts?.timeoutMs !== undefined ? opts.timeoutMs + 5_000 : undefined;
    const data = (await this.adminCall(
      'POST',
      `/databases/${pathSegment(this.database)}/outbox/wait`,
      serializeWaitOutbox(opts),
      timeoutMs,
    )) as Record<string, unknown>;
    return parseWaitOutboxResult(data);
  }

  /** Wait until a named `CREATE SYNC` catches up through `opts.lsn` (or current LSN). */
  async waitSync(sync: string, opts?: WaitSyncOptions): Promise<WaitOutboxResult> {
    const timeoutMs = opts?.timeoutMs !== undefined ? opts.timeoutMs + 5_000 : undefined;
    const data = (await this.adminCall(
      'POST',
      `/databases/${pathSegment(this.database)}/syncs/${pathSegment(sync)}/wait`,
      serializeWaitSync(opts),
      timeoutMs,
    )) as Record<string, unknown>;
    return parseWaitOutboxResult(data);
  }

  private async runPrepared(
    rawSql: string,
    params: readonly unknown[] = [],
    opts?: SqlOptions,
  ): Promise<[SqlResult, PreparedSql]> {
    const prep = preprocessSqlAnnotations(rawSql);
    const ans = await this.runner.sql(this.database, prep.cleanSql, params as readonly SqlParam[], opts);
    return [extractResult(ans), prep];
  }

  private streamPrepared<T>(
    rawSql: string,
    params: readonly unknown[] = [],
    opts?: SqlOptions,
  ): AsyncIterableIterator<T[]> {
    const prep = preprocessSqlAnnotations(rawSql);
    const stream = this.runner.sqlStream(this.database, prep.cleanSql, params as readonly SqlParam[], opts);
    return decodeTypedStream<T>(stream, prep, this.intMode);
  }

  /** Execute a verified query (`sql(...)` or `.sql` import) and return all rows as typed objects. */
  async query<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R[]> {
    const [params] = args as readonly [params?: readonly unknown[]];
    const [res, prep] = await this.runPrepared(sql, params);
    return decodeTypedRows<R>(res, prep, this.intMode);
  }

  /** Stream verified typed row batches (~512 KiB per batch; cancels server stream on `break`). */
  queryStream<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): AsyncIterable<R[]> {
    const [params] = args as readonly [params?: readonly unknown[]];
    return this.streamPrepared<R>(sql, params);
  }

  /** Execute a verified query and return exactly one typed row (throws on 0 or >1 rows). */
  async queryOne<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R> {
    const [params] = args as readonly [params?: readonly unknown[]];
    const [res, prep] = await this.runPrepared(sql, params);
    if (res.rows.length === 0) throw new SqlError('query returned no rows', 'P0002', 404);
    if (res.rows.length > 1) throw new SqlError(`expected 1 row, got ${res.rows.length}`, '21000', 400);
    return decodeTypedRows<R>(res, prep, this.intMode)[0]!;
  }

  /** Execute a verified query and return 0 or 1 typed row (throws on >1 rows). */
  async queryOptional<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<R | null> {
    const [params] = args as readonly [params?: readonly unknown[]];
    const [res, prep] = await this.runPrepared(sql, params);
    if (res.rows.length === 0) return null;
    if (res.rows.length > 1) throw new SqlError(`expected at most 1 row, got ${res.rows.length}`, '21000', 400);
    return decodeTypedRows<R>(res, prep, this.intMode)[0]!;
  }

  /** Execute a verified single-column query and return the scalar value. */
  async queryScalar<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: [S] extends [never] ? never : TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<S> {
    const [params] = args as readonly [params?: readonly unknown[]];
    const [res, prep] = await this.runPrepared(sql as string, params);
    return decodeTypedScalar<S>(res, prep, this.intMode);
  }

  /** Execute a verified statement and return `rowsAffected`. */
  async execute<P extends readonly unknown[], R extends Record<string, unknown>, S, RO extends boolean>(
    sql: TypedSql<Db, P, R, S, RO>,
    ...args: QueryParamsArgs<P>
  ): Promise<number> {
    const [params] = args as readonly [params?: readonly unknown[]];
    const [res] = await this.runPrepared(sql, params);
    return res.rowsAffected;
  }

  /** Execute a verified read-only query against caught-up readers/replicas (0 hops). */
  async queryStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<R[]> {
    const [params, opts] = args as readonly [params?: readonly unknown[], opts?: { minLsn?: number | bigint }];
    const [res, prep] = await this.runPrepared(sql, params, { stale: true, minLsn: opts?.minLsn });
    return decodeTypedRows<R>(res, prep, this.intMode);
  }

  /** Stream verified typed row batches for a read-only query against caught-up readers/replicas (0 hops). */
  queryStreamStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): AsyncIterable<R[]> {
    const [params, opts] = args as readonly [params?: readonly unknown[], opts?: { minLsn?: number | bigint }];
    return this.streamPrepared<R>(sql, params, { stale: true, minLsn: opts?.minLsn });
  }

  /** Execute a verified read-only query as a stale read, returning exactly one typed row. */
  async queryOneStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<R> {
    const [params, opts] = args as readonly [params?: readonly unknown[], opts?: { minLsn?: number | bigint }];
    const [res, prep] = await this.runPrepared(sql, params, { stale: true, minLsn: opts?.minLsn });
    if (res.rows.length === 0) throw new SqlError('query returned no rows', 'P0002', 404);
    if (res.rows.length > 1) throw new SqlError(`expected 1 row, got ${res.rows.length}`, '21000', 400);
    return decodeTypedRows<R>(res, prep, this.intMode)[0]!;
  }

  /** Execute a verified read-only query as a stale read, returning 0 or 1 typed row. */
  async queryOptionalStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<R | null> {
    const [params, opts] = args as readonly [params?: readonly unknown[], opts?: { minLsn?: number | bigint }];
    const [res, prep] = await this.runPrepared(sql, params, { stale: true, minLsn: opts?.minLsn });
    if (res.rows.length === 0) return null;
    if (res.rows.length > 1) throw new SqlError(`expected at most 1 row, got ${res.rows.length}`, '21000', 400);
    return decodeTypedRows<R>(res, prep, this.intMode)[0]!;
  }

  /** Execute a verified read-only single-column query as a stale read, returning the scalar value. */
  async queryScalarStale<P extends readonly unknown[], R extends Record<string, unknown>, S>(
    sql: [S] extends [never] ? never : TypedSql<Db, P, R, S, true>,
    ...args: StaleQueryParamsArgs<P>
  ): Promise<S> {
    const [params, opts] = args as readonly [params?: readonly unknown[], opts?: { minLsn?: number | bigint }];
    const [res, prep] = await this.runPrepared(sql as string, params, { stale: true, minLsn: opts?.minLsn });
    return decodeTypedScalar<S>(res, prep, this.intMode);
  }
}
