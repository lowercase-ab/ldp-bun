// Text with bound values: `bind` for SQL and search filters, `subject` for
// subjects. Values never become part of the text's syntax.
//
// Runtime-neutral, and the same file in `clients/bun` and `clients/ts`.

/** A part of a {@link Bound}: literal text, or the value of one parameter. */
type Part = { readonly text: string } | { readonly value: unknown };

/**
 * SQL or search-filter text whose values travel separately as parameters
 * (`$1`, `$2`, …). Made by {@link bind}; accepted wherever the clients take SQL
 * text, a search `where` or a `sort` key.
 */
export class Bound {
  // Private, so no object parsed from a request can pass for one.
  readonly #parts: readonly Part[];

  /** @internal */
  constructor(parts: readonly Part[]) {
    this.#parts = parts;
  }

  static is(v: unknown): v is Bound {
    return typeof v === 'object' && v !== null && #parts in v;
  }

  /** @internal */
  static parts(b: Bound): readonly Part[] {
    return b.#parts;
  }

  /** The text, its parameters numbered from `$1`. */
  get text(): string {
    return this.appendTo([]);
  }

  /** The values of `$1`, `$2`, … */
  get params(): unknown[] {
    const params: unknown[] = [];
    this.appendTo(params);
    return params;
  }

  /** @internal Push the values onto `params` and return the text numbered to match. */
  appendTo(params: unknown[]): string {
    let out = '';
    for (const p of this.#parts) out += 'text' in p ? p.text : `$${params.push(p.value)}`;
    return out;
  }

  /** Refused: as a string, the values would be lost. Nest it in another `bind` instead. */
  toString(): never {
    throw new TypeError('a bind`…` fragment is not a string: pass it as is, or nest it in another bind`…`');
  }
}

/** What {@link bind.and} and {@link bind.or} skip, so a condition can be optional: `max !== undefined && bind`…``. */
export type OptionalBound = Bound | false | null | undefined;

function combine(op: string, items: readonly OptionalBound[]): Bound | undefined {
  const parts: Part[] = [];
  for (const item of items) {
    if (item === false || item === null || item === undefined) continue;
    if (!Bound.is(item)) throw new TypeError(`bind.${op}() combines bind\`…\` fragments`);
    parts.push({ text: parts.length === 0 ? '((' : `) ${op} (` }, ...Bound.parts(item));
  }
  if (parts.length === 0) return undefined;
  parts.push({ text: '))' });
  return new Bound(parts);
}

function bindTag(strings: TemplateStringsArray, ...values: readonly unknown[]): Bound {
  if (!Array.isArray(strings) || !Array.isArray(strings.raw)) {
    throw new TypeError('bind is a template tag: write bind`… ${value} …`, not bind(text)');
  }
  const parts: Part[] = [];
  for (let i = 0; i < strings.length; i++) {
    const text = strings[i];
    if (text === undefined) throw new TypeError('bind: invalid escape sequence in the template');
    if (/\$\d/.test(text)) throw new TypeError('bind: write ${value} where the value goes, not a numbered $1');
    if (text !== '') parts.push({ text });
    if (i === values.length) break;
    const value = values[i];
    if (Bound.is(value)) {
      parts.push(...Bound.parts(value));
      continue;
    }
    if (value === undefined) throw new TypeError(`bind: value ${i + 1} is undefined (use null for a null)`);
    if (text.endsWith("'") && strings[i + 1]?.startsWith("'")) {
      throw new TypeError(`bind: value ${i + 1} is inside quotes; write \${value} without them`);
    }
    parts.push({ value });
  }
  return new Bound(parts);
}

/**
 * Build SQL or a search filter from values, safely: each `${value}` is sent as
 * a parameter, never as text. A nested fragment is spliced in with its own
 * values, so a query can be put together from optional pieces.
 *
 * ```ts
 * const filter = bind.and(
 *   bind`tenantId = ${tenantId}`,
 *   maxPrice !== undefined && bind`price < ${maxPrice}`,
 *   brands.length > 0 && bind`brand = any(${brands})`,
 * );
 * await products.search({ q, queryBy: ['title'], where: filter });
 * await db.sql(bind`select * from orders where customer_id = ${id}`);
 * ```
 */
export const bind = Object.assign(bindTag, {
  /** Every condition must hold; each is parenthesized. Skips `false`, `null` and `undefined`; `undefined` when none is left. */
  and: (...conditions: readonly OptionalBound[]): Bound | undefined => combine('and', conditions),

  /**
   * At least one condition must hold; each is parenthesized. Skips `false`,
   * `null` and `undefined`, and throws when none is left: dropping the
   * condition would match everything.
   */
  or: (...conditions: readonly OptionalBound[]): Bound => {
    const out = combine('or', conditions);
    if (!out) throw new TypeError('bind.or() needs at least one condition');
    return out;
  },

  /**
   * A quoted table, column or field name. It cannot break out of the query, but
   * it can name any column: check names from a request against a list first.
   */
  ident: (name: string): Bound => {
    if (typeof name !== 'string' || name === '' || name.includes('\0')) throw new TypeError('bind.ident: not a name');
    return new Bound([{ text: `"${name.replaceAll('"', '""')}"` }]);
  },
});

/**
 * Build a subject or pattern where each `${value}` is exactly one token: a
 * value that is empty or has a `.`, whitespace or a control character, or is
 * the wildcard `*` or `>`, throws instead of reaching other subjects.
 *
 * ```ts
 * client.subscribe(subject`users.${userId}.>`, onEvent);
 * ```
 */
export function subject(strings: TemplateStringsArray, ...tokens: readonly (string | number | bigint)[]): string {
  if (!Array.isArray(strings) || !Array.isArray(strings.raw)) {
    throw new TypeError('subject is a template tag: write subject`… ${token} …`, not subject(text)');
  }
  let out = strings[0]!;
  for (let i = 0; i < tokens.length; i++) out += subjectToken(tokens[i]!) + strings[i + 1]!;
  return out;
}

/** `value` as one subject token; throws when it is not exactly one (see {@link subject}). */
export function subjectToken(value: string | number | bigint): string {
  const s = typeof value === 'number' || typeof value === 'bigint' ? String(value) : value;
  // eslint-disable-next-line no-control-regex
  if (typeof s !== 'string' || !/^[^\x00-\x20\x7f.*>]+$/.test(s)) {
    throw new TypeError(`not one subject token: ${JSON.stringify(s)} (it is empty, or has '.', '*', '>' or whitespace)`);
  }
  return s;
}

/** @internal SQL text and parameters of `sql`, which is text or a {@link Bound}. */
export function resolveSql<P>(sql: string | Bound, params: readonly P[] = []): [sql: string, params: readonly P[]] {
  if (typeof sql === 'string') return [sql, params];
  if (!Bound.is(sql)) throw new TypeError('SQL must be a string or bind`…`');
  if (params.length > 0) throw new TypeError('bind`…` carries its own parameters: pass no others with it');
  return [sql.text, sql.params as P[]];
}

type Plain<T> = T extends Bound
  ? never
  : T extends readonly (infer U)[]
    ? readonly Plain<U>[]
    : T extends object
      ? { [K in keyof T]: Plain<T[K]> }
      : T;

/** @internal A search or delete request with every {@link Bound} turned into text. */
export type PlainQuery<Q> = {
  [K in keyof Q]: K extends 'where' | 'sort' | 'include' | 'join' | 'link' ? Plain<Q[K]> : Q[K];
};

interface AnyQuery {
  where?: string | Bound;
  params?: readonly unknown[];
  sort?: readonly (string | Bound)[];
  include?: readonly (string | { where?: string | Bound })[];
  join?: readonly (string | { where?: string | Bound })[];
  link?: readonly { where?: string | Bound }[];
}

/**
 * @internal Turn every {@link Bound} of a search or delete request into text,
 * its values appended to `params`, so `$n` written by hand stays valid.
 */
export function resolveQuery<Q extends AnyQuery>(q: Q): PlainQuery<Q> {
  let params: unknown[] | undefined;
  const changed: Record<string, unknown> = {};
  const text = (v: string | Bound, what: string): string => {
    if (typeof v === 'string') return v;
    if (!Bound.is(v)) throw new TypeError(`${what} must be a string or bind\`…\``);
    changed.params = params ??= [...(q.params ?? [])];
    return v.appendTo(params);
  };

  if (q.where != null && typeof q.where !== 'string') changed.where = text(q.where, 'where');
  if (q.sort?.some((s) => typeof s !== 'string')) changed.sort = q.sort.map((s) => text(s, 'a sort key'));
  for (const key of ['include', 'join', 'link'] as const) {
    const list = q[key] as AnyQuery['include'];
    const nested = (e: string | { where?: string | Bound }): e is { where: Bound } =>
      typeof e === 'object' && e.where != null && typeof e.where !== 'string';
    if (list?.some(nested)) changed[key] = list.map((e) => (nested(e) ? { ...e, where: text(e.where, 'where') } : e));
  }
  if (params) return { ...q, ...changed } as unknown as PlainQuery<Q>;
  return q as unknown as PlainQuery<Q>;
}
