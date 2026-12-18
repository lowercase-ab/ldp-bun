// Typed search collection builder (`defineCollection`, `InferDoc`) and pure
// client-side schema comparison (`diffCollectionSchema`).
//
// Runtime-neutral (no `Bun` or `Buffer` references) so both server and browser
// bundles import cleanly.

import type {
  CollationSpec,
  CollectionInfo,
  CollectionSpec,
  FieldChange,
  FieldSpec,
  FieldType,
  SchemaDiff,
} from './types.ts';

/** One immutable field declaration accepted by {@link defineCollection}. */
export interface FieldDef extends FieldSpec {
  readonly name: string;
  readonly type: FieldType;
  readonly required?: boolean;
  readonly facet?: boolean;
  readonly sort?: boolean;
  readonly caseInsensitive?: boolean;
  readonly reference?: string;
  readonly locale?: string;
  readonly collation?: CollationSpec;
  readonly stem?: boolean;
  readonly foldAccents?: boolean;
  readonly fields?: readonly FieldDef[];
}

type InferScalar<T extends string> = T extends 'text' | 'keyword' | 'timestamptz'
  ? string
  : T extends 'int' | 'float'
    ? number
    : T extends 'bool'
      ? boolean
      : T extends 'geopoint'
        ? [number, number]
        : T extends `vector(${number})`
          ? number[]
          : unknown;

type Prettify<T> = T extends readonly (infer U)[]
  ? T extends [number, number]
    ? T
    : Prettify<U>[]
  : T extends object
    ? { [K in keyof T]: Prettify<T[K]> } & {}
    : T;

type UnionToIntersection<U> = (U extends unknown ? (k: U) => void : never) extends (k: infer I) => void
  ? I
  : never;

type IsRequiredField<F extends FieldDef> = F extends { readonly required: true } ? true : false;

type ExpandPath<P extends string, V, Req extends boolean> = P extends `${infer Head}.${infer Tail}`
  ? Req extends true
    ? { [K in Head]: ExpandPath<Tail, V, true> }
    : { [K in Head]?: ExpandPath<Tail, V, false> }
  : Req extends true
    ? { [K in P]: V }
    : { [K in P]?: V };

type InferFieldValue<F extends FieldDef> = F['type'] extends 'json[]'
  ? F extends { readonly fields: infer Sub extends readonly FieldDef[] }
    ? FieldsToObject<Sub>[]
    : Record<string, unknown>[]
  : F['type'] extends `${infer Base}[]`
    ? InferScalar<Base>[]
    : InferScalar<F['type']>;

type ExpandField<F extends FieldDef> = ExpandPath<F['name'], InferFieldValue<F>, IsRequiredField<F>>;

type FieldsToUnion<Fields extends readonly FieldDef[]> = {
  [I in keyof Fields]: Fields[I] extends FieldDef ? ExpandField<Fields[I]> : never;
}[number];

type FieldsToObject<Fields extends readonly FieldDef[]> = [FieldsToUnion<Fields>] extends [never]
  ? {}
  : Prettify<UnionToIntersection<FieldsToUnion<Fields>>>;

type MergeStored<Base, Stored extends Record<string, unknown>> = [keyof Stored] extends [never]
  ? Prettify<{ id: string } & Base>
  : Prettify<Omit<{ id: string } & Base, keyof Stored> & Stored>;

/**
 * Typed collection schema definition produced by {@link defineCollection}.
 * Satisfies {@link CollectionSpec} directly and can be passed to `catalog.collection(def)`.
 */
export interface CollectionDef<
  Name extends string = string,
  Fields extends readonly FieldDef[] = readonly FieldDef[],
  Stored extends Record<string, unknown> = {},
> extends CollectionSpec {
  /** Optional default search catalog name (used automatically by `client.setup({ collections: [def] })`). */
  readonly catalog?: string;
  readonly name: Name;
  readonly fields: Fields;
  readonly _doc: MergeStored<FieldsToObject<Fields>, Stored>;
  toSpec(): CollectionSpec;
  stored<Extra extends Record<string, unknown>>(): CollectionDef<
    Name,
    Fields,
    Omit<Stored, keyof Extra> & Extra
  >;
}

/** Extract the document TypeScript type for a {@link CollectionDef}. */
export type InferDoc<
  Def extends CollectionDef<string, readonly FieldDef[], Record<string, unknown>>,
> = Def['_doc'];

function cloneFieldSpec(f: FieldSpec): FieldSpec {
  const out: FieldSpec = { name: f.name, type: f.type };
  if (f.required) out.required = true;
  if (f.facet) out.facet = true;
  if (f.sort) out.sort = true;
  if (f.caseInsensitive) out.caseInsensitive = true;
  if (f.reference !== undefined) out.reference = f.reference;
  if (f.locale !== undefined) out.locale = f.locale;
  if (f.collation !== undefined) {
    const col: CollationSpec = {};
    if (f.collation.strength !== undefined) col.strength = f.collation.strength;
    if (f.collation.numeric) col.numeric = true;
    if (col.strength !== undefined || col.numeric) out.collation = col;
  }
  if (f.stem) out.stem = true;
  if (f.foldAccents) out.foldAccents = true;
  if (f.fields && f.fields.length > 0) {
    out.fields = f.fields.map(cloneFieldSpec);
  }
  return out;
}

/**
 * Declare a typed search collection schema. Pass the returned definition to
 * `catalog.collection(def)` to get typed `.upsert()`, `.get()`, `.patch()`,
 * `.search()`, zero-arg `.ensure()`, and zero-arg `.diffSchema()`, or pass
 * it directly into `client.setup({ collections: [def] })` (with `catalog` set
 * here, with a single catalog in `setup`, or via `{ catalog, collection: def }`).
 *
 * Chain `.stored<Extra>()` to declare additional unindexed stored fields
 * returned on documents alongside the indexed schema fields.
 */
export function defineCollection<
  const Name extends string,
  const Fields extends readonly FieldDef[],
>(name: Name, spec: { readonly catalog?: string; readonly fields: Fields }): CollectionDef<Name, Fields, {}> {
  const make = <Stored extends Record<string, unknown>>(): CollectionDef<Name, Fields, Stored> =>
    ({
      ...(spec.catalog !== undefined ? { catalog: spec.catalog } : {}),
      name,
      fields: spec.fields,
      toSpec(): CollectionSpec {
        return { fields: spec.fields.map(cloneFieldSpec) };
      },
      stored<Extra extends Record<string, unknown>>() {
        return make<Omit<Stored, keyof Extra> & Extra>();
      },
    }) as CollectionDef<Name, Fields, Stored>;
  return make<{}>();
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export function isCollectionDef(v: unknown): v is CollectionDef<string, any, any> {
  return (
    typeof v === 'object' &&
    v !== null &&
    'name' in v &&
    'fields' in v &&
    typeof (v as { toSpec?: unknown }).toSpec === 'function'
  );
}

function compareStrings(a: string, b: string): number {
  if (a === b) return 0;
  return a < b ? -1 : 1;
}

function canonicalizeFieldSpec(f: FieldSpec): FieldSpec {
  const out = cloneFieldSpec(f);
  if (out.fields && out.fields.length > 0) {
    out.fields = out.fields.map(canonicalizeFieldSpec).sort((a, b) => compareStrings(a.name, b.name));
  }
  return out;
}

function fieldSpecsEqual(a: FieldSpec, b: FieldSpec): boolean {
  if (
    a.name !== b.name ||
    a.type !== b.type ||
    Boolean(a.required) !== Boolean(b.required) ||
    Boolean(a.facet) !== Boolean(b.facet) ||
    Boolean(a.sort) !== Boolean(b.sort) ||
    Boolean(a.caseInsensitive) !== Boolean(b.caseInsensitive) ||
    a.reference !== b.reference ||
    a.locale !== b.locale ||
    a.collation?.strength !== b.collation?.strength ||
    Boolean(a.collation?.numeric) !== Boolean(b.collation?.numeric) ||
    Boolean(a.stem) !== Boolean(b.stem) ||
    Boolean(a.foldAccents) !== Boolean(b.foldAccents)
  ) {
    return false;
  }
  const af = a.fields ?? [];
  const bf = b.fields ?? [];
  if (af.length !== bf.length) return false;
  for (let i = 0; i < af.length; i++) {
    if (!fieldSpecsEqual(af[i]!, bf[i]!)) return false;
  }
  return true;
}

/**
 * Pure comparison between a live collection (from `collection.info()` or a
 * schema/field list, or `null`/`undefined` when absent) and a desired schema.
 * Matches server `diffSchema` semantics without touching the server.
 */
export function diffCollectionSchema(
  live: CollectionInfo | CollectionSpec | readonly FieldSpec[] | null | undefined,
  desired: CollectionSpec | CollectionDef<string, readonly FieldDef[], Record<string, unknown>>,
): SchemaDiff {
  const desiredMap = new Map<string, FieldSpec>();
  for (const f of desired.fields) {
    const c = canonicalizeFieldSpec(f);
    desiredMap.set(c.name, c);
  }
  const sortedDesiredNames = [...desiredMap.keys()].sort(compareStrings);

  if (live === null || live === undefined) {
    return {
      exists: false,
      inSync: false,
      schemaVersion: 0,
      added: sortedDesiredNames.map((n) => desiredMap.get(n)!),
      removed: [],
      changed: [],
      unchanged: [],
      reindexRequired: false,
    };
  }

  const liveFields = Array.isArray(live) ? live : (live as CollectionSpec).fields;
  const schemaVersion = !Array.isArray(live) && 'schemaVersion' in live ? live.schemaVersion : 0;

  const liveMap = new Map<string, FieldSpec>();
  for (const f of liveFields) {
    const c = canonicalizeFieldSpec(f);
    liveMap.set(c.name, c);
  }

  const added: FieldSpec[] = [];
  const removed: FieldSpec[] = [];
  const changed: FieldChange[] = [];
  const unchanged: string[] = [];

  for (const name of sortedDesiredNames) {
    const after = desiredMap.get(name)!;
    const before = liveMap.get(name);
    if (!before) {
      added.push(after);
    } else if (fieldSpecsEqual(before, after)) {
      unchanged.push(name);
    } else {
      changed.push({ name, before, after });
    }
  }

  for (const name of [...liveMap.keys()].sort(compareStrings)) {
    if (!desiredMap.has(name)) {
      removed.push(liveMap.get(name)!);
    }
  }

  const inSync = added.length === 0 && removed.length === 0 && changed.length === 0;
  const reindexRequired = added.length > 0 || changed.length > 0;

  return {
    exists: true,
    inSync,
    schemaVersion,
    added,
    removed,
    changed,
    unchanged,
    reindexRequired,
  };
}
