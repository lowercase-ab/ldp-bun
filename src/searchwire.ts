// Native binary wire codec for Search (`T_SEARCH_REQ` / `T_SEARCH_RESP` / `T_SEARCH_CHUNK`).
// Matches `ldp/crates/client/src/searchwire.rs` byte-for-byte.
// Runtime-neutral (`Uint8Array` + `DataView`) so both server and browser bundles stay clean.

import { type Bound, resolveQuery } from './bind.ts';
import {
  SEARCH_CHUNK_FINAL,
  type AppliedCollection,
  type CollectionInfo,
  type CollectionSpec,
  type CollationSpec,
  type CollationStrength,
  type FacetCount,
  type FacetResult,
  type FacetSpec,
  type FacetStats,
  type FieldChange,
  type FieldSpec,
  type ImportItemResult,
  type MultiSearchItem,
  type ResourceApplied,
  type SchemaDiff,
  type SearchHit,
  type SearchParam,
  type SearchQuery,
  type SearchResult,
  type SearchWireError,
} from './types.ts';

// --- Op tags ---
export const OP_LIST_COLLECTIONS = 1;
export const OP_GET_COLLECTION = 2;
export const OP_ENSURE_COLLECTION = 3;
export const OP_DELETE_COLLECTION = 4;
export const OP_GET_DOC = 5;
export const OP_UPSERT_DOC = 6;
export const OP_PATCH_DOC = 7;
export const OP_DELETE_DOC = 8;
export const OP_DELETE_WHERE = 9;
export const OP_IMPORT_DOCS = 10;
export const OP_SEARCH = 11;
export const OP_MULTI_SEARCH = 12;
export const OP_DIFF_SCHEMA = 13;
export const OP_CREATE_SNAPSHOT = 14;
export const OP_CLOSE_SNAPSHOT = 15;

// --- Reply tags ---
export const REPLY_ERROR = 0;
export const REPLY_COLLECTIONS = 1;
export const REPLY_COLLECTION = 2;
export const REPLY_ENSURED = 3;
export const REPLY_DELETED = 4;
export const REPLY_DOC = 5;
export const REPLY_DELETED_COUNT = 6;
export const REPLY_IMPORT_RESULT = 7;
export const REPLY_SEARCH_RESULT = 8;
export const REPLY_MULTI_SEARCH_RESULT = 9;
export const REPLY_SCHEMA_DIFF = 10;
export const REPLY_SNAPSHOT = 11;

export { SEARCH_CHUNK_FINAL };

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();
const hasBuffer = typeof Buffer !== 'undefined';

function varuintLen(n: number): number {
  const v = n >>> 0;
  if (v < 0x80) return 1;
  if (v < 0x4000) return 2;
  if (v < 0x200000) return 3;
  if (v < 0x10000000) return 4;
  return 5;
}

function utf8ByteLength(s: string): number {
  if (s.length === 0) return 0;
  if (hasBuffer) return Buffer.byteLength(s, 'utf8');
  let bytes = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 0x80) bytes += 1;
    else if (c < 0x800) bytes += 2;
    else if (c >= 0xd800 && c <= 0xdbff) {
      if (i + 1 < s.length) {
        const c2 = s.charCodeAt(i + 1);
        if (c2 >= 0xdc00 && c2 <= 0xdfff) {
          bytes += 4;
          i++;
          continue;
        }
      }
      bytes += 3;
    } else bytes += 3;
  }
  return bytes;
}

class Writer {
  private buf: Uint8Array;
  private view: DataView;
  private pos = 0;

  constructor(initial = 256) {
    this.buf = new Uint8Array(initial);
    this.view = new DataView(this.buf.buffer);
  }

  private grow(need: number): void {
    const req = this.pos + need;
    if (req <= this.buf.length) return;
    let cap = this.buf.length;
    while (cap < req) cap *= 2;
    const next = new Uint8Array(cap);
    next.set(this.buf.subarray(0, this.pos));
    this.buf = next;
    this.view = new DataView(this.buf.buffer);
  }

  u8(v: number): void {
    this.grow(1);
    this.buf[this.pos++] = v & 0xff;
  }

  u16(v: number): void {
    this.grow(2);
    this.view.setUint16(this.pos, v, false);
    this.pos += 2;
  }

  u32(v: number): void {
    this.grow(4);
    this.view.setUint32(this.pos, v, false);
    this.pos += 4;
  }

  i64(v: bigint | number): void {
    this.grow(8);
    this.view.setBigInt64(this.pos, typeof v === 'bigint' ? v : BigInt(Math.trunc(v)), false);
    this.pos += 8;
  }

  f32le(v: number): void {
    this.grow(4);
    this.view.setFloat32(this.pos, v, true);
    this.pos += 4;
  }

  f64(v: number): void {
    this.grow(8);
    this.view.setFloat64(this.pos, v, false);
    this.pos += 8;
  }

  varuint(n: number): void {
    let v = n >>> 0;
    while (true) {
      let b = v & 0x7f;
      v >>>= 7;
      if (v !== 0) b |= 0x80;
      this.u8(b);
      if (v === 0) break;
    }
  }

  vbytes(b: Uint8Array): void {
    this.varuint(b.byteLength);
    this.grow(b.byteLength);
    this.buf.set(b, this.pos);
    this.pos += b.byteLength;
  }

  vstr(s: string): void {
    const slen = s.length;
    if (slen === 0) {
      this.u8(0);
      return;
    }
    if (slen > 1024 && hasBuffer) {
      const byteLen = Buffer.byteLength(s, 'utf8');
      this.varuint(byteLen);
      this.grow(byteLen);
      const { written } = textEncoder.encodeInto(s, this.buf.subarray(this.pos, this.pos + byteLen));
      this.pos += written;
      return;
    }
    const maxExtra = (slen <= 42 ? 1 : 5) + slen * 3;
    this.grow(maxExtra);
    const { written } = textEncoder.encodeInto(s, this.buf.subarray(this.pos + 1));
    if (written < 0x80) {
      this.buf[this.pos] = written;
      this.pos += 1 + written;
    } else {
      const vlen = varuintLen(written);
      this.buf.copyWithin(this.pos + vlen, this.pos + 1, this.pos + 1 + written);
      let v = written >>> 0;
      let at = this.pos;
      while (v >= 0x80) {
        this.buf[at++] = (v & 0x7f) | 0x80;
        v >>>= 7;
      }
      this.buf[at] = v;
      this.pos += vlen + written;
    }
  }

  vstrKnown(s: string, byteLen: number): void {
    this.varuint(byteLen);
    if (byteLen === 0) return;
    this.grow(byteLen);
    const { written } = textEncoder.encodeInto(s, this.buf.subarray(this.pos, this.pos + byteLen));
    this.pos += written;
  }

  optVstr(s: string | undefined | null): void {
    if (s !== undefined && s !== null) {
      this.u8(1);
      this.vstr(s);
    } else {
      this.u8(0);
    }
  }

  vstrs(items: readonly string[] | undefined): void {
    const arr = items ?? [];
    this.varuint(arr.length);
    for (let i = 0; i < arr.length; i++) this.vstr(arr[i]!);
  }

  finish(): Uint8Array {
    return this.buf.subarray(0, this.pos);
  }
}

class Reader {
  private readonly view: DataView;
  private pos = 0;

  constructor(private readonly buf: Uint8Array) {
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  get remaining(): number {
    return this.buf.byteLength - this.pos;
  }

  private ensure(n: number): void {
    if (this.pos + n > this.buf.byteLength) {
      throw new Error('truncated search reply');
    }
  }

  count(minBytesPerItem = 1): number {
    const n = this.varuint();
    if (n * minBytesPerItem > this.remaining) {
      throw new Error('truncated search reply');
    }
    return n;
  }

  u8(): number {
    this.ensure(1);
    return this.buf[this.pos++]!;
  }

  u16(): number {
    this.ensure(2);
    const v = this.view.getUint16(this.pos, false);
    this.pos += 2;
    return v;
  }

  u32(): number {
    this.ensure(4);
    const v = this.view.getUint32(this.pos, false);
    this.pos += 4;
    return v;
  }

  u64(): number {
    this.ensure(8);
    const v = this.view.getBigUint64(this.pos, false);
    this.pos += 8;
    return Number(v);
  }

  i64(): number {
    this.ensure(8);
    const v = this.view.getBigInt64(this.pos, false);
    this.pos += 8;
    return Number(v);
  }

  timestamp(): Date {
    this.ensure(8);
    const v = this.view.getBigInt64(this.pos, false);
    this.pos += 8;
    const ms = v >= 0n ? v / 1000n : (v - 999n) / 1000n;
    return new Date(Number(ms));
  }

  f32(): number {
    this.ensure(4);
    const v = this.view.getFloat32(this.pos, false);
    this.pos += 4;
    return v;
  }

  f64(): number {
    this.ensure(8);
    const v = this.view.getFloat64(this.pos, false);
    this.pos += 8;
    return v;
  }

  varuint(): number {
    let result = 0;
    let shift = 0;
    for (let i = 0; i < 5; i++) {
      const b = this.u8();
      result |= (b & 0x7f) << shift;
      if ((b & 0x80) === 0) return result >>> 0;
      shift += 7;
    }
    throw new Error('varuint overflow');
  }

  vbytes(): Uint8Array {
    const len = this.varuint();
    this.ensure(len);
    const out = this.buf.subarray(this.pos, this.pos + len);
    this.pos += len;
    return out;
  }

  vstr(): string {
    return textDecoder.decode(this.vbytes());
  }

  optVstr(): string | undefined {
    return this.u8() !== 0 ? this.vstr() : undefined;
  }
}

function encodeStrength(s: CollationStrength | undefined): number {
  switch (s) {
    case 'primary':
      return 1;
    case 'secondary':
      return 2;
    case 'tertiary':
      return 3;
    case 'quaternary':
      return 4;
    default:
      return 0;
  }
}

function decodeStrength(v: number): CollationStrength | undefined {
  switch (v) {
    case 1:
      return 'primary';
    case 2:
      return 'secondary';
    case 3:
      return 'tertiary';
    case 4:
      return 'quaternary';
    default:
      return undefined;
  }
}

function putFieldSpecs(w: Writer, fields: readonly FieldSpec[]): void {
  w.varuint(fields.length);
  for (const f of fields) {
    w.vstr(f.name);
    w.vstr(f.type);
    let flags = 0;
    if (f.required) flags |= 1 << 0;
    if (f.facet) flags |= 1 << 1;
    if (f.sort) flags |= 1 << 2;
    if (f.caseInsensitive) flags |= 1 << 3;
    if (f.reference !== undefined) flags |= 1 << 4;
    if (f.locale !== undefined) flags |= 1 << 5;
    if (f.collation !== undefined) flags |= 1 << 6;
    if (f.stem) flags |= 1 << 7;
    if (f.foldAccents) flags |= 1 << 8;
    if (f.fields && f.fields.length > 0) flags |= 1 << 9;
    w.u16(flags);
    if (f.reference !== undefined) w.vstr(f.reference);
    if (f.locale !== undefined) w.vstr(f.locale);
    if (f.collation !== undefined) {
      const s = encodeStrength(f.collation.strength);
      w.u8(s | (f.collation.numeric ? 0x80 : 0));
    }
    if (f.fields && f.fields.length > 0) putFieldSpecs(w, f.fields);
  }
}

function getFieldSpec(r: Reader): FieldSpec {
  const name = r.vstr();
  const type = r.vstr() as FieldSpec['type'];
  const flags = r.u16();
  const spec: FieldSpec = { name, type };
  if (flags & (1 << 0)) spec.required = true;
  if (flags & (1 << 1)) spec.facet = true;
  if (flags & (1 << 2)) spec.sort = true;
  if (flags & (1 << 3)) spec.caseInsensitive = true;
  if (flags & (1 << 4)) spec.reference = r.vstr();
  if (flags & (1 << 5)) spec.locale = r.vstr();
  if (flags & (1 << 6)) {
    const b = r.u8();
    const col: CollationSpec = {};
    const st = decodeStrength(b & 0x7f);
    if (st) col.strength = st;
    if (b & 0x80) col.numeric = true;
    spec.collation = col;
  }
  if (flags & (1 << 7)) spec.stem = true;
  if (flags & (1 << 8)) spec.foldAccents = true;
  if (flags & (1 << 9)) spec.fields = getFieldSpecs(r);
  return spec;
}

function getFieldSpecs(r: Reader): FieldSpec[] {
  const n = r.count(4);
  const out: FieldSpec[] = new Array(n);
  for (let i = 0; i < n; i++) {
    out[i] = getFieldSpec(r);
  }
  return out;
}

function getCollectionInfo(r: Reader): CollectionInfo {
  const name = r.vstr();
  const createdAt = r.timestamp();
  const fields = getFieldSpecs(r);
  const documents = r.u64();
  const segments = r.u32();
  const indexBytes = r.u64();
  const schemaVersion = r.u32();
  const reindexing = r.u8() !== 0;
  const unfitDocuments = r.u64();
  const unfitExample = r.optVstr();
  return {
    name,
    createdAt,
    fields,
    documents,
    segments,
    indexBytes,
    schemaVersion,
    reindexing,
    unfitDocuments,
    unfitExample,
  };
}

function putParam(w: Writer, p: SearchParam): void {
  if (p === null || p === undefined) {
    w.u8(0);
  } else if (typeof p === 'boolean') {
    w.u8(p ? 2 : 1);
  } else if (typeof p === 'bigint') {
    w.u8(3);
    w.i64(p);
  } else if (typeof p === 'number') {
    if (Number.isInteger(p) && Number.isSafeInteger(p)) {
      w.u8(3);
      w.i64(p);
    } else {
      w.u8(4);
      w.f64(p);
    }
  } else if (typeof p === 'string') {
    w.u8(5);
    w.vstr(p);
  } else if (p instanceof Date) {
    w.u8(5);
    w.vstr(p.toISOString());
  } else if (Array.isArray(p)) {
    w.u8(6);
    w.varuint(p.length);
    for (let i = 0; i < p.length; i++) putParam(w, p[i]!);
  } else {
    throw new Error(`unsupported search parameter type: ${typeof p}`);
  }
}

function putParams(w: Writer, params: readonly SearchParam[] | undefined): void {
  const arr = params ?? [];
  w.varuint(arr.length);
  for (let i = 0; i < arr.length; i++) putParam(w, arr[i]!);
}

function putSearchQuery(w: Writer, query: SearchQuery): void {
  const q = resolveQuery(query);
  let flags = 0;
  if (q.q !== undefined) flags |= 1 << 0;
  if (q.queryBy && q.queryBy.length > 0) flags |= 1 << 1;
  if (q.where !== undefined) flags |= 1 << 2;
  if (q.params && q.params.length > 0) flags |= 1 << 3;
  if (q.sort && q.sort.length > 0) flags |= 1 << 4;
  if (q.vector !== undefined) flags |= 1 << 5;
  if (q.include && q.include.length > 0) flags |= 1 << 6;
  if (q.exclude && q.exclude.length > 0) flags |= 1 << 7;
  if (q.join && q.join.length > 0) flags |= 1 << 8;
  if (q.facets && q.facets.length > 0) flags |= 1 << 9;
  if (q.limit !== undefined) flags |= 1 << 10;
  if (q.offset !== undefined) flags |= 1 << 11;
  if (q.link && q.link.length > 0) flags |= 1 << 12;
  if (q.snapshot !== undefined) flags |= 1 << 13;
  w.u16(flags);

  if (q.q !== undefined) w.vstr(q.q);
  if (q.queryBy && q.queryBy.length > 0) w.vstrs(q.queryBy);
  if (q.where !== undefined) w.vstr(q.where);
  if (q.params && q.params.length > 0) putParams(w, q.params);
  if (q.sort && q.sort.length > 0) w.vstrs(q.sort);
  if (q.vector !== undefined) {
    w.vstr(q.vector.field);
    const vals = q.vector.values;
    w.varuint(vals.length);
    for (let i = 0; i < vals.length; i++) w.f32le(vals[i]!);
  }
  if (q.include && q.include.length > 0) {
    w.varuint(q.include.length);
    for (const inc of q.include) {
      if (typeof inc === 'string') {
        w.u8(0);
        w.vstr(inc);
      } else {
        w.u8(1);
        w.vstr(inc.field);
        w.optVstr(inc.where);
        w.vstrs(inc.fields);
      }
    }
  }
  if (q.exclude && q.exclude.length > 0) w.vstrs(q.exclude);
  if (q.join && q.join.length > 0) {
    w.varuint(q.join.length);
    for (const j of q.join) {
      if (typeof j === 'string') {
        w.vstr(j);
        w.optVstr(undefined);
        w.vstrs(undefined);
      } else {
        w.vstr(j.collection);
        w.optVstr(j.where);
        w.vstrs(j.fields);
      }
    }
  }
  if (q.facets && q.facets.length > 0) {
    w.varuint(q.facets.length);
    for (const raw of q.facets as readonly (string | FacetSpec)[]) {
      const f: FacetSpec = typeof raw === 'string' ? { field: raw } : raw;
      w.vstr(f.field);
      let ff = 0;
      if (f.collection !== undefined) ff |= 1 << 0;
      if (f.selected && f.selected.length > 0) ff |= 1 << 1;
      if (f.limit !== undefined) ff |= 1 << 2;
      if (f.prefix !== undefined) ff |= 1 << 3;
      if (f.returnParent) ff |= 1 << 4;
      w.u8(ff);
      if (f.collection !== undefined) w.vstr(f.collection);
      if (f.selected && f.selected.length > 0) putParams(w, f.selected);
      if (f.limit !== undefined) w.varuint(f.limit);
      if (f.prefix !== undefined) w.vstr(f.prefix);
    }
  }
  if (q.limit !== undefined) w.varuint(q.limit);
  if (q.offset !== undefined) w.varuint(q.offset);
  if (q.link && q.link.length > 0) {
    w.varuint(q.link.length);
    for (const l of q.link) {
      w.vstr(l.catalog);
      w.vstr(l.collection);
      w.vstr(l.from);
      w.optVstr(l.to);
      w.optVstr(l.as);
      w.optVstr(l.where);
      w.vstrs(l.fields);
    }
  }
  if (q.snapshot !== undefined) w.vstr(q.snapshot);
}

function getSearchResult<T = Record<string, unknown>>(r: Reader): SearchResult<T> {
  const found = r.u64();
  const searchTimeMs = r.u64();
  const nhits = r.count(2);
  const hits: SearchHit<T>[] = new Array(nhits);
  for (let i = 0; i < nhits; i++) {
    const rawDoc = r.vbytes();
    const document = JSON.parse(textDecoder.decode(rawDoc)) as T;
    const hflags = r.u8();
    const hit: SearchHit<T> = { document };
    if (hflags & (1 << 0)) hit.score = r.f32();
    if (hflags & (1 << 1)) hit.vectorDistance = r.f32();
    if (hflags & (1 << 2)) {
      const ng = r.count(9);
      const geo: Record<string, number> = {};
      for (let j = 0; j < ng; j++) {
        geo[r.vstr()] = r.f64();
      }
      hit.geoDistanceMeters = geo;
    }
    hits[i] = hit;
  }
  const nfacets = r.count(3);
  const facets: Record<string, FacetResult> = {};
  for (let i = 0; i < nfacets; i++) {
    const key = r.vstr();
    const ncounts = r.count(11);
    const counts: FacetCount[] = new Array(ncounts);
    for (let j = 0; j < ncounts; j++) {
      const tag = r.u8();
      let value: string | number | boolean;
      if (tag === 0) value = r.vstr();
      else if (tag === 1) value = r.i64();
      else if (tag === 2) value = r.f64();
      else if (tag === 3) value = r.u8() !== 0;
      else throw new Error(`unknown facet value tag ${tag}`);
      const count = r.u64();
      const cflags = r.u8();
      const item: FacetCount = { value, count };
      if (cflags & (1 << 0)) item.selected = true;
      if (cflags & (1 << 1)) {
        item.parent = JSON.parse(textDecoder.decode(r.vbytes()));
      }
      counts[j] = item;
    }
    let stats: FacetStats | undefined;
    if (r.u8() !== 0) {
      stats = { min: r.f64(), max: r.f64(), sum: r.f64(), avg: r.f64() };
    }
    facets[key] = stats ? { counts, stats } : { counts };
  }
  return { found, searchTimeMs, hits, facets };
}

// --- Op Encoders ---

export function encodeListCollections(catalog: string): Uint8Array {
  const w = new Writer(64);
  w.u8(OP_LIST_COLLECTIONS);
  w.vstr(catalog);
  return w.finish();
}

export function encodeGetCollection(catalog: string, name: string): Uint8Array {
  const w = new Writer(96);
  w.u8(OP_GET_COLLECTION);
  w.vstr(catalog);
  w.vstr(name);
  return w.finish();
}

export function encodeEnsureCollection(catalog: string, name: string, spec: CollectionSpec): Uint8Array {
  const w = new Writer(256);
  w.u8(OP_ENSURE_COLLECTION);
  w.vstr(catalog);
  w.vstr(name);
  putFieldSpecs(w, spec.fields);
  return w.finish();
}

export function encodeDeleteCollection(catalog: string, name: string): Uint8Array {
  const w = new Writer(96);
  w.u8(OP_DELETE_COLLECTION);
  w.vstr(catalog);
  w.vstr(name);
  return w.finish();
}

export function encodeGetDoc(catalog: string, collection: string, id: string): Uint8Array {
  const w = new Writer(128);
  w.u8(OP_GET_DOC);
  w.vstr(catalog);
  w.vstr(collection);
  w.vstr(id);
  return w.finish();
}

export function encodeUpsertDoc(catalog: string, collection: string, doc: Uint8Array | string | object): Uint8Array {
  const catLen = utf8ByteLength(catalog);
  const colLen = utf8ByteLength(collection);
  if (doc instanceof Uint8Array) {
    const w = new Writer(
      1 + varuintLen(catLen) + catLen + varuintLen(colLen) + colLen + varuintLen(doc.byteLength) + doc.byteLength,
    );
    w.u8(OP_UPSERT_DOC);
    w.vstrKnown(catalog, catLen);
    w.vstrKnown(collection, colLen);
    w.vbytes(doc);
    return w.finish();
  }
  const s = typeof doc === 'string' ? doc : JSON.stringify(doc);
  const docLen = utf8ByteLength(s);
  const w = new Writer(1 + varuintLen(catLen) + catLen + varuintLen(colLen) + colLen + varuintLen(docLen) + docLen);
  w.u8(OP_UPSERT_DOC);
  w.vstrKnown(catalog, catLen);
  w.vstrKnown(collection, colLen);
  w.vstrKnown(s, docLen);
  return w.finish();
}

export function encodePatchDoc(
  catalog: string,
  collection: string,
  id: string,
  patch: Uint8Array | string | object,
): Uint8Array {
  const catLen = utf8ByteLength(catalog);
  const colLen = utf8ByteLength(collection);
  const idLen = utf8ByteLength(id);
  const headLen = 1 + varuintLen(catLen) + catLen + varuintLen(colLen) + colLen + varuintLen(idLen) + idLen;
  if (patch instanceof Uint8Array) {
    const w = new Writer(headLen + varuintLen(patch.byteLength) + patch.byteLength);
    w.u8(OP_PATCH_DOC);
    w.vstrKnown(catalog, catLen);
    w.vstrKnown(collection, colLen);
    w.vstrKnown(id, idLen);
    w.vbytes(patch);
    return w.finish();
  }
  const s = typeof patch === 'string' ? patch : JSON.stringify(patch);
  const patchLen = utf8ByteLength(s);
  const w = new Writer(headLen + varuintLen(patchLen) + patchLen);
  w.u8(OP_PATCH_DOC);
  w.vstrKnown(catalog, catLen);
  w.vstrKnown(collection, colLen);
  w.vstrKnown(id, idLen);
  w.vstrKnown(s, patchLen);
  return w.finish();
}

export function encodeDeleteDoc(catalog: string, collection: string, id: string): Uint8Array {
  const w = new Writer(128);
  w.u8(OP_DELETE_DOC);
  w.vstr(catalog);
  w.vstr(collection);
  w.vstr(id);
  return w.finish();
}

export function encodeDeleteWhere(
  catalog: string,
  collection: string,
  request: { where?: string | Bound; params?: readonly SearchParam[]; q?: string; queryBy?: readonly string[] },
): Uint8Array {
  const opts = resolveQuery(request);
  const w = new Writer(128);
  w.u8(OP_DELETE_WHERE);
  w.vstr(catalog);
  w.vstr(collection);
  w.optVstr(opts.where);
  putParams(w, opts.params);
  w.optVstr(opts.q);
  w.vstrs(opts.queryBy);
  return w.finish();
}

export function encodeImportDocs(
  catalog: string,
  collection: string,
  docs: readonly (Uint8Array | string | object)[],
  start = 0,
  end = docs.length,
  knownLengths?: readonly number[] | Int32Array,
): Uint8Array {
  const count = Math.max(0, end - start);
  const catLen = utf8ByteLength(catalog);
  const colLen = utf8ByteLength(collection);
  let total = 1 + varuintLen(catLen) + catLen + varuintLen(colLen) + colLen + varuintLen(count);
  if (knownLengths) {
    for (let i = start; i < end; i++) {
      const bl = knownLengths[i]!;
      total += varuintLen(bl) + bl;
    }
    const w = new Writer(total);
    w.u8(OP_IMPORT_DOCS);
    w.vstrKnown(catalog, catLen);
    w.vstrKnown(collection, colLen);
    w.varuint(count);
    for (let i = start; i < end; i++) {
      const d = docs[i]!;
      if (d instanceof Uint8Array) {
        w.vbytes(d);
      } else {
        w.vstrKnown(d as string, knownLengths[i]!);
      }
    }
    return w.finish();
  }
  const items: (Uint8Array | string)[] = new Array(count);
  const lens = new Int32Array(count);
  for (let i = 0; i < count; i++) {
    const d = docs[start + i]!;
    let item: Uint8Array | string;
    let bl: number;
    if (d instanceof Uint8Array) {
      item = d;
      bl = d.byteLength;
    } else if (typeof d === 'string') {
      item = d;
      bl = utf8ByteLength(d);
    } else {
      item = JSON.stringify(d);
      bl = utf8ByteLength(item);
    }
    items[i] = item;
    lens[i] = bl;
    total += varuintLen(bl) + bl;
  }
  const w = new Writer(total);
  w.u8(OP_IMPORT_DOCS);
  w.vstrKnown(catalog, catLen);
  w.vstrKnown(collection, colLen);
  w.varuint(count);
  for (let i = 0; i < count; i++) {
    const item = items[i]!;
    if (item instanceof Uint8Array) {
      w.vbytes(item);
    } else {
      w.vstrKnown(item, lens[i]!);
    }
  }
  return w.finish();
}

export function encodeSearch(catalog: string, collection: string, query: SearchQuery): Uint8Array {
  const w = new Writer(256);
  w.u8(OP_SEARCH);
  w.vstr(catalog);
  w.vstr(collection);
  putSearchQuery(w, query);
  return w.finish();
}

export function encodeMultiSearch(searches: readonly MultiSearchItem[]): Uint8Array {
  const w = new Writer(512);
  w.u8(OP_MULTI_SEARCH);
  w.varuint(searches.length);
  for (const item of searches) {
    w.optVstr(item.namespace);
    w.vstr(item.catalog);
    w.vstr(item.collection);
    putSearchQuery(w, item);
  }
  return w.finish();
}

export function encodeDiffSchema(catalog: string, name: string, spec: CollectionSpec): Uint8Array {
  const w = new Writer(256);
  w.u8(OP_DIFF_SCHEMA);
  w.vstr(catalog);
  w.vstr(name);
  putFieldSpecs(w, spec.fields);
  return w.finish();
}

export function encodeCreateSnapshot(catalog: string): Uint8Array {
  const w = new Writer(64);
  w.u8(OP_CREATE_SNAPSHOT);
  w.vstr(catalog);
  return w.finish();
}

export function encodeCloseSnapshot(catalog: string, snapshot: string): Uint8Array {
  const w = new Writer(128);
  w.u8(OP_CLOSE_SNAPSHOT);
  w.vstr(catalog);
  w.vstr(snapshot);
  return w.finish();
}

// --- Reply Decoder ---

export type DecodedSearchReply =
  | { kind: 'error'; error: SearchWireError }
  | { kind: 'collections'; collections: CollectionInfo[] }
  | { kind: 'collection'; collection: CollectionInfo }
  | { kind: 'ensured'; applied: AppliedCollection }
  | { kind: 'deleted'; deleted: boolean }
  | { kind: 'doc'; found: boolean; raw: Uint8Array }
  | { kind: 'deleted_count'; numDeleted: number }
  | { kind: 'import_result'; results: ImportItemResult[] }
  | { kind: 'search_result'; result: SearchResult<any> }
  | { kind: 'multi_search_result'; results: ({ ok: true; result: SearchResult<any> } | { ok: false; error: SearchWireError })[] }
  | { kind: 'schemaDiff'; diff: SchemaDiff }
  | { kind: 'snapshot'; id: string; idleTimeoutMs: number };

export function decodeSearchReply(buf: Uint8Array): DecodedSearchReply {
  const r = new Reader(buf);
  const tag = r.u8();
  switch (tag) {
    case REPLY_ERROR:
      return { kind: 'error', error: { code: r.u8(), message: r.vstr() } };
    case REPLY_COLLECTIONS: {
      const n = r.count(20);
      const collections: CollectionInfo[] = new Array(n);
      for (let i = 0; i < n; i++) collections[i] = getCollectionInfo(r);
      return { kind: 'collections', collections };
    }
    case REPLY_COLLECTION:
      return { kind: 'collection', collection: getCollectionInfo(r) };
    case REPLY_ENSURED: {
      const code = r.u8();
      const applied: ResourceApplied = code === 0 ? 'created' : code === 1 ? 'updated' : 'unchanged';
      const collection = getCollectionInfo(r);
      return { kind: 'ensured', applied: { applied, collection } };
    }
    case REPLY_DELETED:
      return { kind: 'deleted', deleted: r.u8() !== 0 };
    case REPLY_DOC: {
      const found = r.u8() !== 0;
      // Copy out of `buf` so caller-held `Uint8Array` never aliases `FrameReader`'s socket buffer.
      const raw = found ? r.vbytes().slice() : new Uint8Array(0);
      return { kind: 'doc', found, raw };
    }
    case REPLY_DELETED_COUNT:
      return { kind: 'deleted_count', numDeleted: r.u64() };
    case REPLY_IMPORT_RESULT: {
      const n = r.count(2);
      const results: ImportItemResult[] = new Array(n);
      for (let i = 0; i < n; i++) {
        const ok = r.u8() !== 0;
        const id = r.vstr();
        const error = ok ? undefined : r.vstr();
        results[i] = ok ? { ok: true, id } : { ok: false, id, error };
      }
      return { kind: 'import_result', results };
    }
    case REPLY_SEARCH_RESULT:
      return { kind: 'search_result', result: getSearchResult(r) };
    case REPLY_MULTI_SEARCH_RESULT: {
      const n = r.count(3);
      const results: ({ ok: true; result: SearchResult<any> } | { ok: false; error: SearchWireError })[] = new Array(n);
      for (let i = 0; i < n; i++) {
        if (r.u8() !== 0) {
          results[i] = { ok: true, result: getSearchResult(r) };
        } else {
          results[i] = { ok: false, error: { code: r.u8(), message: r.vstr() } };
        }
      }
      return { kind: 'multi_search_result', results };
    }
    case REPLY_SCHEMA_DIFF: {
      const flags = r.u8();
      const exists = (flags & (1 << 0)) !== 0;
      const inSync = (flags & (1 << 1)) !== 0;
      const reindexRequired = (flags & (1 << 2)) !== 0;
      const schemaVersion = r.u32();
      const added = getFieldSpecs(r);
      const removed = getFieldSpecs(r);
      const nChanged = r.count(8);
      const changed: FieldChange[] = new Array(nChanged);
      for (let i = 0; i < nChanged; i++) {
        const name = r.vstr();
        const before = getFieldSpec(r);
        const after = getFieldSpec(r);
        changed[i] = { name, before, after };
      }
      const nUnchanged = r.count(1);
      const unchanged: string[] = new Array(nUnchanged);
      for (let i = 0; i < nUnchanged; i++) unchanged[i] = r.vstr();
      return {
        kind: 'schemaDiff',
        diff: { exists, inSync, schemaVersion, added, removed, changed, unchanged, reindexRequired },
      };
    }
    case REPLY_SNAPSHOT:
      return { kind: 'snapshot', id: r.vstr(), idleTimeoutMs: r.u32() };
    default:
      throw new Error(`unknown search reply tag ${tag}`);
  }
}
