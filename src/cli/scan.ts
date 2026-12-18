// Finds ldp `sql(...)` calls in TypeScript sources and `.sql` query files for
// `ldp-bun types`. A small dependency-free tokenizer (strings, templates,
// regex literals, comments) is enough: only calls on an `sql` imported from
// ldp (or a local re-export) with static string arguments are collected.

import { existsSync, readdirSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { join, relative, sep } from 'node:path';
import { resolvePath } from './config.ts';

export interface Diagnostic {
  file: string;
  line: number;
  col: number;
  message: string;
}

export interface ExtractedInlineQuery {
  database: string;
  rawSql: string;
  file: string;
  line: number;
  col: number;
}

export interface ExtractedSqlFile {
  database: string;
  rawSql: string;
  file: string;
  /** Path relative to the project base directory (POSIX separators). */
  relPath: string;
  /** Ambient module pattern, such as `*\/queries/x.sql` (the `.sql` file module declared). */
  modulePattern: string;
}

// --- Tokenizer ---------------------------------------------------------------

type TokKind = 'ident' | 'str' | 'template' | 'templateExpr' | 'punct' | 'other';

interface Token {
  kind: TokKind;
  text: string;
  /** Unescaped value of a string or expression-free template literal. */
  value?: string;
  offset: number;
}

const isHex = (s: string) => /^[0-9a-fA-F]+$/.test(s);

/** Resolve JS string escapes (the cooked value TypeScript sees). */
export function unescapeJsString(raw: string): string {
  let out = '';
  let i = 0;
  const n = raw.length;
  while (i < n) {
    const ch = raw[i]!;
    if (ch !== '\\' || i + 1 >= n) {
      out += ch;
      i++;
      continue;
    }
    i++;
    const e = raw[i]!;
    switch (e) {
      case 'n':
        out += '\n';
        break;
      case 'r':
        out += '\r';
        break;
      case 't':
        out += '\t';
        break;
      case 'b':
        out += '\b';
        break;
      case 'f':
        out += '\f';
        break;
      case 'v':
        out += '\v';
        break;
      case '0':
        out += '\0';
        break;
      case '\n':
        break;
      case '\r':
        if (raw[i + 1] === '\n') i++;
        break;
      case 'x': {
        const hex = raw.slice(i + 1, i + 3);
        if (hex.length === 2 && isHex(hex)) {
          out += String.fromCharCode(parseInt(hex, 16));
          i += 2;
        } else {
          out += 'x';
        }
        break;
      }
      case 'u': {
        if (raw[i + 1] === '{') {
          const close = raw.indexOf('}', i + 2);
          const hex = close >= 0 ? raw.slice(i + 2, close) : '';
          const cp = isHex(hex) ? parseInt(hex, 16) : NaN;
          if (close >= 0 && cp <= 0x10ffff) {
            out += String.fromCodePoint(cp);
            i = close;
          } else {
            out += 'u';
          }
        } else {
          const hex = raw.slice(i + 1, i + 5);
          if (hex.length === 4 && isHex(hex)) {
            out += String.fromCharCode(parseInt(hex, 16));
            i += 4;
          } else {
            out += 'u';
          }
        }
        break;
      }
      default:
        out += e;
    }
    i++;
  }
  return out;
}

const isIdentStart = (c: string | undefined) =>
  c !== undefined && ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c === '_' || c === '$');
const isDigit = (c: string | undefined) => c !== undefined && c >= '0' && c <= '9';
const isIdentCont = (c: string | undefined) => isIdentStart(c) || isDigit(c);
const isAlpha = (c: string | undefined) => c !== undefined && ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'));
const isAlnum = (c: string | undefined) => isAlpha(c) || isDigit(c);
const isSpace = (c: string) => c === ' ' || c === '\t' || c === '\n' || c === '\r' || c === '\f';

const REGEX_KEYWORDS = new Set([
  'return',
  'case',
  'throw',
  'in',
  'of',
  'typeof',
  'void',
  'delete',
  'await',
  'yield',
  'else',
  'do',
  'new',
  'export',
  'default',
]);
const REGEX_AFTER_PUNCT = new Set(['(', '{', '[', ',', ';', '=', ':', '?', '!', '&', '|', '=>', '+', '-', '*', '%', '^', '~']);
const PUNCT = new Set([
  '.', '(', ')', ',', '=', '{', '}', ';', '*', ':', '?', '[', ']', '<', '>', '+', '-', '/', '!', '&', '|', '%', '^', '~',
]);

function canStartRegex(prev: Token | undefined): boolean {
  if (!prev) return true;
  if (prev.kind === 'punct') return REGEX_AFTER_PUNCT.has(prev.text);
  if (prev.kind === 'ident') return REGEX_KEYWORDS.has(prev.text);
  return false;
}

/** End index (after flags) of a regex literal starting at `src[start] === '/'`. */
function scanRegexLiteral(src: string, start: number): number | undefined {
  const n = src.length;
  let j = start + 1;
  let inClass = false;
  while (j < n) {
    const c = src[j]!;
    if (c === '\n' || c === '\r') return undefined;
    if (c === '\\' && j + 1 < n) {
      if (src[j + 1] === '\n' || src[j + 1] === '\r') return undefined;
      j += 2;
      continue;
    }
    if (c === '[') {
      inClass = true;
    } else if (c === ']') {
      inClass = false;
    } else if (c === '/' && !inClass) {
      j++;
      while (j < n && isAlpha(src[j])) j++;
      return j;
    }
    j++;
  }
  return undefined;
}

/** Scan a template literal from its opening backtick: [end, hasExpression]. */
function scanTemplateLiteral(src: string, start: number): [number, boolean] {
  const n = src.length;
  let i = start + 1;
  let hasExpr = false;
  while (i < n) {
    const ch = src[i]!;
    if (ch === '\\' && i + 1 < n) {
      i += 2;
      continue;
    }
    if (ch === '$' && src[i + 1] === '{') {
      hasExpr = true;
      i += 2;
      let depth = 1;
      let canRegex = true;
      while (i < n && depth > 0) {
        const ec = src[i]!;
        if (isSpace(ec)) {
          i++;
          continue;
        }
        if (ec === '/' && src[i + 1] === '/') {
          i += 2;
          while (i < n && src[i] !== '\n') i++;
          continue;
        }
        if (ec === '/' && src[i + 1] === '*') {
          i += 2;
          while (i + 1 < n && !(src[i] === '*' && src[i + 1] === '/')) i++;
          i = Math.min(i + 2, n);
          continue;
        }
        if (ec === '/' && canRegex) {
          const end = scanRegexLiteral(src, i);
          if (end !== undefined) {
            i = end;
            canRegex = false;
            continue;
          }
        }
        if (ec === "'" || ec === '"') {
          i++;
          while (i < n) {
            if (src[i] === '\\' && i + 1 < n) {
              i += 2;
              continue;
            }
            if (src[i] === ec) {
              i++;
              break;
            }
            i++;
          }
          canRegex = false;
          continue;
        }
        if (ec === '`') {
          i = scanTemplateLiteral(src, i)[0];
          canRegex = false;
          continue;
        }
        if (isIdentStart(ec)) {
          const ws = i;
          i++;
          while (i < n && isIdentCont(src[i])) i++;
          canRegex = REGEX_KEYWORDS.has(src.slice(ws, i));
          continue;
        }
        if (isDigit(ec)) {
          i++;
          while (i < n && (isAlnum(src[i]) || src[i] === '_' || src[i] === '.')) i++;
          canRegex = false;
          continue;
        }
        if (ec === '=' && src[i + 1] === '>') {
          i += 2;
          canRegex = true;
          continue;
        }
        if (ec === '{') {
          depth++;
          canRegex = true;
        } else if (ec === '}') {
          depth--;
          canRegex = false;
        } else {
          canRegex = REGEX_AFTER_PUNCT.has(ec) && ec !== '{';
        }
        i++;
      }
      continue;
    }
    if (ch === '`') {
      i++;
      break;
    }
    i++;
  }
  return [Math.min(i, n), hasExpr];
}

function tokenize(src: string): Token[] {
  const tokens: Token[] = [];
  const n = src.length;
  let i = 0;
  while (i < n) {
    const c = src[i]!;
    if (isSpace(c)) {
      i++;
      continue;
    }
    if (c === '/' && src[i + 1] === '/') {
      i += 2;
      while (i < n && src[i] !== '\n') i++;
      continue;
    }
    if (c === '/' && src[i + 1] === '*') {
      i += 2;
      while (i + 1 < n && !(src[i] === '*' && src[i + 1] === '/')) i++;
      i = Math.min(i + 2, n);
      continue;
    }
    if (c === '/' && canStartRegex(tokens[tokens.length - 1])) {
      const end = scanRegexLiteral(src, i);
      if (end !== undefined) {
        tokens.push({ kind: 'other', text: src.slice(i, end), offset: i });
        i = end;
        continue;
      }
    }
    if (c === "'" || c === '"') {
      const start = i;
      i++;
      while (i < n) {
        if (src[i] === '\\' && i + 1 < n) {
          i += 2;
          continue;
        }
        if (src[i] === c) {
          i++;
          break;
        }
        i++;
      }
      const end = Math.min(i, n);
      const innerEnd = end > start + 1 && src[end - 1] === c ? end - 1 : end;
      tokens.push({
        kind: 'str',
        text: src.slice(start, end),
        value: unescapeJsString(src.slice(start + 1, innerEnd)),
        offset: start,
      });
      continue;
    }
    if (c === '`') {
      const start = i;
      const [end, hasExpr] = scanTemplateLiteral(src, start);
      i = end;
      if (!hasExpr) {
        const innerEnd = end > start + 1 && src[end - 1] === '`' ? end - 1 : end;
        const normalized = src.slice(start + 1, innerEnd).replaceAll('\r\n', '\n').replaceAll('\r', '\n');
        tokens.push({ kind: 'template', text: src.slice(start, end), value: unescapeJsString(normalized), offset: start });
      } else {
        tokens.push({ kind: 'templateExpr', text: src.slice(start, end), offset: start });
      }
      continue;
    }
    if (isIdentStart(c)) {
      const start = i;
      i++;
      while (i < n && isIdentCont(src[i])) i++;
      tokens.push({ kind: 'ident', text: src.slice(start, i), offset: start });
      continue;
    }
    if (isDigit(c)) {
      const start = i;
      i++;
      while (i < n && (isAlnum(src[i]) || src[i] === '_' || src[i] === '.')) i++;
      tokens.push({ kind: 'other', text: src.slice(start, i), offset: start });
      continue;
    }
    if (c === '=' && src[i + 1] === '>') {
      tokens.push({ kind: 'punct', text: '=>', offset: i });
      i += 2;
      continue;
    }
    if (PUNCT.has(c)) {
      tokens.push({ kind: 'punct', text: c, offset: i });
    }
    i++;
  }
  return tokens;
}

/** 1-based line and UTF-8 byte column of a string offset. */
function offsetToLineCol(src: string, offset: number): [number, number] {
  const clamped = Math.min(offset, src.length);
  const lastNl = src.lastIndexOf('\n', clamped - 1);
  let line = 1;
  for (let i = src.indexOf('\n'); i >= 0 && i < clamped; i = src.indexOf('\n', i + 1)) line++;
  const col = Buffer.byteLength(src.slice(lastNl + 1, clamped)) + 1;
  return [line, col];
}

// --- `sql` import detection ----------------------------------------------------

const LDP_PACKAGES = new Set(['ldp-bun', 'ldp-bun/browser', 'ldp-bun/http', 'ldp', 'ldp/bun', 'ldp/browser', 'ldp/http']);
const THIRD_PARTY_SQL = new Set([
  'bun',
  'postgres',
  'pg',
  'drizzle-orm',
  'kysely',
  'slonik',
  'squid',
  'sql-template-strings',
  'sql-template-tag',
  '@vercel/postgres',
  '@neondatabase/serverless',
  '@planetscale/database',
  '@libsql/client',
  'mysql2',
  'better-sqlite3',
]);

function isLdpPackage(spec: string, moduleName: string): boolean {
  return spec === moduleName || LDP_PACKAGES.has(spec) || spec.startsWith(`${moduleName}/`);
}

function isLdpSqlImportSource(spec: string, moduleName: string): boolean {
  if (isLdpPackage(spec, moduleName)) return true;
  // Reject third-party SQL libraries that also export `sql`, but allow local /
  // workspace re-exports (`./db.ts`, `@/lib/db`).
  let pkg: string;
  if (spec.startsWith('@')) {
    const parts = spec.split('/');
    pkg = parts.length >= 2 ? `${parts[0]}/${parts[1]}` : spec;
  } else {
    pkg = spec.split('/')[0] ?? spec;
  }
  return !THIRD_PARTY_SQL.has(pkg);
}

interface SqlImports {
  /** Local names bound to ldp's `sql` (`sql`, or `q` from `import { sql as q }`). */
  fns: Set<string>;
  /** Namespace imports (`import * as ldp from 'ldp-bun'` → `ldp.sql(...)`). */
  namespaces: Set<string>;
}

const is = (t: Token | undefined, kind: TokKind, text?: string) =>
  t !== undefined && t.kind === kind && (text === undefined || t.text === text);

function collectSqlImports(tokens: Token[], moduleName: string): SqlImports {
  const imports: SqlImports = { fns: new Set(), namespaces: new Set() };
  const len = tokens.length;
  let i = 0;
  while (i < len) {
    const t = tokens[i]!;
    if (!is(t, 'ident', 'import')) {
      i++;
      continue;
    }
    if (i > 0 && is(tokens[i - 1], 'punct', '.')) {
      i++;
      continue;
    }
    let j = i + 1;
    if (j >= len) break;
    // `import(...)`, `import.meta`, side-effect `import '...'`
    const tj = tokens[j]!;
    if (tj.kind === 'str' || tj.kind === 'template' || (tj.kind === 'punct' && (tj.text === '(' || tj.text === '.'))) {
      i = j + 1;
      continue;
    }
    // type-only `import type ...` (but not `import type from '...'`)
    if (is(tj, 'ident', 'type') && tokens[j + 1] !== undefined && !is(tokens[j + 1], 'ident', 'from')) {
      i = j + 1;
      continue;
    }
    // `import Default, { sql } from '...'`; a default-only import cannot bind ldp's named `sql`
    if (tokens[j]!.kind === 'ident') {
      if (is(tokens[j + 1], 'punct', ',')) {
        j += 2;
      } else {
        i = j + 1;
        continue;
      }
    }
    if (j >= len) break;

    if (is(tokens[j], 'punct', '*')) {
      const spec = tokens[j + 4]?.value;
      if (
        j + 4 < len &&
        is(tokens[j + 1], 'ident', 'as') &&
        is(tokens[j + 2], 'ident') &&
        is(tokens[j + 3], 'ident', 'from') &&
        is(tokens[j + 4], 'str') &&
        spec !== undefined &&
        isLdpPackage(spec, moduleName)
      ) {
        imports.namespaces.add(tokens[j + 2]!.text);
        i = j + 5;
        continue;
      }
      i = j + 1;
      continue;
    }

    if (is(tokens[j], 'punct', '{')) {
      let k = j + 1;
      const pending: string[] = [];
      while (k < len) {
        const tk = tokens[k]!;
        if (is(tk, 'punct', '}')) break;
        if (is(tk, 'punct', ',')) {
          k++;
          continue;
        }
        // inline type-only specifiers: `type Client`, `type sql as S`
        const next = tokens[k + 1];
        if (is(tk, 'ident', 'type') && next && ((next.kind === 'ident' && next.text !== 'as') || next.kind === 'str')) {
          k += 2;
          if (is(tokens[k], 'ident', 'as')) k += 2;
          continue;
        }
        const exported = tk.kind === 'ident' ? tk.text : tk.kind === 'str' ? tk.value : undefined;
        if (exported !== undefined) {
          let local = exported;
          k++;
          if (is(tokens[k], 'ident', 'as') && is(tokens[k + 1], 'ident')) {
            local = tokens[k + 1]!.text;
            k += 2;
          }
          if (exported === 'sql') pending.push(local);
        } else {
          k++;
        }
      }
      const spec = tokens[k + 2]?.value;
      if (
        is(tokens[k], 'punct', '}') &&
        k + 2 < len &&
        is(tokens[k + 1], 'ident', 'from') &&
        is(tokens[k + 2], 'str') &&
        spec !== undefined
      ) {
        if (isLdpSqlImportSource(spec, moduleName)) for (const p of pending) imports.fns.add(p);
        i = k + 3;
        continue;
      }
      i = k + 1;
      continue;
    }
    i = j + 1;
  }
  return imports;
}

// --- `sql(...)` call extraction ----------------------------------------------

const DECLARATION_PREFIX = new Set([
  'function',
  'class',
  'interface',
  'type',
  'new',
  'import',
  'export',
  'as',
  'public',
  'private',
  'protected',
  'static',
  'abstract',
  'override',
  'declare',
  'get',
  'set',
]);

function isDeclarationPrefix(prev: Token | undefined): boolean {
  if (!prev) return false;
  if (is(prev, 'punct', '.')) return true;
  return prev.kind === 'ident' && DECLARATION_PREFIX.has(prev.text);
}

/** Split call arguments at depth 0: [args, index of the closing paren]. */
function parseCallArgs(tokens: Token[], openParen: number): [Token[][], number] | undefined {
  const args: Token[][] = [];
  let i = openParen + 1;
  let argStart = i;
  let depth = 0;
  while (i < tokens.length) {
    const t = tokens[i]!;
    if (t.kind === 'punct') {
      switch (t.text) {
        case '(':
        case '[':
        case '{':
          depth++;
          break;
        case ')':
          if (depth === 0) {
            if (argStart < i) args.push(tokens.slice(argStart, i));
            return [args, i];
          }
          depth--;
          break;
        case ']':
        case '}':
          depth = Math.max(0, depth - 1);
          break;
        case ',':
          if (depth === 0) {
            args.push(tokens.slice(argStart, i));
            argStart = i + 1;
          }
          break;
      }
    }
    i++;
  }
  return undefined;
}

function looksLikeTsParamDecl(arg: Token[]): boolean {
  let idx = 0;
  if (arg.length >= 3 && is(arg[0], 'punct', '.') && is(arg[1], 'punct', '.') && is(arg[2], 'punct', '.')) idx = 3;
  if (!is(arg[idx], 'ident')) return false;
  if (is(arg[idx + 1], 'punct', ':')) return true;
  return is(arg[idx + 1], 'punct', '?') && is(arg[idx + 2], 'punct', ':');
}

type StaticStrArg =
  | { kind: 'static'; value: string; offset: number }
  | { kind: 'templateExpr'; offset: number }
  | { kind: 'nonLiteral'; offset: number };

function extractStaticStr(arg: Token[], fallbackOffset: number): StaticStrArg {
  if (arg.length === 1) {
    const tok = arg[0]!;
    if ((tok.kind === 'str' || tok.kind === 'template') && tok.value !== undefined) {
      return { kind: 'static', value: tok.value, offset: tok.offset };
    }
    if (tok.kind === 'templateExpr') return { kind: 'templateExpr', offset: tok.offset };
    if (tok.kind !== 'str' && tok.kind !== 'template') return { kind: 'nonLiteral', offset: tok.offset };
  }
  return { kind: 'nonLiteral', offset: arg[0]?.offset ?? fallbackOffset };
}

const MSG_INTERPOLATION =
  'sql() does not allow ${...} interpolations; use $1, $2 query parameters (or client.sql() for dynamic SQL)';

/** Collect `sql(...)` queries and diagnostics from one TypeScript source file. */
export function scanSourceFile(
  filePath: string,
  src: string,
  defaultDb: string | undefined,
  moduleName: string,
): { found: ExtractedInlineQuery[]; diagnostics: Diagnostic[] } {
  const tokens = tokenize(src);
  const imports = collectSqlImports(tokens, moduleName);
  const found: ExtractedInlineQuery[] = [];
  const diagnostics: Diagnostic[] = [];
  if (imports.fns.size === 0 && imports.namespaces.size === 0) return { found, diagnostics };

  const diag = (offset: number, message: string) => {
    const [line, col] = offsetToLineCol(src, offset);
    diagnostics.push({ file: filePath, line, col, message });
  };
  const push = (database: string, rawSql: string, offset: number) => {
    const [line, col] = offsetToLineCol(src, offset);
    found.push({ database, rawSql, file: filePath, line, col });
  };

  let i = 0;
  while (i < tokens.length) {
    const t = tokens[i]!;
    const prev = tokens[i - 1];
    let match: [number, boolean] | undefined; // [index of the token after the callee, tagged template]
    if (t.kind === 'ident' && imports.fns.has(t.text) && !isDeclarationPrefix(prev)) {
      const nt = tokens[i + 1];
      if (is(nt, 'punct', '(')) match = [i + 1, false];
      else if (nt && (nt.kind === 'template' || nt.kind === 'templateExpr')) match = [i + 1, true];
    } else if (
      t.kind === 'ident' &&
      imports.namespaces.has(t.text) &&
      !is(prev, 'punct', '.') &&
      is(tokens[i + 1], 'punct', '.') &&
      is(tokens[i + 2], 'ident', 'sql')
    ) {
      const nt = tokens[i + 3];
      if (is(nt, 'punct', '(')) match = [i + 3, false];
      else if (nt && (nt.kind === 'template' || nt.kind === 'templateExpr')) match = [i + 3, true];
    }
    if (!match) {
      i++;
      continue;
    }
    const [afterCallee, tagged] = match;
    if (tagged) {
      diag(
        t.offset,
        'sql`...` tagged templates are not supported (TypeScript widens tagged templates and cannot infer query types); use function call syntax sql(`...`) instead',
      );
      i = afterCallee + 1;
      continue;
    }
    const parsed = parseCallArgs(tokens, afterCallee);
    if (!parsed) {
      i++;
      continue;
    }
    const [args, closeParen] = parsed;
    // Method definitions `sql(...) {` and signatures `sql(q: string): ...`
    const after = tokens[closeParen + 1];
    if (is(after, 'punct', '{')) {
      i = closeParen + 1;
      continue;
    }
    if (is(after, 'punct', ':') && (args.length === 0 || args.some(looksLikeTsParamDecl))) {
      i = closeParen + 1;
      continue;
    }

    const callOffset = t.offset;
    if (args.length === 1) {
      const a = extractStaticStr(args[0]!, callOffset);
      if (a.kind === 'static') {
        if (defaultDb === undefined) {
          diag(
            a.offset,
            "no default database configured; set `database` in ldp.toml, LDP_DATABASE, or pass the database as the first argument: sql('name', ...)",
          );
        } else {
          push(defaultDb, a.value, a.offset);
        }
      } else if (a.kind === 'templateExpr') {
        diag(a.offset, MSG_INTERPOLATION);
      } else {
        diag(a.offset, 'sql() requires a static string or template literal (use client.sql() for dynamic SQL)');
      }
    } else if (args.length === 2) {
      const d = extractStaticStr(args[0]!, callOffset);
      let db: string | undefined;
      if (d.kind === 'static' && d.value !== '') {
        db = d.value;
      } else {
        diag(d.offset, 'the first argument to sql(database, query) must be a non-empty static database name string literal');
      }
      const q = extractStaticStr(args[1]!, callOffset);
      if (q.kind === 'static') {
        if (db !== undefined) push(db, q.value, q.offset);
      } else if (q.kind === 'templateExpr') {
        diag(q.offset, MSG_INTERPOLATION);
      } else {
        diag(
          q.offset,
          'the second argument to sql(database, query) must be a static string or template literal (use client.sql() for dynamic SQL)',
        );
      }
    } else {
      diag(callOffset, "sql() expects 1 argument (sql('...')) or 2 arguments (sql('database', '...'))");
    }
    i = closeParen + 1;
  }
  return { found, diagnostics };
}

// --- `.sql` file directives (`-- @db: billing`, `-- @type: Row`) ---------------

/** Value of a leading `-- @name: value` comment directive (before the first statement line). */
export function parseSqlDirective(sql: string, name: string): string | undefined {
  for (const rawLine of sql.split('\n')) {
    const trimmed = rawLine.trim();
    if (trimmed === '') continue;
    if (!trimmed.startsWith('--')) return undefined;
    const body = trimmed.slice(2).trim();
    if (!body.startsWith('@')) continue;
    const directive = body.slice(1);
    const m = /^([^:]*):(.*)$/s.exec(directive) ?? /^(\S*)\s+(.*)$/s.exec(directive);
    if (!m) continue;
    if (m[1]!.trim().toLowerCase() === name && m[2]!.trim() !== '') return m[2]!.trim();
  }
  return undefined;
}

// --- File discovery --------------------------------------------------------------

const SKIP_DIRS = new Set(['node_modules', '.git', '.ldp', 'dist', 'build', 'target']);

const isTsSource = (name: string) =>
  !name.endsWith('.d.ts') && !name.endsWith('.d.mts') && (name.endsWith('.ts') || name.endsWith('.tsx') || name.endsWith('.mts'));
const isQuerySql = (name: string) => name.endsWith('.sql') && !name.endsWith('.up.sql') && !name.endsWith('.down.sql');

function collectFilesRecursive(dir: string, tsOut: string[], sqlOut: string[]): void {
  let entries;
  try {
    entries = readdirSync(dir, { withFileTypes: true });
  } catch {
    return;
  }
  for (const e of entries) {
    const p = join(dir, e.name);
    if (e.isDirectory()) {
      if (!SKIP_DIRS.has(e.name)) collectFilesRecursive(p, tsOut, sqlOut);
    } else if (e.isFile()) {
      if (isTsSource(e.name)) tsOut.push(p);
      else if (isQuerySql(e.name)) sqlOut.push(p);
    }
  }
}

/** Every file `include` reaches (query sources, `.sql` files), for `--watch`. */
export function listWatchedFiles(baseDir: string, include: readonly string[]): string[] {
  const out: string[] = [];
  for (const inc of include) {
    const root = resolvePath(baseDir, inc);
    if (!existsSync(root)) continue;
    if (statSync(root).isFile()) {
      out.push(root);
    } else {
      const sql: string[] = [];
      collectFilesRecursive(root, out, sql);
      out.push(...sql);
    }
  }
  return out;
}

export const toPosix = (p: string) => p.split(sep).join('/');

function byteSort(list: string[]): string[] {
  return list.sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
}

export interface DiscoverOptions {
  baseDir: string;
  include: readonly string[];
  database?: string;
  moduleName: string;
}

/** Scan every `include` root for `sql(...)` calls and `.sql` query files. */
export function discoverQueries(opts: DiscoverOptions): {
  inline: ExtractedInlineQuery[];
  sqlFiles: ExtractedSqlFile[];
  diagnostics: Diagnostic[];
} {
  const inline: ExtractedInlineQuery[] = [];
  const sqlFiles: ExtractedSqlFile[] = [];
  const diagnostics: Diagnostic[] = [];
  const seen = new Set<string>();
  const canonical = (p: string) => {
    try {
      return realpathSync(p);
    } catch {
      return p;
    }
  };

  for (const inc of opts.include) {
    const root = resolvePath(opts.baseDir, inc);
    if (!existsSync(root)) continue;
    const tsPaths: string[] = [];
    const sqlPaths: string[] = [];
    if (statSync(root).isFile()) {
      (root.endsWith('.sql') ? sqlPaths : tsPaths).push(root);
    } else {
      collectFilesRecursive(root, tsPaths, sqlPaths);
    }

    for (const abs of byteSort(tsPaths)) {
      const canon = canonical(abs);
      if (seen.has(canon)) continue;
      seen.add(canon);
      const src = readFileSync(abs, 'utf8');
      const r = scanSourceFile(abs, src, opts.database, opts.moduleName);
      inline.push(...r.found);
      diagnostics.push(...r.diagnostics);
    }

    for (const abs of byteSort(sqlPaths)) {
      const canon = canonical(abs);
      if (seen.has(canon)) continue;
      seen.add(canon);
      const rawSql = readFileSync(abs, 'utf8');
      const db = parseSqlDirective(rawSql, 'db') ?? opts.database;
      if (db === undefined) {
        diagnostics.push({
          file: abs,
          line: 1,
          col: 1,
          message:
            'no default database configured; set `database` in ldp.toml, LDP_DATABASE, or add `-- @db: <name>` at top of file',
        });
        continue;
      }
      const relFromBase = toPosix(relative(opts.baseDir, abs));
      const relFromInclude = toPosix(relative(root, abs));
      const suffix = relFromInclude !== '' && !relFromInclude.startsWith('..') ? relFromInclude : relFromBase;
      sqlFiles.push({ database: db, rawSql, file: abs, relPath: relFromBase, modulePattern: `*/${suffix}` });
    }
  }

  // Disambiguate equal module patterns across include roots.
  const counts = new Map<string, number>();
  for (const f of sqlFiles) counts.set(f.modulePattern, (counts.get(f.modulePattern) ?? 0) + 1);
  for (const f of sqlFiles) if ((counts.get(f.modulePattern) ?? 0) > 1) f.modulePattern = `*/${f.relPath}`;

  return { inline, sqlFiles, diagnostics };
}
