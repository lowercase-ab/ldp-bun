import { LdpError } from './errors.ts';

/**
 * `s` as one segment of an HTTP path. `.` and `..` are refused: `fetch`
 * resolves them, percent-encoded or not, so the request would reach another
 * resource (`…/consumers/../pause` pauses the whole queue).
 */
export function pathSegment(s: string): string {
  if (s === '.' || s === '..' || s.includes('\0')) {
    throw new LdpError(`'${s}' cannot be used as a name or id in a path segment`, 'invalid');
  }
  return encodeURIComponent(s);
}
