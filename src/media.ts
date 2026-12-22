import { badRequest } from './errors.ts';

// The media type that a `Content-Type` header states, in lowercase. Its parameters change nothing,
// and a header whose parameters are malformed or named twice is invalid.
export function mediaType(raw: string): string {
  const separator = raw.indexOf(';');
  const type = (separator === -1 ? raw : raw.slice(0, separator)).trim().toLowerCase();
  let rest = separator === -1 ? '' : raw.slice(separator);
  const names = new Set<string>();
  while (rest.length) {
    const match = /^;\s*([\w-]+)\s*=\s*(?:"(?:[^"\\\r\n]|\\[^\r\n])*"|[^\s;]+)\s*/.exec(rest);
    if (!match) badRequest();
    const name = match[1]!.toLowerCase();
    if (names.has(name)) badRequest();
    names.add(name);
    rest = rest.slice(match[0].length);
  }
  return type;
}
