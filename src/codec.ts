/**
 * Sort-key codec.
 *
 * abstract-level orders utf8 keys like JavaScript string comparison, that is by UTF-16 code
 * units. DynamoDB orders a binary sort key by unsigned bytes. Encoding each code unit as two
 * big-endian bytes (UTF-16BE) makes both orders identical, including lone surrogates and the
 * U+FFFF sentinel TinaCMS uses as an upper bound.
 *
 * DynamoDB refuses empty binary key values, while abstract-level allows the empty string as a
 * key. The empty key is therefore encoded as the single byte 0x00: it sorts before every other
 * encoded key (they all have an even length of at least two bytes), and no other key can
 * produce an odd-length encoding.
 */

export const MAX_SORT_KEY_BYTES = 1024
export const MAX_KEY_CODE_UNITS = MAX_SORT_KEY_BYTES / 2

const EMPTY_KEY = Uint8Array.of(0)

export function encodeKey (key: string): Uint8Array {
  if (key.length === 0) return EMPTY_KEY
  const buf = Buffer.alloc(key.length * 2)
  for (let i = 0; i < key.length; i++) buf.writeUInt16BE(key.charCodeAt(i), i * 2)
  return buf
}

export function decodeKey (bytes: Uint8Array): string {
  if (bytes.length % 2 === 1) return ''
  const buf = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  let out = ''
  // Build in chunks to stay below the argument limit of String.fromCharCode.
  const chunk = 4096
  for (let start = 0; start < buf.length; start += chunk * 2) {
    const end = Math.min(buf.length, start + chunk * 2)
    const units = new Array<number>((end - start) / 2)
    for (let i = start, j = 0; i < end; i += 2, j++) units[j] = buf.readUInt16BE(i)
    out += String.fromCharCode.apply(null, units)
  }
  return out
}

/** Unsigned byte comparison, the order DynamoDB applies to binary sort keys. */
export function compareBytes (a: Uint8Array, b: Uint8Array): number {
  const n = Math.min(a.length, b.length)
  for (let i = 0; i < n; i++) {
    const d = a[i] - b[i]
    if (d !== 0) return d
  }
  return a.length - b.length
}

/** Stable string identity of an encoded key, for maps. */
export function keyId (bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64')
}
