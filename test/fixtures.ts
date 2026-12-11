/** Keys covering the orderings that matter: ASCII, accents, CJK, separators, surrogate pairs, U+FFFF. */
export const SAMPLE_KEYS = [
  'a', 'b', 'z', 'A', 'Z', '0', '9', ' ', '~', 'é', 'è', 'ä', 'ß', 'Ω', '中', '文',
  '\u001D', '\u001Dposts\u001D', '\u001Dposts\u001Dtitle\u001Dhello', 'a\u001Db', 'a\u001Cb',
  '\u0000', '\u0001', 'a\u0000', '\uD83D\uDE00', '\uD83D\uDE00x', '\uE000', '\uFFFE', '\uFFFF',
  'post-1', 'post-10', 'post-2', 'Post-1', 'abc\uFFFF', 'abc', 'abd'
]

/**
 * Lone surrogates order correctly as keys (binary sort key), but cannot be stored in values:
 * DynamoDB strings are UTF-8, so the SDK replaces them with U+FFFD.
 */
export const LONE_SURROGATES = ['\uD800', '\uDFFF', 'a\uDBFF']
