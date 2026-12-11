// Pure unit tests of the sort-key codec (no DynamoDB needed).
import test from 'tape'
import { compareBytes, decodeKey, encodeKey } from '../src/codec.js'
import { SAMPLE_KEYS, LONE_SURROGATES } from './fixtures.js'


test('codec: byte order equals JavaScript string order', t => {
  const all = [...SAMPLE_KEYS, ...LONE_SURROGATES]
  const sorted = [...all].sort()
  const byBytes = [...all].sort((a, b) => compareBytes(encodeKey(a), encodeKey(b)))
  t.same(byBytes, sorted)
  for (const k of [...all, '']) t.equal(decodeKey(encodeKey(k)), k, `round-trip ${JSON.stringify(k)}`)
  t.ok(compareBytes(encodeKey(''), encodeKey('\u0000')) < 0, 'empty key sorts first')
  t.end()
})

test('codec: long keys round-trip', t => {
  const long = Array.from({ length: 10000 }, (_, i) => String.fromCharCode(i % 0xFFFF + 1)).join('')
  t.equal(decodeKey(encodeKey(long)), long)
  t.end()
})
