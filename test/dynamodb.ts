// Behaviour specific to the DynamoDB mapping: ordering, size limits, batches, retries.
import test from 'tape'
import { BatchWriteItemCommand, BatchGetItemCommand, GetItemCommand, type DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { encodeKey, MAX_KEY_CODE_UNITS } from '../src/codec.js'
import { SAMPLE_KEYS, LONE_SURROGATES } from './fixtures.js'
import { api, client, DynamoDBLevel, ensureTable, factory, getOrUndefined, MemoryLevel, nextNamespace, tableName } from './helpers.js'

await ensureTable()


async function seed (db: any, keys: string[]): Promise<void> {
  await db.batch(keys.map(key => ({ type: 'put' as const, key, value: `v:${key}` })))
}

// memory-level with storeEncoding 'utf8' compares JavaScript strings, the order this adapter
// implements. Its default 'buffer' store, like LevelDB and Redis, compares UTF-8 bytes, which
// differs for characters outside the BMP (they sort after U+FFFF there).
test('iteration order and ranges match memory-level (utf8 store)', async t => {
  const db = factory({ pageSize: 2 })
  const mem = new MemoryLevel({ storeEncoding: 'utf8' })
  await seed(db, SAMPLE_KEYS)
  await seed(mem, SAMPLE_KEYS)
  // Lone surrogates in keys only (values are plain ASCII here).
  for (const key of LONE_SURROGATES) {
    await db.put(key, 'lone')
    await mem.put(key, 'lone')
  }

  const ranges: Array<Record<string, unknown>> = [
    {},
    { reverse: true },
    { gte: '', lte: '￿' },
    { gte: '\u001Dposts\u001D', lte: '\u001Dposts\u001D￿' },
    { gt: 'a', lt: 'z' },
    { gte: 'a', lte: 'z', reverse: true, limit: 5 },
    { gt: 'abc', lte: 'abc￿' },
    { lt: 'b', reverse: true, limit: 3 },
    { gt: '😀' },
    { gte: 'z', lte: 'a' },
    { gt: 'a', lt: 'a' },
    { gte: 'a', lte: 'a' },
    { lt: '' },
    { lte: '' },
    { gt: '' },
    { limit: 0 }
  ]
  for (const r of ranges) {
    t.same(await db.iterator(r).all(), await mem.iterator(r).all(), `entries ${JSON.stringify(r)}`)
    t.same(await db.keys(r).all(), await mem.keys(r).all(), `keys ${JSON.stringify(r)}`)
    t.same(await db.values(r).all(), await mem.values(r).all(), `values ${JSON.stringify(r)}`)
  }

  // The TinaCMS upper bound U+FFFF includes keys with characters outside the BMP.
  t.same(await db.keys({ gte: '\u001Dposts\u001D', lte: '\u001Dposts\u001D\uFFFF' }).all(), ['\u001Dposts\u001D', '\u001Dposts\u001Dtitle\u001Dhello'])
  await db.put('p\uD83D\uDE00', 'emoji')
  t.same(await db.keys({ gte: 'p', lte: 'p\uFFFF' }).all(), ['post-1', 'post-10', 'post-2', 'p\uD83D\uDE00'], 'emoji key inside [p, p\\uFFFF]')
  await db.del('p\uD83D\uDE00')

  // nextv and next across page boundaries
  const it = db.iterator({ reverse: true, limit: 7 })
  const first = await it.nextv(4)
  const second = await it.nextv(10)
  t.equal(first.length, 4, 'nextv fills a batch across pages')
  t.equal(second.length, 3, 'nextv honours limit')
  await it.close()

  await db.close()
})

test('sublevels with the TinaCMS separator', async t => {
  const db = factory({ pageSize: 2 })
  const opts = { separator: '\u001D', valueEncoding: 'json' } as const
  const posts = db.sublevel('posts', opts)
  const pages = db.sublevel('pages', opts)
  await posts.batch([
    { type: 'put', key: 'b.md', value: { title: 'B' } },
    { type: 'put', key: 'a.md', value: { title: 'A' } },
    { type: 'put', key: 'é.md', value: { title: 'E' } }
  ])
  await pages.put('home.md', { title: 'Home' })
  t.same(await posts.keys().all(), ['a.md', 'b.md', 'é.md'])
  t.same(await posts.keys({ gte: '', lte: '￿' }).all(), ['a.md', 'b.md', 'é.md'])
  t.same(await pages.values().all(), [{ title: 'Home' }])
  await posts.clear()
  t.same(await posts.keys().all(), [])
  t.same(await pages.keys().all(), ['home.md'], 'clear stays in its sublevel')
  await db.close()
})

test('namespaces are isolated', async t => {
  const a = factory()
  const b = factory()
  await a.put('k', 'a')
  await b.put('k', 'b')
  t.equal(await a.get('k'), 'a')
  t.equal(await b.get('k'), 'b')
  await a.clear()
  t.equal(await b.get('k'), 'b')
  await Promise.all([a.close(), b.close()])
})

test('key size limit', async t => {
  const db = factory()
  const max = 'k'.repeat(MAX_KEY_CODE_UNITS)
  await db.put(max, 'ok')
  t.equal(await db.get(max), 'ok', `${MAX_KEY_CODE_UNITS} code units accepted`)
  try {
    await db.put(max + 'k', 'ko')
    t.fail('should reject')
  } catch (err) {
    t.equal((err as any).code, 'LEVEL_INVALID_KEY')
    t.ok(/512/.test((err as Error).message), 'message names the limit')
  }
  try {
    await db.batch([{ type: 'put', key: 'fine', value: 'x' }, { type: 'put', key: max + 'k', value: 'x' }])
    t.fail('should reject')
  } catch (err) {
    t.equal((err as any).code, 'LEVEL_INVALID_KEY')
    t.same(await db.keys().all(), [max], 'nothing written from a rejected batch')
  }
  await db.close()
})

test('value compression and size limit', async t => {
  const db = factory({ compressThreshold: 1024 })
  const small = 'x'.repeat(1024)
  const large = JSON.stringify(Array.from({ length: 20000 }, (_, i) => ({ i, title: `Document ${i}` })))
  await db.put('small', small)
  await db.put('large', large)
  t.equal(await db.get('small'), small)
  t.equal(await db.get('large'), large)
  t.same(await db.getMany(['large', 'missing', 'small']), [large, undefined, small])
  t.same(await db.values({ gte: 'large', lte: 'large' }).all(), [large])

  const ns = db.namespace
  const raw = async (key: string): Promise<any> => (await client.send(new GetItemCommand({
    TableName: tableName, Key: { pk: { S: ns }, sk: { B: encodeKey(key) } }
  }))).Item
  t.ok((await raw('small')).v !== undefined && (await raw('small')).z === undefined, 'small stored as string')
  t.ok((await raw('large')).z !== undefined && (await raw('large')).v === undefined, 'large stored gzip')

  // Random data does not compress.
  const random = Buffer.from(Array.from({ length: 450 * 1024 }, () => Math.floor(Math.random() * 256))).toString('base64')
  try {
    await db.put('random', random)
    t.fail('should reject')
  } catch (err) {
    t.equal((err as any).code, 'LEVEL_INVALID_VALUE')
  }
  await db.close()
})

test('batch: transaction, large batch, duplicates', async t => {
  const db = factory({ pageSize: 50 })
  const ops = (n: number, prefix: string) => Array.from({ length: n }, (_, i) => ({
    type: 'put' as const, key: `${prefix}${String(i).padStart(4, '0')}`, value: String(i)
  }))
  await db.batch(ops(100, 't'))
  t.equal((await db.keys({ gte: 't', lt: 'u' }).all()).length, 100, '100 operations (transaction)')
  await db.batch(ops(260, 'b'))
  t.equal((await db.keys({ gte: 'b', lt: 'c' }).all()).length, 260, '260 operations (batch write)')

  await db.batch([
    { type: 'put', key: 'dup', value: '1' },
    { type: 'del', key: 'dup' },
    { type: 'put', key: 'dup', value: '3' },
    { type: 'put', key: 'other', value: 'x' }
  ])
  t.equal(await db.get('dup'), '3', 'last operation on a key wins')
  await db.batch([{ type: 'put', key: 'dup2', value: '1' }, { type: 'del', key: 'dup2' }, { type: 'put', key: 'x', value: 'x' }])
  t.equal(await getOrUndefined(db, 'dup2'), undefined, 'put then del deletes')

  const strict = new DynamoDBLevel({ tableName, namespace: db.namespace, client, atomicBatches: 'strict' })
  try {
    await strict.batch(ops(101, 's'))
    t.fail('should reject')
  } catch (err) {
    t.equal((err as any).code, 'LEVEL_NOT_SUPPORTED', 'strict mode rejects 101 operations')
  }
  await strict.close()

  await db.clear({ gte: 'b', lt: 'c', reverse: true, limit: 60 })
  const left = await db.keys({ gte: 'b', lt: 'c' }).all()
  t.equal(left.length, 200, 'clear honours limit')
  t.equal(left[left.length - 1], 'b0199', 'clear with reverse removed the last keys')
  await db.close()
})

test('unprocessed items and keys are retried', async t => {
  let writeCalls = 0
  let getCalls = 0
  const flaky = {
    async send (command: any) {
      if (command instanceof BatchWriteItemCommand) {
        writeCalls++
        const requests = command.input.RequestItems![tableName]
        if (requests.length > 1) {
          const half = Math.ceil(requests.length / 2)
          await client.send(new BatchWriteItemCommand({ RequestItems: { [tableName]: requests.slice(0, half) } }))
          return { UnprocessedItems: { [tableName]: requests.slice(half) } }
        }
      }
      if (command instanceof BatchGetItemCommand) {
        getCalls++
        const req = command.input.RequestItems![tableName]
        if (req.Keys!.length > 1) {
          const half = Math.ceil(req.Keys!.length / 2)
          const res = await client.send(new BatchGetItemCommand({ RequestItems: { [tableName]: { ...req, Keys: req.Keys!.slice(0, half) } } }))
          return { ...res, UnprocessedKeys: { [tableName]: { ...req, Keys: req.Keys!.slice(half) } } }
        }
      }
      return await client.send(command)
    }
  } as unknown as DynamoDBClient

  const db = new DynamoDBLevel({ tableName, namespace: nextNamespace('flaky'), client: flaky })
  const keys = Array.from({ length: 130 }, (_, i) => `k${String(i).padStart(3, '0')}`)
  await db.batch(keys.map(key => ({ type: 'put' as const, key, value: key })))
  t.equal((await db.keys().all()).length, 130, 'all written despite unprocessed items')
  t.ok(writeCalls > 6, `retried (${writeCalls} BatchWriteItem calls)`)
  t.same(await db.getMany(keys), keys, 'getMany returns every key in order despite unprocessed keys')
  t.ok(getCalls > 2, `retried (${getCalls} BatchGetItem calls)`)
  await db.close()
})

test('open fails on a missing table or a wrong schema', async t => {
  const db = new DynamoDBLevel({ tableName: 'does-not-exist', namespace: 'x', client })
  try {
    await db.open()
    t.fail('should fail')
  } catch (err) {
    t.equal((err as any).code, 'LEVEL_DATABASE_NOT_OPEN')
  }
  const skip = new DynamoDBLevel({ tableName: 'does-not-exist', namespace: 'x', client, skipTableCheck: true })
  await skip.open()
  t.equal(skip.status, 'open', 'skipTableCheck opens without DescribeTable')
  await skip.close()
})

if (api === '3') {
  test('abstract-level 3: get yields undefined, has and hasMany read no value', async t => {
    const db = factory({ compressThreshold: 16 })
    await db.batch([
      { type: 'put', key: 'a', value: 'x'.repeat(64) },
      { type: 'put', key: 'b', value: 'b' }
    ])
    t.equal(await db.get('missing'), undefined, 'get of a missing key')
    t.equal(await db.has('a'), true, 'has on a compressed value')
    t.equal(await db.has('missing'), false)
    t.same(await db.hasMany(['b', 'missing', 'a', 'b']), [true, false, true, true], 'hasMany keeps order and duplicates')

    const requests: any[] = []
    const spy = { send: async (command: any) => { requests.push(command.input); return await client.send(command) } }
    const probe = new DynamoDBLevel({ tableName, namespace: db.namespace, client: spy as any, skipTableCheck: true })
    await probe.has('a')
    await probe.hasMany(['a', 'b'])
    t.equal(requests[0].ProjectionExpression, '#sk', 'has projects the key only')
    t.equal(requests[1].RequestItems[tableName].ProjectionExpression, '#sk', 'hasMany projects the key only')
    await probe.close()
    await db.close()
  })

  test('abstract-level 3: aborting a signal stops an iterator between pages', async t => {
    const db = factory({ pageSize: 2 })
    await db.batch(Array.from({ length: 10 }, (_, i) => ({ type: 'put', key: `k${i}`, value: String(i) })))
    const ac = new AbortController()
    const it = db.iterator({ signal: ac.signal })
    t.same(await it.next(), ['k0', '0'], 'first entry read')
    await it.next()
    ac.abort()
    try {
      await it.next()
      t.fail('expected an AbortError')
    } catch (err) {
      t.equal((err as any).code, 'LEVEL_ABORTED')
      t.equal((err as any).name, 'AbortError')
    }
    await it.close()
    await db.close()
  })
}
