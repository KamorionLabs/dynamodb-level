import { promisify } from 'node:util'
import { gzip as gzipCb, gunzip as gunzipCb } from 'node:zlib'
import {
  AbstractIterator,
  AbstractKeyIterator,
  AbstractLevel,
  AbstractValueIterator,
  type AbstractDatabaseOptions
} from 'abstract-level'
import ModuleError from 'module-error'
import {
  BatchGetItemCommand,
  BatchWriteItemCommand,
  DeleteItemCommand,
  DescribeTableCommand,
  DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
  QueryCommand,
  TransactWriteItemsCommand,
  type AttributeValue,
  type CreateTableCommandInput,
  type DynamoDBClientConfig,
  type QueryCommandInput,
  type WriteRequest
} from '@aws-sdk/client-dynamodb'
import { compareBytes, decodeKey, encodeKey, keyId, MAX_KEY_CODE_UNITS, MAX_SORT_KEY_BYTES } from './codec.js'

export { encodeKey, decodeKey, compareBytes, MAX_KEY_CODE_UNITS } from './codec.js'

const gzip = promisify(gzipCb)
const gunzip = promisify(gunzipCb)

/** DynamoDB item size limit. */
export const MAX_ITEM_BYTES = 400 * 1024
const TRANSACTION_MAX_ITEMS = 100
const BATCH_WRITE_MAX_ITEMS = 25
const BATCH_GET_MAX_ITEMS = 100

type Item = Record<string, AttributeValue>
type Callback<T = void> = (err?: Error | null, result?: T) => void

export interface DynamoDBLevelOptions extends AbstractDatabaseOptions<string, string> {
  /** Name of an existing table with `pk` (S, HASH) and `sk` (B, RANGE). */
  tableName: string
  /** Partition key value. Several databases can share a table with different namespaces. */
  namespace: string
  /** DynamoDB client to use. When omitted, one is created from `clientConfig` on open. */
  client?: DynamoDBClient
  /** Configuration of the client created when `client` is omitted. */
  clientConfig?: DynamoDBClientConfig
  /** Strongly consistent reads for get, getMany and iterators. Default true. */
  consistentRead?: boolean
  /** Values whose UTF-8 size exceeds this many bytes are stored gzip-compressed. Default 64 KiB. */
  compressThreshold?: number
  /** Items read per Query call by iterators and clear(). Default 100. */
  pageSize?: number
  /** Retries of unprocessed items and transaction conflicts. Default 8. */
  maxRetries?: number
  /**
   * Batches of more than 100 operations cannot be atomic in DynamoDB.
   * `'auto'` (default) writes them non-atomically, `'strict'` rejects them.
   */
  atomicBatches?: 'auto' | 'strict'
  /** Do not call DescribeTable on open. */
  skipTableCheck?: boolean
  /** Log each DynamoDB call through `console.debug`. */
  debug?: boolean
}

interface Bound { bytes: Uint8Array, inclusive: boolean }

/**
 * Table definition expected by DynamoDBLevel, for scripts and tests.
 * The package never creates tables itself: infrastructure belongs to IaC.
 */
export function tableDefinition (tableName: string): CreateTableCommandInput {
  return {
    TableName: tableName,
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'sk', AttributeType: 'B' }
    ],
    KeySchema: [
      { AttributeName: 'pk', KeyType: 'HASH' },
      { AttributeName: 'sk', KeyType: 'RANGE' }
    ],
    BillingMode: 'PAY_PER_REQUEST'
  }
}

function ioError (err: unknown, what: string): Error {
  if (err instanceof ModuleError) return err
  const e = err as { name?: string, message?: string }
  return new ModuleError(`DynamoDB ${what} failed: ${e?.name ?? 'Error'}: ${e?.message ?? String(err)}`, {
    code: 'LEVEL_IO_ERROR',
    cause: err as Error
  })
}

const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms))

function backoff (attempt: number): number {
  const base = Math.min(2000, 50 * 2 ** attempt)
  return base / 2 + Math.random() * base / 2
}

export class DynamoDBLevel extends AbstractLevel<string | Buffer | Uint8Array, string, string> {
  readonly tableName: string
  readonly namespace: string
  readonly consistentRead: boolean
  readonly compressThreshold: number
  readonly pageSize: number
  readonly maxRetries: number
  readonly atomicBatches: 'auto' | 'strict'

  private readonly providedClient?: DynamoDBClient
  private readonly clientConfig?: DynamoDBClientConfig
  private readonly skipTableCheck: boolean
  private readonly debug: boolean
  private ownClient?: DynamoDBClient
  private readonly nsBytes: number

  constructor (options: DynamoDBLevelOptions) {
    if (options == null || typeof options !== 'object') {
      throw new TypeError("The first argument 'options' must be an object")
    }
    if (typeof options.tableName !== 'string' || options.tableName === '') {
      throw new TypeError("The option 'tableName' must be a non-empty string")
    }
    if (typeof options.namespace !== 'string' || options.namespace === '') {
      throw new TypeError("The option 'namespace' must be a non-empty string")
    }

    const {
      tableName, namespace, client, clientConfig, consistentRead, compressThreshold, pageSize,
      maxRetries, atomicBatches, skipTableCheck, debug, ...forward
    } = options

    super({
      encodings: { utf8: true },
      permanence: true,
      snapshots: false,
      seek: false,
      getMany: true,
      keyIterator: true,
      valueIterator: true,
      iteratorNextv: true,
      iteratorAll: true,
      clear: true,
      createIfMissing: false,
      errorIfExists: false,
      deferredOpen: true,
      promises: true,
      streams: false,
      status: true,
      events: { opening: true, open: true, closing: true, closed: true, put: true, del: true, batch: true, clear: true }
    } as any, forward)

    this.tableName = tableName
    this.namespace = namespace
    this.providedClient = client
    this.clientConfig = clientConfig
    this.consistentRead = consistentRead ?? true
    this.compressThreshold = compressThreshold ?? 64 * 1024
    this.pageSize = Math.max(1, Math.floor(pageSize ?? 100))
    this.maxRetries = maxRetries ?? 8
    this.atomicBatches = atomicBatches ?? 'auto'
    this.skipTableCheck = skipTableCheck ?? false
    this.debug = debug ?? false
    this.nsBytes = Buffer.byteLength(namespace, 'utf8')
  }

  get type (): string {
    return 'dynamodb-level'
  }

  /** The client in use; only available while the database is open. */
  get client (): DynamoDBClient {
    const c = this.providedClient ?? this.ownClient
    if (c === undefined) {
      throw new ModuleError('Database is not open', { code: 'LEVEL_DATABASE_NOT_OPEN' })
    }
    return c
  }

  /** @internal */
  async send<T> (command: any, what: string): Promise<T> {
    if (this.debug) console.debug(`[dynamodb-level] ${what}`, JSON.stringify(command.input).slice(0, 500))
    try {
      return await this.client.send(command) as T
    } catch (err) {
      throw ioError(err, what)
    }
  }

  // --- open / close -------------------------------------------------------

  _open (_options: unknown, callback: Callback): void {
    this.#open().then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  async #open (): Promise<void> {
    if (this.providedClient === undefined && this.ownClient === undefined) {
      this.ownClient = new DynamoDBClient(this.clientConfig ?? {})
    }
    if (this.skipTableCheck) return

    const res = await this.send<any>(new DescribeTableCommand({ TableName: this.tableName }), 'DescribeTable')
    const table = res.Table ?? {}
    const keys = Object.fromEntries((table.KeySchema ?? []).map((k: any) => [k.KeyType, k.AttributeName]))
    const types = Object.fromEntries((table.AttributeDefinitions ?? []).map((a: any) => [a.AttributeName, a.AttributeType]))
    if (keys.HASH !== 'pk' || keys.RANGE !== 'sk' || types.pk !== 'S' || types.sk !== 'B') {
      throw new ModuleError(
        `Table ${this.tableName} must have the key schema pk (S, HASH) and sk (B, RANGE)`,
        { code: 'LEVEL_DATABASE_NOT_OPEN' }
      )
    }
  }

  _close (callback: Callback): void {
    if (this.ownClient !== undefined) {
      this.ownClient.destroy()
      this.ownClient = undefined
    }
    this.nextTick(callback)
  }

  // --- encoding helpers ---------------------------------------------------

  /** @internal */
  keyAttr (key: string): AttributeValue {
    return { B: encodeKey(key) }
  }

  /** @internal */
  primaryKey (sk: Uint8Array): Item {
    return { pk: { S: this.namespace }, sk: { B: sk } }
  }

  private checkKey (key: string): Uint8Array {
    const sk = encodeKey(key)
    if (sk.length > MAX_SORT_KEY_BYTES) {
      throw new ModuleError(
        `Key is too long: ${key.length} UTF-16 code units, the maximum is ${MAX_KEY_CODE_UNITS}`,
        { code: 'LEVEL_INVALID_KEY' }
      )
    }
    return sk
  }

  private async toItem (key: string, value: string): Promise<Item> {
    const sk = this.checkKey(key)
    const item = this.primaryKey(sk)
    const size = Buffer.byteLength(value, 'utf8')
    let valueBytes = size
    if (size > this.compressThreshold) {
      const z = await gzip(Buffer.from(value, 'utf8'))
      item.z = { B: z }
      valueBytes = z.length
    } else {
      item.v = { S: value }
    }
    const itemBytes = 2 + this.nsBytes + 2 + sk.length + 1 + valueBytes
    if (itemBytes > MAX_ITEM_BYTES) {
      throw new ModuleError(
        `Value is too large: ${size} bytes (${valueBytes} bytes stored), ` +
        `a DynamoDB item is limited to ${MAX_ITEM_BYTES} bytes`,
        { code: 'LEVEL_INVALID_VALUE' }
      )
    }
    return item
  }

  /** @internal */
  async fromItem (item: Item): Promise<string> {
    if (item.v?.S !== undefined) return item.v.S
    if (item.z?.B !== undefined) return (await gunzip(item.z.B)).toString('utf8')
    throw new ModuleError('Stored item has no value attribute', { code: 'LEVEL_CORRUPTION' })
  }

  // --- get ------------------------------------------------------------------

  _get (key: string, options: { consistentRead?: boolean }, callback: Callback<string>): void {
    this.#get(key, options).then(v => this.nextTick(callback, null, v), err => this.nextTick(callback, err))
  }

  async #get (key: string, options: { consistentRead?: boolean }): Promise<string> {
    const res = await this.send<any>(new GetItemCommand({
      TableName: this.tableName,
      Key: this.primaryKey(encodeKey(key)),
      ConsistentRead: options.consistentRead ?? this.consistentRead
    }), 'GetItem')
    if (res.Item === undefined) {
      throw new ModuleError('Entry not found', { code: 'LEVEL_NOT_FOUND' })
    }
    return await this.fromItem(res.Item)
  }

  _getMany (keys: string[], options: { consistentRead?: boolean }, callback: Callback<Array<string | undefined>>): void {
    this.#getMany(keys, options).then(v => this.nextTick(callback, null, v), err => this.nextTick(callback, err))
  }

  async #getMany (keys: string[], options: { consistentRead?: boolean }): Promise<Array<string | undefined>> {
    const found = new Map<string, Item>()
    const unique = new Map<string, Uint8Array>()
    for (const key of keys) {
      const sk = encodeKey(key)
      unique.set(keyId(sk), sk)
    }
    const all = [...unique.values()]
    const consistent = options.consistentRead ?? this.consistentRead

    for (let i = 0; i < all.length; i += BATCH_GET_MAX_ITEMS) {
      let pending: Item[] | undefined = all.slice(i, i + BATCH_GET_MAX_ITEMS).map(sk => this.primaryKey(sk))
      for (let attempt = 0; pending !== undefined && pending.length > 0; attempt++) {
        if (attempt > this.maxRetries) {
          throw new ModuleError(`BatchGetItem left ${pending.length} keys unprocessed`, { code: 'LEVEL_IO_ERROR' })
        }
        if (attempt > 0) await sleep(backoff(attempt))
        const res: any = await this.send(new BatchGetItemCommand({
          RequestItems: { [this.tableName]: { Keys: pending, ConsistentRead: consistent } }
        }), 'BatchGetItem')
        for (const item of res.Responses?.[this.tableName] ?? []) found.set(keyId(item.sk.B), item)
        pending = res.UnprocessedKeys?.[this.tableName]?.Keys
      }
    }

    return await Promise.all(keys.map(async key => {
      const item = found.get(keyId(encodeKey(key)))
      return item === undefined ? undefined : await this.fromItem(item)
    }))
  }

  // --- put / del ----------------------------------------------------------

  _put (key: string, value: string, _options: unknown, callback: Callback): void {
    this.#put(key, value).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  async #put (key: string, value: string): Promise<void> {
    const item = await this.toItem(key, value)
    await this.send(new PutItemCommand({ TableName: this.tableName, Item: item }), 'PutItem')
  }

  _del (key: string, _options: unknown, callback: Callback): void {
    this.#del(key).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  async #del (key: string): Promise<void> {
    const sk = this.checkKey(key)
    await this.send(new DeleteItemCommand({ TableName: this.tableName, Key: this.primaryKey(sk) }), 'DeleteItem')
  }

  // --- batch ------------------------------------------------------------------

  _batch (operations: Array<{ type: 'put' | 'del', key: string, value?: string }>, _options: unknown, callback: Callback): void {
    this.#batch(operations).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  async #batch (operations: Array<{ type: 'put' | 'del', key: string, value?: string }>): Promise<void> {
    // DynamoDB rejects a transaction or batch that touches the same item twice:
    // keep the last operation per key, which is the result the caller expects.
    const byKey = new Map<string, { put?: Item, del?: Item }>()
    for (const op of operations) {
      const sk = this.checkKey(op.key)
      const id = keyId(sk)
      byKey.delete(id)
      if (op.type === 'put') byKey.set(id, { put: await this.toItem(op.key, op.value as string) })
      else byKey.set(id, { del: this.primaryKey(sk) })
    }
    const ops = [...byKey.values()]
    if (ops.length === 0) return

    if (ops.length === 1) {
      const op = ops[0]
      if (op.put !== undefined) await this.send(new PutItemCommand({ TableName: this.tableName, Item: op.put }), 'PutItem')
      else await this.send(new DeleteItemCommand({ TableName: this.tableName, Key: op.del }), 'DeleteItem')
      return
    }

    if (ops.length <= TRANSACTION_MAX_ITEMS) {
      await this.transact(ops)
      return
    }

    if (this.atomicBatches === 'strict') {
      throw new ModuleError(
        `A batch of ${ops.length} distinct keys cannot be atomic in DynamoDB (maximum ${TRANSACTION_MAX_ITEMS})`,
        { code: 'LEVEL_NOT_SUPPORTED' }
      )
    }

    await this.batchWrite(ops.map(op => op.put !== undefined
      ? { PutRequest: { Item: op.put } }
      : { DeleteRequest: { Key: op.del as Item } }))
  }

  private async transact (ops: Array<{ put?: Item, del?: Item }>): Promise<void> {
    const command = new TransactWriteItemsCommand({
      TransactItems: ops.map(op => op.put !== undefined
        ? { Put: { TableName: this.tableName, Item: op.put } }
        : { Delete: { TableName: this.tableName, Key: op.del as Item } })
    })
    for (let attempt = 0; ; attempt++) {
      try {
        await this.send(command, 'TransactWriteItems')
        return
      } catch (err) {
        const cause = (err as { cause?: { name?: string, CancellationReasons?: Array<{ Code?: string }> } }).cause
        const conflict = cause?.name === 'TransactionCanceledException' &&
          (cause.CancellationReasons ?? []).some(r => r.Code === 'TransactionConflict' || r.Code === 'ThrottlingError')
        const inProgress = cause?.name === 'TransactionInProgressException'
        if ((conflict || inProgress) && attempt < this.maxRetries) {
          await sleep(backoff(attempt))
          continue
        }
        throw err
      }
    }
  }

  /** @internal Non-atomic writes in chunks of 25, retrying unprocessed items. */
  async batchWrite (requests: WriteRequest[]): Promise<void> {
    for (let i = 0; i < requests.length; i += BATCH_WRITE_MAX_ITEMS) {
      let pending: WriteRequest[] | undefined = requests.slice(i, i + BATCH_WRITE_MAX_ITEMS)
      for (let attempt = 0; pending !== undefined && pending.length > 0; attempt++) {
        if (attempt > this.maxRetries) {
          const left = pending.length + Math.max(0, requests.length - i - BATCH_WRITE_MAX_ITEMS)
          throw new ModuleError(
            `BatchWriteItem left ${left} of ${requests.length} operations unprocessed`,
            { code: 'LEVEL_IO_ERROR' }
          )
        }
        if (attempt > 0) await sleep(backoff(attempt))
        const res: any = await this.send(new BatchWriteItemCommand({
          RequestItems: { [this.tableName]: pending }
        }), 'BatchWriteItem')
        pending = res.UnprocessedItems?.[this.tableName]
      }
    }
  }

  // --- clear ------------------------------------------------------------------

  _clear (options: RangeOptions, callback: Callback): void {
    this.#clear(options).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  async #clear (options: RangeOptions): Promise<void> {
    const cursor = new Cursor(this, options, false)
    while (!cursor.done) {
      await cursor.fill()
      const page = cursor.buffer.splice(0)
      if (page.length > 0) {
        await this.batchWrite(page.map(e => ({ DeleteRequest: { Key: this.primaryKey(e.sk) } })))
      }
    }
  }

  // --- iterators ----------------------------------------------------------------

  _iterator (options: RangeOptions): DynamoDBIterator {
    return new DynamoDBIterator(this, options)
  }

  _keys (options: RangeOptions): DynamoDBKeyIterator {
    return new DynamoDBKeyIterator(this, options)
  }

  _values (options: RangeOptions): DynamoDBValueIterator {
    return new DynamoDBValueIterator(this, options)
  }
}

interface RangeOptions {
  gt?: string
  gte?: string
  lt?: string
  lte?: string
  reverse?: boolean
  limit?: number
  consistentRead?: boolean
  [k: string]: unknown
}

interface Entry { sk: Uint8Array, key: string, value?: string }

/**
 * Pages through a key range with Query. Shared by the three iterator kinds and by clear().
 * Data is read page by page: there is no snapshot.
 */
class Cursor {
  readonly buffer: Entry[] = []
  done = false
  private fetched = 0
  private readonly limit: number
  private lastKey?: Item
  private readonly input?: QueryCommandInput
  private readonly lower?: Bound
  private readonly upper?: Bound
  private readonly db: DynamoDBLevel
  private readonly withValues: boolean

  constructor (db: DynamoDBLevel, options: RangeOptions, withValues: boolean) {
    this.db = db
    this.withValues = withValues
    this.limit = typeof options.limit === 'number' && options.limit >= 0 ? options.limit : Infinity

    // Same precedence as memory-level: gte over gt, lte over lt.
    if ('gte' in options) this.lower = { bytes: encodeKey(String(options.gte)), inclusive: true }
    else if ('gt' in options) this.lower = { bytes: encodeKey(String(options.gt)), inclusive: false }
    if ('lte' in options) this.upper = { bytes: encodeKey(String(options.lte)), inclusive: true }
    else if ('lt' in options) this.upper = { bytes: encodeKey(String(options.lt)), inclusive: false }

    const lo = this.lower
    const hi = this.upper
    if (this.limit === 0) { this.done = true; return }
    if (lo !== undefined && hi !== undefined) {
      const cmp = compareBytes(lo.bytes, hi.bytes)
      if (cmp > 0 || (cmp === 0 && !(lo.inclusive && hi.inclusive))) { this.done = true; return }
    }

    const names: Record<string, string> = { '#pk': 'pk', '#sk': 'sk' }
    const values: Item = { ':ns': { S: db.namespace } }
    let condition = '#pk = :ns'
    if (lo !== undefined && hi !== undefined) {
      condition += ' AND #sk BETWEEN :lo AND :hi'
      values[':lo'] = { B: lo.bytes }
      values[':hi'] = { B: hi.bytes }
    } else if (lo !== undefined) {
      condition += ` AND #sk ${lo.inclusive ? '>=' : '>'} :lo`
      values[':lo'] = { B: lo.bytes }
    } else if (hi !== undefined) {
      condition += ` AND #sk ${hi.inclusive ? '<=' : '<'} :hi`
      values[':hi'] = { B: hi.bytes }
    }
    if (withValues) {
      names['#v'] = 'v'
      names['#z'] = 'z'
    }

    this.input = {
      TableName: db.tableName,
      KeyConditionExpression: condition,
      ExpressionAttributeNames: names,
      ExpressionAttributeValues: values,
      ProjectionExpression: withValues ? '#sk, #v, #z' : '#sk',
      ScanIndexForward: options.reverse !== true,
      ConsistentRead: (options.consistentRead as boolean | undefined) ?? db.consistentRead
    }
  }

  /** Reads pages until `count` entries are buffered (default one) or the range is exhausted. */
  async fill (count = 1): Promise<void> {
    while (!this.done && this.buffer.length < count) await this.fetchPage()
  }

  private async fetchPage (): Promise<void> {
    if (this.input === undefined) { this.done = true; return }
    const remaining = this.limit - this.fetched
    const res: any = await this.db.send(new QueryCommand({
      ...this.input,
      Limit: Math.min(this.db.pageSize, remaining === Infinity ? this.db.pageSize : remaining),
      ExclusiveStartKey: this.lastKey
    }), 'Query')

    this.lastKey = res.LastEvaluatedKey
    if (this.lastKey === undefined) this.done = true

    const entries: Entry[] = []
    for (const item of (res.Items ?? []) as Item[]) {
      const sk = item.sk.B as Uint8Array
      if (this.lower !== undefined && !this.lower.inclusive && compareBytes(sk, this.lower.bytes) === 0) continue
      if (this.upper !== undefined && !this.upper.inclusive && compareBytes(sk, this.upper.bytes) === 0) continue
      entries.push({ sk, key: decodeKey(sk) })
      if (this.fetched + entries.length >= this.limit) { this.done = true; break }
    }
    if (this.withValues) {
      const items = (res.Items ?? []) as Item[]
      const byId = new Map(items.map(item => [keyId(item.sk.B as Uint8Array), item]))
      await Promise.all(entries.map(async e => { e.value = await this.db.fromItem(byId.get(keyId(e.sk)) as Item) }))
    }
    this.fetched += entries.length
    this.buffer.push(...entries)
  }
}

type Shape<T> = (e: Entry) => T

function makeIterator<T> (cursor: Cursor, nextTick: (fn: Function, ...args: any[]) => void, shape: Shape<T>, remaining: () => number) {
  return {
    next (callback: (err: Error | null | undefined, ...result: any[]) => void, spread: boolean): void {
      if (cursor.buffer.length > 0) {
        const out = shape(cursor.buffer.shift() as Entry)
        if (spread) nextTick(callback, null, ...(out as unknown as unknown[]))
        else nextTick(callback, null, out)
        return
      }
      if (cursor.done) { nextTick(callback); return }
      cursor.fill().then(() => this.next(callback, spread), err => nextTick(callback, err))
    },
    nextv (size: number, callback: Callback<T[]>): void {
      cursor.fill(size).then(
        () => nextTick(callback, null, cursor.buffer.splice(0, size).map(shape)),
        err => nextTick(callback, err)
      )
    },
    all (callback: Callback<T[]>): void {
      const want = remaining()
      cursor.fill(want).then(
        () => nextTick(callback, null, cursor.buffer.splice(0, want).map(shape)),
        err => nextTick(callback, err)
      )
    }
  }
}

export class DynamoDBIterator extends AbstractIterator<DynamoDBLevel, string, string> {
  private readonly impl: ReturnType<typeof makeIterator<[string, string]>>

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    const cursor = new Cursor(db, options, options.values !== false)
    this.impl = makeIterator(cursor, db.nextTick.bind(db), e => [e.key, e.value as string], () => this.limit - this.count)
  }

  _next (callback: (err?: Error | null, key?: string, value?: string) => void): void {
    this.impl.next(callback as any, true)
  }

  _nextv (size: number, _options: unknown, callback: Callback<Array<[string, string]>>): void {
    this.impl.nextv(size, callback)
  }

  _all (_options: unknown, callback: Callback<Array<[string, string]>>): void {
    this.impl.all(callback)
  }
}

export class DynamoDBKeyIterator extends AbstractKeyIterator<DynamoDBLevel, string> {
  private readonly impl: ReturnType<typeof makeIterator<string>>

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    const cursor = new Cursor(db, options, false)
    this.impl = makeIterator(cursor, db.nextTick.bind(db), e => e.key, () => this.limit - this.count)
  }

  _next (callback: Callback<string>): void {
    this.impl.next(callback as any, false)
  }

  _nextv (size: number, _options: unknown, callback: Callback<string[]>): void {
    this.impl.nextv(size, callback)
  }

  _all (_options: unknown, callback: Callback<string[]>): void {
    this.impl.all(callback)
  }
}

export class DynamoDBValueIterator extends AbstractValueIterator<DynamoDBLevel, string, string> {
  private readonly impl: ReturnType<typeof makeIterator<string>>

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    const cursor = new Cursor(db, options, true)
    this.impl = makeIterator(cursor, db.nextTick.bind(db), e => e.value as string, () => this.limit - this.count)
  }

  _next (callback: Callback<string>): void {
    this.impl.next(callback as any, false)
  }

  _nextv (size: number, _options: unknown, callback: Callback<string[]>): void {
    this.impl.nextv(size, callback)
  }

  _all (_options: unknown, callback: Callback<string[]>): void {
    this.impl.all(callback)
  }
}

export default DynamoDBLevel
