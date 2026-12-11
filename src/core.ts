// DynamoDB storage shared by the abstract-level 3 (index.ts) and abstract-level 1 (v1.ts) adapters.
// Nothing here depends on abstract-level: the adapters only translate its private API.
import { promisify } from 'node:util'
import { gzip as gzipCb, gunzip as gunzipCb } from 'node:zlib'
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

const gzip = promisify(gzipCb)
const gunzip = promisify(gunzipCb)

/** DynamoDB item size limit. */
export const MAX_ITEM_BYTES = 400 * 1024
const TRANSACTION_MAX_ITEMS = 100
const BATCH_WRITE_MAX_ITEMS = 25
const BATCH_GET_MAX_ITEMS = 100

type Item = Record<string, AttributeValue>

/** Options of the DynamoDB mapping, common to both adapters. */
export interface DynamoDBStoreOptions {
  /** Name of an existing table with `pk` (S, HASH) and `sk` (B, RANGE). */
  tableName: string
  /** Partition key value. Several databases can share a table with different namespaces. */
  namespace: string
  /** DynamoDB client to use. When omitted, one is created from `clientConfig` on open. */
  client?: DynamoDBClient
  /** Configuration of the client created when `client` is omitted. */
  clientConfig?: DynamoDBClientConfig
  /** Strongly consistent reads for get, getMany, has, hasMany and iterators. Default true. */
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

const STORE_OPTION_NAMES = [
  'tableName', 'namespace', 'client', 'clientConfig', 'consistentRead', 'compressThreshold',
  'pageSize', 'maxRetries', 'atomicBatches', 'skipTableCheck', 'debug'
] as const

/** Splits adapter options into the DynamoDB options and those forwarded to abstract-level. */
export function splitOptions<T extends DynamoDBStoreOptions> (options: T): [DynamoDBStoreOptions, Omit<T, keyof DynamoDBStoreOptions>] {
  if (options == null || typeof options !== 'object') {
    throw new TypeError("The first argument 'options' must be an object")
  }
  const store: Record<string, unknown> = {}
  const forward: Record<string, unknown> = { ...(options as object) }
  for (const name of STORE_OPTION_NAMES) {
    store[name] = forward[name]
    delete forward[name]
  }
  return [store as unknown as DynamoDBStoreOptions, forward as Omit<T, keyof DynamoDBStoreOptions>]
}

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

/** Error thrown when an iterator's `signal` is aborted (abstract-level 3). */
export class AbortError extends ModuleError {
  constructor (cause?: unknown) {
    super('Operation has been aborted', { code: 'LEVEL_ABORTED', cause: cause as Error | undefined })
  }

  get name (): string {
    return 'AbortError'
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

const isAborted = (signal?: AbortSignal): boolean => signal?.aborted === true

const sleep = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms))

function backoff (attempt: number): number {
  const base = Math.min(2000, 50 * 2 ** attempt)
  return base / 2 + Math.random() * base / 2
}

export interface BatchOperation { type: 'put' | 'del', key: string, value?: string }

export interface RangeOptions {
  gt?: string
  gte?: string
  lt?: string
  lte?: string
  reverse?: boolean
  limit?: number
  consistentRead?: boolean
  [k: string]: unknown
}

export interface Entry { sk: Uint8Array, key: string, value?: string }

interface Bound { bytes: Uint8Array, inclusive: boolean }

/** One namespace of one DynamoDB table, with the reads and writes the adapters need. */
export class DynamoDBStore {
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

  constructor (options: DynamoDBStoreOptions) {
    if (typeof options.tableName !== 'string' || options.tableName === '') {
      throw new TypeError("The option 'tableName' must be a non-empty string")
    }
    if (typeof options.namespace !== 'string' || options.namespace === '') {
      throw new TypeError("The option 'namespace' must be a non-empty string")
    }
    this.tableName = options.tableName
    this.namespace = options.namespace
    this.providedClient = options.client
    this.clientConfig = options.clientConfig
    this.consistentRead = options.consistentRead ?? true
    this.compressThreshold = options.compressThreshold ?? 64 * 1024
    this.pageSize = Math.max(1, Math.floor(options.pageSize ?? 100))
    this.maxRetries = options.maxRetries ?? 8
    this.atomicBatches = options.atomicBatches ?? 'auto'
    this.skipTableCheck = options.skipTableCheck ?? false
    this.debug = options.debug ?? false
    this.nsBytes = Buffer.byteLength(this.namespace, 'utf8')
  }

  /** The client in use; only available while the database is open. */
  get client (): DynamoDBClient {
    const c = this.providedClient ?? this.ownClient
    if (c === undefined) {
      throw new ModuleError('Database is not open', { code: 'LEVEL_DATABASE_NOT_OPEN' })
    }
    return c
  }

  async send<T> (command: any, what: string, signal?: AbortSignal): Promise<T> {
    if (isAborted(signal)) throw new AbortError()
    if (this.debug) console.debug(`[dynamodb-level] ${what}`, JSON.stringify(command.input).slice(0, 500))
    try {
      return await this.client.send(command, signal !== undefined ? { abortSignal: signal } : undefined) as T
    } catch (err) {
      if (isAborted(signal)) throw new AbortError(err)
      throw ioError(err, what)
    }
  }

  // --- open / close -------------------------------------------------------

  async open (): Promise<void> {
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

  close (): void {
    if (this.ownClient !== undefined) {
      this.ownClient.destroy()
      this.ownClient = undefined
    }
  }

  // --- encoding helpers ---------------------------------------------------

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

  async fromItem (item: Item): Promise<string> {
    if (item.v?.S !== undefined) return item.v.S
    if (item.z?.B !== undefined) return (await gunzip(item.z.B)).toString('utf8')
    throw new ModuleError('Stored item has no value attribute', { code: 'LEVEL_CORRUPTION' })
  }

  // --- reads ----------------------------------------------------------------

  /** Value of `key`, or undefined when absent. */
  async get (key: string, options: { consistentRead?: boolean } = {}): Promise<string | undefined> {
    const res = await this.send<any>(new GetItemCommand({
      TableName: this.tableName,
      Key: this.primaryKey(encodeKey(key)),
      ConsistentRead: options.consistentRead ?? this.consistentRead
    }), 'GetItem')
    return res.Item === undefined ? undefined : await this.fromItem(res.Item)
  }

  async getMany (keys: string[], options: { consistentRead?: boolean } = {}): Promise<Array<string | undefined>> {
    const found = await this.fetchMany(keys, options.consistentRead, true)
    return await Promise.all(keys.map(async key => {
      const item = found.get(keyId(encodeKey(key)))
      return item === undefined ? undefined : await this.fromItem(item)
    }))
  }

  /** Whether `key` exists, without reading its value. */
  async has (key: string, options: { consistentRead?: boolean } = {}): Promise<boolean> {
    const res = await this.send<any>(new GetItemCommand({
      TableName: this.tableName,
      Key: this.primaryKey(encodeKey(key)),
      ConsistentRead: options.consistentRead ?? this.consistentRead,
      ProjectionExpression: '#sk',
      ExpressionAttributeNames: { '#sk': 'sk' }
    }), 'GetItem')
    return res.Item !== undefined
  }

  async hasMany (keys: string[], options: { consistentRead?: boolean } = {}): Promise<boolean[]> {
    const found = await this.fetchMany(keys, options.consistentRead, false)
    return keys.map(key => found.has(keyId(encodeKey(key))))
  }

  private async fetchMany (keys: string[], consistentRead: boolean | undefined, withValues: boolean): Promise<Map<string, Item>> {
    const found = new Map<string, Item>()
    const unique = new Map<string, Uint8Array>()
    for (const key of keys) {
      const sk = encodeKey(key)
      unique.set(keyId(sk), sk)
    }
    const all = [...unique.values()]
    const projection = withValues ? {} : { ProjectionExpression: '#sk', ExpressionAttributeNames: { '#sk': 'sk' } }

    for (let i = 0; i < all.length; i += BATCH_GET_MAX_ITEMS) {
      let pending: Item[] | undefined = all.slice(i, i + BATCH_GET_MAX_ITEMS).map(sk => this.primaryKey(sk))
      for (let attempt = 0; pending !== undefined && pending.length > 0; attempt++) {
        if (attempt > this.maxRetries) {
          throw new ModuleError(`BatchGetItem left ${pending.length} keys unprocessed`, { code: 'LEVEL_IO_ERROR' })
        }
        if (attempt > 0) await sleep(backoff(attempt))
        const res: any = await this.send(new BatchGetItemCommand({
          RequestItems: {
            [this.tableName]: { Keys: pending, ConsistentRead: consistentRead ?? this.consistentRead, ...projection }
          }
        }), 'BatchGetItem')
        for (const item of res.Responses?.[this.tableName] ?? []) found.set(keyId(item.sk.B), item)
        pending = res.UnprocessedKeys?.[this.tableName]?.Keys
      }
    }
    return found
  }

  // --- writes -----------------------------------------------------------------

  async put (key: string, value: string): Promise<void> {
    const item = await this.toItem(key, value)
    await this.send(new PutItemCommand({ TableName: this.tableName, Item: item }), 'PutItem')
  }

  async del (key: string): Promise<void> {
    const sk = this.checkKey(key)
    await this.send(new DeleteItemCommand({ TableName: this.tableName, Key: this.primaryKey(sk) }), 'DeleteItem')
  }

  async batch (operations: BatchOperation[]): Promise<void> {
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

  /** Non-atomic writes in chunks of 25, retrying unprocessed items. */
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

  async clear (options: RangeOptions): Promise<void> {
    const cursor = new Cursor(this, options, false)
    while (!cursor.done) {
      await cursor.fill()
      const page = cursor.buffer.splice(0)
      if (page.length > 0) {
        await this.batchWrite(page.map(e => ({ DeleteRequest: { Key: this.primaryKey(e.sk) } })))
      }
    }
  }
}

/** The more restrictive of two bounds: the higher lower bound (dir 1) or the lower upper bound (dir -1). */
function tighter (range: Bound | undefined, target: Bound, dir: 1 | -1): Bound {
  if (range === undefined) return target
  const cmp = compareBytes(target.bytes, range.bytes) * dir
  if (cmp > 0) return target
  if (cmp < 0) return range
  return { bytes: range.bytes, inclusive: range.inclusive && target.inclusive }
}

/**
 * Pages through a key range with Query. Used by the iterators and by clear().
 * Data is read page by page: there is no snapshot.
 */
export class Cursor {
  readonly buffer: Entry[] = []
  done = false
  private fetched = 0
  private readonly limit: number
  private lastKey?: Item
  private input?: QueryCommandInput
  private lower?: Bound
  private upper?: Bound
  private readonly rangeLower?: Bound
  private readonly rangeUpper?: Bound
  private readonly reverse: boolean
  private readonly consistentRead: boolean
  private readonly store: DynamoDBStore
  private readonly withValues: boolean
  private readonly signal?: AbortSignal

  constructor (store: DynamoDBStore, options: RangeOptions, withValues: boolean, signal?: AbortSignal) {
    this.store = store
    this.withValues = withValues
    this.signal = signal
    this.limit = typeof options.limit === 'number' && options.limit >= 0 ? options.limit : Infinity
    this.reverse = options.reverse === true
    this.consistentRead = (options.consistentRead as boolean | undefined) ?? store.consistentRead

    // Same precedence as memory-level: gte over gt, lte over lt.
    if ('gte' in options) this.rangeLower = { bytes: encodeKey(String(options.gte)), inclusive: true }
    else if ('gt' in options) this.rangeLower = { bytes: encodeKey(String(options.gt)), inclusive: false }
    if ('lte' in options) this.rangeUpper = { bytes: encodeKey(String(options.lte)), inclusive: true }
    else if ('lt' in options) this.rangeUpper = { bytes: encodeKey(String(options.lt)), inclusive: false }

    this.plan(this.rangeLower, this.rangeUpper)
  }

  /** Prepares the Query for the bounds [lower, upper], or marks the cursor done if they are empty. */
  private plan (lo: Bound | undefined, hi: Bound | undefined): void {
    this.lower = lo
    this.upper = hi
    this.lastKey = undefined
    this.input = undefined
    this.done = this.fetched >= this.limit
    if (this.done) return
    if (lo !== undefined && hi !== undefined) {
      const cmp = compareBytes(lo.bytes, hi.bytes)
      if (cmp > 0 || (cmp === 0 && !(lo.inclusive && hi.inclusive))) { this.done = true; return }
    }

    const names: Record<string, string> = { '#pk': 'pk', '#sk': 'sk' }
    const values: Item = { ':ns': { S: this.store.namespace } }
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
    if (this.withValues) {
      names['#v'] = 'v'
      names['#z'] = 'z'
    }

    this.input = {
      TableName: this.store.tableName,
      KeyConditionExpression: condition,
      ExpressionAttributeNames: names,
      ExpressionAttributeValues: values,
      ProjectionExpression: this.withValues ? '#sk, #v, #z' : '#sk',
      ScanIndexForward: !this.reverse,
      ConsistentRead: this.consistentRead
    }
  }

  /**
   * Moves to the first key at or after `target` (at or before it when reverse), within the
   * original range. Buffered entries are dropped; entries already yielded still count
   * towards the limit.
   */
  seek (target: string): void {
    this.fetched -= this.buffer.length
    this.buffer.length = 0
    const bound: Bound = { bytes: encodeKey(target), inclusive: true }
    if (this.reverse) this.plan(this.rangeLower, tighter(this.rangeUpper, bound, -1))
    else this.plan(tighter(this.rangeLower, bound, 1), this.rangeUpper)
  }

  /** Reads pages until `count` entries are buffered (default one) or the range is exhausted. */
  async fill (count = 1): Promise<void> {
    while (!this.done && this.buffer.length < count) await this.fetchPage()
  }

  /** Takes up to `count` buffered entries, reading pages as needed. */
  async take (count: number): Promise<Entry[]> {
    await this.fill(count)
    return this.buffer.splice(0, count)
  }

  private async fetchPage (): Promise<void> {
    if (this.input === undefined) { this.done = true; return }
    const remaining = this.limit - this.fetched
    const res: any = await this.store.send(new QueryCommand({
      ...this.input,
      Limit: Math.min(this.store.pageSize, remaining === Infinity ? this.store.pageSize : remaining),
      ExclusiveStartKey: this.lastKey
    }), 'Query', this.signal)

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
      await Promise.all(entries.map(async e => { e.value = await this.store.fromItem(byId.get(keyId(e.sk)) as Item) }))
    }
    this.fetched += entries.length
    this.buffer.push(...entries)
  }
}
