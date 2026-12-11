// abstract-level 3 adapter (promise private API). For abstract-level 1 consumers such as
// TinaCMS, import from 'dynamodb-level/v1' instead.
import {
  AbstractIterator,
  AbstractKeyIterator,
  AbstractLevel,
  AbstractValueIterator,
  type AbstractDatabaseOptions
} from 'abstract-level'
import type { DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { Cursor, DynamoDBStore, splitOptions, type BatchOperation, type DynamoDBStoreOptions, type Entry, type RangeOptions } from './core.js'

export { encodeKey, decodeKey, compareBytes, MAX_KEY_CODE_UNITS } from './codec.js'
export { AbortError, MAX_ITEM_BYTES, tableDefinition, type DynamoDBStoreOptions } from './core.js'

export interface DynamoDBLevelOptions extends DynamoDBStoreOptions, AbstractDatabaseOptions<string, string> {}

interface ReadOptions { consistentRead?: boolean }

export class DynamoDBLevel extends AbstractLevel<string | Buffer | Uint8Array, string, string> {
  /** @internal */
  readonly store: DynamoDBStore

  constructor (options: DynamoDBLevelOptions) {
    const [storeOptions, forward] = splitOptions(options)
    const store = new DynamoDBStore(storeOptions)

    super({
      encodings: { utf8: true },
      permanence: true,
      implicitSnapshots: false,
      explicitSnapshots: false,
      has: true,
      seek: true,
      createIfMissing: false,
      errorIfExists: false,
      deferredOpen: true,
      streams: false,
      signals: { iterators: true }
    } as any, forward as any)

    this.store = store
  }

  get type (): string {
    return 'dynamodb-level'
  }

  get tableName (): string { return this.store.tableName }
  get namespace (): string { return this.store.namespace }
  get consistentRead (): boolean { return this.store.consistentRead }
  get pageSize (): number { return this.store.pageSize }

  /** The client in use; only available while the database is open. */
  get client (): DynamoDBClient {
    return this.store.client
  }

  async _open (_options: unknown): Promise<void> {
    await this.store.open()
  }

  async _close (): Promise<void> {
    this.store.close()
  }

  async _get (key: string, options: ReadOptions): Promise<string | undefined> {
    return await this.store.get(key, options)
  }

  async _getMany (keys: string[], options: ReadOptions): Promise<Array<string | undefined>> {
    return await this.store.getMany(keys, options)
  }

  async _has (key: string, options: ReadOptions): Promise<boolean> {
    return await this.store.has(key, options)
  }

  async _hasMany (keys: string[], options: ReadOptions): Promise<boolean[]> {
    return await this.store.hasMany(keys, options)
  }

  async _put (key: string, value: string, _options: unknown): Promise<void> {
    await this.store.put(key, value)
  }

  async _del (key: string, _options: unknown): Promise<void> {
    await this.store.del(key)
  }

  async _batch (operations: BatchOperation[], _options: unknown): Promise<void> {
    await this.store.batch(operations)
  }

  async _clear (options: RangeOptions): Promise<void> {
    await this.store.clear(options)
  }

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

function cursorFor (db: DynamoDBLevel, options: RangeOptions, withValues: boolean): Cursor {
  return new Cursor(db.store, options, withValues, options.signal as AbortSignal | undefined)
}

async function nextEntry (cursor: Cursor): Promise<Entry | undefined> {
  await cursor.fill()
  return cursor.buffer.shift()
}

export class DynamoDBIterator extends AbstractIterator<DynamoDBLevel, string, string> {
  private readonly cursor: Cursor

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    this.cursor = cursorFor(db, options, options.values !== false)
  }

  async _next (): Promise<[string, string] | undefined> {
    const e = await nextEntry(this.cursor)
    return e === undefined ? undefined : [e.key, e.value as string]
  }

  async _nextv (size: number, _options: unknown): Promise<Array<[string, string]>> {
    return (await this.cursor.take(size)).map(e => [e.key, e.value as string])
  }

  async _all (_options: unknown): Promise<Array<[string, string]>> {
    return (await this.cursor.take(Infinity)).map(e => [e.key, e.value as string])
  }

  _seek (target: string, _options: unknown): void {
    this.cursor.seek(target)
  }
}

export class DynamoDBKeyIterator extends AbstractKeyIterator<DynamoDBLevel, string> {
  private readonly cursor: Cursor

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    this.cursor = cursorFor(db, options, false)
  }

  async _next (): Promise<string | undefined> {
    return (await nextEntry(this.cursor))?.key
  }

  async _nextv (size: number, _options: unknown): Promise<string[]> {
    return (await this.cursor.take(size)).map(e => e.key)
  }

  async _all (_options: unknown): Promise<string[]> {
    return (await this.cursor.take(Infinity)).map(e => e.key)
  }

  _seek (target: string, _options: unknown): void {
    this.cursor.seek(target)
  }
}

export class DynamoDBValueIterator extends AbstractValueIterator<DynamoDBLevel, string, string> {
  private readonly cursor: Cursor

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    this.cursor = cursorFor(db, options, true)
  }

  async _next (): Promise<string | undefined> {
    return (await nextEntry(this.cursor))?.value
  }

  async _nextv (size: number, _options: unknown): Promise<string[]> {
    return (await this.cursor.take(size)).map(e => e.value as string)
  }

  async _all (_options: unknown): Promise<string[]> {
    return (await this.cursor.take(Infinity)).map(e => e.value as string)
  }

  _seek (target: string, _options: unknown): void {
    this.cursor.seek(target)
  }
}

export default DynamoDBLevel
