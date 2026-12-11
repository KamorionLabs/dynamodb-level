// abstract-level 1 adapter (callback private API), for consumers still on abstract-level 1,
// such as TinaCMS (@tinacms/graphql depends on abstract-level ^1). Import from 'dynamodb-level/v1'.
import {
  AbstractIterator,
  AbstractKeyIterator,
  AbstractLevel,
  AbstractValueIterator,
  type AbstractDatabaseOptions
} from 'abstract-level-1'
import ModuleError from 'module-error'
import type { DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { Cursor, DynamoDBStore, splitOptions, type BatchOperation, type DynamoDBStoreOptions, type Entry, type RangeOptions } from './core.js'

export { encodeKey, decodeKey, compareBytes, MAX_KEY_CODE_UNITS } from './codec.js'
export { MAX_ITEM_BYTES, tableDefinition, type DynamoDBStoreOptions } from './core.js'

type Callback<T = void> = (err?: Error | null, result?: T) => void

export interface DynamoDBLevelOptions extends DynamoDBStoreOptions, AbstractDatabaseOptions<string, string> {}

export class DynamoDBLevel extends AbstractLevel<string | Buffer | Uint8Array, string, string> {
  /** @internal */
  readonly store: DynamoDBStore

  constructor (options: DynamoDBLevelOptions) {
    const [storeOptions, forward] = splitOptions(options)
    const store = new DynamoDBStore(storeOptions)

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

  _open (_options: unknown, callback: Callback): void {
    this.store.open().then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  _close (callback: Callback): void {
    this.store.close()
    this.nextTick(callback)
  }

  _get (key: string, options: { consistentRead?: boolean }, callback: Callback<string>): void {
    this.store.get(key, options).then(value => {
      if (value === undefined) this.nextTick(callback, new ModuleError('Entry not found', { code: 'LEVEL_NOT_FOUND' }))
      else this.nextTick(callback, null, value)
    }, err => this.nextTick(callback, err))
  }

  _getMany (keys: string[], options: { consistentRead?: boolean }, callback: Callback<Array<string | undefined>>): void {
    this.store.getMany(keys, options).then(v => this.nextTick(callback, null, v), err => this.nextTick(callback, err))
  }

  _put (key: string, value: string, _options: unknown, callback: Callback): void {
    this.store.put(key, value).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  _del (key: string, _options: unknown, callback: Callback): void {
    this.store.del(key).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  _batch (operations: BatchOperation[], _options: unknown, callback: Callback): void {
    this.store.batch(operations).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
  }

  _clear (options: RangeOptions, callback: Callback): void {
    this.store.clear(options).then(() => this.nextTick(callback), err => this.nextTick(callback, err))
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

type Shape<T> = (e: Entry) => T

function makeIterator<T> (cursor: Cursor, nextTick: (fn: Function, ...args: any[]) => void, shape: Shape<T>) {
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
      cursor.take(size).then(entries => nextTick(callback, null, entries.map(shape)), err => nextTick(callback, err))
    },
    all (callback: Callback<T[]>): void {
      cursor.take(Infinity).then(entries => nextTick(callback, null, entries.map(shape)), err => nextTick(callback, err))
    }
  }
}

export class DynamoDBIterator extends AbstractIterator<DynamoDBLevel, string, string> {
  private readonly impl: ReturnType<typeof makeIterator<[string, string]>>

  constructor (db: DynamoDBLevel, options: RangeOptions) {
    super(db, options as any)
    const cursor = new Cursor(db.store, options, options.values !== false)
    this.impl = makeIterator(cursor, db.nextTick.bind(db), e => [e.key, e.value as string])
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
    this.impl = makeIterator(new Cursor(db.store, options, false), db.nextTick.bind(db), e => e.key)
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
    this.impl = makeIterator(new Cursor(db.store, options, true), db.nextTick.bind(db), e => e.value as string)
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
