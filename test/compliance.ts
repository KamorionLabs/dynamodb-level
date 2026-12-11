// abstract-level v1 compliance suite, run against DynamoDB Local.
import { createRequire } from 'node:module'
import test from 'tape'
import { ensureTable, factory } from './helpers.js'

const require = createRequire(import.meta.url)
const suite = require('abstract-level/test')

await ensureTable()

// A tiny page size makes every range test cross page boundaries.
const pageSize = Number(process.env.PAGE_SIZE ?? 3)
suite({ test, factory: (options: object = {}) => factory({ pageSize, ...options }) })
