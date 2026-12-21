import { collect, executeSql, readBatchColumn, valueAt } from 'squirreling'
import { describe, expect, it, vi } from 'vitest'
import { ByteWriter, parquetWrite } from 'hyparquet-writer'
import { fileCatalogCommit } from '../../src/write/commit.js'
import { icebergCreate } from '../../src/create.js'
import { readDataFile, readDataFileBatches } from '../../src/read.js'
import { icebergStageAppend } from '../../src/write/stage.js'
import { icebergDataSource } from '../../src/sql/icebergDataSource.js'
import { icebergQuery } from '../../src/sql/icebergQuery.js'
import { memResolver } from '../helpers.js'

/**
 * @import {AsyncBuffer, SchemaElement} from 'hyparquet'
 * @import {ColumnSource} from 'hyparquet-writer'
 * @import {ExprNode} from 'squirreling'
 * @import {ManifestEntry, Resolver, Schema, TableMetadata} from '../../src/types.js'
 */

/**
 * @param {string} url
 * @returns {boolean}
 */
function isDataUrl(url) {
  return /\/data\/.*\.parquet$/.test(url)
}

/**
 * Wrap a resolver, counting bytes sliced from data parquet files and the set
 * of distinct data files opened.
 *
 * @param {Resolver} inner
 * @returns {{ resolver: Resolver, dataBytes: () => number, dataReads: () => number, dataFilesRead: () => number }}
 */
function countingResolver(inner) {
  let dataBytes = 0
  let dataReads = 0
  /** @type {Set<string>} */
  const dataFiles = new Set()
  /** @type {Resolver} */
  const resolver = {
    async reader(url, byteLength) {
      const r = await inner.reader(url, byteLength)
      if (!isDataUrl(url)) return r
      dataFiles.add(url)
      return {
        byteLength: r.byteLength,
        slice(s, e) {
          dataReads++
          dataBytes += (e ?? r.byteLength) - (s ?? 0)
          return r.slice(s, e)
        },
      }
    },
    writer: inner.writer ? inner.writer.bind(inner) : undefined,
    deleter: inner.deleter ? inner.deleter.bind(inner) : undefined,
  }
  return { resolver, dataBytes: () => dataBytes, dataReads: () => dataReads, dataFilesRead: () => dataFiles.size }
}

/**
 * @param {string} column
 * @param {string} op
 * @param {any} value
 * @returns {ExprNode}
 */
function cmp(column, op, value) {
  return /** @type {ExprNode} */ ({
    type: 'binary', op,
    left: { type: 'identifier', name: column },
    right: { type: 'literal', value },
  })
}

describe('#20 file-level bounds pruning (icebird-written)', () => {
  /** @type {Schema} */
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', required: true, type: 'long' },
      { id: 2, name: 'v', required: false, type: 'int' },
    ],
  }

  /**
   * Build a 3-file unpartitioned table with disjoint id ranges, returning a
   * counting resolver bound to the written bytes.
   *
   * @returns {Promise<{ tableUrl: string, resolver: Resolver, dataFilesRead: () => number }>}
   */
  async function build3FileTable() {
    vi.spyOn(Date, 'now').mockReturnValue(1700000000000)
    const tableUrl = 'mem://prune20'
    const { resolver: memR } = memResolver()
    let metadata = await icebergCreate({ tableUrl, resolver: memR, schema })
    for (const base of [0, 100, 1000]) {
      const records = []
      for (let i = 0; i < 10; i++) records.push({ id: BigInt(base + i), v: base + i })
      const staged = await icebergStageAppend({ tableUrl, metadata, records, resolver: memR })
      metadata = await fileCatalogCommit({ tableUrl, metadata, staged, resolver: memR })
    }
    const { resolver, dataFilesRead } = countingResolver({ reader: memR.reader })
    return { tableUrl, resolver, dataFilesRead }
  }

  it('opens only the data file whose id bounds can match a range predicate', async () => {
    const { tableUrl, resolver, dataFilesRead } = await build3FileTable()
    const source = await icebergDataSource({ tableUrl, resolver })
    const out = []
    for await (const row of source.scan({ where: cmp('id', '>=', 1000n) }).rows()) out.push(row.resolved)

    expect(out.map(r => r?.id).sort((a, b) => Number(a) - Number(b)))
      .toEqual([1000n, 1001n, 1002n, 1003n, 1004n, 1005n, 1006n, 1007n, 1008n, 1009n])
    expect(dataFilesRead()).toBe(1)
  })

  it('opens only the matching file for an equality predicate', async () => {
    const { tableUrl, resolver, dataFilesRead } = await build3FileTable()
    const source = await icebergDataSource({ tableUrl, resolver })
    const out = []
    for await (const row of source.scan({ where: cmp('id', '=', 105n) }).rows()) out.push(row.resolved)

    expect(out).toEqual([{ id: 105n, v: 105 }])
    expect(dataFilesRead()).toBe(1)
  })

  it('reads all files when the predicate spans every file', async () => {
    const { tableUrl, resolver, dataFilesRead } = await build3FileTable()
    const source = await icebergDataSource({ tableUrl, resolver })
    const out = []
    for await (const row of source.scan({ where: cmp('id', '>=', 0n) }).rows()) out.push(row.resolved)

    expect(out.length).toBe(30)
    expect(dataFilesRead()).toBe(3)
  })
})

describe('LIKE prefix pruning', () => {
  /** @type {Schema} */
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 's', required: false, type: 'string' },
      { id: 2, name: 'v', required: false, type: 'int' },
    ],
  }

  /**
   * Three files with disjoint string prefixes and int ranges.
   *
   * @returns {Promise<{ tableUrl: string, resolver: Resolver, dataFilesRead: () => number }>}
   */
  async function buildTable() {
    vi.spyOn(Date, 'now').mockReturnValue(1700000000000)
    const tableUrl = 'mem://like-prefix'
    const { resolver: memR } = memResolver()
    let metadata = await icebergCreate({ tableUrl, resolver: memR, schema })
    for (const [i, word] of ['apple', 'banana', 'cherry'].entries()) {
      const records = []
      for (let j = 0; j < 5; j++) records.push({ s: `${word}-${j}`, v: i * 100 + j })
      const staged = await icebergStageAppend({ tableUrl, metadata, records, resolver: memR })
      metadata = await fileCatalogCommit({ tableUrl, metadata, staged, resolver: memR })
    }
    const { resolver, dataFilesRead } = countingResolver({ reader: memR.reader })
    return { tableUrl, resolver, dataFilesRead }
  }

  it('opens only the file whose string bounds can match a LIKE prefix', async () => {
    const { tableUrl, resolver, dataFilesRead } = await buildTable()
    const t = await icebergDataSource({ tableUrl, resolver })
    const rows = await collect(executeSql({ tables: { t }, query: 'SELECT s FROM t WHERE s LIKE \'banana-%\'' }))
    expect(rows.map(r => r.s).sort()).toEqual(['banana-0', 'banana-1', 'banana-2', 'banana-3', 'banana-4'])
    expect(dataFilesRead()).toBe(1)
  })

  it('keeps LIKE on a non-string column exact', async () => {
    const { tableUrl, resolver } = await buildTable()
    const t = await icebergDataSource({ tableUrl, resolver })
    const rows = await collect(executeSql({ tables: { t }, query: 'SELECT v FROM t WHERE v LIKE \'10%\'' }))
    expect(rows.map(r => r.v).sort()).toEqual([100, 101, 102, 103, 104])
  })
})

describe('#21 row-group pruning (readDataFile)', () => {
  /** @type {Schema} */
  const schemaV = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'v', required: false, type: 'int' }],
  }
  /** @type {Schema} */
  const schemaVP = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'v', required: false, type: 'int' },
      { id: 2, name: 'payload', required: false, type: 'string' },
    ],
  }

  /**
   * Write a single parquet file with `rowGroupSize` rows per group (so the
   * file has many disjoint-range row groups), into a counting resolver. When
   * `payloadBytes` > 0 a large string column is added so the file exceeds
   * hyparquet's 512KB whole-file prefetch threshold and per-row-group byte
   * reads become observable.
   *
   * @param {object} opts
   * @param {number} opts.count
   * @param {number} opts.rowGroupSize
   * @param {boolean} opts.statistics
   * @param {number} [opts.payloadBytes]
   * @param {number} [opts.payloadCardinality] distinct payload values, defaults to count
   * @param {boolean} [opts.offsetIndex]
   * @param {number} [opts.pageSize]
   * @returns {{ resolver: Resolver, dataBytes: () => number, dataReads: () => number, dataEntry: ManifestEntry, metadata: TableMetadata, schema: Schema, count: number }}
   */
  function writeFile({ count, rowGroupSize, statistics, payloadBytes = 0, payloadCardinality = count, offsetIndex, pageSize }) {
    const schema = payloadBytes > 0 ? schemaVP : schemaV
    const values = []
    /** @type {string[]} */
    const payloads = []
    for (let i = 0; i < count; i++) {
      values.push(i)
      if (payloadBytes > 0) {
        // Reuse each distinct string so a large dictionary test only pads it once.
        payloads.push(i < payloadCardinality ? String(i).padEnd(payloadBytes, 'x') : payloads[i % payloadCardinality])
      }
    }
    /** @type {ColumnSource[]} */
    const columnData = [{ name: 'v', data: values }]
    /** @type {SchemaElement[]} */
    const parquetSchema = [
      { name: 'root', num_children: payloadBytes > 0 ? 2 : 1 },
      { name: 'v', type: 'INT32', repetition_type: 'OPTIONAL', field_id: 1 },
    ]
    if (payloadBytes > 0) {
      columnData.push({ name: 'payload', data: payloads })
      parquetSchema.push({ name: 'payload', type: 'BYTE_ARRAY', converted_type: 'UTF8', repetition_type: 'OPTIONAL', field_id: 2 })
    }
    const writer = new ByteWriter()
    parquetWrite({
      writer,
      columnData,
      schema: parquetSchema,
      kvMetadata: [{ key: 'iceberg.schema', value: JSON.stringify(schema) }],
      codec: 'UNCOMPRESSED',
      offsetIndex,
      pageSize,
      statistics,
      rowGroupSize,
    })
    const bytes = writer.getBytes()
    const filePath = 'mem://data/file.parquet'
    /** @type {Resolver} */
    const inner = {
      reader() {
        return {
          byteLength: bytes.byteLength,
          slice(start, end = bytes.byteLength) {
            const s = bytes.subarray(start, end)
            return s.buffer.slice(s.byteOffset, s.byteOffset + s.byteLength)
          },
        }
      },
    }
    const { resolver, dataBytes, dataReads } = countingResolver(inner)
    /** @type {ManifestEntry} */
    const dataEntry = {
      status: 1,
      sequence_number: 0n,
      partition_spec_id: 0,
      data_file: {
        content: 0,
        file_path: filePath,
        file_format: 'parquet',
        partition: {},
        record_count: BigInt(count),
        file_size_in_bytes: BigInt(bytes.byteLength),
      },
    }
    /** @type {TableMetadata} */
    const metadata = {
      'format-version': 2,
      'table-uuid': 'test',
      location: 'mem://table',
      'last-sequence-number': 0,
      'last-updated-ms': 0,
      'last-column-id': payloadBytes > 0 ? 2 : 1,
      'current-schema-id': 0,
      schemas: [schema],
      'default-spec-id': 0,
      'partition-specs': [{ 'spec-id': 0, fields: [] }],
      'last-partition-id': payloadBytes > 0 ? 2 : 1,
      'sort-orders': [{ 'order-id': 0, fields: [] }],
      'default-sort-order-id': 0,
    }
    return { resolver, dataBytes, dataReads, dataEntry, metadata, schema, count }
  }

  /**
   * @param {{ resolver: Resolver, dataEntry: ManifestEntry, metadata: TableMetadata, schema: Schema, count: number }} f
   * @param {any} filter
   * @returns {Promise<any[]>}
   */
  async function read(f, filter) {
    const rows = []
    for await (const batch of readDataFile({
      dataEntry: f.dataEntry,
      fileRowStart: 0,
      fileRowEnd: f.count,
      schema: f.schema,
      metadata: f.metadata,
      resolver: f.resolver,
      rowLineage: false,
      positionDeletesMap: new Map(),
      equalityDeleteGroups: [],
      filter,
    })) {
      for (const row of batch) rows.push(row)
    }
    return rows
  }

  /**
   * @param {{ resolver: Resolver, dataEntry: ManifestEntry, metadata: TableMetadata, schema: Schema }} f
   * @param {any} filter
   * @returns {Promise<any[]>}
   */
  async function readPreparedPayload(f, filter) {
    const values = []
    for await (const batch of readDataFileBatches({
      dataEntry: f.dataEntry,
      schema: f.schema,
      metadata: f.metadata,
      resolver: f.resolver,
      fields: [{ id: 2, name: 'payload', dataType: { type: 'unknown' }, nullable: true }],
      positionDeletesMap: new Map(),
      equalityDeleteGroups: [],
      filter,
    })) {
      const vector = await readBatchColumn({ batch, columnIndex: 0 })
      for (let index = 0; index < vector.length; index++) values.push(valueAt(vector, index))
    }
    return values
  }

  it('reads fewer bytes for a selective predicate on a multi-row-group file', async () => {
    // 8 single-row groups, each carrying a ~100KB payload so the file exceeds
    // the 512KB whole-file prefetch threshold; v ranges are [0]..[7].
    const full = writeFile({ count: 8, rowGroupSize: 1, statistics: true, payloadBytes: 100_000 })
    const fullRows = await read(full, undefined)

    const selective = writeFile({ count: 8, rowGroupSize: 1, statistics: true, payloadBytes: 100_000 })
    // v >= 7 matches only the last row group; the other 7 are pruned by stats,
    // so their ~100KB payload chunks are never fetched.
    const selRows = await read(selective, { v: { $gte: 7 } })

    expect(fullRows.length).toBe(8)
    expect(selRows.length).toBe(1)
    expect(selRows[0].v).toBe(7)
    // Reads roughly one row group instead of eight.
    expect(selective.dataBytes()).toBeLessThan(full.dataBytes() / 2)
  })

  it('prunes prepared ranges before decoding a deferred payload column', async () => {
    const full = writeFile({ count: 8, rowGroupSize: 1, statistics: true, payloadBytes: 100_000 })
    expect(await readPreparedPayload(full, undefined)).toHaveLength(8)

    const selective = writeFile({ count: 8, rowGroupSize: 1, statistics: true, payloadBytes: 100_000 })
    const payloads = await readPreparedPayload(selective, { v: { $eq: 7 } })
    expect(payloads).toHaveLength(1)
    expect(payloads[0]).toMatch(/^7x/)
    expect(selective.dataBytes()).toBeLessThan(full.dataBytes() / 2)
  })

  /**
   * @param {boolean} offsetIndex
   * @returns {Promise<{select: (positions: number[]) => Promise<number[]>, dataBytes: () => number}>}
   */
  async function sparsePayloadFixture(offsetIndex) {
    const f = writeFile({
      count: 4096, rowGroupSize: 2048, statistics: true, payloadBytes: 1024, pageSize: 64 * 1024, offsetIndex,
    })
    const batches = readDataFileBatches({
      dataEntry: f.dataEntry,
      schema: f.schema,
      metadata: f.metadata,
      resolver: f.resolver,
      fields: [{ id: 2, name: 'payload', dataType: { type: 'string' }, nullable: true }],
      fileRowStart: 2100,
      fileRowEnd: 4000,
    })
    const { value: batch } = await batches.next()
    if (!batch) throw new Error('missing batch')

    /**
     * @param {number[]} positions
     * @returns {Promise<number[]>}
     */
    async function select(positions) {
      const vectorSelection = new Uint32Array(positions)
      const vector = await readBatchColumn({
        batch,
        columnIndex: 0,
        selection: { type: 'indices', indices: vectorSelection, length: batch.selection.length },
      })
      return positions.map((_, i) => parseInt(String(valueAt(vector, i)), 10))
    }
    return { select, dataBytes: f.dataBytes }
  }

  it('keeps the original row offset while overlapping column reads resolve', async () => {
    const { select } = await sparsePayloadFixture(true)
    const results = await Promise.all([
      select([100, 101]),
      select([101]),
      select([900]),
      select([0, 1800]),
    ])
    expect(results).toEqual([[2200, 2201], [2201], [3000], [2100, 3900]])
  })

  it('skips indexed payload pages and reads a skipped gap only when requested', async () => {
    const { select, dataBytes } = await sparsePayloadFixture(true)
    expect(await select([0, 0, 1800])).toEqual([2100, 2100, 3900])
    const bytes = dataBytes()
    expect(bytes).toBeLessThan(512 * 1024)
    expect(await select([1800])).toEqual([3900])
    expect(dataBytes()).toBe(bytes)
    expect(await select([900])).toEqual([3000])
    expect(dataBytes()).toBeGreaterThan(bytes)
    expect(await select([1800, 0])).toEqual([3900, 2100])
  })

  it('reuses one covering range when the payload has no offset index', async () => {
    const { select, dataBytes } = await sparsePayloadFixture(false)
    expect(await select([0, 0, 1800])).toEqual([2100, 2100, 3900])
    const bytes = dataBytes()
    expect(bytes).toBeGreaterThan(1024 * 1024)
    expect(await select([1800])).toEqual([3900])
    expect(await select([900])).toEqual([3000])
    expect(await select([1800, 0])).toEqual([3900, 2100])
    expect(dataBytes()).toBe(bytes)
  })

  it('reuses the filter decode instead of sparse reads for a filtered payload', async () => {
    const f = writeFile({
      count: 4096, rowGroupSize: 4096, statistics: true, payloadBytes: 1024, pageSize: 64 * 1024, offsetIndex: true,
    })
    const wanted = [0, 3900].map(i => String(i).padEnd(1024, 'x'))
    const batches = readDataFileBatches({
      dataEntry: f.dataEntry,
      schema: f.schema,
      metadata: f.metadata,
      resolver: f.resolver,
      fields: [{ id: 2, name: 'payload', dataType: { type: 'string' }, nullable: true }],
      filter: { payload: { $in: wanted } },
      applyFilter: true,
    })
    const { value: batch } = await batches.next()
    if (!batch) throw new Error('missing batch')
    expect(batch.selection).toMatchObject({ type: 'indices' })
    const before = f.dataReads()
    const vector = await readBatchColumn({ batch, columnIndex: 0, selection: batch.selection })
    expect([0, 1].map(i => parseInt(String(valueAt(vector, i)), 10))).toEqual([0, 3900])
    expect(f.dataReads()).toBe(before)
  })

  it('caps sparse payload reads at four spans even with six large gaps', async () => {
    const f = writeFile({ count: 4096, rowGroupSize: 4096, statistics: true, payloadBytes: 1024, pageSize: 32 * 1024 })
    const positions = [0, 640, 1280, 1920, 2560, 3200, 3840]
    const batches = readDataFileBatches({
      dataEntry: f.dataEntry,
      schema: f.schema,
      metadata: f.metadata,
      resolver: f.resolver,
      fields: [{ id: 2, name: 'payload', dataType: { type: 'string' }, nullable: true }],
    })
    const { value: batch } = await batches.next()
    if (!batch) throw new Error('missing batch')
    const before = f.dataReads()
    const vector = await readBatchColumn({
      batch,
      columnIndex: 0,
      selection: { type: 'indices', indices: new Uint32Array(positions), length: f.count },
    })
    expect(positions.map((_, i) => parseInt(String(valueAt(vector, i)), 10))).toEqual(positions)
    // Four data ranges plus at most one offset index.
    expect(f.dataReads() - before).toBeLessThanOrEqual(5)
    expect(f.dataBytes()).toBeLessThan(3 * 1024 * 1024)
  })

  it('does not split a sparse read when the gap is smaller than the dictionary', async () => {
    // 512 distinct 4KB strings: a ~2MB dictionary and 9 bits per row, so the
    // skipped index pages (~670KB) cost less than a second dictionary read.
    const f = writeFile({
      count: 700_000, rowGroupSize: 700_000, statistics: true, payloadBytes: 4096, payloadCardinality: 512,
      pageSize: 32 * 1024, offsetIndex: true,
    })
    const positions = [0, 600_000]
    const batches = readDataFileBatches({
      dataEntry: f.dataEntry,
      schema: f.schema,
      metadata: f.metadata,
      resolver: f.resolver,
      fields: [{ id: 2, name: 'payload', dataType: { type: 'string' }, nullable: true }],
    })
    const { value: batch } = await batches.next()
    if (!batch) throw new Error('missing batch')
    const before = f.dataReads()
    const vector = await readBatchColumn({
      batch,
      columnIndex: 0,
      selection: { type: 'indices', indices: new Uint32Array(positions), length: f.count },
    })
    expect(positions.map((_, i) => parseInt(String(valueAt(vector, i)), 10))).toEqual([0, 600_000 % 512])
    // One covering range, with the dictionary read once. The offset index is
    // served from the cached footer read.
    expect(f.dataReads() - before).toBe(1)
  })

  it('falls back to a full decode (correctly) when row-group stats are absent', async () => {
    // Many single-row groups, NO statistics: hyparquet cannot stat-skip, so it
    // must decode every group and match per-row. Result must still be correct.
    const f = writeFile({ count: 50, rowGroupSize: 1, statistics: false })
    const all = await read(f, undefined)
    const filtered = await read(f, { v: { $gte: 25 } })

    expect(all.length).toBe(50)
    expect(filtered).toEqual(all.filter(r => r.v >= 25))
    expect(filtered.length).toBe(25)
  })
})

describe('timestamp predicate pushdown on a day-partitioned table', () => {
  /** @type {Schema} */
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', required: true, type: 'long' },
      { id: 2, name: 'message_created_at', required: false, type: 'timestamptz' },
    ],
  }
  /** @type {import('../../src/types.js').PartitionSpec} */
  const partitionSpec = {
    'spec-id': 0,
    fields: [{ 'source-id': 2, 'field-id': 1000, name: 'created_day', transform: 'day' }],
  }
  const days = ['2026-08-04', '2026-08-05', '2026-08-06']

  /**
   * Build a table partitioned by day(message_created_at) with one data file
   * per day (a single append; the writer groups records by partition tuple).
   *
   * @returns {Promise<{ tableUrl: string, resolver: Resolver, dataFilesRead: () => number }>}
   */
  async function buildDayPartitionedTable() {
    vi.spyOn(Date, 'now').mockReturnValue(1700000000000)
    const tableUrl = 'mem://events'
    const { resolver: memR } = memResolver()
    const metadata = await icebergCreate({ tableUrl, resolver: memR, schema, partitionSpec })
    const records = []
    let id = 0n
    for (const day of days) {
      for (const hour of ['01', '09', '17']) {
        records.push({ id: id++, message_created_at: new Date(`${day}T${hour}:30:00Z`) })
      }
    }
    const staged = await icebergStageAppend({ tableUrl, metadata, records, resolver: memR })
    await fileCatalogCommit({ tableUrl, metadata, staged, resolver: memR })
    const { resolver, dataFilesRead } = countingResolver({ reader: memR.reader })
    return { tableUrl, resolver, dataFilesRead }
  }

  /**
   * @param {string} where
   * @returns {Promise<{ rows: Record<string, any>[], dataFilesRead: number }>}
   */
  async function query(where) {
    const { tableUrl, resolver, dataFilesRead } = await buildDayPartitionedTable()
    const source = await icebergDataSource({ tableUrl, resolver })
    const result = await icebergQuery({
      query: `SELECT id, message_created_at FROM events WHERE ${where} ORDER BY id`,
      tables: { events: source },
    })
    const rows = await collect(result)
    return { rows, dataFilesRead: dataFilesRead() }
  }

  it('prunes days for a bare string bound as it does for a TIMESTAMP literal', async () => {
    const { rows, dataFilesRead } = await query('message_created_at >= \'2026-08-06T00:00:00Z\'')
    expect(rows.map(r => r.id)).toEqual([6n, 7n, 8n])
    expect(dataFilesRead).toBe(1)
  })

  it('prunes days for a bare date-only string BETWEEN', async () => {
    const { rows, dataFilesRead } = await query('message_created_at BETWEEN \'2026-08-05\' AND \'2026-08-05T23:59:59Z\'')
    expect(rows.map(r => r.id)).toEqual([3n, 4n, 5n])
    expect(dataFilesRead).toBe(1)
  })

  it('skips files from days that cannot match a >= TIMESTAMP predicate', async () => {
    const { rows, dataFilesRead } = await query('message_created_at >= TIMESTAMP \'2026-08-06T00:00:00Z\'')
    expect(rows.map(r => r.id)).toEqual([6n, 7n, 8n])
    expect(dataFilesRead).toBe(1)
  })

  it('returns the same rows as engine-side filtering', async () => {
    // Casting the column prevents pushdown even though the cast is an identity.
    // Adding an unsupported conjunct alone now preserves timestamp pruning.
    const pushed = await query('message_created_at >= TIMESTAMP \'2026-08-06T00:00:00Z\'')
    const mixed = await query('message_created_at >= TIMESTAMP \'2026-08-06T00:00:00Z\' AND id + 0 >= 0')
    const engine = await query('CAST(message_created_at AS TIMESTAMP) >= TIMESTAMP \'2026-08-06T00:00:00Z\'')
    expect(pushed.rows).toEqual(engine.rows)
    expect(mixed.rows).toEqual(engine.rows)
    expect(mixed.dataFilesRead).toBe(1)
    expect(engine.dataFilesRead).toBe(3)
    expect(pushed.dataFilesRead).toBe(1)
  })

  it('prunes to two files for a < TIMESTAMP mid-range boundary', async () => {
    const { rows, dataFilesRead } = await query('message_created_at < TIMESTAMP \'2026-08-06T00:00:00Z\'')
    expect(rows.map(r => r.id)).toEqual([0n, 1n, 2n, 3n, 4n, 5n])
    expect(dataFilesRead).toBe(2)
  })

  it('prunes to one file for an equality on a single instant', async () => {
    const { rows, dataFilesRead } = await query('message_created_at = TIMESTAMP \'2026-08-05T09:30:00Z\'')
    expect(rows.map(r => r.id)).toEqual([4n])
    expect(dataFilesRead).toBe(1)
  })

  it('prunes to one file for an IN list of same-day instants', async () => {
    const { rows, dataFilesRead } = await query(
      'message_created_at IN (TIMESTAMP \'2026-08-05T01:30:00Z\', TIMESTAMP \'2026-08-05T17:30:00Z\')')
    expect(rows.map(r => r.id)).toEqual([3n, 5n])
    expect(dataFilesRead).toBe(1)
  })

  it('keeps the boundary day for BETWEEN-style range predicates', async () => {
    const { rows, dataFilesRead } = await query(
      'message_created_at >= TIMESTAMP \'2026-08-05T00:00:00Z\' AND message_created_at < TIMESTAMP \'2026-08-06T00:00:00Z\'')
    expect(rows.map(r => r.id)).toEqual([3n, 4n, 5n])
    expect(dataFilesRead).toBe(1)
  })
})
