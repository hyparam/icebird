import { parquetScan } from 'hyparquet'
import { collect, executeSql, parseSql, readBatchColumn, valueAt } from 'squirreling'
import { describe, expect, it, vi } from 'vitest'
import { icebergMetadata } from '../../src/metadata.js'
import { icebergDataSource } from '../../src/sql/icebergDataSource.js'
import { localResolver, memResolver } from '../helpers.js'

import { icebergCreate } from '../../src/create.js'
import { fileCatalogCommit } from '../../src/write/commit.js'
import { icebergStageAppend } from '../../src/write/stage.js'
import { icebergStagePositionDelete } from '../../src/write/stage-position-delete.js'

/**
 * @import {AsyncDataSource, ExprNode} from 'squirreling'
 * @import {ScanColumnResults} from 'squirreling/src/types.js'
 * @import {Resolver} from '../../src/types.js'
 */

describe.concurrent('icebergDataSource', () => {
  it('counts metadata rows with null partitions and position deletes', async () => {
    const { resolver } = memResolver()
    const reads = vi.spyOn(resolver, 'reader')
    const tableUrl = 'mem://count-research'
    let metadata = await icebergCreate({
      tableUrl,
      resolver,
      schema: {
        type: 'struct', 'schema-id': 0,
        fields: [{ id: 1, name: 'id', type: 'int', required: true }, { id: 2, name: 'date', type: 'string', required: false }],
      },
      partitionSpec: { 'spec-id': 0, fields: [{ 'source-id': 2, 'field-id': 1000, name: 'date', transform: 'identity' }] },
    })
    const groups = [
      [{ id: 1, date: '2026-08-01' }, { id: 2, date: '2026-08-01' }],
      [{ id: 3, date: '2026-09-01' }, { id: 4, date: '2026-09-01' }],
      [{ id: 5, date: null }],
    ]
    const files = []
    for (const records of groups) {
      const staged = await icebergStageAppend({ tableUrl, metadata, records, resolver })
      files.push(staged.writtenFiles[0])
      metadata = await fileCatalogCommit({ tableUrl, metadata, staged, resolver })
    }
    const queries = [
      'SELECT COUNT(*) AS n FROM t',
      'SELECT id, date FROM t ORDER BY id',
      'SELECT date FROM t ORDER BY date LIMIT 2 OFFSET 1',
      'SELECT COUNT(*) AS n FROM t WHERE date >= \'2026-09-01\'',
      'SELECT date, COUNT(*) AS n FROM t GROUP BY date ORDER BY date',
      'SELECT COUNT(*) AS n FROM t WHERE date IS NULL',
      'SELECT COUNT(*) AS n FROM t WHERE date IS NOT NULL',
      'SELECT COUNT(*) AS n FROM t WHERE date = \'never\'',
    ]
    let expectedRows = groups.flat()
    for (let stage = 0; stage < 4; stage++) {
      if (stage > 0) {
        const deletes = stage < 3
          ? [{ file_path: files[1], pos: 0 }]
          : [{ file_path: files[0], pos: 0 }, { file_path: files[0], pos: 1 }]
        const staged = await icebergStagePositionDelete({ tableUrl, metadata, resolver, deletes })
        metadata = await fileCatalogCommit({ tableUrl, metadata, staged, resolver })
        expectedRows = expectedRows.filter(row => stage < 3 ? row.id !== 3 : row.id > 2)
      }
      const source = await icebergDataSource({ tableUrl, metadata, resolver })
      for (const query of queries) {
        const expected = await collect(executeSql({ tables: { t: expectedRows }, query }))
        const actual = await collect(executeSql({ tables: { t: source }, query }))
        expect(actual).toEqual(expected)
      }
      const prepared = source.prepareScan({ columns: [{ field: 2, phase: 0, purpose: 'output', mode: 'required' }] })
      reads.mockClear()
      const batches = []
      for await (const batch of prepared.batches()) batches.push(batch)
      // Each scan reads its manifests, but no parquet data.
      expect(reads.mock.calls.filter(([path]) => path.endsWith('.parquet'))).toEqual([])
      expect(batches.every(batch => batch.columns.every(column => 'type' in column && column.type === 'constant'))).toEqual(true)
      expect(batches.reduce((sum, batch) => sum + batch.selection.length, 0)).toEqual(expectedRows.length)
    }
    // Renames resolve by source field id, retaining the old partition name.
    const renamedMetadata = structuredClone(metadata)
    for (const schema of renamedMetadata.schemas) {
      const field = schema.fields.find(field => field.id === 2)
      if (field) field.name = 'calendar'
    }
    const renamedSource = await icebergDataSource({ tableUrl, metadata: renamedMetadata, resolver })
    const renamed = renamedSource.prepareScan({ columns: [{ field: 2, phase: 0, purpose: 'output', mode: 'required' }] })
    const values = []
    for await (const batch of renamed.batches()) {
      const column = batch.columns[0]
      expect('type' in column && column.type).toEqual('constant')
      if ('type' in column && column.type === 'constant') values.push(column.value)
    }
    expect(values.sort()).toEqual(['2026-09-01', null].sort())
    const controller = new AbortController()
    controller.abort(new Error('count cancelled'))
    await expect(renamed.batches({ signal: controller.signal })[Symbol.asyncIterator]().next()).rejects.toThrow('count cancelled')

    const deletedSource = await icebergDataSource({
      tableUrl: 's3://hyperparam-iceberg/java/bunnies', metadataFileName: 'v5.metadata.json',
      resolver: localResolver(new URL('../files', import.meta.url).pathname),
    })
    const legacy = { columns: deletedSource.columns, scan: deletedSource.scan }
    const expected = await collect(executeSql({ tables: { t: legacy }, query: queries[0] }))
    expect(await collect(executeSql({ tables: { t: deletedSource }, query: queries[0] }))).toEqual(expected)
  })

  const tableUrl = 's3://hyperparam-iceberg/java/bunnies'
  const resolver = localResolver('test/files')

  // spark/bunnies has the snapshot history we need for time travel.
  const sparkTableUrl = 's3://hyperparam-iceberg/spark/bunnies'

  it('throws for missing tableUrl', async () => {
    await expect(() => icebergDataSource({ tableUrl: '' }))
      .rejects.toThrow('tableUrl is required')
  })

  it('exposes columns and a row count for a v2 table', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    expect(source.numRows).toBe(21)
    expect(source.columns).toEqual([
      'Breed Name',
      'Average Weight',
      'Fur Length',
      'Lifespan',
      'Origin Country',
      'Ear Type',
      'Temperament',
      'Popularity Rank',
    ])
    expect(source.schema.fields.map(field => field.name)).toEqual(source.columns)
  })

  it('honors appliedWhere for defaulted fields absent from older files, before LIMIT', async () => {
    const metadata = await icebergMetadata({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const schema = metadata.schemas.find(schema => schema['schema-id'] === metadata['current-schema-id'])
    if (!schema) throw new Error('expected current schema')
    schema.fields.push({ id: 100, name: 'defaulted', type: 'double', required: false, 'initial-default': 42 })
    const source = await icebergDataSource({ tableUrl, resolver, metadata })
    for (const mode of ['rows', 'columns']) {
      for (const [predicate, expected] of [
        ['defaulted = 99', []],
        ['defaulted = 42 AND "Popularity Rank" >= 20', [20n]],
        ['defaulted = 99 OR "Popularity Rank" >= 20', [20n]],
      ]) {
        const statement = parseSql({ query: `SELECT "Popularity Rank" FROM t WHERE ${predicate}` })
        if (statement.type !== 'select') throw new Error('expected SELECT')
        const options = { where: statement.where, limit: 1 }
        const values = []
        if (mode === 'rows') {
          const result = source.scan({ ...options, columns: ['Popularity Rank'] })
          expect(result.appliedWhere).toBe(true)
          for await (const row of result.rows()) values.push(row.resolved?.['Popularity Rank'])
        } else {
          const result = source.scanColumn({ ...options, column: 'Popularity Rank' })
          if (!('chunks' in result)) throw new Error('expected column scan hints')
          expect(result.appliedWhere).toBe(true)
          for await (const chunk of result.chunks()) values.push(...Array.from(chunk))
        }
        expect(values).toEqual(expected)
      }
    }
  })

  it('keeps parquet columns deferred and reads only a requested selection', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const prepared = source.prepareScan({
      columns: [
        { field: 1, phase: 1, purpose: 'output', mode: 'deferred' },
        { field: 8, phase: 0, purpose: 'filter', mode: 'required' },
      ],
    })
    const iterator = prepared.batches()[Symbol.asyncIterator]()
    const first = await iterator.next()
    expect(first.done).toBe(false)
    if (first.done) throw new Error('expected a parquet batch')
    const batch = first.value
    expect(batch.columns.every(column => 'read' in column)).toBe(true)

    const allNames = await readBatchColumn({ batch, columnIndex: 0 })
    expect(allNames.type).toBe('values')
    const last = batch.selection.length - 1
    const selection = {
      type: /** @type {const} */ ('indices'),
      indices: new Uint32Array([1, last]),
      length: batch.selection.length,
    }
    const selectedNames = await readBatchColumn({ batch, columnIndex: 0, selection })
    expect(selectedNames.type).toBe('selected')
    if (selectedNames.type !== 'selected') throw new Error('expected selected vector')
    expect(selectedNames.source).toBe(allNames)
    expect(selectedNames.length).toBe(2)
    expect(valueAt(selectedNames, 0)).toEqual(valueAt(allNames, 1))
    expect(valueAt(selectedNames, 1)).toEqual(valueAt(allNames, last))

    const rankRange = {
      type: /** @type {const} */ ('range'),
      start: 1,
      end: last,
      length: batch.selection.length,
    }
    const rangeRanks = await readBatchColumn({ batch, columnIndex: 1, selection: rankRange })
    const rankSelection = {
      type: /** @type {const} */ ('indices'),
      indices: new Uint32Array([2, last - 1]),
      length: batch.selection.length,
    }
    const selectedRanks = await readBatchColumn({ batch, columnIndex: 1, selection: rankSelection })
    expect(selectedRanks.type).toBe('selected')
    if (selectedRanks.type !== 'selected') throw new Error('expected selected vector')
    expect(selectedRanks.source).toBe(rangeRanks)
    expect(valueAt(selectedRanks, 0)).toEqual(valueAt(rangeRanks, 1))
    expect(valueAt(selectedRanks, 1)).toEqual(valueAt(rangeRanks, rangeRanks.length - 1))
    await iterator.return?.()
  })

  it('executes through native prepared batches without calling legacy scan hooks', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    /** @type {AsyncDataSource} */
    const preparedOnly = {
      ...source,
      scan() {
        throw new Error('legacy scan should not run')
      },
      scanColumn() {
        throw new Error('legacy scanColumn should not run')
      },
    }
    const result = await collect(executeSql({
      tables: { bunnies: preparedOnly },
      query: 'SELECT "Breed Name" FROM bunnies WHERE "Popularity Rank" > 18 LIMIT 2',
    }))
    expect(result).toHaveLength(2)
    expect(result.every(row => typeof row['Breed Name'] === 'string')).toBe(true)
  })

  it('applies position and equality deletes without falling back to legacy scan hooks', async () => {
    const fixtures = [
      {
        tableUrl: sparkTableUrl,
        metadataFileName: 'v3.metadata.json',
        query: 'SELECT "Breed Name", "Popularity Rank" FROM bunnies',
      },
      {
        tableUrl,
        metadataFileName: 'v5.metadata.json',
        query: 'SELECT "Breed Name", "Popularity Rank" FROM bunnies WHERE "Popularity Rank" > 10',
      },
    ]
    for (const fixture of fixtures) {
      const { query, ...sourceOptions } = fixture
      const source = await icebergDataSource({ ...sourceOptions, resolver })
      const where = fixture.metadataFileName === 'v5.metadata.json' ? /** @type {ExprNode} */ ({
        type: 'binary',
        op: '>',
        left: { type: 'identifier', name: 'Popularity Rank' },
        right: { type: 'literal', value: 10n },
      }) : undefined
      const expected = []
      for await (const row of source.scan({
        columns: ['Breed Name', 'Popularity Rank'],
        where,
      }).rows()) expected.push(row.resolved)
      /** @type {AsyncDataSource} */
      const preparedOnly = {
        ...source,
        scan() {
          throw new Error('legacy scan should not run')
        },
        scanColumn() {
          throw new Error('legacy scanColumn should not run')
        },
      }
      const result = await collect(executeSql({
        tables: { bunnies: preparedOnly },
        query,
      }))
      expect(result).toEqual(expected)
    }
  })

  it('preserves deletes with mixed predicates through prepared and legacy scans', async () => {
    for (const mode of ['prepared', 'legacy']) {
      for (const fixture of [
        { tableUrl: sparkTableUrl, metadataFileName: 'v3.metadata.json' },
        { tableUrl, metadataFileName: 'v5.metadata.json' },
      ]) {
        const source = await icebergDataSource({ ...fixture, resolver })
        const records = []
        for await (const row of source.scan({}).rows()) {
          if (!row.resolved) throw new Error('expected resolved Icebird row')
          records.push(row.resolved)
        }
        const query = 'SELECT "Breed Name", "Popularity Rank" FROM t WHERE "Popularity Rank" > 5 AND "Breed Name" LIKE \'%a%\' ORDER BY "Popularity Rank" LIMIT 2 OFFSET 1'
        const expected = await collect(executeSql({ tables: { t: records }, query }))
        const table = mode === 'prepared' ? source : { columns: source.columns, scan: source.scan }
        expect(await collect(executeSql({ tables: { t: table }, query }))).toEqual(expected)
        expect(expected).toHaveLength(2)

        // Empty projections must still count rows after position/equality deletes.
        const emptyRows = []
        for await (const row of source.scan({ columns: [] }).rows()) emptyRows.push(row)
        expect(emptyRows).toHaveLength(records.length)
      }
    }
  })

  it('uses the supplied parquet scanner for row, column, prepared and filtered Top-K scans', async () => {
    const scan = vi.fn(parquetScan)
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json', parquetScan: scan })
    const column = 'Popularity Rank'
    const rows = await Array.fromAsync(source.scan({ columns: [column], limit: 1 }).rows())
    expect(rows[0].resolved).toEqual({ [column]: 1n })
    expect(scan).toHaveBeenCalled()
    scan.mockClear()

    const resultColumn = source.scanColumn({ column, limit: 1 })
    if (!('chunks' in resultColumn)) throw new Error('expected column chunks')
    const chunks = await Array.fromAsync(resultColumn.chunks())
    expect(chunks[0][0]).toBe(1n)
    expect(scan).toHaveBeenCalled()
    scan.mockClear()

    for (const query of [
      'SELECT "Popularity Rank" FROM t LIMIT 1',
      'SELECT "Popularity Rank" FROM t WHERE "Popularity Rank" > 0 ORDER BY "Popularity Rank" LIMIT 1',
    ]) {
      const result = await collect(executeSql({ tables: { t: source }, query }))
      expect(result).toEqual([{ [column]: 1n }])
      expect(scan).toHaveBeenCalled()
      scan.mockClear()
    }
  })

  it('streams all rows via scan()', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const { rows, appliedWhere, appliedLimitOffset } = source.scan({})
    expect(appliedWhere).toBe(false)
    expect(appliedLimitOffset).toBe(true)

    const out = []
    for await (const row of rows()) {
      out.push(row.resolved)
    }
    expect(out).toHaveLength(21)
    expect(out[0]).toMatchObject({
      'Breed Name': 'Holland Lop',
      'Popularity Rank': 1n,
    })
  })

  it('pushes down LIMIT/OFFSET when there is no WHERE', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const { rows, appliedLimitOffset } = source.scan({ limit: 3, offset: 2 })
    expect(appliedLimitOffset).toBe(true)
    const collected = []
    for await (const row of rows()) collected.push(row.resolved)
    expect(collected).toHaveLength(3)
    expect(collected[0]?.['Breed Name']).toBe('Flemish Giant')
  })

  it('does not push limit/offset down when a WHERE is unpushable', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    // A bare literal WHERE has no parquet-filter translation.
    const where = /** @type {ExprNode} */ ({ type: 'literal', value: true })
    const { appliedWhere, appliedLimitOffset } = source.scan({ where, limit: 5 })
    expect(appliedWhere).toBe(false)
    expect(appliedLimitOffset).toBe(false)
  })

  it('pushes a comparison WHERE down to the parquet read', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    // SELECT * WHERE "Popularity Rank" <= 3
    const where = /** @type {ExprNode} */ ({
      type: 'binary',
      op: '<=',
      left: { type: 'identifier', name: 'Popularity Rank' },
      right: { type: 'literal', value: 3n },
    })
    const { rows, appliedWhere, appliedLimitOffset } = source.scan({ where })
    expect(appliedWhere).toBe(true)
    // A pushed-down WHERE disables position-based LIMIT/OFFSET pushdown, so the
    // engine owns the final slice even though none was requested here.
    expect(appliedLimitOffset).toBe(false)

    const collected = []
    for await (const row of rows()) collected.push(row.resolved)
    expect(collected).toHaveLength(3)
    for (const r of collected) {
      const rank = /** @type {bigint} */ (r?.['Popularity Rank'])
      expect(rank <= 3n).toBe(true)
    }
  })

  it('pushes WHERE down but lets the engine apply LIMIT/OFFSET', async () => {
    // A pushed-down WHERE is matched per row, so OFFSET cannot be pushed by
    // physical position (the first N physical rows are not the first N
    // matches). appliedLimitOffset must be false; the source emits up to
    // offset+limit matched rows and the engine slices the final window.
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const where = /** @type {ExprNode} */ ({
      type: 'binary',
      op: '<=',
      left: { type: 'identifier', name: 'Popularity Rank' },
      right: { type: 'literal', value: 10n },
    })
    // Full matched set in physical order, for the slice oracle.
    const matched = []
    for await (const row of source.scan({ where }).rows()) matched.push(row.resolved)

    const offset = 1
    const limit = 2
    const plan = source.scan({ where, limit, offset })
    expect(plan.appliedWhere).toBe(true)
    expect(plan.appliedLimitOffset).toBe(false)
    const collected = []
    for await (const row of plan.rows()) collected.push(row.resolved)
    // Source emits the first offset+limit matches; engine slices [offset, offset+limit).
    expect(collected).toEqual(matched.slice(0, offset + limit))
    expect(collected.slice(offset, offset + limit)).toEqual(matched.slice(offset, offset + limit))
  })

  it('pushed WHERE + LIMIT returns matches that sort after the LIMIT window', async () => {
    // Regression: with a pushed-down filter, bounding the per-file read at
    // `offset + limit` physical rows silently dropped any match positioned
    // after that window. Pick the LAST physical row and query for it with
    // LIMIT 1: a position bound would read only row 0 and return nothing.
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const all = []
    for await (const row of source.scan({}).rows()) all.push(row.resolved)
    expect(all.length).toBeGreaterThan(1)
    const target = /** @type {Record<string, any>} */ (all[all.length - 1])
    const targetRank = /** @type {bigint} */ (target['Popularity Rank'])

    // Equality on a unique column → pushable, matches exactly the last row.
    const where = /** @type {ExprNode} */ ({
      type: 'binary',
      op: '=',
      left: { type: 'identifier', name: 'Popularity Rank' },
      right: { type: 'literal', value: targetRank },
    })
    const plan = source.scan({ where, limit: 1 })
    expect(plan.appliedWhere).toBe(true)
    const collected = []
    for await (const row of plan.rows()) collected.push(row.resolved)
    expect(collected).toEqual([target])
  })

  it('starts data manifest reads while position deletes are loading', async () => {
    /** @type {string[]} */
    const events = []
    const source = await icebergDataSource({
      tableUrl, metadataFileName: 'v4.metadata.json',
      resolver: {
        async reader(url, length) {
          if (url.endsWith('-pos-deletes.parquet')) {
            await new Promise(resolve => setImmediate(resolve))
            events.push('delete ready')
          }
          if (url.endsWith('.avro')) events.push('manifest')
          return resolver.reader(url, length)
        },
      },
    })
    events.length = 0 // Ignore the manifest list and delete manifest read at construction.
    await Array.fromAsync(source.prepareScan({ columns: [] }).batches())
    expect(events).toEqual(['manifest', 'delete ready'])
  })

  it('pushed WHERE still respects row-level deletes', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v4.metadata.json',
    })
    const where = /** @type {ExprNode} */ ({
      type: 'binary',
      op: '<=',
      left: { type: 'identifier', name: 'Popularity Rank' },
      right: { type: 'literal', value: 21n },
    })
    const { rows, appliedWhere, appliedLimitOffset } = source.scan({ where })
    expect(appliedWhere).toBe(true)
    // With deletes, offset pushdown is unsafe even when WHERE is resolved.
    expect(appliedLimitOffset).toBe(false)
    const collected = []
    for await (const row of rows()) collected.push(row.resolved)
    // v4 has 15 rows after deletes; the predicate covers them all.
    expect(collected).toHaveLength(15)
  })

  it('retains physical positions while filtering a file with position deletes', async () => {
    const source = await icebergDataSource({
      tableUrl: sparkTableUrl,
      resolver,
      metadataFileName: 'v3.metadata.json',
    })
    const all = []
    for await (const row of source.scan({}).rows()) all.push(row.resolved)
    const expected = all.filter(row => /** @type {bigint} */ (row?.['Popularity Rank']) > 10n)
    const where = /** @type {ExprNode} */ ({
      type: 'binary',
      op: '>',
      left: { type: 'identifier', name: 'Popularity Rank' },
      right: { type: 'literal', value: 10n },
    })
    const plan = source.scan({ where })
    expect(plan.appliedWhere).toBe(true)
    const filtered = []
    for await (const row of plan.rows()) filtered.push(row.resolved)

    // The deleted physical row precedes every match. Filtering first used to
    // compact the matches and make the first surviving row look like pos 0.
    expect(filtered).toEqual(expected)
  })

  it('respects row-level deletes (v4 has 15 rows after deletes)', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v4.metadata.json',
    })
    // numRows is undefined when deletes apply (the manifest record_count
    // sum is pre-delete and would overstate the visible count).
    expect(source.numRows).toBeUndefined()
    const { rows } = source.scan({})
    let count = 0
    for await (const row of rows()) {
      expect(row).toBeDefined()
      count++
    }
    expect(count).toBe(15)
  })

  it('OFFSET produces correct rows when deletes are present', async () => {
    // Property test: whether or not the data source pushes LIMIT/OFFSET
    // down, the rows it yields for `scan({offset, limit})` must agree with
    // the corresponding slice of the full post-delete scan. LIMIT/OFFSET
    // are in post-delete coordinates; the manifest's record_count is
    // pre-delete, so naive pushdown using record_count miscounts whenever
    // a file has applicable deletes.
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v4.metadata.json',
    })

    const all = []
    for await (const row of source.scan({}).rows()) all.push(row.resolved)
    expect(all).toHaveLength(15)

    for (const offset of [0, 5, 8, 14]) {
      const plan = source.scan({ offset, limit: 2 })
      const collected = []
      for await (const row of plan.rows()) collected.push(row.resolved)
      // The data-source contract: whatever the source returns, after the
      // engine applies LIMIT/OFFSET (when not already applied), the final
      // result must equal the same slice of the full scan.
      const engineFinal = plan.appliedLimitOffset
        ? collected
        : collected.slice(offset, offset + 2)
      expect(engineFinal).toEqual(all.slice(offset, offset + 2))
    }
  })

  it('streams rows lazily without reading every data file', async () => {
    // Wrap the resolver to count parquet file reads. Iceberg metadata files
    // (.json/.avro) go through the same `reader` API but we only care about
    // counting `.parquet` opens here.
    const realResolver = localResolver('test/files')
    let parquetOpens = 0
    /** @type {Resolver} */
    const countingResolver = {
      reader(path, byteLength) {
        if (path.endsWith('.parquet')) parquetOpens++
        return realResolver.reader(path, byteLength)
      },
    }

    const source = await icebergDataSource({
      tableUrl,
      resolver: countingResolver,
      metadataFileName: 'v2.metadata.json',
    })
    const opensAfterConstruct = parquetOpens

    // Pull just one row: the generator must not pre-read all data files.
    const { rows } = source.scan({})
    const iter = rows()[Symbol.asyncIterator]()
    const first = await iter.next()
    expect(first.done).toBe(false)
    expect(first.value?.resolved?.['Breed Name']).toBe('Holland Lop')

    // After getting one row, at most one data file should have been opened
    // (parquet reads happen on iteration, not on scan() call).
    expect(parquetOpens - opensAfterConstruct).toBeLessThanOrEqual(1)
    await iter.return?.()
  })

  it('pushes column projection into the parquet read', async () => {
    // Wrap parquetReadObjects-via-resolver: hyparquet uses the resolver's
    // reader to fetch byte ranges, so we instead spy on the underlying call
    // by intercepting parquetReadObjects via column extraction. Easiest
    // observable signal: when only a subset of columns is requested, the
    // emitted rows must only contain those keys.
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const { rows } = source.scan({ columns: ['Breed Name', 'Popularity Rank'] })
    const collected = []
    for await (const row of rows()) collected.push(row.resolved)
    expect(collected).toHaveLength(21)
    for (const r of collected) {
      expect(Object.keys(r ?? {}).sort()).toEqual(['Breed Name', 'Popularity Rank'])
    }
  })

  it('column projection still applies row-level deletes correctly', async () => {
    // Equality predicate columns must be read from parquet even when the
    // caller projects them away, otherwise the predicate can't be evaluated
    // and the delete silently fails.
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v4.metadata.json',
    })
    const { rows } = source.scan({ columns: ['Breed Name'] })
    const collected = []
    for await (const row of rows()) collected.push(row.resolved)
    expect(collected).toHaveLength(15)
    for (const r of collected) {
      expect(Object.keys(r ?? {})).toEqual(['Breed Name'])
    }
  })

  it('LIMIT pushes through deletes - source yields at most offset+limit', async () => {
    // With deletes, OFFSET cannot be pushed (record_count is pre-delete) so
    // appliedLimitOffset is false, but the source still caps emission at
    // offset+limit so the engine does not have to drain the full scan.
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v4.metadata.json',
    })
    const all = []
    for await (const row of source.scan({}).rows()) all.push(row.resolved)
    expect(all).toHaveLength(15)

    for (const [offset, limit] of [[0, 1], [0, 3], [4, 2], [10, 4]]) {
      const plan = source.scan({ offset, limit })
      expect(plan.appliedLimitOffset).toBe(false)
      const got = []
      for await (const row of plan.rows()) got.push(row.resolved)
      // Source yields the first offset+limit visible rows of the full scan;
      // engine then slices [offset, offset+limit] for the final result.
      expect(got).toEqual(all.slice(0, offset + limit))
      expect(got.slice(offset, offset + limit)).toEqual(all.slice(offset, offset + limit))
    }
  })

  it('time-travels to a prior snapshot via snapshotId', async () => {
    // spark/bunnies v5 has 20 rows at the current snapshot but 21 at the
    // first snapshot. Passing snapshotId pins the source to that earlier
    // point in time.
    const source = await icebergDataSource({
      tableUrl: sparkTableUrl,
      resolver,
      metadataFileName: 'v5.metadata.json',
      snapshotId: 7505300640432048841n,
    })
    expect(source.numRows).toBe(21)
    const collected = []
    for await (const row of source.scan({}).rows()) collected.push(row.resolved)
    expect(collected).toHaveLength(21)
  })

  it('uses the pinned snapshot schema, not current-schema-id', async () => {
    // v5's current schema (id 1) adds a `breed_name_length` column; the
    // pinned snapshot was written under schema 0 which did not have it.
    const source = await icebergDataSource({
      tableUrl: sparkTableUrl,
      resolver,
      metadataFileName: 'v5.metadata.json',
      snapshotId: 7505300640432048841n,
    })
    expect(source.columns).not.toContain('breed_name_length')
    expect(source.columns).toHaveLength(8)
  })

  it('runs a SQL query through squirreling', async () => {
    const source = await icebergDataSource({
      tableUrl,
      resolver,
      metadataFileName: 'v2.metadata.json',
    })
    const result = await collect(executeSql({
      tables: { bunnies: source },
      query: 'SELECT "Breed Name", "Popularity Rank" FROM bunnies WHERE "Popularity Rank" <= 3 ORDER BY "Popularity Rank"',
    }))
    expect(result).toEqual([
      { 'Breed Name': 'Holland Lop', 'Popularity Rank': 1n },
      { 'Breed Name': 'Netherland Dwarf', 'Popularity Rank': 2n },
      { 'Breed Name': 'Flemish Giant', 'Popularity Rank': 3n },
    ])
  })
})

describe.concurrent('icebergDataSource partition pruning', () => {
  // spark/rename_column spec 0: id_bucket = bucket[4](id), date = identity(date).
  // Three data files: id_bucket=0 (ids 1,2), id_bucket=2 (id 4), id_bucket=3 (id 3).
  const tableUrl = 's3://hyperparam-iceberg/spark/rename_column'

  /**
   * Wrap a resolver to count distinct data-file (.parquet under /data/) reads.
   * @param {Resolver} inner
   * @returns {Resolver & { dataFilesRead: () => number }}
   */
  function countingResolver(inner) {
    const files = new Set()
    return {
      /** @type {Resolver['reader']} */
      reader(url, byteLength) {
        if (/\/data\/.*\.parquet$/.test(url)) files.add(url)
        return inner.reader(url, byteLength)
      },
      dataFilesRead: () => files.size,
    }
  }

  /**
   * @param {string} column
   * @param {bigint} value
   * @returns {ExprNode}
   */
  function eq(column, value) {
    return /** @type {ExprNode} */ ({
      type: 'binary', op: '=', left: { type: 'identifier', name: column }, right: { type: 'literal', value },
    })
  }

  it('reads only the bucket-matching data file for an equality predicate', async () => {
    const resolver = countingResolver(localResolver('test/files'))
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })

    // bucket[4](1) === 0, so only the id_bucket=0 file (ids 1 and 2) is read.
    const out = []
    for await (const row of source.scan({ where: eq('id', 1n) }).rows()) out.push(row.resolved)

    expect(out).toEqual([{ id: 1, name: 'Flopsy 🐇', date: new Date('2022-01-01'), price: 9.99, active: true }])
    expect(resolver.dataFilesRead()).toBe(1)
  })

  it('reads zero data files when no partition can match', async () => {
    const resolver = countingResolver(localResolver('test/files'))
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })

    // bucket[4](6) === 1, and no data file lives in bucket 1.
    const out = []
    for await (const row of source.scan({ where: eq('id', 6n) }).rows()) out.push(row.resolved)

    expect(out).toEqual([])
    expect(resolver.dataFilesRead()).toBe(0)
  })

  it('prunes mixed predicates through prepared and legacy scans and keeps residual limits', async () => {
    for (const mode of ['prepared', 'legacy']) {
      for (const [predicate, expected] of [
        ['id IN (1, 2) AND name LIKE \'%Mopsy%\' LIMIT 1', [{ id: 2 }]],
        ['id IN (1, 2) AND name LIKE \'%opsy%\' LIMIT 1 OFFSET 1', [{ id: 2 }]],
        ['id = 1 AND name LIKE \'%missing%\' LIMIT 1', []],
      ]) {
        const resolver = countingResolver(localResolver('test/files'))
        const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
        const table = mode === 'prepared' ? source : { columns: source.columns, scan: source.scan }
        const rows = await collect(executeSql({
          tables: { t: table },
          query: `SELECT id FROM t WHERE ${predicate}`,
        }))
        expect(rows).toEqual(expected)
        expect(resolver.dataFilesRead()).toBe(1)
      }
    }
  })

  it('reports partial row and column scans honestly without capping candidates', async () => {
    const statement = parseSql({ query: 'SELECT id FROM t WHERE id IN (1, 2) AND name LIKE \'%Mopsy%\'' })
    if (statement.type !== 'select') throw new Error('expected SELECT')
    for (const mode of ['rows', 'columns']) {
      const resolver = countingResolver(localResolver('test/files'))
      const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
      const options = { where: statement.where, limit: 1, offset: 1 }
      const values = []
      if (mode === 'rows') {
        const scan = source.scan({ ...options, columns: ['id'] })
        expect(scan.appliedWhere).toBe(false)
        expect(scan.appliedLimitOffset).toBe(false)
        for await (const row of scan.rows()) values.push(await row.cells.id())
      } else {
        const scan = source.scanColumn({ ...options, column: 'id' })
        if (!('chunks' in scan)) throw new Error('expected column scan hints')
        expect(scan.appliedWhere).toBe(false)
        expect(scan.appliedLimitOffset).toBe(false)
        for await (const chunk of scan.chunks()) values.push(...Array.from(chunk))
      }
      expect(values).toEqual([1, 2])
      expect(resolver.dataFilesRead()).toBe(1)
    }
  })

  it('retains the full prepared predicate and bounds after partial pruning', async () => {
    const source = await icebergDataSource({
      tableUrl, resolver: localResolver('test/files'), metadataFileName: 'v2.metadata.json',
    })
    const statement = parseSql({ query: 'SELECT id FROM t WHERE id IN (1, 2) AND name LIKE \'%Mopsy%\'' })
    if (statement.type !== 'select') throw new Error('expected SELECT')
    const prepared = source.prepareScan({ columns: [], filter: statement.where, limit: 1, offset: 1 })
    expect(prepared.residual).toEqual({ filter: statement.where, limit: 1, offset: 1 })
    // Preparing fetches no manifests, so the bound comes from the manifest
    // list: id is bucketed, so its summary cannot rule out the one manifest.
    expect(prepared.properties.maxRows).toBe(4)
    expect(prepared.properties.exactRows).toBeUndefined()
  })

  it('prunes a non-partition predicate via manifest column bounds', async () => {
    const resolver = countingResolver(localResolver('test/files'))
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })

    // `price` is not a partition source, so partition pruning keeps every file.
    // File-level bounds pruning (#20) still skips the data file whose price
    // lower/upper bounds prove no row can be > 0, without changing the result.
    const where = /** @type {ExprNode} */ ({
      type: 'binary', op: '>', left: { type: 'identifier', name: 'price' }, right: { type: 'literal', value: 0n },
    })
    const out = []
    for await (const row of source.scan({ where }).rows()) out.push(row.resolved)

    expect(out.map(r => r?.id).sort()).toEqual([1, 4])
    // The id_bucket=3 file (id 3) has price <= 0, so its bounds prune it; the
    // other two files are read.
    expect(resolver.dataFilesRead()).toBe(2)
  })
})

describe.concurrent('icebergDataSource scanColumn', () => {
  const tableUrl = 's3://hyperparam-iceberg/java/bunnies'
  const resolver = localResolver('test/files')

  // bunnies v2/v4 each resolve to a single data file, so the cross-file
  // OFFSET/LIMIT and between-file abort branches need a multi-file table.
  // spark/rename_column has three data files walked in record-count order
  // (two single-row files then the two-row file; oracle id order [3,4,1,2]).
  const renameTableUrl = 's3://hyperparam-iceberg/spark/rename_column'

  /**
   * Flatten a scanColumn result into a single array of values, asserting each
   * yielded chunk is an array-like batch (the streaming/bounded-memory shape).
   *
   * @param {AsyncIterable<ArrayLike<any>> | ScanColumnResults} result
   * @returns {Promise<{ values: any[], chunks: number, appliedWhere: boolean, appliedLimitOffset: boolean }>}
   */
  async function drain(result) {
    if (!('chunks' in result)) throw new Error('expected ScanColumnResults, got a bare AsyncIterable')
    /** @type {any[]} */
    const values = []
    let chunks = 0
    for await (const chunk of result.chunks()) {
      expect(typeof chunk.length).toBe('number')
      chunks++
      for (let i = 0; i < chunk.length; i++) values.push(chunk[i])
    }
    return { values, chunks, appliedWhere: result.appliedWhere, appliedLimitOffset: result.appliedLimitOffset }
  }

  /**
   * Read a single column's full value list via the row `scan()` path, the
   * oracle scanColumn must agree with.
   *
   * @param {Awaited<ReturnType<typeof icebergDataSource>>} source
   * @param {string} column
   * @returns {Promise<any[]>}
   */
  async function scanColumnOracle(source, column) {
    /** @type {any[]} */
    const out = []
    for await (const row of source.scan({ columns: [column] }).rows()) {
      out.push((row.resolved ?? {})[column])
    }
    return out
  }

  it('streams a column in row order, matching scan() for the same column', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const expected = await scanColumnOracle(source, 'Popularity Rank')

    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')
    const { values, chunks } = await drain(scanColumn({ column: 'Popularity Rank' }))

    expect(values).toEqual(expected)
    expect(values).toHaveLength(21)
    // At least one chunk was yielded (values arrive incrementally, not as one
    // pre-materialized array the source built internally).
    expect(chunks).toBeGreaterThanOrEqual(1)
  })

  it('respects LIMIT and OFFSET (no deletes)', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const full = await scanColumnOracle(source, 'Popularity Rank')

    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')
    for (const [offset, limit] of [[0, 5], [2, 3], [18, 10], [0, 0], [5, 0]]) {
      const { values } = await drain(scanColumn({ column: 'Popularity Rank', offset, limit }))
      expect(values).toEqual(full.slice(offset, offset + limit))
    }
    // OFFSET past the end yields nothing.
    const { values: past } = await drain(scanColumn({ column: 'Popularity Rank', offset: 100, limit: 5 }))
    expect(past).toEqual([])
  })

  it('honors cross-file LIMIT/OFFSET against a multi-data-file table', async () => {
    // The only fixture that exercises scanColumn's cross-file OFFSET whole-file
    // skip-and-resume and cross-file LIMIT early-break (the off-by-one-prone
    // sites). Asserted against the scan() oracle slice in every case.
    const source = await icebergDataSource({ tableUrl: renameTableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const full = await scanColumnOracle(source, 'id')
    expect(full).toHaveLength(4)

    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')

    // Full-column read streams all three files, one chunk per row group/file.
    const { values: all, chunks: allChunks } = await drain(scanColumn({ column: 'id' }))
    expect(all).toEqual(full)
    expect(allChunks).toBe(3)

    // (a) OFFSET that crosses a data-file boundary: offset 1 skips the whole
    // first file and resumes in the second; offset 2 skips the first two files;
    // offset 3 lands inside the final file; offset+limit may overshoot the end.
    for (const [offset, limit] of [[1, 2], [2, 2], [1, 10], [3, 1]]) {
      const { values } = await drain(scanColumn({ column: 'id', offset, limit }))
      expect(values).toEqual(full.slice(offset, offset + limit))
    }

    // (b) LIMIT satisfied before the last file: limit 2 is filled by the first
    // two single-row files, so the final (two-row) file is never opened —
    // proven by the chunk count dropping below the full-read 3.
    const { values: capped, chunks: cappedChunks } = await drain(scanColumn({ column: 'id', limit: 2 }))
    expect(capped).toEqual(full.slice(0, 2))
    expect(cappedChunks).toBe(2)
  })

  it('defers LIMIT/OFFSET to the consumer when deletes are present', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v4.metadata.json' })
    const full = await scanColumnOracle(source, 'Breed Name')
    expect(full).toHaveLength(15)

    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')
    // Whole column matches the post-delete scan.
    const { values: all } = await drain(scanColumn({ column: 'Breed Name' }))
    expect(all).toEqual(full)

    // record_count is pre-delete, so position-based OFFSET/LIMIT no longer
    // tracks post-delete result rows: the source declines the pushdown
    // (appliedLimitOffset: false), emits the leading offset+limit post-delete
    // values, and the consumer applies the final slice.
    for (const [offset, limit] of [[0, 1], [4, 2], [8, 4], [13, 5]]) {
      const { values, appliedLimitOffset } = await drain(scanColumn({ column: 'Breed Name', offset, limit }))
      expect(appliedLimitOffset).toBe(false)
      expect(values).toEqual(full.slice(0, offset + limit))
      // The consumer's slice over the emitted prefix recovers the intended window.
      expect(values.slice(offset, offset + limit)).toEqual(full.slice(offset, offset + limit))
    }
  })

  it('aborts promptly on a pre-aborted signal', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')

    const controller = new AbortController()
    controller.abort()
    await expect(drain(scanColumn({ column: 'Popularity Rank', signal: controller.signal })))
      .rejects.toThrow('Aborted')
  })

  it('aborts mid-stream after consuming the first chunk', async () => {
    // The pre-aborted case above only covers the entry guard. Use the
    // multi-file fixture so there is more to read after the first chunk:
    // consume the first file's chunk successfully, then abort, and the next
    // pull must reject (the same error scan raises) at the between-file guard,
    // honoring the JSDoc's "aborts between chunks" promise.
    const source = await icebergDataSource({ tableUrl: renameTableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')

    const controller = new AbortController()
    const result = scanColumn({ column: 'id', signal: controller.signal })
    if (!('chunks' in result)) throw new Error('expected ScanColumnResults, got a bare AsyncIterable')
    const iterator = result.chunks()[Symbol.asyncIterator]()

    const first = await iterator.next()
    expect(first.done).toBe(false)
    expect(first.value.length).toBeGreaterThanOrEqual(1)

    controller.abort()
    await expect(iterator.next()).rejects.toThrow('Aborted')
  })

  /**
   * @param {string} column
   * @param {'='|'>'|'<'|'>='|'<='} op
   * @param {any} value
   * @returns {ExprNode}
   */
  function cmp(column, op, value) {
    return /** @type {ExprNode} */ ({
      type: 'binary', op, left: { type: 'identifier', name: column }, right: { type: 'literal', value },
    })
  }

  /**
   * Filtered oracle: the same single column read via scan() with a WHERE, which
   * icebird already prunes and matches per row. scanColumn's pushdown must agree.
   *
   * @param {Awaited<ReturnType<typeof icebergDataSource>>} source
   * @param {string} column
   * @param {ExprNode} where
   * @returns {Promise<any[]>}
   */
  async function scanColumnFilteredOracle(source, column, where) {
    /** @type {any[]} */
    const out = []
    for await (const row of source.scan({ columns: [column], where }).rows()) {
      out.push((row.resolved ?? {})[column])
    }
    return out
  }

  it('pushes a convertible WHERE down: filters values and reports appliedWhere', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')

    const where = cmp('Popularity Rank', '>', 15n)
    const expected = await scanColumnFilteredOracle(source, 'Popularity Rank', where)
    // Genuinely selective: some rows kept, some dropped (ranks 16..21 of 1..21).
    expect(expected).toHaveLength(6)

    const { values, appliedWhere, appliedLimitOffset } = await drain(scanColumn({ column: 'Popularity Rank', where }))
    expect(appliedWhere).toBe(true) // convertible predicate, honestly applied at the leaf
    expect(appliedLimitOffset).toBe(false) // per-row WHERE breaks position pushdown
    expect([...values].sort()).toEqual([...expected].sort()) // only matching rows emitted
  })

  it('declines a WHERE it cannot convert (appliedWhere:false, emits every value)', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const { scanColumn } = source
    if (!scanColumn) throw new Error('scanColumn not implemented')

    // identifier-vs-identifier is not convertible to a parquet filter, so the
    // source must decline: emit everything and leave the predicate to the engine.
    const where = /** @type {ExprNode} */ ({
      type: 'binary', op: '=',
      left: { type: 'identifier', name: 'Breed Name' },
      right: { type: 'identifier', name: 'Breed Name' },
    })
    const full = await scanColumnOracle(source, 'Breed Name')
    const { values, appliedWhere } = await drain(scanColumn({ column: 'Breed Name', where }))
    expect(appliedWhere).toBe(false)
    expect(values).toEqual(full) // unfiltered; engine re-applies the WHERE
  })

  it('lights the streaming aggregate fast path with a pushed-down WHERE', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const baseScanColumn = source.scanColumn
    if (!baseScanColumn) throw new Error('scanColumn not implemented')

    // Prove the engine hands the WHERE to scanColumn (pushdown), not just to the
    // buffering scan() fallback.
    let sawWhere = false
    /** @type {AsyncDataSource} */
    const spied = {
      ...source,
      // Exercise the compatibility hook even with engines that prefer batches.
      prepareScan: undefined,
      schema: undefined,
      /** @type {NonNullable<AsyncDataSource['scanColumn']>} */
      scanColumn(options) {
        if (options.where !== undefined) sawWhere = true
        return baseScanColumn(options)
      },
    }

    const result = await collect(executeSql({
      tables: { bunnies: spied },
      query: 'SELECT COUNT(*) AS c FROM bunnies WHERE "Popularity Rank" > 15',
    }))

    expect(sawWhere).toBe(true)
    expect(result).toHaveLength(1)
    expect(Number(result[0].c)).toBe(6) // ranks 16..21
  })

  it('lights squirreling\'s streaming scalar-aggregate fast path', async () => {
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const baseScanColumn = source.scanColumn
    if (!baseScanColumn) throw new Error('scanColumn not implemented')

    // Spy on scanColumn so we can prove the engine took the streaming path
    // (tryColumnScanAggregate) rather than the buffering aggregate fallback.
    let scanColumnCalls = 0
    /** @type {AsyncDataSource} */
    const spied = {
      ...source,
      // Exercise the compatibility hook even with engines that prefer batches.
      prepareScan: undefined,
      schema: undefined,
      /** @type {NonNullable<AsyncDataSource['scanColumn']>} */
      scanColumn(options) {
        scanColumnCalls++
        return baseScanColumn(options)
      },
    }

    const result = await collect(executeSql({
      tables: { bunnies: spied },
      query: 'SELECT COUNT("Popularity Rank") AS c, MIN("Popularity Rank") AS mn, MAX("Popularity Rank") AS mx, SUM("Popularity Rank") AS s, AVG("Popularity Rank") AS a FROM bunnies',
    }))

    expect(scanColumnCalls).toBeGreaterThanOrEqual(1)
    expect(result).toHaveLength(1)
    const row = result[0]
    expect(Number(row.c)).toBe(21)
    expect(Number(row.mn)).toBe(1)
    expect(Number(row.mx)).toBe(21)
    expect(Number(row.s)).toBe(231)
    expect(Number(row.a)).toBe(11)
  })

  it('serves a plain single-column SELECT with LIMIT/OFFSET through the hook', async () => {
    // Prepared scans supersede the legacy scanColumn hook. Disable prepareScan
    // explicitly here to retain coverage of the backwards-compatible path and
    // prove its streamed rows still match ordinary scan().
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const baseScanColumn = source.scanColumn
    if (!baseScanColumn) throw new Error('scanColumn not implemented')

    let scanColumnCalls = 0
    /** @type {AsyncDataSource} */
    const spied = {
      ...source,
      prepareScan: undefined,
      /** @type {NonNullable<AsyncDataSource['scanColumn']>} */
      scanColumn(options) {
        scanColumnCalls++
        return baseScanColumn(options)
      },
    }
    // Same source with the hook removed forces the ordinary row scan() path.
    /** @type {AsyncDataSource} */
    const noHook = { ...source, prepareScan: undefined, scanColumn: undefined }

    const query = 'SELECT "Popularity Rank" FROM bunnies LIMIT 5 OFFSET 2'
    const viaHook = await collect(executeSql({ tables: { bunnies: spied }, query }))
    const viaScan = await collect(executeSql({ tables: { bunnies: noHook }, query }))

    expect(scanColumnCalls).toBe(1)
    expect(viaHook).toEqual(viaScan)
    expect(viaHook).toHaveLength(5)
  })

  it('characterizes: N aggregates on one column coalesce into a single scan', async () => {
    // Current behavior, pinned for visibility. squirreling coalesces the
    // streaming-aggregate fast path, so five aggregates over one column share a
    // single scan of that column. (Earlier squirreling releases re-scanned once
    // per aggregate; this characterization tracks the behavior as a visible diff.)
    const source = await icebergDataSource({ tableUrl, resolver, metadataFileName: 'v2.metadata.json' })
    const baseScanColumn = source.scanColumn
    if (!baseScanColumn) throw new Error('scanColumn not implemented')

    let scanColumnCalls = 0
    /** @type {AsyncDataSource} */
    const spied = {
      ...source,
      prepareScan: undefined,
      schema: undefined,
      /** @type {NonNullable<AsyncDataSource['scanColumn']>} */
      scanColumn(options) {
        scanColumnCalls++
        return baseScanColumn(options)
      },
    }

    await collect(executeSql({
      tables: { bunnies: spied },
      query: 'SELECT COUNT("Popularity Rank") AS c, MIN("Popularity Rank") AS mn, MAX("Popularity Rank") AS mx, SUM("Popularity Rank") AS s, AVG("Popularity Rank") AS a FROM bunnies',
    }))

    expect(scanColumnCalls).toBe(1)
  })
})

it('consults candidate rows lazily and intersects them with deletes and the SQL residual', async () => {
  const { resolver } = memResolver()
  const tableUrl = 'mem://candidate-rows'
  let metadata = await icebergCreate({
    tableUrl, resolver,
    schema: { type: 'struct', 'schema-id': 0, fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'text', type: 'string', required: true },
    ] },
  })
  const staged = await icebergStageAppend({
    tableUrl, metadata, resolver,
    records: ['no', 'yes', 'no', 'yes', 'yes', 'no'].map((text, id) => ({ id, text })),
  })
  metadata = await fileCatalogCommit({ tableUrl, metadata, staged, resolver })
  const deletes = await icebergStagePositionDelete({
    tableUrl, metadata, resolver, deletes: [{ file_path: staged.writtenFiles[0], pos: 3 }],
  })
  metadata = await fileCatalogCommit({ tableUrl, metadata, staged: deletes, resolver })
  const candidateRows = vi.fn(() => [{ rowStart: 1, rowEnd: 2 }, { rowStart: 3, rowEnd: 6 }])
  const t = await icebergDataSource({ tableUrl, resolver, metadata, candidateRows })
  const query = 'SELECT id FROM t WHERE text ILIKE \'%yes%\' ORDER BY id'
  const result = executeSql({ tables: { t }, query })
  expect(candidateRows).not.toHaveBeenCalled()
  expect(await collect(result)).toEqual([{ id: 1 }, { id: 4 }])
  expect(candidateRows).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
    filePath: staged.writtenFiles[0], rowCount: 6, filter: expect.objectContaining({ op: 'ILIKE' }),
  }))
  candidateRows.mockReturnValue([])
  const reads = vi.spyOn(resolver, 'reader')
  expect(await collect(executeSql({ tables: { t }, query }))).toEqual([])
  expect(reads.mock.calls.some(([url]) => url === staged.writtenFiles[0])).toBe(false)
})

it('bounds file lookahead, preserves order and ramps up only after a limited scan needs more', async () => {
  const { resolver } = memResolver()
  const tableUrl = 'mem://lookahead'
  let metadata = await icebergCreate({
    tableUrl, resolver,
    schema: { type: 'struct', 'schema-id': 0, fields: [{ id: 1, name: 'id', type: 'int', required: true }] },
  })
  for (let id = 0; id < 6; id++) {
    const staged = await icebergStageAppend({ tableUrl, metadata, resolver, records: [{ id }] })
    metadata = await fileCatalogCommit({ tableUrl, metadata, staged, resolver })
  }
  const candidateRows = vi.fn()
  const t = await icebergDataSource({ tableUrl, resolver, metadata, candidateRows })
  const query = 'SELECT id FROM t WHERE id >= 0'
  const expected = await collect(executeSql({ tables: { t }, query: 'SELECT id FROM t' }))
  expect(await collect(executeSql({ tables: { t }, query: query + ' LIMIT 1' }))).toEqual(expected.slice(0, 1))
  expect(candidateRows).toHaveBeenCalledTimes(1)

  candidateRows.mockClear()
  expect(await collect(executeSql({ tables: { t }, query: query + ' LIMIT 2' }))).toEqual(expected.slice(0, 2))
  expect(candidateRows).toHaveBeenCalledTimes(3)
  expect(candidateRows.mock.calls[2][0].signal.aborted).toBe(true)

  candidateRows.mockClear()
  const result = executeSql({ tables: { t }, query })
  const rows = []
  for await (const row of result.rows()) {
    if (!rows.length) expect(candidateRows).toHaveBeenCalledTimes(4)
    rows.push({ id: await row.cells.id() })
  }
  expect(rows).toEqual(expected)
})

it('surfaces a speculative file failure in manifest order', async () => {
  const candidateRows = vi.fn().mockResolvedValueOnce(undefined).mockRejectedValueOnce(new Error('second file'))
  const t = await icebergDataSource({
    tableUrl: 's3://hyperparam-iceberg/spark/rename_column',
    resolver: localResolver('test/files'), metadataFileName: 'v2.metadata.json', candidateRows,
  })
  const result = executeSql({ tables: { t }, query: 'SELECT id FROM t WHERE id > 0' })
  const rows = result.rows()
  expect((await rows.next()).done).toBe(false)
  await expect(rows.next()).rejects.toThrow('second file')
})
