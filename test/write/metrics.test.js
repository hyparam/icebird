import { parquetMetadataAsync } from 'hyparquet'
import { collect } from 'squirreling'
import { describe, expect, it } from 'vitest'
import { fileCatalog } from '../../src/catalog/file.js'
import { icebergManifests, splitManifestEntries } from '../../src/manifest.js'
import { icebergMetadata } from '../../src/metadata.js'
import { icebergQuery } from '../../src/sql/icebergQuery.js'
import { resolveParquetOptions } from '../../src/write/stage.js'
import { computeColumnStats, longestMetricsBound, parseMetricsMode, resolveMetricsConfig } from '../../src/write/stats.js'
import { icebergAppend, icebergCreateTable } from '../../src/write/write.js'
import { memResolver } from '../helpers.js'

/**
 * @import {Resolver, Schema, TableMetadata} from '../../src/types.js'
 */

/** @type {Schema} */
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', required: true, type: 'long' },
    { id: 2, name: 'repo', required: false, type: 'string' },
    { id: 3, name: 'note', required: false, type: 'string' },
  ],
}

const HYPAWARE = 'https://github.com/hyparam/hypaware.git'
const SERVER = 'https://github.com/hyparam/hypaware-server.git'
const OTHER = 'https://github.com/platypii/burnside.git'
const text = new TextDecoder()

/**
 * @param {Record<string, string>} [properties]
 * @returns {TableMetadata}
 */
function metadataWith(properties) {
  return /** @type {TableMetadata} */ ({ properties })
}

describe('parseMetricsMode', () => {
  it('parses the four Iceberg modes', () => {
    expect(parseMetricsMode('none', 'p')).toEqual({ kind: 'none' })
    expect(parseMetricsMode('counts', 'p')).toEqual({ kind: 'counts' })
    expect(parseMetricsMode('full', 'p')).toEqual({ kind: 'full' })
    expect(parseMetricsMode(' Truncate(64) ', 'p')).toEqual({ kind: 'truncate', length: 64 })
  })

  it('rejects anything else, naming the property', () => {
    expect(() => parseMetricsMode('truncate(0)', 'write.metadata.metrics.default'))
      .toThrow('invalid write.metadata.metrics.default: truncate(0)')
    expect(() => parseMetricsMode('truncate', 'p')).toThrow('invalid p: truncate')
    expect(() => parseMetricsMode('all', 'p')).toThrow('invalid p: all')
  })
})

describe('resolveMetricsConfig', () => {
  it('is undefined when the table sets no metrics property', () => {
    expect(resolveMetricsConfig(metadataWith())).toBeUndefined()
    expect(resolveMetricsConfig(metadataWith({ 'write.parquet.compression-codec': 'snappy' }))).toBeUndefined()
  })

  it('reads the default and per-column overrides', () => {
    const metrics = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.default': 'counts',
      'write.metadata.metrics.column.repo': 'truncate(64)',
    }))
    expect(metrics).toEqual({ default: { kind: 'counts' }, columns: { repo: { kind: 'truncate', length: 64 } } })
  })

  it('keeps truncate(16) as the default beside a column override', () => {
    const metrics = resolveMetricsConfig(metadataWith({ 'write.metadata.metrics.column.repo': 'full' }))
    expect(metrics?.default).toEqual({ kind: 'truncate', length: 16 })
  })
})

describe('computeColumnStats with metrics', () => {
  const records = [
    { id: 1n, repo: HYPAWARE, note: 'a note that runs past sixteen characters' },
    { id: 2n, repo: SERVER, note: null },
  ]

  it('truncates to 16 without a config', () => {
    const stats = computeColumnStats(records, schema)
    expect(text.decode(stats.lower_bounds[2])).toBe('https://github.c')
    expect(text.decode(stats.upper_bounds[2])).toBe('https://github.d')
  })

  it('keeps whole values for full and N units for truncate(N)', () => {
    const stats = computeColumnStats(records, schema, {
      default: { kind: 'truncate', length: 6 },
      columns: { repo: { kind: 'full' } },
    })
    expect(text.decode(stats.lower_bounds[2])).toBe(SERVER)
    expect(text.decode(stats.upper_bounds[2])).toBe(HYPAWARE)
    expect(text.decode(stats.lower_bounds[3])).toBe('a note')
    expect(text.decode(stats.upper_bounds[3])).toBe('a notf')
  })

  it('keeps counts but no bounds for counts, and nothing for none', () => {
    const stats = computeColumnStats(records, schema, {
      default: { kind: 'truncate', length: 16 },
      columns: { repo: { kind: 'counts' }, note: { kind: 'none' } },
    })
    expect(stats.value_counts).toEqual({ 1: 2n, 2: 2n })
    expect(stats.null_value_counts).toEqual({ 1: 0n, 2: 0n })
    expect(Object.keys(stats.lower_bounds)).toEqual(['1'])
    expect(Object.keys(stats.upper_bounds)).toEqual(['1'])
  })
})

describe('resolveParquetOptions with metrics', () => {
  it('leaves statisticsTruncateLength unset without a metrics property', () => {
    expect('statisticsTruncateLength' in resolveParquetOptions(metadataWith())).toBe(false)
  })

  it('uses the longest bound any column keeps', () => {
    expect(resolveParquetOptions(metadataWith({
      'write.metadata.metrics.column.repo': 'truncate(64)',
    })).statisticsTruncateLength).toBe(64)
    expect(resolveParquetOptions(metadataWith({
      'write.metadata.metrics.default': 'truncate(8)',
      'write.metadata.metrics.column.repo': 'full',
    })).statisticsTruncateLength).toBe(Infinity)
    expect(longestMetricsBound({ default: { kind: 'counts' }, columns: { repo: { kind: 'none' } } })).toBeUndefined()
  })

  it('keeps the caller\'s choice', () => {
    expect(resolveParquetOptions(
      metadataWith({ 'write.metadata.metrics.default': 'full' }),
      { statisticsTruncateLength: 32 }
    ).statisticsTruncateLength).toBe(32)
  })
})

/**
 * The `repo` column's bound from a manifest bounds map, which decodes as an
 * array of key/value records.
 *
 * @param {any} bounds
 * @returns {Uint8Array}
 */
function boundOf(bounds) {
  return Array.isArray(bounds) ? bounds.find(e => Number(e.key) === 2).value : bounds[2]
}

describe('longer bounds prune string equality', () => {
  /**
   * Two appends, so two data files: one with the hyparam repos, one with
   * another repo. All three values share their first 16 characters.
   *
   * @param {Record<string, string>} [properties]
   * @returns {Promise<{ tableUrl: string, resolver: Resolver, counting: Resolver, dataReads: Set<string> }>}
   */
  async function setup(properties) {
    const tableUrl = 'http://test/metrics'
    const { resolver } = memResolver()
    const catalog = fileCatalog({ resolver })
    await icebergCreateTable({ catalog, tableUrl, schema, properties })
    await icebergAppend({ catalog, tableUrl, records: [
      { id: 1n, repo: HYPAWARE, note: 'x' },
      { id: 2n, repo: SERVER, note: 'y' },
    ] })
    await icebergAppend({ catalog, tableUrl, records: [
      { id: 3n, repo: OTHER, note: 'z' },
      { id: 4n, repo: OTHER, note: 'w' },
    ] })
    /** @type {Set<string>} */
    const dataReads = new Set()
    /** @type {Resolver} */
    const counting = {
      ...resolver,
      reader(path, byteLength) {
        if (path.includes('/data/')) dataReads.add(path)
        return resolver.reader(path, byteLength)
      },
    }
    return { tableUrl, resolver, counting, dataReads }
  }

  /**
   * @param {Awaited<ReturnType<typeof setup>>} table
   * @param {string} repo
   * @returns {Promise<{ ids: any[], filesRead: number }>}
   */
  async function idsFor(table, repo) {
    table.dataReads.clear()
    const result = await icebergQuery({
      query: `SELECT id FROM t WHERE repo = '${repo}'`,
      tables: { t: table.tableUrl },
      resolver: table.counting,
    })
    const rows = await collect(result)
    return { ids: rows.map(row => row.id), filesRead: table.dataReads.size }
  }

  it('reads every file under the default truncate(16)', async () => {
    const table = await setup()
    expect(await idsFor(table, OTHER)).toEqual({ ids: [3n, 4n], filesRead: 2 })
  })

  it('skips files whose longer manifest bounds exclude the value', async () => {
    const table = await setup({ 'write.metadata.metrics.column.repo': 'truncate(64)' })
    expect(await idsFor(table, OTHER)).toEqual({ ids: [3n, 4n], filesRead: 1 })
    expect(await idsFor(table, SERVER)).toEqual({ ids: [2n], filesRead: 1 })
    expect(await idsFor(table, 'https://github.com/nobody/nothing.git')).toEqual({ ids: [], filesRead: 0 })
  })

  it('writes the longer bounds to the manifest and to parquet statistics', async () => {
    const { tableUrl, resolver } = await setup({ 'write.metadata.metrics.column.repo': 'truncate(64)' })
    const metadata = await icebergMetadata({ tableUrl, resolver })
    const { dataEntries } = splitManifestEntries(await icebergManifests({ metadata, resolver }))
    const entry = dataEntries.find(e => e.data_file.file_path && text.decode(boundOf(e.data_file.upper_bounds)) === HYPAWARE)
    if (!entry) throw new Error('expected the hyparam data file')
    expect(text.decode(boundOf(entry.data_file.lower_bounds))).toBe(SERVER)

    const parquet = await parquetMetadataAsync(await resolver.reader(entry.data_file.file_path))
    const column = parquet.row_groups[0].columns.find(c => c.meta_data?.path_in_schema[0] === 'repo')
    expect(column?.meta_data?.statistics?.min_value).toBe(SERVER)
    expect(column?.meta_data?.statistics?.max_value).toBe(HYPAWARE)
  })
})
