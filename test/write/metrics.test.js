import { parquetMetadataAsync } from 'hyparquet'
import { collect } from 'squirreling'
import { describe, expect, it, vi } from 'vitest'
import { fileCatalog } from '../../src/catalog/file.js'
import { icebergManifests, splitManifestEntries } from '../../src/manifest.js'
import { icebergMetadata } from '../../src/metadata.js'
import { icebergQuery } from '../../src/sql/icebergQuery.js'
import { resolveDataFileParquetOptions, resolveParquetOptions } from '../../src/write/stage.js'
import { computeColumnStats, configuredMetricsLength, parseMetricsMode, resolveMetricsConfig } from '../../src/write/stats.js'
import { icebergAppend, icebergCreateTable, icebergDelete } from '../../src/write/write.js'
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
  return /** @type {TableMetadata} */ ({ properties, schemas: [schema], 'current-schema-id': 0 })
}

describe('parseMetricsMode', () => {
  it('parses the four Iceberg modes', () => {
    expect(parseMetricsMode('none')).toEqual({ kind: 'none' })
    expect(parseMetricsMode('counts')).toEqual({ kind: 'counts' })
    expect(parseMetricsMode('full')).toEqual({ kind: 'full' })
    expect(parseMetricsMode('Truncate(64)')).toEqual({ kind: 'truncate', length: 64 })
    expect(parseMetricsMode('FULL')).toEqual({ kind: 'full' })
  })

  it('ignores anything else', () => {
    expect(parseMetricsMode('truncate(0)')).toBeUndefined()
    expect(parseMetricsMode('truncate')).toBeUndefined()
    expect(parseMetricsMode('all')).toBeUndefined()
    expect(parseMetricsMode(undefined)).toBeUndefined()
  })

  it('ignores a mode padded with whitespace, as Java does', () => {
    expect(parseMetricsMode(' full ')).toBeUndefined()
    expect(parseMetricsMode('truncate(8) ')).toBeUndefined()
    expect(parseMetricsMode('truncate( 8 )')).toBeUndefined()
    const metrics = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.default': 'none',
      'write.metadata.metrics.column.repo': ' full ',
    }), schema)
    expect(metrics.columns.repo).toEqual({ kind: 'none' })
  })

  it('accepts lengths up to a signed 32-bit integer only', () => {
    expect(parseMetricsMode('truncate(2147483647)')).toEqual({ kind: 'truncate', length: 2147483647 })
    expect(parseMetricsMode('truncate(2147483648)')).toBeUndefined()
    expect(parseMetricsMode('truncate(99999999999999999999)')).toBeUndefined()
  })
})

describe('resolveMetricsConfig', () => {
  const truncate16 = { kind: 'truncate', length: 16 }

  it('gives every column truncate(16) when the table sets nothing', () => {
    expect(resolveMetricsConfig(metadataWith(), schema)).toEqual({
      default: truncate16,
      columns: { id: truncate16, repo: truncate16, note: truncate16 },
    })
  })

  it('reads the default and per-column overrides', () => {
    const metrics = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.default': 'counts',
      'write.metadata.metrics.column.repo': 'truncate(64)',
    }), schema)
    expect(metrics).toEqual({
      default: { kind: 'counts' },
      columns: { id: { kind: 'counts' }, repo: { kind: 'truncate', length: 64 }, note: { kind: 'counts' } },
    })
  })

  it('ignores an invalid mode', () => {
    const metrics = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.default': 'everything',
      'write.metadata.metrics.column.repo': 'truncate(-1)',
    }), schema)
    expect(metrics.default).toEqual(truncate16)
    expect(metrics.columns.repo).toEqual(truncate16)
  })

  it('stops inferring defaults past max-inferred-column-defaults', () => {
    const metrics = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.max-inferred-column-defaults': '2',
    }), schema)
    expect(metrics).toEqual({ default: { kind: 'none' }, columns: { id: truncate16, repo: truncate16 } })

    const stats = computeColumnStats([{ id: 1n, repo: 'a', note: 'b' }], schema, metrics)
    expect(Object.keys(stats.value_counts)).toEqual(['1', '2'])
  })

  it('applies a configured default past the inferred count', () => {
    const metrics = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.default': 'full',
      'write.metadata.metrics.max-inferred-column-defaults': '1',
    }), schema)
    expect(metrics.default).toEqual({ kind: 'full' })
    expect(metrics.columns).toEqual({ id: { kind: 'full' } })
  })

  it('falls back to 100 for a negative or unparseable max', () => {
    for (const value of ['-1', 'many', '0.5', '2x', '', ' 2 ', '2147483648']) {
      const metrics = resolveMetricsConfig(metadataWith({
        'write.metadata.metrics.max-inferred-column-defaults': value,
      }), schema)
      expect(Object.keys(metrics.columns)).toEqual(['id', 'repo', 'note'])
    }
  })

  it('keeps bounds on sort columns when the default drops them', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({ 'write.metadata.metrics.default': 'counts' }),
      'default-sort-order-id': 1,
      'sort-orders': [{ 'order-id': 1, fields: [
        { transform: 'identity', 'source-id': 2, direction: 'asc', 'null-order': 'nulls-last' },
        { transform: 'bucket[4]', 'source-id': 3, direction: 'asc', 'null-order': 'nulls-last' },
      ] }],
    }
    const metrics = resolveMetricsConfig(metadata, schema)
    expect(metrics.columns.repo).toEqual(truncate16)
    expect(metrics.columns.note).toEqual({ kind: 'counts' })
  })

  it('keeps a sort column past the inferred count, and lets a column property override it', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({
        'write.metadata.metrics.max-inferred-column-defaults': '1',
        'write.metadata.metrics.column.repo': 'none',
      }),
      'default-sort-order-id': 1,
      'sort-orders': [{ 'order-id': 1, fields: [
        { transform: 'identity', 'source-id': 2, direction: 'asc', 'null-order': 'nulls-last' },
        { transform: 'identity', 'source-id': 3, direction: 'asc', 'null-order': 'nulls-last' },
      ] }],
    }
    const metrics = resolveMetricsConfig(metadata, schema)
    expect(metrics.columns).toEqual({ id: truncate16, repo: { kind: 'none' }, note: truncate16 })
  })

  it('uses the sort order default when it keeps bounds', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({ 'write.metadata.metrics.default': 'truncate(32)' }),
      'default-sort-order-id': 1,
      'sort-orders': [{ 'order-id': 1, fields: [
        { transform: 'identity', 'source-id': 2, direction: 'asc', 'null-order': 'nulls-last' },
      ] }],
    }
    expect(resolveMetricsConfig(metadata, schema).columns.repo).toEqual({ kind: 'truncate', length: 32 })
  })

  it('resolves sort and partition sources given as source-ids', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({ 'write.metadata.metrics.default': 'counts' }),
      'default-sort-order-id': 1,
      'sort-orders': [{ 'order-id': 1, fields: [
        { transform: 'identity', 'source-ids': [2], direction: 'asc', 'null-order': 'nulls-last' },
      ] }],
      'default-spec-id': 0,
      'partition-specs': [{ 'spec-id': 0, fields: [
        { 'source-ids': [3], 'field-id': 1000, name: 'note', transform: 'identity' },
      ] }],
    }
    const metrics = resolveMetricsConfig(metadata, schema)
    expect(metrics.columns.repo).toEqual(truncate16)
    expect(metrics.columns.note).toEqual({ kind: 'full' })
  })

  it('forces full on order-preserving partition source columns', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({ 'write.metadata.metrics.column.repo': 'none' }),
      'default-spec-id': 0,
      'partition-specs': [{ 'spec-id': 0, fields: [
        { 'source-id': 2, 'field-id': 1000, name: 'repo', transform: 'identity' },
        { 'source-id': 3, 'field-id': 1001, name: 'note_bucket', transform: 'bucket[8]' },
      ] }],
    }
    const metrics = resolveMetricsConfig(metadata, schema)
    expect(metrics.columns.repo).toEqual({ kind: 'full' })
    expect(metrics.columns.note).toEqual(truncate16)
  })

  it('promotes only transforms known to preserve order', () => {
    /**
     * @param {string} transform
     * @returns {TableMetadata}
     */
    function sortedBy(transform) {
      return {
        ...metadataWith({ 'write.metadata.metrics.default': 'none' }),
        'default-sort-order-id': 1,
        'sort-orders': [{ 'order-id': 1, fields: [
          { transform, 'source-id': 2, direction: 'asc', 'null-order': 'nulls-last' },
        ] }],
      }
    }
    for (const transform of ['identity', 'year', 'month', 'day', 'hour', 'truncate[8]']) {
      expect(resolveMetricsConfig(sortedBy(transform), schema).columns.repo).toEqual(truncate16)
    }
    for (const transform of ['bucket[4]', 'void', 'zorder', 'truncate', 'something-new[2]']) {
      expect(resolveMetricsConfig(sortedBy(transform), schema).columns.repo).toEqual({ kind: 'none' })
    }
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

describe('nested struct leaves', () => {
  /** @type {Schema} */
  const nested = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'customer', required: false, type: {
        type: 'struct',
        'schema-id': 0,
        fields: [
          { id: 2, name: 'email', required: false, type: 'string' },
          { id: 3, name: 'address', required: false, type: {
            type: 'struct',
            'schema-id': 0,
            fields: [{ id: 4, name: 'zip', required: false, type: 'int' }],
          } },
        ],
      } },
      { id: 5, name: 'id', required: true, type: 'long' },
      { id: 6, name: 'tags', required: false, type: { type: 'list', 'element-id': 7, 'element-required': false, element: 'string' } },
    ],
  }
  const email = 'someone.with.a.long.name@example.com'
  const records = [
    { id: 1n, customer: { email, address: { zip: 94110 } }, tags: ['a'] },
    { id: 2n, customer: { email: 'ann@example.com', address: null }, tags: [] },
    { id: 3n, customer: null, tags: null },
    { id: 4n, tags: ['b'] },
  ]
  const truncate16 = { kind: 'truncate', length: 16 }

  it('reports counts and bounds under the leaf field ids, never the struct or list ids', () => {
    const stats = computeColumnStats(records, nested)
    expect(Object.keys(stats.value_counts)).toEqual(['2', '4', '5'])
    expect(stats.value_counts).toEqual({ 2: 4n, 4: 4n, 5: 4n })
    // A null or missing struct makes its fields null.
    expect(stats.null_value_counts).toEqual({ 2: 2n, 4: 3n, 5: 0n })
    expect(text.decode(stats.lower_bounds[2])).toBe('ann@example.com')
    expect(text.decode(stats.upper_bounds[2])).toBe('someone.with.a.m')
    expect(new DataView(stats.lower_bounds[4].buffer).getInt32(0, true)).toBe(94110)
  })

  it('applies a mode set on the dotted name', () => {
    const full = resolveMetricsConfig({
      ...metadataWith({ 'write.metadata.metrics.column.customer.email': 'full' }),
      schemas: [nested],
    }, nested)
    expect(full.columns['customer.email']).toEqual({ kind: 'full' })
    expect(text.decode(computeColumnStats(records, nested, full).upper_bounds[2])).toBe(email)

    const none = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.column.customer.email': 'none',
      'write.metadata.metrics.column.customer.address.zip': 'counts',
    }), nested)
    const stats = computeColumnStats(records, nested, none)
    expect(stats.value_counts).toEqual({ 4: 4n, 5: 4n })
    expect(Object.keys(stats.lower_bounds)).toEqual(['5'])
  })

  it('infers defaults for a struct\'s own primitives before its nested fields', () => {
    /**
     * @param {string} max
     * @returns {string[]}
     */
    function inferred(max) {
      return Object.keys(resolveMetricsConfig(metadataWith({
        'write.metadata.metrics.max-inferred-column-defaults': max,
      }), nested).columns)
    }
    expect(inferred('1')).toEqual(['id'])
    expect(inferred('2')).toEqual(['id', 'customer.email'])
    expect(inferred('3')).toEqual(['id', 'customer.email', 'customer.address.zip'])
    expect(inferred('4')).toEqual(['id', 'customer.email', 'customer.address.zip', 'tags.element'])
  })

  it('keeps bounds on a nested sort column', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({ 'write.metadata.metrics.default': 'counts' }),
      'default-sort-order-id': 1,
      'sort-orders': [{ 'order-id': 1, fields: [
        { transform: 'identity', 'source-id': 2, direction: 'asc', 'null-order': 'nulls-last' },
      ] }],
    }
    expect(resolveMetricsConfig(metadata, nested).columns['customer.email']).toEqual(truncate16)
  })

  it('resolves a missing struct through its write default, as the writer does', async () => {
    /** @type {Schema} */
    const defaulted = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', required: true, type: 'long' },
        { id: 2, name: 'meta', required: false, 'write-default': {}, type: {
          type: 'struct',
          'schema-id': 0,
          fields: [{ id: 3, name: 'n', required: false, 'write-default': 0, type: 'int' }],
        } },
      ],
    }
    // Every row omits the struct: the writer stores n = 0, not null.
    const omitted = computeColumnStats([{ id: 1n }, { id: 2n }], defaulted)
    expect(omitted.null_value_counts[3]).toBe(0n)
    expect(new DataView(omitted.lower_bounds[3].buffer).getInt32(0, true)).toBe(0)
    expect(new DataView(omitted.upper_bounds[3].buffer).getInt32(0, true)).toBe(0)

    // An explicit null struct stays null; a present struct uses the leaf default.
    const mixed = computeColumnStats([{ id: 1n, meta: null }, { id: 2n, meta: {} }, { id: 3n, meta: { n: 7 } }], defaulted)
    expect(mixed.null_value_counts[3]).toBe(1n)
    expect(new DataView(mixed.lower_bounds[3].buffer).getInt32(0, true)).toBe(0)
    expect(new DataView(mixed.upper_bounds[3].buffer).getInt32(0, true)).toBe(7)

    // The manifest agrees with what a read returns.
    const tableUrl = 'http://test/metrics-struct-default'
    const { resolver } = memResolver()
    const catalog = fileCatalog({ resolver })
    await icebergCreateTable({ catalog, tableUrl, schema: defaulted, formatVersion: 3 })
    await icebergAppend({ catalog, tableUrl, records: [{ id: 1n }, { id: 2n }] })
    const rows = await collect(await icebergQuery({ query: 'SELECT id, meta FROM t', tables: { t: tableUrl }, resolver }))
    expect(rows.map(row => row.meta)).toEqual([{ n: 0 }, { n: 0 }])
  })

  it('writes the nested bounds to the manifest entry', async () => {
    const tableUrl = 'http://test/metrics-nested'
    const { resolver } = memResolver()
    const catalog = fileCatalog({ resolver })
    await icebergCreateTable({
      catalog, tableUrl, schema: nested,
      properties: { 'write.metadata.metrics.column.customer.email': 'full' },
    })
    await icebergAppend({ catalog, tableUrl, records })
    const metadata = await icebergMetadata({ tableUrl, resolver })
    const { dataEntries } = splitManifestEntries(await icebergManifests({ metadata, resolver }))
    const file = dataEntries[0].data_file
    /**
     * @param {any} map
     * @param {number} id
     * @returns {any}
     */
    function at(map, id) {
      return Array.isArray(map) ? map.find(e => Number(e.key) === id)?.value : map[id]
    }
    expect(text.decode(at(file.upper_bounds, 2))).toBe(email)
    expect(text.decode(at(file.lower_bounds, 2))).toBe('ann@example.com')
    expect(at(file.null_value_counts, 2)).toBe(2n)
    expect(at(file.value_counts, 1)).toBeUndefined()

    const parquet = await parquetMetadataAsync(await resolver.reader(file.file_path))
    const column = parquet.row_groups[0].columns.find(c => c.meta_data?.path_in_schema.join('.') === 'customer.email')
    expect(column?.meta_data?.statistics?.max_value).toBe(email)
  })
})

describe('computeColumnStats bounds safety', () => {
  /** @type {Schema} */
  const binarySchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'b', required: false, type: 'binary' }],
  }

  it('does not write an incremented upper bound through a Buffer view', () => {
    // Buffer.slice returns a view, unlike Uint8Array.slice.
    const value = Buffer.from([1, 2])
    const stats = computeColumnStats([{ b: value }], binarySchema, {
      default: { kind: 'truncate', length: 1 },
      columns: {},
    })
    expect([...stats.lower_bounds[1]]).toEqual([1])
    expect([...stats.upper_bounds[1]]).toEqual([2])
    expect([...value]).toEqual([1, 2])
  })

  it('does not split a string it will keep whole', () => {
    const big = 'x'.repeat(1 << 20)
    const from = vi.spyOn(Array, 'from')
    try {
      const stats = computeColumnStats([{ id: 1n, repo: big, note: 'short' }], schema, {
        default: { kind: 'truncate', length: 16 },
        columns: { repo: { kind: 'full' } },
      })
      expect(stats.lower_bounds[2].length).toBe(big.length)
      expect(stats.upper_bounds[2].length).toBe(big.length)
      expect(from).not.toHaveBeenCalled()
    } finally {
      from.mockRestore()
    }
  })

  it('does not match an inherited name against a plain columns object', () => {
    /** @type {Schema} */
    const oddSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', required: true, type: 'long' },
        { id: 2, name: 'constructor', required: false, type: 'string' },
        { id: 3, name: 'toString', required: false, type: 'string' },
      ],
    }
    const records = [{ id: 1n, constructor: 'a', toString: 'b' }]
    const plain = computeColumnStats(records, oddSchema, { default: { kind: 'none' }, columns: {} })
    expect(plain.value_counts).toEqual({})

    const resolved = resolveMetricsConfig(metadataWith({
      'write.metadata.metrics.max-inferred-column-defaults': '1',
    }), oddSchema)
    expect(Object.keys(computeColumnStats(records, oddSchema, resolved).value_counts)).toEqual(['1'])
  })

  it('counts a geometry column in counts mode without walking its values', () => {
    /** @type {Schema} */
    const geoSchema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'g', required: false, type: 'geometry' }],
    }
    // A string is not a geometry: computing a bounding box would throw.
    const records = [{ g: 'not a geometry' }, { g: null }, {}]
    expect(() => computeColumnStats(records, geoSchema)).toThrow('geospatial column expects GeoJSON geometries')
    const stats = computeColumnStats(records, geoSchema, { default: { kind: 'counts' }, columns: {} })
    expect(stats.value_counts).toEqual({ 1: 3n })
    expect(stats.null_value_counts).toEqual({ 1: 2n })
    expect(stats.lower_bounds).toEqual({})
  })
})

describe('resolveDataFileParquetOptions', () => {
  it('leaves statisticsTruncateLength unset without a metrics property', () => {
    expect('statisticsTruncateLength' in resolveDataFileParquetOptions(metadataWith())).toBe(false)
  })

  it('uses the longest bound the properties ask for', () => {
    // Iceberg counts code points, the Parquet writer counts bytes: 4 per code point.
    expect(resolveDataFileParquetOptions(metadataWith({
      'write.metadata.metrics.column.repo': 'truncate(64)',
    })).statisticsTruncateLength).toBe(256)
    expect(resolveDataFileParquetOptions(metadataWith({
      'write.metadata.metrics.default': 'truncate(8)',
      'write.metadata.metrics.column.repo': 'full',
    })).statisticsTruncateLength).toBe(Infinity)
    expect(configuredMetricsLength(metadataWith({
      'write.metadata.metrics.default': 'counts',
      'write.metadata.metrics.column.repo': 'none',
    }))).toBeUndefined()
  })

  it('sizes from string and binary columns only', () => {
    // `full` on the integer id must not lift the limit for the text columns.
    expect('statisticsTruncateLength' in resolveDataFileParquetOptions(metadataWith({
      'write.metadata.metrics.column.id': 'full',
    }))).toBe(false)
    expect(resolveDataFileParquetOptions(metadataWith({
      'write.metadata.metrics.column.id': 'full',
      'write.metadata.metrics.column.repo': 'truncate(8)',
    })).statisticsTruncateLength).toBe(32)
    // A property for a column the schema does not have is ignored.
    expect(configuredMetricsLength(metadataWith({
      'write.metadata.metrics.column.missing': 'full',
    }))).toBeUndefined()
  })

  it('counts a binary column in bytes and a string column in code points', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith({ 'write.metadata.metrics.default': 'truncate(10)' }),
      schemas: [{ type: 'struct', 'schema-id': 0, fields: [{ id: 1, name: 'b', required: false, type: 'binary' }] }],
    }
    expect(configuredMetricsLength(metadata)).toBe(10)
    expect(configuredMetricsLength(metadataWith({ 'write.metadata.metrics.default': 'truncate(10)' }))).toBe(40)
  })

  it('sizes from nested string leaves by their dotted names', () => {
    /** @type {Schema} */
    const nested = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', required: true, type: 'long' },
        { id: 2, name: 'customer', required: false, type: {
          type: 'struct',
          'schema-id': 0,
          fields: [
            { id: 3, name: 'email', required: false, type: 'string' },
            { id: 4, name: 'age', required: false, type: 'int' },
          ],
        } },
        { id: 5, name: 'tags', required: false, type: { type: 'list', 'element-id': 6, 'element-required': false, element: 'string' } },
        { id: 7, name: 'attrs', required: false, type: {
          type: 'map', 'key-id': 8, key: 'string', 'value-id': 9, 'value-required': false, value: 'binary',
        } },
      ],
    }
    /**
     * @param {Record<string, string>} properties
     * @returns {number | undefined}
     */
    function lengthFor(properties) {
      return configuredMetricsLength({ ...metadataWith(properties), schemas: [nested] })
    }
    expect(lengthFor({ 'write.metadata.metrics.column.customer.email': 'full' })).toBe(Infinity)
    expect(lengthFor({ 'write.metadata.metrics.column.customer.age': 'full' })).toBeUndefined()
    expect(lengthFor({ 'write.metadata.metrics.column.customer': 'full' })).toBeUndefined()
    expect(lengthFor({ 'write.metadata.metrics.column.tags.element': 'truncate(5)' })).toBe(20)
    expect(lengthFor({ 'write.metadata.metrics.column.attrs.key': 'truncate(3)' })).toBe(12)
    expect(lengthFor({ 'write.metadata.metrics.column.attrs.value': 'truncate(3)' })).toBe(3)
  })

  it('lets a column property lower one column below the default', () => {
    expect(configuredMetricsLength(metadataWith({
      'write.metadata.metrics.default': 'full',
      'write.metadata.metrics.column.repo': 'none',
      'write.metadata.metrics.column.note': 'truncate(4)',
    }))).toBe(16)
  })

  it('ignores modes inferred from the partition spec', () => {
    /** @type {TableMetadata} */
    const metadata = {
      ...metadataWith(),
      'default-spec-id': 0,
      'partition-specs': [{ 'spec-id': 0, fields: [
        { 'source-id': 2, 'field-id': 1000, name: 'repo', transform: 'identity' },
      ] }],
    }
    expect('statisticsTruncateLength' in resolveDataFileParquetOptions(metadata)).toBe(false)
  })

  it('leaves position-delete options alone', () => {
    const metadata = metadataWith({ 'write.metadata.metrics.column.repo': 'truncate(1)' })
    expect('statisticsTruncateLength' in resolveParquetOptions(metadata)).toBe(false)
    expect(resolveParquetOptions(metadata, { statisticsTruncateLength: 128 }).statisticsTruncateLength).toBe(128)
  })

  it('keeps the caller\'s choice', () => {
    expect(resolveDataFileParquetOptions(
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

  it('keeps as many non-ASCII code points in parquet statistics as in the manifest', async () => {
    const tableUrl = 'http://test/metrics-emoji'
    const { resolver } = memResolver()
    const catalog = fileCatalog({ resolver })
    await icebergCreateTable({ catalog, tableUrl, schema, properties: { 'write.metadata.metrics.column.repo': 'truncate(4)' } })
    const four = '\u{1F600}\u{1F601}\u{1F602}\u{1F603}'
    await icebergAppend({ catalog, tableUrl, records: [{ id: 1n, repo: four, note: 'x' }, { id: 2n, repo: four, note: 'y' }] })
    const metadata = await icebergMetadata({ tableUrl, resolver })
    const { dataEntries } = splitManifestEntries(await icebergManifests({ metadata, resolver }))
    expect(text.decode(boundOf(dataEntries[0].data_file.lower_bounds))).toBe(four)
    const parquet = await parquetMetadataAsync(await resolver.reader(dataEntries[0].data_file.file_path))
    const column = parquet.row_groups[0].columns.find(c => c.meta_data?.path_in_schema[0] === 'repo')
    expect(column?.meta_data?.statistics?.min_value).toBe(four)
  })

  it('does not apply a data column\'s truncation to position-delete files', async () => {
    const tableUrl = 'http://test/metrics-deletes'
    const { resolver } = memResolver()
    const catalog = fileCatalog({ resolver })
    await icebergCreateTable({ catalog, tableUrl, schema, properties: { 'write.metadata.metrics.column.repo': 'truncate(1)' } })
    await icebergAppend({ catalog, tableUrl, records: [{ id: 1n, repo: HYPAWARE, note: 'x' }, { id: 2n, repo: SERVER, note: 'y' }] })
    let metadata = await icebergMetadata({ tableUrl, resolver })
    const dataPath = splitManifestEntries(await icebergManifests({ metadata, resolver })).dataEntries[0].data_file.file_path
    await icebergDelete({ catalog, tableUrl, deletes: [{ file_path: dataPath, pos: 0 }], mode: 'parquet' })

    metadata = await icebergMetadata({ tableUrl, resolver })
    const { dataEntries, deleteEntries } = splitManifestEntries(await icebergManifests({ metadata, resolver }))
    // The data file's statistics follow the property: one code point, four bytes.
    const dataParquet = await parquetMetadataAsync(await resolver.reader(dataEntries[0].data_file.file_path))
    const repo = dataParquet.row_groups[0].columns.find(c => c.meta_data?.path_in_schema[0] === 'repo')
    expect(repo?.meta_data?.statistics?.min_value).toBe('http')
    // The delete file keeps the writer's default, 16 bytes of the path.
    const deleteParquet = await parquetMetadataAsync(await resolver.reader(deleteEntries[0].data_file.file_path))
    const path = deleteParquet.row_groups[0].columns.find(c => c.meta_data?.path_in_schema[0] === 'file_path')
    expect(path?.meta_data?.statistics?.min_value).toBe(dataPath.slice(0, 16))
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
