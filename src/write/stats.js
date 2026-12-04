import { typeName } from '../schema.js'
import { computeGeoBounds, isGeoType } from './geospatial.js'
import { writeComparator } from '../compare.js'
import { serializeValue } from './serde.js'

/**
 * @import {Field, FieldSummary, IcebergType, MetricsConfig, MetricsMode, Schema, TableMetadata} from '../../src/types.js'
 */

// Iceberg's default `write.metadata.metrics.default` is `truncate(16)`.
// Bounds for string and binary columns are truncated to 16 units (UTF-8
// code points for string, bytes for binary). Lower bounds keep the prefix;
// upper bounds increment the prefix so the truncated value still bounds
// the column from above.
const TRUNCATE_LIMIT = 16

const METRICS_DEFAULT = 'write.metadata.metrics.default'
const METRICS_COLUMN = 'write.metadata.metrics.column.'
const METRICS_MAX_INFERRED = 'write.metadata.metrics.max-inferred-column-defaults'
const MAX_INFERRED_DEFAULT = 100
const MAX_UTF8_BYTES = 4
const MAX_INT32 = 2147483647
const ORDER_PRESERVING = new Set(['identity', 'year', 'month', 'day', 'hour'])

/** @type {MetricsMode} */
const TRUNCATE_16 = { kind: 'truncate', length: TRUNCATE_LIMIT }

/**
 * Parse an Iceberg metrics mode: `none`, `counts`, `truncate(N)` or `full`.
 * Returns undefined for anything else. Like the Java implementation, an
 * invalid mode is ignored rather than failing the write.
 *
 * @param {string | undefined} value
 * @returns {MetricsMode | undefined}
 */
export function parseMetricsMode(value) {
  if (typeof value !== 'string') return undefined
  // No trimming: Java matches the whole value, so ` full ` is invalid there.
  const text = value.toLowerCase()
  if (text === 'none' || text === 'counts' || text === 'full') return { kind: text }
  const match = /^truncate\((\d+)\)$/.exec(text)
  if (!match) return undefined
  // Iceberg Java parses the length as a signed 32-bit integer.
  const length = Number(match[1])
  if (length < 1 || length > MAX_INT32) return undefined
  return { kind: 'truncate', length }
}

/**
 * Resolve each column's metrics mode the way Iceberg's Java `MetricsConfig`
 * does, from the table properties, schema, default sort order and default
 * partition spec. Later rules override earlier ones:
 *
 * 1. The first `write.metadata.metrics.max-inferred-column-defaults` (100)
 *    primitive columns get `write.metadata.metrics.default`, or
 *    `truncate(16)` when it is unset. Columns past that count get the
 *    configured default, or no metrics when it is unset. Nested leaves count
 *    too, by their dotted names, each struct's own primitives before the
 *    contents of its nested fields.
 * 2. Columns of the sort order keep bounds: the configured default, promoted
 *    to `truncate(16)` when that is unset, `none` or `counts`.
 * 3. `write.metadata.metrics.column.<name>` sets one column's mode.
 * 4. Source columns of order-preserving partition fields get `full`.
 *
 * @param {TableMetadata} metadata
 * @param {Schema} schema
 * @returns {MetricsConfig}
 */
export function resolveMetricsConfig(metadata, schema) {
  const properties = metadata.properties ?? {}
  const configuredDefault = parseMetricsMode(properties[METRICS_DEFAULT])
  // The whole value must be a non-negative 32-bit integer: `parseInt` would
  // read `0.5` as 0 and drop metrics from every column.
  const rawMax = properties[METRICS_MAX_INFERRED]
  const parsedMax = typeof rawMax === 'string' && /^\d+$/.test(rawMax) ? Number(rawMax) : NaN
  const maxInferred = parsedMax <= MAX_INT32 ? parsedMax : MAX_INFERRED_DEFAULT

  // No prototype, so a column named `constructor` or `__proto__` is a plain key.
  /** @type {Record<string, MetricsMode>} */
  const columns = Object.create(null)
  /** @type {Map<number, string>} */
  const nameById = new Map()
  let inferred = 0
  for (const name of inferenceOrder(schema.fields, '', nameById)) {
    if (inferred >= maxInferred) break
    columns[name] = configuredDefault ?? TRUNCATE_16
    inferred++
  }
  /** @type {MetricsMode} */
  const defaultMode = configuredDefault ?? (inferred < maxInferred ? TRUNCATE_16 : { kind: 'none' })

  const sortMode = !configuredDefault || configuredDefault.kind === 'none' || configuredDefault.kind === 'counts'
    ? TRUNCATE_16
    : configuredDefault
  const sortOrder = (metadata['sort-orders'] ?? []).find(o => o['order-id'] === (metadata['default-sort-order-id'] ?? 0))
  for (const field of sortOrder?.fields ?? []) {
    // v3 metadata may name a single source as `source-ids: [id]`.
    const sourceId = field['source-id'] ?? field['source-ids']?.[0]
    const name = sourceId === undefined ? undefined : nameById.get(sourceId)
    if (name !== undefined && preservesOrder(field.transform)) columns[name] = sortMode
  }

  for (const [key, value] of Object.entries(properties)) {
    if (!key.startsWith(METRICS_COLUMN)) continue
    const mode = parseMetricsMode(value)
    if (mode) columns[key.slice(METRICS_COLUMN.length)] = mode
  }

  const spec = (metadata['partition-specs'] ?? []).find(s => s['spec-id'] === metadata['default-spec-id'])
  for (const field of spec?.fields ?? []) {
    // v3 metadata may name a single source as `source-ids: [id]`.
    const sourceId = field['source-id'] ?? field['source-ids']?.[0]
    const name = sourceId === undefined ? undefined : nameById.get(sourceId)
    if (name !== undefined && preservesOrder(field.transform)) columns[name] = { kind: 'full' }
  }

  return { default: defaultMode, columns }
}

/**
 * The names of a struct's primitive columns in the order Iceberg infers
 * default metrics for them: the struct's own primitive fields first, then the
 * contents of each nested field in turn. A struct field is `parent.child`, a
 * list element `parent.element`, a map key and value `parent.key` and
 * `parent.value`. Every visited field id is recorded in `nameById`.
 *
 * @param {Field[]} fields
 * @param {string} prefix
 * @param {Map<number, string>} nameById
 * @returns {string[]}
 */
function inferenceOrder(fields, prefix, nameById) {
  /** @type {string[]} */
  const names = []
  /**
   * @param {number} id
   * @param {string} name
   * @param {IcebergType} type
   */
  function own(id, name, type) {
    nameById.set(id, name)
    if (typeof type === 'string') names.push(name)
  }
  /**
   * @param {string} name
   * @param {IcebergType} type
   */
  function descend(name, type) {
    if (typeof type === 'string') return
    if (type.type === 'struct') {
      names.push(...inferenceOrder(type.fields, `${name}.`, nameById))
    } else if (type.type === 'list') {
      own(type['element-id'], `${name}.element`, type.element)
      descend(`${name}.element`, type.element)
    } else {
      own(type['key-id'], `${name}.key`, type.key)
      own(type['value-id'], `${name}.value`, type.value)
      descend(`${name}.key`, type.key)
      descend(`${name}.value`, type.value)
    }
  }
  for (const field of fields) own(field.id, prefix + field.name, field.type)
  for (const field of fields) descend(prefix + field.name, field.type)
  return names
}

/**
 * The primitive fields that get manifest metrics: top-level ones and those
 * reached only through structs, with the dotted name their metrics mode is
 * configured under and the chain of fields leading to them, outermost first
 * and the leaf last. Fields inside a list or map are left out.
 *
 * @param {Field[]} fields
 * @param {Field[]} parents
 * @returns {{ field: Field, name: string, chain: Field[] }[]}
 */
function structLeaves(fields, parents) {
  /** @type {{ field: Field, name: string, chain: Field[] }[]} */
  const leaves = []
  for (const field of fields) {
    const chain = [...parents, field]
    if (typeof field.type === 'string') {
      leaves.push({ field, name: chain.map(f => f.name).join('.'), chain })
    } else if (field.type.type === 'struct') {
      leaves.push(...structLeaves(field.type.fields, chain))
    }
  }
  return leaves
}

/**
 * Read a nested field's value from a record, resolving each enclosing struct
 * as the Parquet writer does: a missing struct takes its write default, and
 * a struct that is null, explicitly or for want of a default, makes the field
 * null. The field's own write default is left to the caller, which applies
 * it to an undefined result.
 *
 * @param {Record<string, any>} record
 * @param {Field[]} chain - enclosing struct fields, then the leaf
 * @returns {any}
 */
function nestedValue(record, chain) {
  let value = record
  for (let i = 0; i < chain.length - 1; i++) {
    const parent = chain[i]
    let struct = value[parent.name]
    if (struct === undefined) struct = parent['write-default']
    if (struct === null || struct === undefined) return null
    value = struct
  }
  return value[chain[chain.length - 1].name]
}

/**
 * Whether a partition or sort transform is known to preserve the order of
 * its source values. An unrecognized transform is not promoted.
 *
 * @param {string} transform
 * @returns {boolean}
 */
function preservesOrder(transform) {
  return ORDER_PRESERVING.has(transform) || /^truncate\[\d+\]$/.test(transform)
}

/**
 * The Parquet statistics length, in bytes, that keeps every bound the table's
 * metrics properties ask for, or undefined when no property asks for one.
 *
 * The Parquet writer has one length for the whole file and applies it only to
 * string and binary bounds, so only those leaf columns of the current schema
 * count, nested ones included by their dotted names: `full` on an integer column must not lift the limit for an
 * unrelated text column. Each column takes its own property, else the
 * configured default. `full` is Infinity. Iceberg counts a string's
 * `truncate(N)` in code points and the writer counts bytes, so a string's N
 * becomes 4N, the most UTF-8 bytes N code points can take; a binary column's
 * N is already bytes. Modes inferred from the sort order or partition spec do
 * not count, so a table that sets no property keeps the writer's default.
 *
 * @param {TableMetadata} metadata
 * @returns {number | undefined}
 */
export function configuredMetricsLength(metadata) {
  const properties = metadata.properties ?? {}
  const schema = metadata.schemas?.find(s => s['schema-id'] === metadata['current-schema-id'])
  if (!schema) return undefined
  const configuredDefault = parseMetricsMode(properties[METRICS_DEFAULT])
  /** @type {number | undefined} */
  let longest
  for (const { name, type } of leafColumns(schema.fields, '')) {
    if (type !== 'string' && type !== 'binary') continue
    const key = METRICS_COLUMN + name
    const mode = (Object.hasOwn(properties, key) ? parseMetricsMode(properties[key]) : undefined) ?? configuredDefault
    const length = mode?.kind === 'full' ? Infinity
      : mode?.kind !== 'truncate' ? undefined
        : type === 'string' ? mode.length * MAX_UTF8_BYTES : mode.length
    if (length !== undefined && (longest === undefined || length > longest)) longest = length
  }
  return longest
}

/**
 * The primitive leaf columns of a struct, named as Iceberg names them: a
 * struct field is `parent.child`, a list element `parent.element`, and a map
 * key and value `parent.key` and `parent.value`. Parquet keeps statistics for
 * each of these leaves.
 *
 * @param {Field[]} fields
 * @param {string} prefix
 * @returns {{ name: string, type: string }[]}
 */
function leafColumns(fields, prefix) {
  /** @type {{ name: string, type: string }[]} */
  const leaves = []
  /**
   * @param {string} name
   * @param {IcebergType} type
   */
  function visit(name, type) {
    if (typeof type === 'string') {
      leaves.push({ name, type })
    } else if (type.type === 'struct') {
      leaves.push(...leafColumns(type.fields, `${name}.`))
    } else if (type.type === 'list') {
      visit(`${name}.element`, type.element)
    } else {
      visit(`${name}.key`, type.key)
      visit(`${name}.value`, type.value)
    }
  }
  for (const field of fields) visit(prefix + field.name, field.type)
  return leaves
}

/**
 * Compute per-column statistics for a batch of records.
 *
 * Returns the optional stat maps used in a manifest entry's data_file
 * (value_counts, null_value_counts, nan_value_counts, lower_bounds,
 * upper_bounds), keyed by field id. Bounds are serialized per the Iceberg
 * single-value serialization spec; columns whose type lacks a serializer
 * are omitted from the bounds maps. Primitive fields nested in structs are
 * reported under their own field ids; fields inside a list or map are not.
 *
 * `metrics` selects what each column reports, keyed by column name (dotted
 * for a nested field, such as `customer.email`), as resolved by
 * `resolveMetricsConfig`: `none` omits the column, `counts` omits its bounds,
 * `truncate(N)` truncates string and binary bounds to N units, and `full`
 * keeps them whole. Without it every column uses `truncate(16)`.
 *
 * @param {Record<string, any>[]} records
 * @param {Schema} schema
 * @param {MetricsConfig} [metrics]
 * @returns {{
 *   value_counts: Record<number, bigint>,
 *   null_value_counts: Record<number, bigint>,
 *   nan_value_counts: Record<number, bigint>,
 *   lower_bounds: Record<number, Uint8Array>,
 *   upper_bounds: Record<number, Uint8Array>,
 * }}
 */
export function computeColumnStats(records, schema, metrics) {
  /** @type {Record<number, bigint>} */
  const value_counts = {}
  /** @type {Record<number, bigint>} */
  const null_value_counts = {}
  /** @type {Record<number, bigint>} */
  const nan_value_counts = {}
  /** @type {Record<number, Uint8Array>} */
  const lower_bounds = {}
  /** @type {Record<number, Uint8Array>} */
  const upper_bounds = {}

  // Iceberg metrics are reported per leaf field id: a struct's primitive
  // fields each get an entry, the struct itself never does (Spark and
  // pyiceberg write none keyed by a parent id). Fields inside a list or map
  // are skipped.
  for (const { field, name, chain } of structLeaves(schema.fields, [])) {
    const type = typeName(field.type)
    if (type === 'unknown') continue
    const nested = chain.length > 1

    // An own-property check: a caller's plain object must not answer for an
    // inherited name such as `constructor`.
    const mode = metrics && Object.hasOwn(metrics.columns, name) ? metrics.columns[name] : metrics?.default
    if (mode?.kind === 'none') continue
    const limit = mode?.kind === 'full' ? Infinity : mode?.kind === 'truncate' ? mode.length : TRUNCATE_LIMIT

    if (isGeoType(type)) {
      // Geospatial bounds read the column straight off the record.
      if (nested) continue
      if (mode?.kind === 'counts') {
        // Counts need no bounding box: do not walk the geometries.
        value_counts[field.id] = BigInt(records.length)
        null_value_counts[field.id] = countNulls(records, field)
        continue
      }
      const { value_count, null_count, lower, upper } = computeGeoBounds(records, field)
      value_counts[field.id] = value_count
      null_value_counts[field.id] = null_count
      if (lower) lower_bounds[field.id] = lower
      if (upper) upper_bounds[field.id] = upper
      continue
    }

    let nulls = 0n
    let nans = 0n
    let min
    let max
    const isFloat = type === 'float' || type === 'double'
    const trackBounds = mode?.kind !== 'counts' && hasComparableBounds(field.type)
    const cmp = trackBounds ? writeComparator(field.type) : undefined
    const writeDefault = field['write-default']
    for (const record of records) {
      let v = nested ? nestedValue(record, chain) : record[field.name]
      if (v === undefined && writeDefault !== undefined) v = writeDefault
      if (v === null || v === undefined) {
        nulls++
        continue
      }
      if (isFloat && Number.isNaN(v)) {
        nans++
        continue
      }
      if (cmp) {
        // min <= max always holds, so a new minimum can't also be a new maximum.
        if (min === undefined) min = max = v
        else if (cmp(v, min) < 0) min = v
        else if (cmp(v, max) > 0) max = v
      }
    }
    value_counts[field.id] = BigInt(records.length)
    null_value_counts[field.id] = nulls
    if (isFloat) nan_value_counts[field.id] = nans
    if (min !== undefined) {
      const lo = serializeValue(truncateLower(min, field.type, limit), field.type)
      if (lo) lower_bounds[field.id] = lo
    }
    if (max !== undefined) {
      const truncated = truncateUpper(max, field.type, limit)
      if (truncated !== undefined) {
        const hi = serializeValue(truncated, field.type)
        if (hi) upper_bounds[field.id] = hi
      }
    }
  }

  return { value_counts, null_value_counts, nan_value_counts, lower_bounds, upper_bounds }
}

/**
 * Count the records whose value for a field is null, after its write default.
 *
 * @param {Record<string, any>[]} records
 * @param {Field} field
 * @returns {bigint}
 */
function countNulls(records, field) {
  const writeDefault = field['write-default']
  let nulls = 0n
  for (const record of records) {
    const v = record[field.name]
    if (v === null || v === undefined && (writeDefault === undefined || writeDefault === null)) nulls++
  }
  return nulls
}

/**
 * Return whether Icebird can produce Iceberg lower/upper bounds for a type.
 * Geometry/geography are handled separately via `computeGeoBounds`.
 *
 * @param {IcebergType} type
 * @returns {boolean}
 */
function hasComparableBounds(type) {
  const name = typeName(type)
  if (isGeoType(name)) return false
  return name !== 'unknown' && name !== 'variant'
}

/**
 * Aggregate a list of partition values into an Iceberg manifest-list
 * `field_summary` (contains_null, contains_nan, lower_bound, upper_bound).
 * Values must already be in the transform's result-type form.
 *
 * @param {any[]} values
 * @param {IcebergType} type
 * @returns {FieldSummary}
 */
export function computeFieldSummary(values, type) {
  const name = typeName(type)
  const isFloat = name === 'float' || name === 'double'
  const cmp = hasComparableBounds(type) ? writeComparator(type) : undefined
  let containsNull = false
  let containsNan = false
  let min
  let max
  for (const v of values) {
    if (v === null || v === undefined) {
      containsNull = true
      continue
    }
    if (isFloat && Number.isNaN(v)) {
      containsNan = true
      continue
    }
    if (cmp) {
      if (min === undefined) min = max = v
      else if (cmp(v, min) < 0) min = v
      else if (cmp(v, max) > 0) max = v
    }
  }
  /** @type {FieldSummary} */
  const summary = { contains_null: containsNull }
  if (isFloat) summary.contains_nan = containsNan
  if (min !== undefined) {
    const lo = serializeValue(truncateLower(min, type), type)
    if (lo) summary.lower_bound = lo
  }
  if (max !== undefined) {
    const truncated = truncateUpper(max, type)
    if (truncated !== undefined) {
      const hi = serializeValue(truncated, type)
      if (hi) summary.upper_bound = hi
    }
  }
  return summary
}

/**
 * Truncate a value for use as a lower bound. Strings are truncated at
 * unicode code-point boundaries; binary values are truncated at byte
 * boundaries. Other types are returned unchanged.
 *
 * @param {any} value
 * @param {IcebergType} type
 * @param {number} [limit] - units to keep, Infinity for the whole value
 * @returns {any}
 */
function truncateLower(value, type, limit = TRUNCATE_LIMIT) {
  const name = typeName(type)
  if (name === 'string' && typeof value === 'string') {
    // A string has at most as many code points as UTF-16 units, so a short
    // or unlimited value is returned without splitting it.
    if (value.length <= limit) return value
    const cps = Array.from(value)
    if (cps.length <= limit) return value
    return cps.slice(0, limit).join('')
  }
  if ((name === 'binary' || name.startsWith('fixed[')) && value instanceof Uint8Array) {
    if (value.length <= limit) return value
    return copyPrefix(value, limit)
  }
  return value
}

/**
 * Truncate a value for use as an upper bound. The truncated prefix is
 * incremented (last code point for strings, last byte for binary) so the
 * result is still ≥ the original value. Returns `undefined` if no valid
 * upper truncation exists (e.g. all 0xFF bytes, or string ending in U+10FFFF).
 *
 * @param {any} value
 * @param {IcebergType} type
 * @param {number} [limit] - units to keep, Infinity for the whole value
 * @returns {any}
 */
function truncateUpper(value, type, limit = TRUNCATE_LIMIT) {
  const name = typeName(type)
  if (name === 'string' && typeof value === 'string') {
    // A string has at most as many code points as UTF-16 units, so a short
    // or unlimited value is returned without splitting it.
    if (value.length <= limit) return value
    const cps = Array.from(value)
    if (cps.length <= limit) return value
    const prefix = cps.slice(0, limit)
    while (prefix.length > 0) {
      const cp = /** @type {number} */ (prefix[prefix.length - 1].codePointAt(0))
      // Skip the UTF-16 surrogate range when incrementing.
      const next = cp + 1 === 0xD800 ? 0xE000 : cp + 1
      if (next <= 0x10FFFF) {
        prefix[prefix.length - 1] = String.fromCodePoint(next)
        return prefix.join('')
      }
      prefix.pop()
    }
    return undefined
  }
  if ((name === 'binary' || name.startsWith('fixed[')) && value instanceof Uint8Array) {
    if (value.length <= limit) return value
    for (let i = Math.min(limit, value.length) - 1; i >= 0; i--) {
      if (value[i] < 0xFF) {
        const out = copyPrefix(value, i + 1)
        out[i]++
        return out
      }
    }
    return undefined
  }
  return value
}

/**
 * Copy the first `length` bytes. A Node `Buffer` is a `Uint8Array` whose
 * `slice` returns a view, so `slice` here would let an incremented upper
 * bound write through to the caller's value and to the lower bound.
 *
 * @param {Uint8Array} bytes
 * @param {number} length
 * @returns {Uint8Array}
 */
function copyPrefix(bytes, length) {
  return new Uint8Array(bytes.subarray(0, length))
}
