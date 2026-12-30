import { typeName } from '../schema.js'
import { decimalToUnscaled, uuidToBytes } from './conversions.js'

/**
 * Iceberg partition transform implementation. Given a source value and the
 * source field's iceberg type, applies the transform and returns the partition
 * value in the form the manifest's `r102` Avro record expects.
 *
 * @import {IcebergType, PartitionTransform} from '../../src/types.js'
 */

/** @typedef {{ kind: 'identity'|'void'|'year'|'month'|'day'|'hour' } | { kind: 'bucket', n: number } | { kind: 'truncate', w: number }} ParsedTransform */

/**
 * @param {PartitionTransform} transform
 * @returns {ParsedTransform}
 */
export function parseTransform(transform) {
  if (transform === 'identity' || transform === 'void' ||
      transform === 'year' || transform === 'month' ||
      transform === 'day' || transform === 'hour') {
    return { kind: transform }
  }
  let m = /^bucket\[(\d+)\]$/.exec(transform)
  if (m) {
    const n = parseInt(m[1], 10)
    if (n > 0) return { kind: 'bucket', n }
  }
  m = /^truncate\[(\d+)\]$/.exec(transform)
  if (m) {
    const w = parseInt(m[1], 10)
    if (w > 0) return { kind: 'truncate', w }
  }
  throw new Error(`unsupported partition transform: ${transform}`)
}

/**
 * Iceberg result type for a transform. Used to type the partition column in
 * the manifest's r102 record.
 *
 * @param {PartitionTransform} transform
 * @param {IcebergType} sourceType
 * @returns {IcebergType}
 */
export function transformResultType(transform, sourceType) {
  const parsed = parseTransform(transform)
  validateTransformSource(parsed, sourceType)
  switch (parsed.kind) {
  case 'identity':
  case 'truncate':
    return sourceType
  case 'void':
    return 'int'
  case 'day':
    return 'date'
  case 'year':
  case 'month':
  case 'hour':
  case 'bucket':
    return 'int'
  }
}

/**
 * Apply the transform to a single source value. Null in → null out.
 *
 * @param {PartitionTransform} transform
 * @param {any} value
 * @param {IcebergType} sourceType
 * @returns {any}
 */
export function applyTransform(transform, value, sourceType) {
  const parsed = parseTransform(transform)
  validateTransformSource(parsed, sourceType)
  if (value == null) return null
  switch (parsed.kind) {
  case 'identity': return value
  case 'void': return null
  case 'year': return yearTransform(value, sourceType)
  case 'month': return monthTransform(value, sourceType)
  case 'day': return dayTransform(value, sourceType)
  case 'hour': return hourTransform(value, sourceType)
  case 'bucket': return bucketTransform(value, sourceType, parsed.n)
  case 'truncate': return truncateTransform(value, sourceType, parsed.w)
  }
}

/**
 * Convert a date / timestamp source value to milliseconds since epoch.
 *
 * @param {any} value
 * @param {IcebergType} sourceType
 * @param {'year'|'month'|'day'|'hour'} transform
 * @returns {number}
 */
function dateAsMillis(value, sourceType, transform) {
  const t = typeName(sourceType)
  validateTransformSource({ kind: transform }, sourceType)
  if (value instanceof Date) return value.getTime()
  const n = typeof value === 'bigint' ? value : BigInt(value)
  if (t === 'date') return Number(n) * 86400000
  const unitsPerMillis = t === 'timestamp' || t === 'timestamptz' ? 1000n : 1000000n
  return Number(floorDiv(n, unitsPerMillis))
}

/**
 * Bigint division truncates toward zero; timestamps before 1970 must floor
 * into the preceding unit.
 *
 * @param {bigint} n
 * @param {bigint} divisor - must be positive
 * @returns {bigint}
 */
function floorDiv(n, divisor) {
  const q = n / divisor
  return n % divisor < 0n ? q - 1n : q
}

/**
 * @param {any} v
 * @param {IcebergType} t
 * @returns {number}
 */
function yearTransform(v, t) {
  return new Date(dateAsMillis(v, t, 'year')).getUTCFullYear() - 1970
}

/**
 * @param {any} v
 * @param {IcebergType} t
 * @returns {number}
 */
function monthTransform(v, t) {
  const d = new Date(dateAsMillis(v, t, 'month'))
  return (d.getUTCFullYear() - 1970) * 12 + d.getUTCMonth()
}

/**
 * @param {any} v
 * @param {IcebergType} t
 * @returns {number}
 */
function dayTransform(v, t) {
  return Math.floor(dateAsMillis(v, t, 'day') / 86400000)
}

/**
 * @param {any} v
 * @param {IcebergType} t
 * @returns {number}
 */
function hourTransform(v, t) {
  return Math.floor(dateAsMillis(v, t, 'hour') / 3600000)
}

/**
 * @param {any} value
 * @param {IcebergType} sourceType
 * @param {number} n
 * @returns {number}
 */
function bucketTransform(value, sourceType, n) {
  const bytes = bucketBytes(value, sourceType)
  const h = murmur3_32(bytes, 0)
  return (h & 0x7fffffff) % n
}

/**
 * Per Iceberg spec: integer-like sources are hashed as 8-byte little-endian
 * longs; nanosecond timestamps are floored to microsecond precision before
 * hashing; strings as UTF-8 bytes; binary/fixed/uuid as raw bytes; decimals
 * as the unscaled value's minimum-length two's-complement big-endian bytes.
 *
 * @param {any} value
 * @param {IcebergType} sourceType
 * @returns {Uint8Array}
 */
function bucketBytes(value, sourceType) {
  const t = typeName(sourceType)
  if (t.startsWith('decimal(')) {
    return decimalToUnscaledBytes(value, t)
  }
  if (t === 'uuid') {
    return uuidToBytes(value, 'uuid partition value')
  }
  if (t.startsWith('fixed[') || t === 'binary' || t === 'fixed') {
    return value instanceof Uint8Array ? value : new Uint8Array(value)
  }
  switch (t) {
  case 'int':
  case 'long':
  case 'date':
  case 'time':
  case 'timestamp':
  case 'timestamptz':
  case 'timestamp_ns':
  case 'timestamptz_ns': {
    let v
    if (t === 'date') {
      v = value instanceof Date ? BigInt(Math.floor(value.getTime() / 86400000)) : BigInt(value)
    } else if (t === 'timestamp' || t === 'timestamptz') {
      v = value instanceof Date ? BigInt(value.getTime()) * 1000n : BigInt(value)
    } else if (t === 'timestamp_ns' || t === 'timestamptz_ns') {
      v = value instanceof Date ? BigInt(value.getTime()) * 1000n : floorDiv(BigInt(value), 1000n)
    } else {
      v = typeof value === 'bigint' ? value : BigInt(value)
    }
    const out = new Uint8Array(8)
    new DataView(out.buffer).setBigInt64(0, v, true)
    return out
  }
  case 'string':
    return new TextEncoder().encode(String(value))
  default:
    throw new Error(`bucket transform: unsupported source type ${t}`)
  }
}

/**
 * Encode a decimal value as the minimum-length two's-complement big-endian
 * bytes of its unscaled integer representation. Matches the Iceberg
 * single-value serialization used by both bucket hashing and stats bounds.
 *
 * @param {any} value
 * @param {string} decimalType - e.g. 'decimal(10,2)'
 * @returns {Uint8Array}
 */
function decimalToUnscaledBytes(value, decimalType) {
  const m = /^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$/.exec(decimalType)
  if (!m) throw new Error(`bucket transform: invalid decimal type ${decimalType}`)
  const scale = parseInt(m[2], 10)
  const unscaled = decimalToUnscaled(value, scale)
  const bytes = []
  let v = unscaled
  while (true) {
    const byte = Number(v & 0xffn)
    bytes.unshift(byte)
    v >>= 8n
    const sign = byte & 0x80
    if (!sign && v === 0n || sign && v === -1n) break
  }
  return new Uint8Array(bytes)
}

/**
 * @param {any} value
 * @param {IcebergType} sourceType
 * @param {number} w
 * @returns {any}
 */
function truncateTransform(value, sourceType, w) {
  const t = typeName(sourceType)
  if (t.startsWith('decimal(')) {
    const m = /^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$/.exec(t)
    if (!m) throw new Error(`truncate transform: invalid decimal type ${t}`)
    const scale = parseInt(m[2], 10)
    const unscaled = decimalToUnscaled(value, scale)
    const W = BigInt(w)
    // floor toward negative infinity so truncate(-x, w) ≤ -x
    const truncated = unscaled - (unscaled % W + W) % W
    // Keep bigint inputs exact, including decimals wider than float64.
    return typeof value === 'bigint' ? truncated : Number(truncated) / 10 ** scale
  }
  if (t === 'binary') {
    const b = value instanceof Uint8Array ? value : new Uint8Array(value)
    return b.slice(0, w)
  }
  switch (t) {
  case 'int': {
    const v = Number(value)
    return v - (v % w + w) % w
  }
  case 'long': {
    const W = BigInt(w)
    const v = typeof value === 'bigint' ? value : BigInt(value)
    return v - (v % W + W) % W
  }
  case 'string': {
    const s = String(value)
    let count = 0
    let i = 0
    while (i < s.length && count < w) {
      const code = /** @type {number} */ (s.codePointAt(i))
      i += code > 0xFFFF ? 2 : 1
      count++
    }
    return s.slice(0, i)
  }
  default:
    throw new Error(`truncate transform: unsupported source type ${t}`)
  }
}

/**
 * @param {ParsedTransform} parsed
 * @param {IcebergType} sourceType
 */
function validateTransformSource(parsed, sourceType) {
  const t = typeName(sourceType)
  switch (parsed.kind) {
  case 'identity':
    if (t === 'variant' || t === 'geometry' || t.startsWith('geometry(') ||
        t === 'geography' || t.startsWith('geography(')) {
      throw new Error(`identity transform: unsupported source type ${t}`)
    }
    return
  case 'void':
    return
  case 'bucket':
    if (t === 'int' || t === 'long' || t.startsWith('decimal(') ||
        t === 'date' || t === 'time' ||
        t === 'timestamp' || t === 'timestamptz' ||
        t === 'timestamp_ns' || t === 'timestamptz_ns' ||
        t === 'string' || t === 'uuid' ||
        t.startsWith('fixed[') || t === 'binary' || t === 'fixed') {
      return
    }
    throw new Error(`bucket transform: unsupported source type ${t}`)
  case 'truncate':
    if (t === 'int' || t === 'long' || t.startsWith('decimal(') ||
        t === 'string' || t === 'binary') {
      return
    }
    throw new Error(`truncate transform: unsupported source type ${t}`)
  case 'year':
  case 'month':
  case 'day':
    if (t === 'date' || t === 'timestamp' || t === 'timestamptz' ||
        t === 'timestamp_ns' || t === 'timestamptz_ns') {
      return
    }
    throw new Error(`${parsed.kind} transform: unsupported source type ${t}`)
  case 'hour':
    if (t === 'timestamp' || t === 'timestamptz' ||
        t === 'timestamp_ns' || t === 'timestamptz_ns') {
      return
    }
    throw new Error('hour transform: unsupported source type ' + t)
  }
}

/**
 * Murmur3 x86 32-bit hash, matching Apache Iceberg's BucketUtil.
 *
 * @param {Uint8Array} data
 * @param {number} seed
 * @returns {number}
 */
export function murmur3_32(data, seed) {
  const c1 = 0xcc9e2d51
  const c2 = 0x1b873593
  const len = data.length
  const nBlocks = len >>> 2
  let h1 = seed >>> 0

  for (let i = 0; i < nBlocks; i++) {
    const off = i * 4
    let k1 = data[off] |
      data[off + 1] << 8 |
      data[off + 2] << 16 |
      data[off + 3] << 24
    k1 = Math.imul(k1, c1)
    k1 = k1 << 15 | k1 >>> 17
    k1 = Math.imul(k1, c2)

    h1 ^= k1
    h1 = h1 << 13 | h1 >>> 19
    h1 = Math.imul(h1, 5) + 0xe6546b64 | 0
  }

  let k1 = 0
  const tail = nBlocks * 4
  switch (len & 3) {
  case 3: k1 ^= data[tail + 2] << 16
  // fallthrough
  case 2: k1 ^= data[tail + 1] << 8
  // fallthrough
  case 1:
    k1 ^= data[tail]
    k1 = Math.imul(k1, c1)
    k1 = k1 << 15 | k1 >>> 17
    k1 = Math.imul(k1, c2)
    h1 ^= k1
  }

  h1 ^= len
  h1 ^= h1 >>> 16
  h1 = Math.imul(h1, 0x85ebca6b)
  h1 ^= h1 >>> 13
  h1 = Math.imul(h1, 0xc2b2ae35)
  h1 ^= h1 >>> 16
  return h1 >>> 0
}
