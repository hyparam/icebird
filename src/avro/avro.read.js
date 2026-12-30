import { gunzip } from 'hyparquet-compressors'
import { readZigZag, readZigZagBigInt } from './avro.metadata.js'
import { parseDecimal } from 'hyparquet/src/convert.js'

const textDecoder = new TextDecoder()

/**
 * Read avro data blocks.
 * Should be called after avroMetadata.
 *
 * @param {Object} options
 * @param {DataReader} options.reader
 * @param {Record<string, any>} options.metadata
 * @param {Uint8Array} options.syncMarker
 * @returns {Record<string, any>[]}
 */
export function avroRead(options) {
  return [...avroRecords(options)]
}

/**
 * Decode avro records one at a time.
 *
 * @param {Object} options
 * @param {DataReader} options.reader
 * @param {Record<string, any>} options.metadata
 * @param {Uint8Array} options.syncMarker
 * @returns {Generator<Record<string, any>>}
 */
export function* avroRecords({ reader, metadata, syncMarker }) {
  const decode = compileType(metadata['avro.schema'])
  while (reader.offset < reader.view.byteLength) {
    let recordCount = readZigZag(reader)
    // A record count of 0 signals the end of blocks
    if (recordCount === 0) break
    if (recordCount < 0) {
      // TODO: negative count is followed by block size for array / map
      recordCount = -recordCount
    }
    const blockSize = readZigZag(reader)
    let data = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, blockSize)
    reader.offset += blockSize

    // Read and verify sync marker for the block
    const blockSync = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, 16)
    reader.offset += 16
    for (let i = 0; i < 16; i++) {
      if (blockSync[i] !== syncMarker[i]) {
        throw new Error('sync marker does not match')
      }
    }
    const codec = metadata['avro.codec']

    // De-compress data
    if (codec === 'deflate') {
      data = gunzip(data)
    } else if (codec !== 'null') {
      throw new Error(`unsupported codec: ${codec}`)
    }

    const view = new DataView(data.buffer, data.byteOffset, data.byteLength)
    const dataReader = { view, offset: 0 }
    for (let i = 0; i < recordCount; i++) yield decode(dataReader)
  }
}

/**
 * @import {DataReader} from 'hyparquet/src/types.js'
 * @import {AvroType} from '../../src/avro/types.js'
 * @param {DataReader} reader
 * @param {AvroType} type
 * @returns {any}
 */
function readType(reader, type) {
  if (type === 'null') {
    return undefined
  } else if (Array.isArray(type)) {
    const unionIndex = readZigZag(reader)
    return readType(reader, type[unionIndex])
  } else if (typeof type === 'object' && type.type === 'record') {
    // read recursively
    /** @type {Record<string, any>} */
    const obj = {}
    for (const subField of type.fields) {
      obj[subField.name] = readType(reader, subField.type)
    }
    return obj
  } else if (typeof type === 'object' && type.type === 'array') {
    const arr = []
    while (true) {
      let count = readZigZag(reader)
      if (count === 0) break
      if (count < 0) {
        count = -count
        readZigZag(reader) // block size
      }
      for (let i = 0; i < count; i++) {
        arr.push(readType(reader, type.items))
      }
    }
    return arr
  } else if (typeof type === 'object' && type.type === 'map') {
    // Avro map: repeated blocks of (count, [string key, value]...) ending with 0.
    /** @type {Record<string, any>} */
    const map = {}
    while (true) {
      let count = readZigZag(reader)
      if (count === 0) break
      if (count < 0) {
        count = -count
        readZigZag(reader) // block size in bytes
      }
      for (let i = 0; i < count; i++) {
        const key = readType(reader, 'string')
        map[key] = readType(reader, type.values)
      }
    }
    return map
  } else if (typeof type === 'object' && type.type === 'enum') {
    return type.symbols[readZigZag(reader)]
  } else if (typeof type === 'object' && 'logicalType' in type && type.logicalType) {
    if (type.logicalType === 'date' && type.type === 'int') {
      const value = readZigZag(reader)
      // Preserve the Avro day ordinal when JavaScript cannot represent the date.
      const date = new Date(value * 86400000)
      return Number.isNaN(date.getTime()) ? value : date
    } else if (type.logicalType === 'time-millis' && type.type === 'int') {
      return readZigZag(reader)
    } else if (type.logicalType === 'time-micros' && type.type === 'long') {
      return readZigZagBigInt(reader)
    } else if (type.logicalType === 'timestamp-millis' && type.type === 'long') {
      const value = readZigZagBigInt(reader)
      return new Date(Number(value))
    } else if (type.logicalType === 'timestamp-micros' && type.type === 'long') {
      const value = readZigZagBigInt(reader)
      return new Date(Number(value / 1000n))
    } else if (type.logicalType === 'timestamp-nanos' && type.type === 'long') {
      const value = readZigZagBigInt(reader)
      return new Date(Number(value / 1000000n))
    } else if (type.logicalType === 'decimal' && 'precision' in type) {
      const bytes = type.type === 'fixed'
        ? readFixed(reader, type.size)
        : readType(reader, type.type)
      const scale = type.scale || 0
      const factor = 10 ** -scale
      return parseDecimal(bytes) * factor
    } else if (type.logicalType === 'uuid' && type.type === 'fixed' && type.size === 16) {
      return bytesToUuid(readFixed(reader, 16))
    } else {
      // remaining Avro logical types (local-timestamp-*, duration, big-decimal)
      // aren't used by the Iceberg spec; fall through to the underlying type.
      console.warn(`unknown logical type: ${type.logicalType}`)
      return type.type === 'fixed'
        ? readFixed(reader, type.size)
        : readType(reader, type.type)
    }
  } else if (typeof type === 'object' && type.type === 'fixed') {
    return readFixed(reader, type.size)
  } else if (type === 'boolean') {
    const value = reader.view.getUint8(reader.offset) === 1
    reader.offset++
    return value
  } else if (type === 'int') {
    return readZigZag(reader)
  } else if (type === 'long') {
    return readZigZagBigInt(reader)
  } else if (type === 'float') {
    const value = reader.view.getFloat32(reader.offset, true)
    reader.offset += 4
    return value
  } else if (type === 'double') {
    const value = reader.view.getFloat64(reader.offset, true)
    reader.offset += 8
    return value
  } else if (type === 'bytes') {
    const length = readZigZag(reader)
    const bytes = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, length)
    reader.offset += length
    return bytes
  } else if (type === 'string') {
    const length = readZigZag(reader)
    const bytes = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, length)
    const text = textDecoder.decode(bytes)
    reader.offset += length
    return text
  } else if (typeof type === 'object' && typeof type.type === 'string') {
    // Boxed primitive/named type, e.g. { "type": "string" } or { "type": "long" }.
    return readType(reader, type.type)
  } else {
    throw new Error(`unsupported type: ${JSON.stringify(type)}`)
  }
}

/**
 * @param {DataReader} reader
 * @param {number} size
 * @returns {Uint8Array}
 */
function readFixed(reader, size) {
  const bytes = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, size)
  reader.offset += size
  return bytes
}

/**
 * @param {Uint8Array} bytes
 * @returns {string}
 */
function bytesToUuid(bytes) {
  let hex = ''
  for (let i = 0; i < 16; i++) {
    hex += bytes[i].toString(16).padStart(2, '0')
    if (i === 3 || i === 5 || i === 7 || i === 9) hex += '-'
  }
  return hex
}

/**
 * Resolve schema dispatch once per file instead of once per value.
 *
 * @param {AvroType} type
 * @returns {(reader: DataReader) => any}
 */
function compileType(type) {
  if (type === 'null') return () => undefined
  if (type === 'int') return readZigZag
  if (type === 'long') return readZigZagBigInt
  if (type === 'string' || type === 'bytes') {
    return reader => {
      const length = readZigZag(reader)
      const bytes = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, length)
      reader.offset += length
      return type === 'string' ? textDecoder.decode(bytes) : bytes
    }
  }
  if (Array.isArray(type)) {
    const readers = type.map(compileType)
    return reader => readers[readZigZag(reader)](reader)
  }
  if (typeof type === 'object' && type.type === 'array') {
    const item = compileType(type.items)
    return reader => {
      const arr = []
      while (true) {
        let count = readZigZag(reader)
        if (count === 0) return arr
        if (count < 0) {
          count = -count
          readZigZag(reader)
        }
        for (let i = 0; i < count; i++) arr.push(item(reader))
      }
    }
  }
  if (typeof type === 'object' && type.type === 'record') {
    const fields = type.fields.map(field => ({ name: field.name, read: compileType(field.type) }))
    // Avoid a field loop for the key/value records used by Iceberg maps.
    if (fields.length === 2) {
      const [{ name: firstName, read: firstRead }, { name: secondName, read: secondRead }] = fields
      return reader => {
        /** @type {Record<string, any>} */
        const obj = {}
        obj[firstName] = firstRead(reader)
        obj[secondName] = secondRead(reader)
        return obj
      }
    }
    return reader => {
      /** @type {Record<string, any>} */
      const obj = {}
      for (const field of fields) obj[field.name] = field.read(reader)
      return obj
    }
  }
  return reader => readType(reader, type)
}
