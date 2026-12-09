import { asyncBufferFromUrl, cachedAsyncBuffer, parquetMetadataAsync, parquetReadObjects } from 'hyparquet'
import { compressors } from 'hyparquet-compressors'
import { ByteWriter } from 'hyparquet-writer'
import { avroRead } from './avro/avro.read.js'
import { avroMetadata } from './avro/avro.metadata.js'
import { isDeletionVector } from './delete.js'
import { puffinReadDeletionVector } from './puffin/puffin.js'
import { sanitize } from './utils.js'

const SMALL_PARQUET_FILE_SIZE = 8 * 1024 * 1024
const SMALL_PARQUET_FOOTER_SIZE = 128 * 1024

/**
 * @import {AsyncBuffer, FileMetaData} from 'hyparquet'
 * @import {ManifestEntry, Lister, Resolver} from '../src/types.js'
 */

/**
 * Read parquet metadata with a smaller initial footer fetch for small files.
 * Larger files keep hyparquet's default to accommodate large multi-row-group
 * footers without another request.
 *
 * @param {AsyncBuffer} file
 * @returns {Promise<FileMetaData>}
 */
export function readParquetMetadata(file) {
  if (file.byteLength >= SMALL_PARQUET_FILE_SIZE) return parquetMetadataAsync(file)
  return parquetMetadataAsync(file, { initialFetchSize: SMALL_PARQUET_FOOTER_SIZE })
}

/**
 * Translates an S3A URL to an HTTPS URL for direct access to the object.
 *
 * @param {string} url
 * @returns {string}
 */
export function translateS3Url(url) {
  if (url.startsWith('s3a://') || url.startsWith('s3://')) {
    const rest = url.slice(url.indexOf('://') + 3)
    const slashIndex = rest.indexOf('/')
    if (slashIndex === -1) {
      throw new Error('Invalid S3 URL, missing "/" after bucket')
    }
    const bucket = rest.slice(0, slashIndex)
    const key = rest.slice(slashIndex + 1)
    return `https://${bucket}.s3.amazonaws.com/${s3KeyToUrlPath(key)}`
  }
  return url
}

/**
 * Percent-encodes an S3 object key for use as a URL path, keeping the `/`
 * separators. An `s3://` location holds the key as-is, and Iceberg writers
 * escape partition values in paths (`ts=2024-01-01T12%3A30%3A00`), so a `%`
 * in the key is a literal character that S3 would otherwise decode.
 *
 * @param {string} key
 * @returns {string}
 */
export function s3KeyToUrlPath(key) {
  return key.split('/').map(encodeURIComponent).join('/')
}

/**
 * Creates a resolver that fetches files via HTTP, translating S3 URLs.
 *
 * @param {object} [options]
 * @param {RequestInit} [options.requestInit] - Optional fetch request initialization
 * @returns {Resolver}
 */
export function urlResolver({ requestInit } = {}) {
  return {
    reader(url, byteLength) {
      return asyncBufferFromUrl({ url: translateS3Url(url), byteLength, requestInit })
    },
    writer(url, options) {
      const w = new ByteWriter()
      w.finish = async function() {
        const target = translateS3Url(url)
        // Snapshot the bytes before the request — fetch may read the body
        // lazily and the underlying ByteWriter buffer must not mutate
        // mid-upload (e.g. if the writer is reused after finish).
        const body = w.getBytes().slice()
        /** @type {Record<string, string>} */
        const headers = {}
        if (requestInit?.headers) {
          new Headers(requestInit.headers).forEach((v, k) => { headers[k] = v })
        }
        if (options?.ifNoneMatch) headers['If-None-Match'] = options.ifNoneMatch
        const res = await fetch(target, { ...requestInit, method: 'PUT', headers, body })
        if (!res.ok) {
          /** @type {Error & { status?: number }} */
          const err = new Error(`PUT ${url}: ${res.status} ${res.statusText}`)
          err.status = res.status
          throw err
        }
      }
      return w
    },
    async deleter(url) {
      const res = await fetch(translateS3Url(url), { ...requestInit, method: 'DELETE' })
      // S3 DELETE returns 204 on success and 204 even when the key is absent;
      // tolerate 404 for non-S3 backends that surface "not found" instead.
      if (!res.ok && res.status !== 404) {
        throw new Error(`DELETE ${url}: ${res.status} ${res.statusText}`)
      }
    },
  }
}

/**
 * Wrap a `Resolver` so reads of the same path share one HTTP fetch and
 * subsequent range reads share one in-memory buffer. Writes and deletes
 * through the same resolver invalidate the cache entry for their path on
 * success, so a commit pipeline (`icebergAppend` → reload metadata) sees the
 * new bytes without manual invalidation.
 *
 * - `reader(path)` is memoized by path. The returned buffer is passed through
 *   `cachedAsyncBuffer` so range reads within a single file are also deduped.
 *   `byteLength` is a fetch hint and not part of the cache key — the bytes
 *   are the same either way.
 * - `writer(path).finish()` invalidates the cache entry only when the
 *   underlying finish resolves; a rejected finish (e.g. an `If-None-Match: *`
 *   collision returning 412/409) leaves the cached bytes intact, since the
 *   server-side object hasn't changed.
 * - `deleter(path)` invalidates the cache entry on success.
 * - `writer` and `deleter` are omitted when the base resolver omits them, so
 *   wrapping a read-only resolver still yields a read-only resolver.
 *
 * Iceberg writes are almost entirely create-new-path (data parquets, manifest
 * avros, snapshot avros, vN.metadata.json all live at fresh paths per
 * commit). Only `version-hint.text` and equivalent catalog-pointer files are
 * truly mutated in place, so path-level invalidation is sufficient to keep
 * single-process write-then-read pipelines consistent.
 *
 * Cross-process freshness is out of scope: a reader in process B does not
 * see writes committed by process A through a different cache. Use a
 * short-lived resolver, an external coordination layer, or wrap with TTL /
 * conditional-GET revalidation if you need that.
 *
 * @param {Resolver} base
 * @returns {Resolver}
 */
export function cachingResolver(base) {
  /** @type {Map<string, Promise<import('hyparquet').AsyncBuffer>>} */
  const cache = new Map()

  /** @type {Resolver} */
  const out = {
    reader(path, byteLength) {
      let buf = cache.get(path)
      if (!buf) {
        // Wrap in an async IIFE so a synchronously-thrown reader (and an
        // async one) both surface as a rejected promise we can evict below.
        buf = (async () => cachedAsyncBuffer(await base.reader(path, byteLength)))()
        cache.set(path, buf)
        // Don't cache rejections: a 404 on `v3.metadata.json` today should
        // not block icebird's commit-retry from seeing the file after a
        // concurrent writer creates it. Evict only if this exact promise is
        // still the cached one — a later successful read may have replaced
        // it.
        buf.catch(() => {
          if (cache.get(path) === buf) cache.delete(path)
        })
      }
      return buf
    },
  }
  if (base.writer) {
    const baseWriter = base.writer
    out.writer = (path, options) => {
      const w = baseWriter(path, options)
      const origFinish = w.finish.bind(w)
      w.finish = async function() {
        // Only invalidate on success: a rejected finish (e.g. 412 from a
        // conditional commit collision) means the server-side object did
        // NOT change, so the cached bytes are still authoritative.
        await origFinish()
        cache.delete(path)
      }
      return w
    }
  }
  if (base.deleter) {
    const baseDeleter = base.deleter
    out.deleter = async path => {
      await baseDeleter(path)
      cache.delete(path)
    }
  }
  return out
}

/**
 * Creates a lister that lists files in an S3 directory via the S3 XML API.
 * Accepts s3://, s3a://, and https://*.s3.amazonaws.com/ URLs.
 *
 * @param {object} [options]
 * @param {RequestInit} [options.requestInit] - Optional fetch request initialization
 * @returns {Lister}
 */
export function s3Lister({ requestInit } = {}) {
  return async function list(url) {
    const s3parts = s3ParseUrl(url)
    if (!s3parts) throw new Error(`not an S3 URL: ${url}`)
    const { bucket, prefix } = s3parts
    const listUrl = `https://${bucket}.s3.amazonaws.com/?list-type=2&prefix=${prefix.replace(/\/$/, '')}/&delimiter=/`
    const res = await fetch(listUrl, requestInit)
    if (!res.ok) throw new Error(`${res.status} ${res.statusText}`)
    const text = await res.text()
    const regex = /<Contents>(.*?)<\/Contents>/gs
    const matches = text.match(regex) || []
    return matches.map(match => {
      const keyMatch = match.match(/<Key>(.*?)<\/Key>/)
      if (!keyMatch) throw new Error('failed to parse S3 list response')
      // Return just the filename (last path segment)
      return keyMatch[1].split('/').pop() ?? ''
    }).filter(Boolean)
  }
}

/**
 * Checks if a URL is an S3 URL and extracts bucket and prefix.
 *
 * @param {string} url
 * @returns {{ bucket: string, prefix: string } | undefined}
 */
export function s3ParseUrl(url) {
  if (url.startsWith('s3://') || url.startsWith('s3a://')) {
    const parts = url.split('/')
    return { bucket: parts[2], prefix: parts.slice(3).join('/') }
  }
  // Path-style: https://s3.amazonaws.com/<bucket>/<key...>
  if (url.startsWith('https://s3.amazonaws.com/')) {
    const parts = url.split('/')
    return { bucket: parts[3], prefix: parts.slice(4).join('/') }
  }
  // Virtual-hosted: global, regional (`s3.<region>`), and legacy
  // dash-separated (`s3-<region>`) forms. Bucket regex matches the
  // DNS-compliant subset of S3 names (the only ones usable in
  // virtual-hosted-style URLs anyway).
  const m = url.match(/^https:\/\/([a-z0-9][a-z0-9-]*)\.s3(?:[.-][a-z0-9-]+)?\.amazonaws\.com\/(.*)$/)
  if (m) return { bucket: m[1], prefix: m[2] }
}

/**
 * Reads delete files from delete manifests.
 * Position deletes are grouped by target data file. Delete entry metadata is
 * preserved so scan planning can apply partition and sequence scope later.
 *
 * @param {ManifestEntry[]} deleteEntries
 * @param {Resolver} resolver
 * @returns {Promise<{positionDeletesMap: Map<string, {deleteEntry: ManifestEntry, positions: Set<bigint>}[]>, equalityDeleteGroups: {deleteEntry: ManifestEntry, rows: Record<number, any>[]}[]}>}
 */
export async function fetchDeleteMaps(deleteEntries, resolver) {
  // Build maps of delete entries keyed by target data file path
  /** @type {Map<string, {deleteEntry: ManifestEntry, positions: Set<bigint>}[]>} */
  const positionDeletesMap = new Map()
  /** @type {{deleteEntry: ManifestEntry, rows: Record<number, any>[]}[]} */
  const equalityDeleteGroups = []

  // Fetch delete files in parallel
  await Promise.all(deleteEntries.map(async deleteEntry => {
    const { content, file_path, file_size_in_bytes } = deleteEntry.data_file
    const asyncBuffer = await resolver.reader(file_path, Number(file_size_in_bytes))
    const file = cachedAsyncBuffer(asyncBuffer)

    if (content === 1) { // position delete
      if (isDeletionVector(deleteEntry)) {
        const { referenced_data_file, content_offset, content_size_in_bytes } = deleteEntry.data_file
        if (!referenced_data_file) throw new Error('deletion vector missing referenced_data_file')
        if (content_offset == null) throw new Error('deletion vector missing content_offset')
        if (content_size_in_bytes == null) throw new Error('deletion vector missing content_size_in_bytes')
        const positions = await puffinReadDeletionVector(file, {
          offset: content_offset,
          length: content_size_in_bytes,
          referencedDataFile: referenced_data_file,
        })
        const set = new Set()
        for (const pos of positions) {
          set.add(pos)
        }
        addPositionDeleteGroup(positionDeletesMap, referenced_data_file, deleteEntry, set)
      } else {
        const metadata = await readParquetMetadata(file)
        const deleteRows = await parquetReadObjects({ file, metadata, compressors })
        /** @type {Map<string, Set<bigint>>} */
        const positionsByPath = new Map()
        for (const deleteRow of deleteRows) {
          const { file_path, pos } = deleteRow
          if (!file_path) throw new Error('position delete missing target file path')
          if (pos === undefined) throw new Error('position delete missing pos')
          // note: pos is relative to the data file's row order
          let set = positionsByPath.get(file_path)
          if (!set) {
            set = new Set()
            positionsByPath.set(file_path, set)
          }
          set.add(pos)
        }
        for (const [targetPath, positions] of positionsByPath) {
          addPositionDeleteGroup(positionDeletesMap, targetPath, deleteEntry, positions)
        }
      }
    } else if (content === 2) { // equality delete
      const { sequence_number } = deleteEntry
      const equalityIds = deleteEntry.data_file.equality_ids
      if (sequence_number === undefined) {
        throw new Error('equality delete missing sequence number')
      }
      if (!equalityIds?.length) {
        throw new Error('equality delete missing equality_ids')
      }

      const metadata = await readParquetMetadata(file)
      const columnNamesById = equalityColumnNamesById(metadata, equalityIds)
      const columns = equalityIds.map(id => columnNamesById[id])
      const deleteRows = await parquetReadObjects({ file, metadata, columns, compressors })
      const rows = []
      for (const deleteRow of deleteRows) {
        rows.push(equalityPredicate(deleteRow, equalityIds, columnNamesById))
      }
      equalityDeleteGroups.push({ deleteEntry, rows })
    }
  }))

  return { positionDeletesMap, equalityDeleteGroups }
}

/**
 * @param {Map<string, {deleteEntry: ManifestEntry, positions: Set<bigint>}[]>} positionDeletesMap
 * @param {string} targetPath
 * @param {ManifestEntry} deleteEntry
 * @param {Set<bigint>} positions
 */
function addPositionDeleteGroup(positionDeletesMap, targetPath, deleteEntry, positions) {
  let groups = positionDeletesMap.get(targetPath)
  if (!groups) {
    groups = []
    positionDeletesMap.set(targetPath, groups)
  }
  groups.push({ deleteEntry, positions })
}

/**
 * Map equality field ids to physical parquet column names in a delete file.
 *
 * @param {FileMetaData} parquetMetadata
 * @param {number[]} equalityIds
 * @returns {Record<number, string>}
 */
function equalityColumnNamesById(parquetMetadata, equalityIds) {
  const kv = parquetMetadata.key_value_metadata?.find(k => k.key === 'iceberg.schema')
  if (!kv?.value) throw new Error('equality delete missing iceberg.schema parquet metadata')
  const schema = JSON.parse(kv.value)
  /** @type {Record<number, string>} */
  const out = {}
  for (const id of equalityIds) {
    const field = schema.fields.find((/** @type {{ id: number }} */ f) => f.id === id)
    if (!field) throw new Error(`equality delete missing field id ${id} in parquet schema`)
    out[id] = sanitize(field.name)
  }
  return out
}

/**
 * Keep only the columns identified by equality_ids, keyed by Iceberg field id.
 *
 * @param {Record<string, any>} deleteRow
 * @param {number[]} equalityIds
 * @param {Record<number, string>} columnNamesById
 * @returns {Record<number, any>}
 */
function equalityPredicate(deleteRow, equalityIds, columnNamesById) {
  /** @type {Record<number, any>} */
  const out = {}
  for (const id of equalityIds) {
    out[id] = deleteRow[columnNamesById[id]]
  }
  return out
}

/**
 * Read the full contents of a resolved file as a string.
 *
 * @param {Resolver} resolver
 * @param {string} path
 * @returns {Promise<string>}
 */
export async function resolveText(resolver, path) {
  const ab = await resolver.reader(path)
  let buf = await ab.slice(0, ab.byteLength)
  if (isGzip(buf)) {
    buf = await decompressGzip(buf)
  }
  return new TextDecoder().decode(buf)
}

/**
 * @param {ArrayBuffer} buf
 * @returns {boolean}
 */
function isGzip(buf) {
  if (buf.byteLength < 2) return false
  const view = new Uint8Array(buf, 0, 2)
  return view[0] === 0x1f && view[1] === 0x8b
}

/**
 * @param {ArrayBuffer} buf
 * @returns {Promise<ArrayBuffer>}
 */
async function decompressGzip(buf) {
  if (!globalThis.DecompressionStream) {
    throw new Error('gzip decompression is not supported in this environment')
  }
  const stream = new Blob([buf]).stream().pipeThrough(new DecompressionStream('gzip'))
  return await new Response(stream).arrayBuffer()
}

/**
 * Decodes Avro records from a url.
 *
 * @param {string} url - The URL or path of the manifest file
 * @param {Resolver} resolver - Resolves a path to an AsyncBuffer
 * @param {number} [byteLength] - Optional file size hint for resolvers that otherwise need a HEAD request.
 * @returns {Promise<Record<string, any>[]>} The decoded Avro records
 */
export async function fetchAvroRecords(url, resolver, byteLength) {
  const lengthHint = byteLength !== undefined && Number.isFinite(byteLength) ? byteLength : undefined
  const ab = await resolver.reader(url, lengthHint)
  const buffer = await ab.slice(0, ab.byteLength)
  const reader = { view: new DataView(buffer), offset: 0 }
  const { metadata, syncMarker } = await avroMetadata(reader)
  return await avroRead({ reader, metadata, syncMarker })
}
