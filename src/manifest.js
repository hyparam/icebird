import { avroMetadata } from './avro/avro.metadata.js'
import { avroRead, avroRecords } from './avro/avro.read.js'
import { fetchAvroRecords, urlResolver } from './fetch.js'
import { manifestMightMatch } from './prune.js'

/**
 * Returns manifest entries for a snapshot. Defaults to the current snapshot;
 * pass `snapshotId` to time-travel to a prior snapshot in the metadata's
 * snapshot log. Pass `filter` to skip data manifests whose partition
 * summaries prove no file can match it; delete manifests are always read.
 *
 * @import {ParquetQueryFilter} from 'hyparquet'
 * @import {Resolver, TableMetadata, Manifest, ManifestEntry, Snapshot} from '../src/types.js'
 * @typedef {{ url: string, entries: ManifestEntry[] }[]} ManifestList
 * @param {object} options
 * @param {TableMetadata} options.metadata
 * @param {Resolver} [options.resolver]
 * @param {number | bigint} [options.snapshotId] - Optional snapshot id; defaults to `current-snapshot-id`.
 * @param {ParquetQueryFilter} [options.filter] - Predicate keyed by iceberg field name, used to prune data manifests.
 * @returns {Promise<ManifestList>}
 */
export async function icebergManifests({ metadata, resolver, snapshotId, filter }) {
  resolver ??= urlResolver()
  const { snapshot, manifests } = await icebergManifestList({ metadata, resolver, snapshotId })
  let selected = manifests
  if (filter) {
    // Schema-only commits can leave the current snapshot on an older schema.
    const schemaId = (snapshotId !== undefined ? snapshot['schema-id'] : undefined) ?? metadata['current-schema-id']
    const schema = metadata.schemas.find(s => s['schema-id'] === schemaId)
    if (schema) {
      selected = manifests.filter(m => m.content === 1 || manifestMightMatch(filter, m, schema, metadata))
    }
  }
  return await fetchManifests(selected, resolver)
}

/**
 * Returns a snapshot's manifest list records (one per manifest, with file
 * counts and partition summaries) without reading the manifests themselves.
 * Defaults to the current snapshot.
 *
 * @param {object} options
 * @param {TableMetadata} options.metadata
 * @param {Resolver} [options.resolver]
 * @param {number | bigint} [options.snapshotId] - Optional snapshot id; defaults to `current-snapshot-id`.
 * @returns {Promise<{ snapshot: Snapshot, manifests: Manifest[] }>}
 */
export async function icebergManifestList({ metadata, resolver, snapshotId }) {
  resolver ??= urlResolver()
  const rawTarget = snapshotId ?? metadata['current-snapshot-id']
  if (rawTarget == null || rawTarget < 0) {
    throw new Error('No current snapshot id found in table metadata')
  }
  // Snapshot ids can be either number (small) or BigInt (>2^53 from the
  // lossless metadata parser, or supplied by the caller). Normalize to
  // BigInt for the lookup so user-passed numbers match bigint metadata ids
  // and vice versa.
  const targetId = BigInt(rawTarget)
  const snapshot = metadata.snapshots?.find(s => BigInt(s['snapshot-id']) === targetId)
  if (!snapshot) {
    throw new Error(`Snapshot ${rawTarget} not found in metadata`)
  }

  /** @type {Manifest[]} */
  let manifests
  if (snapshot['manifest-list']) {
    manifests = /** @type {Manifest[]} */ (await fetchAvroRecords(snapshot['manifest-list'], resolver))
  } else if (snapshot.manifests) {
    // v1 snapshots list manifests inline instead of pointing at a manifest list
    manifests = await resolveInlineManifests(snapshot, resolver)
  } else {
    throw new Error('No manifest information found in snapshot')
  }
  return { snapshot, manifests }
}

/**
 * Turn a v1 snapshot's inline `manifests` (a list of manifest file locations)
 * into manifest list records. Each manifest is read once to recover the
 * length, spec id, and file counts a manifest list needs, so a table upgraded
 * from v1 can still be read and appended to without rewriting its inherited
 * metadata.
 *
 * @param {Snapshot} snapshot
 * @param {Resolver} resolver
 * @returns {Promise<Manifest[]>}
 */
export async function resolveInlineManifests(snapshot, resolver) {
  const inline = snapshot.manifests ?? []
  return await Promise.all(inline.map(async manifestPath => {
    const ab = await resolver.reader(manifestPath)
    const buffer = await ab.slice(0, ab.byteLength)
    const reader = { view: new DataView(buffer), offset: 0 }
    const { metadata, syncMarker } = await avroMetadata(reader)
    const entries = /** @type {ManifestEntry[]} */ (await avroRead({ reader, metadata, syncMarker }))
    const counts = [0, 0, 0]
    const rows = [0n, 0n, 0n]
    for (const entry of entries) {
      counts[entry.status]++
      rows[entry.status] += BigInt(entry.data_file.record_count)
    }
    return {
      manifest_path: manifestPath,
      manifest_length: BigInt(ab.byteLength),
      partition_spec_id: Number(metadata['partition-spec-id'] ?? 0),
      content: 0,
      added_snapshot_id: BigInt(snapshot['snapshot-id']),
      added_files_count: counts[1],
      existing_files_count: counts[0],
      deleted_files_count: counts[2],
      added_rows_count: rows[1],
      existing_rows_count: rows[0],
      deleted_rows_count: rows[2],
    }
  }))
}

/**
 * Fetch manifest entries from a list of manifests in parallel.
 *
 * @param {Manifest[]} manifests
 * @param {Resolver} resolver
 * @returns {Promise<ManifestList>}
 */
async function fetchManifests(manifests, resolver) {
  return await Promise.all(manifests.map(async manifest => ({
    url: manifest.manifest_path,
    entries: await fetchManifestEntries(manifest, resolver),
  })))
}

/**
 * Fetch and decode one manifest's entries, applying the inheritance rules
 * from its manifest list record: partition spec id, snapshot id, data and
 * file sequence numbers, and v3 first row ids.
 *
 * @param {Manifest} manifest
 * @param {Resolver} resolver
 * @returns {Promise<ManifestEntry[]>}
 */
export async function fetchManifestEntries(manifest, resolver) {
  return [...manifestEntries(manifest, await fetchManifestFile(manifest, resolver))]
}

/**
 * @param {Manifest} manifest
 * @param {Resolver} resolver
 * @returns {Promise<ArrayBuffer>}
 */
export async function fetchManifestFile(manifest, resolver) {
  const length = Number(manifest.manifest_length)
  const file = await resolver.reader(manifest.manifest_path, Number.isFinite(length) ? length : undefined)
  const bytes = await file.slice(0, file.byteLength)
  if (bytes.byteLength < file.byteLength || bytes.byteLength < length) {
    throw new Error(`short manifest read: ${manifest.manifest_path}`)
  }
  return bytes
}

/**
 * Decode a manifest file one entry at a time. Decoded column statistics can
 * take over ten times the memory of the file, so avoid holding every entry.
 *
 * @param {Manifest} manifest
 * @param {ArrayBuffer} file
 * @returns {Generator<ManifestEntry>}
 */
export function* manifestEntries(manifest, file) {
  const reader = { view: new DataView(file), offset: 0 }
  const { metadata, syncMarker } = avroMetadata(reader)
  const schema = /** @type {import('./avro/types.js').AvroRecord} */ (metadata['avro.schema'])
  const isV1 = !schema.fields.some(f => f.name === 'sequence_number' || f.name === 'file_sequence_number')
  // v3 first row ids, inherited by data files only. Delete files never inherit.
  let nextFirstRowId = manifest.content === 0 && manifest.first_row_id != null
    ? BigInt(manifest.first_row_id) : undefined

  for (const record of avroRecords({ reader, metadata, syncMarker })) {
    const entry = /** @type {ManifestEntry} */ (record)
    entry.partition_spec_id = manifest.partition_spec_id ?? 0
    if (entry.snapshot_id == null) entry.snapshot_id = manifest.added_snapshot_id

    // Inherit sequence number from manifest if not present in entry
    if (isV1) {
      // V1 has neither sequence column. All statuses retain sequence zero,
      // even when a newer manifest list carries this file after an upgrade.
      entry.sequence_number = 0n
      entry.file_sequence_number = 0n
    } else if (entry.status === 1) {
      // only ADDED can inherit sequence number
      entry.sequence_number ??= manifest.sequence_number ?? 0n
      entry.file_sequence_number ??= manifest.sequence_number ?? 0n
    } else if (entry.sequence_number === undefined || entry.file_sequence_number === undefined) {
      // spec violation "Sequence‑number inheritance"
      throw new Error('iceberg manifest entry missing sequence number')
    }

    const { data_file } = entry
    if (nextFirstRowId !== undefined && data_file.content === 0 && data_file.first_row_id == null) {
      data_file.first_row_id = nextFirstRowId
      nextFirstRowId += BigInt(data_file.record_count)
    }
    yield entry
  }
}

/**
 * Split manifest entries into data and delete manifests.
 *
 * @param {ManifestList} manifests
 * @returns {{dataEntries: ManifestEntry[], deleteEntries: ManifestEntry[]}}
 */
export function splitManifestEntries(manifests) {
  const dataEntries = []
  const deleteEntries = []
  for (const { entries } of manifests) {
    for (const entry of entries) {
      if (entry.status === 2) continue // skip logically deleted
      if (entry.data_file.content) {
        deleteEntries.push(entry)
      } else {
        dataEntries.push(entry)
      }
    }
  }

  return { dataEntries, deleteEntries }
}
