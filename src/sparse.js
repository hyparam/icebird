import { readOffsetIndex } from 'hyparquet'

/** @import {AsyncBuffer, ParquetScan, RowGroup} from 'hyparquet' */

/** @import {SqlPrimitive} from 'squirreling' */

// Each split can cost a separate remote request. Keep at most three gaps
// and only split when an entire run of unused pages pays for the request.
const MIN_GAP_BYTES = 512 * 1024
const MAX_GAPS = 3

/**
 * Gather only selected values, reading the spans in parallel.
 * Keep the output in selection order, including repeated indices.
 *
 * @param {object} options
 * @param {AsyncBuffer} options.file
 * @param {ParquetScan} options.scan
 * @param {RowGroup} options.group
 * @param {string} options.column
 * @param {number} options.batchStart
 * @param {number} options.batchOffset
 * @param {Uint32Array} options.indices
 * @param {AbortSignal} [options.signal]
 * @returns {Promise<SqlPrimitive[] | undefined>}
 */
export async function readSparseColumn({ file, scan, group, column, batchStart, batchOffset, indices, signal }) {
  const splits = await sparseSplits(file, group, column, batchOffset, indices)
  signal?.throwIfAborted()
  if (!splits) return
  const starts = [0, ...splits]
  const ends = [...splits, indices.length]
  const spans = await Promise.all(starts.map((from, s) => scan.readColumn({
    column,
    rowStart: batchStart + indices[from],
    rowEnd: batchStart + indices[ends[s] - 1] + 1,
  })))
  signal?.throwIfAborted()
  const values = new Array(indices.length)
  for (let s = 0; s < spans.length; s++) {
    const from = starts[s]
    for (let i = from; i < ends[s]; i++) values[i] = spans[s][indices[i] - indices[from]]
  }
  return values
}

/**
 * Find split points in a sorted selection of a flat column. Page row numbers
 * are relative to the row group, while indices are relative to the batch.
 * Hyparquet still handles the actual reads, dictionaries and decoding.
 *
 * @param {AsyncBuffer} file
 * @param {RowGroup} group
 * @param {string} column
 * @param {number} batchOffset
 * @param {Uint32Array} indices
 * @returns {Promise<number[] | undefined>}
 */
async function sparseSplits(file, group, column, batchOffset, indices) {
  const chunk = group.columns.find(c => c.meta_data?.path_in_schema[0] === column)
  const meta = chunk?.meta_data
  if (!meta || meta.path_in_schema.length !== 1 || meta.type !== 'BYTE_ARRAY' ||
      !chunk.offset_index_offset || !chunk.offset_index_length ||
      chunk.offset_index_length > 1024 * 1024 ||
      Number(meta.total_compressed_size) < MIN_GAP_BYTES) return
  for (let i = 1; i < indices.length; i++) {
    if (indices[i] < indices[i - 1]) return
  }

  const start = Number(chunk.offset_index_offset)
  const buffer = await file.slice(start, start + chunk.offset_index_length)
  const { page_locations: pages } = readOffsetIndex({ view: new DataView(buffer), offset: 0 })
  // Every span after the first fetches and decodes the dictionary again,
  // so a gap has to pay for the dictionary as well as the request.
  const chunkStart = Number(meta.dictionary_page_offset || meta.data_page_offset)
  const minGap = MIN_GAP_BYTES + Math.max(0, Number(pages[0].offset) - chunkStart)
  /** @type {{at: number, bytes: number}[]} */
  const gaps = []
  let next = 0
  let skipped = 0
  for (let i = 0; i < pages.length && next < indices.length; i++) {
    const end = i + 1 < pages.length ? Number(pages[i + 1].first_row_index) : Number(group.num_rows)
    if (indices[next] + batchOffset >= end) {
      if (next) skipped += pages[i].compressed_page_size
      continue
    }
    if (skipped >= minGap && (gaps.length < MAX_GAPS || skipped > gaps[MAX_GAPS - 1].bytes)) {
      gaps.push({ at: next, bytes: skipped })
      gaps.sort((a, b) => b.bytes - a.bytes)
      if (gaps.length > MAX_GAPS) gaps.pop()
    }
    skipped = 0
    while (next < indices.length && indices[next] + batchOffset < end) next++
  }
  if (gaps.length) return gaps.map(gap => gap.at).sort((a, b) => a - b)
}
