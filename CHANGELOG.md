# Icebird Changelog

## [0.10.10]
 - Reduce memory use of SQL scans on tables with many data files, by decoding manifest entries as they are read
 - SQL scans with a `LIMIT` stop decoding manifests once they have enough rows
 - Throw an error on truncated manifest reads
 - Fix corrupt snappy data returning stale memory

## [0.10.9]
 - Add `candidateRows` option to `icebergDataSource` to prune rows using an external index
 - Faster SQL scans over multiple files, by reading up to four files concurrently
 - Fix filters dropping matching rows in Parquet files with deprecated min/max statistics
 - Fix `RangeError` reading Parquet column indexes with null pages

## [0.10.8]
 - Bump dependencies

## [0.10.7]
 - Write decimals as int32 or int64 in Parquet when precision allows
 - Fix day transform partition values to be typed as date
 - Accept whitespace around type string parameters, such as `decimal(10, 2)`
 - Skip unused Parquet pages when reading sparse string selections

## [0.10.6]
 - Add `matchFilter` option to `icebergUpsert` to limit the scan for existing rows
 - Delete staged files when a REST catalog rejects an upsert with a conflict
 - Fix SQL timestamp filters dropping rows outside UTC; timestamps without a zone are read as UTC
 - Fix 404s on S3 keys containing `%` or other special characters. `s3://` paths are now percent-encoded, so pass them unencoded

## [0.10.5]
 - Add `offsetIndex` and `columnIndex` options to `parquetOptions`

## [0.10.4]
 - Bump dependencies

## [0.10.3]
 - Bump dependencies

## [0.10.2]
 - Bump dependencies

## [0.10.1]
 - Honor `write.metadata.metrics.default`, `write.metadata.metrics.column.<name>`, and `write.metadata.metrics.max-inferred-column-defaults` when writing manifest bounds and Parquet statistics
 - Tables with more than 100 columns and no metrics default now report metrics for the first 100 columns only, and partition source columns report full bounds

## [0.10.0]
 - Add `parquetOptions` to append, upsert, rewrite, and delete
 - Breaking: remove the `codec` option from `writeParquet`, `writePositionDeleteFile`, and `writePositionDeletes`; pass `parquetOptions.codec` instead

## [0.9.11]
 - Bump dependencies

## [0.9.10]
 - Fix position deletes, deletion vectors, and manifest rewrites failing with `union branch not found` on day-partitioned tables

## [0.9.9]
 - Export `streamRowBatches` for incremental consumption of query results

## [0.9.8]
 - Faster SQL `IN`, `EXISTS`, and scalar subqueries, planned as joins

## [0.9.7]
 - SQL filters comparing date and timestamp columns to string literals now prune data files

## [0.9.6]
 - Fix broken `IcebergType` import in published compare.d.ts types

## [0.9.5]
 - Faster sorting and stats computation on writes, especially for string columns

## [0.9.4]
 - SQL `LIKE` prefix filters on string columns now prune data files

## [0.9.3]
 - Bump dependencies

## [0.9.2]
 - New `icebergUpsert` replaces rows matching on join columns and inserts the rest, committed as a single overwrite snapshot

## [0.9.1]
 - Bump dependencies

## [0.9.0]
 - New `icebergRewriteManifests` rewrites a table's data manifests into target-size manifests sorted by partition value, without touching data files
 - Commits merge small manifests by default, following the `commit.manifest-merge.enabled`, `commit.manifest.min-count-to-merge`, and `commit.manifest.target-size-bytes` table properties
 - Reads skip whole manifests using manifest-list partition summaries
 - SQL queries reuse fetched manifests within each data source
 - Fix range filters with non-ASCII string literals incorrectly pruning partitions and data files

## [0.8.35]
 - SQL `ORDER BY ... LIMIT` queries with a `WHERE` clause scan the most promising data files first, so fewer files are read before the top K rows are found

## [0.8.34]
 - Data files whose requested columns are all provably constant (from identity partitions or manifest bounds) are read without fetching parquet data
 - Writing a `bigint` to a `decimal(P,S)` column now treats it as the unscaled integer (e.g. `29n` in `decimal(18,2)` writes `0.29`), matching hyparquet; partition pruning handles bigint decimal literals correctly

## [0.8.33]
 - SQL queries that only read identity-partitioned string columns are answered from manifest metadata without reading parquet data files

## [0.8.32]
 - SQL `ORDER BY ... LIMIT` queries with a `WHERE` clause also skip data files that cannot reach the top K rows

## [0.8.31]
 - SQL `ORDER BY ... LIMIT` queries skip data files whose column bounds cannot reach the top K rows, including tables with position deletes

## [0.8.30]
 - Faster Avro decoding of manifest lists and manifest files

## [0.8.29]
 - `icebergDataSource` scans decode filter columns directly from native parquet batches and match the pushed-down `where` during the scan, so matching rows are selected without materializing row objects
 - Filters that reference fields missing from a parquet file now match against Iceberg defaults and identity partition values instead of being dropped for that file

## [0.8.28]
 - WHERE clauses that only partially convert to a parquet filter still prune data files and row groups

## [0.8.27]
 - Nested fields are projected by field id, and `schema.name-mapping.default` is applied to parquet files written without field ids, so structs and lists survive renames and id-less files
 - Position delete files are ignored for a data file when a deletion vector applies to it, per the v3 spec
 - Staging a deletion vector for a data file covered by shared position deletes now replaces those deletes instead of layering on top of them
 - Appends to v1 tables now carry forward manifests that were stored inline in the table metadata

## [0.8.26]
 - `icebergRewrite` takes an optional `files` argument to compact only the named data files: every other data file is carried forward untouched with its original sequence numbers, so cost scales with the bytes rewritten instead of with the table

## [0.8.25]
 - Reads now push row ranges down into hyparquet's scan candidates, so only the byte ranges that survive filter and delete pruning are fetched, while Iceberg position and equality deletes are still applied
 - Footer fetches adapt to small parquet files instead of over-requesting

## [0.8.24]
 - Add `writeExistingDataManifest` for rewriting manifests that carry data files forward as EXISTING entries, preserving their snapshot id and sequence numbers so the delete files that apply to them do not change
 - Fix carrying over manifest entries that have stats: `writeExistingDeleteManifest` threw "expected bigint value" when an entry's stat maps came back from the Avro reader as arrays of key/value records
 - Manifest files now record the schema id in their Avro metadata
 - Appends now preserve `total-delete-files`, `total-position-deletes`, and `total-equality-deletes` from the previous snapshot instead of resetting them to zero

## [0.8.23]
 - `icebergDataSource` implements squirreling's prepared scan API, returning native parquet batches (with pruning and filter push-down) instead of row-by-row objects, and exposes a `schema` with field ids

## [0.8.22]
 - Pushed-down `where` filters now match SQL three-valued logic on null cells: negated OR uses De Morgan instead of `$nor` (which also restores row-group pruning under negation), negated comparisons push their flipped operator bare, `NOT IN` carries a null guard, and NULL members of an IN list convert to a never-match / are dropped

## [0.8.21]
 - Fix pushed-down `where` filters returning wrong rows on nullable columns: negated and not-equal comparisons now fall back to the engine so null cells are handled consistently

## [0.8.20]
 - Bump dependencies

## [0.8.19]
 - Fix REST catalog commits crashing with "Do not know how to serialize a BigInt" for snapshot ids above 2^53
 - Read `current-snapshot-id: -1` as "no current snapshot", so the first append to a table created by Java/Spark no longer fails with a ref assertion error

## [0.8.18]
 - Prune data files using string, binary, uuid, and fixed column bounds, including truncated bounds
 - Compare strings by code point (UTF-8 byte order) to match Iceberg ordering for bounds, min/max metrics, and write-path sorting

## [0.8.17]
 - Push down `where` filters comparing against timestamp literals and casts of literals
 - Fix partition pruning of `day`-transform partitions

## [0.8.16]
 - Support pushed-down `IS NULL` and `IS NOT NULL` where filters

## [0.8.15]
 - Add read-only Amazon S3 Tables support via the `icebird/s3tables` subpath
 - Add `icebergUpdateSchema` for schema evolution

## [0.8.14]
 - Support pushed-down `where` filters in the SQL data source's `scanColumn` streaming primitive

## [0.8.13]
 - Include the table name in version resolution errors

## [0.8.12]
 - Add `scanColumn` streaming primitive to the Iceberg SQL data source
 - Fix commit crash when serializing metadata with snapshot ids above 2^53

## [0.8.11]
 - Fix pushed-down `where` combined with `limit`/`offset` silently dropping matching rows

## [0.8.10]
 - Support format-version 3 tables in `icebergRewrite`, preserving row lineage (`_row_id` and `_last_updated_sequence_number`) across rewrites

## [0.8.9]
 - Prune data files using manifest column bounds when pushed-down filters prove they cannot match
 - Sort appended data files by the table's default sort order and record the real sort order id
 - Add `icebergRewrite` to compact live rows into consolidated, sorted replacement data files

## [0.8.8]
 - Prune data files in the SQL data source whose partition values cannot match the pushed-down `where` filter, skipping their parquet footer and data reads

## [0.8.7]
 - Match identity partition fields by their transform rather than source field id, so partition values resolve correctly when a column has multiple transforms
 - Normalize a null identity partition value to `null` on projection

## [0.8.6]
 - Push down `where` filters into parquet reads so unmatched row groups and pages are skipped
 - Validate partition specs and transform specs when creating or updating tables
 - Fix `uuid` partitioning to follow the spec, and canonicalize uuid partition keys across string and byte values
 - Distinguish `-0.0` and `+0.0` in float partition keys
 - Fix identity partition fallback when a data file omits a partition value

## [0.8.5]
 - Parallelize row group reads for faster data file scans
 - Pass manifest lengths to the resolver so cached/range-aware resolvers can fetch manifests in a single request

## [0.8.4]
 - Write support for Iceberg list, map, and struct types
 - Validate field ids against the reserved range when adding columns to an existing table

## [0.8.3]
 - New `cachingResolver` wraps a `Resolver` to dedupe reads of the same path and share an in-memory buffer across range reads; writes and deletes invalidate the cached entry on success

## [0.8.2]
 - Use the schema from the pinned snapshot when reading via `snapshotId`, instead of the current schema

## [0.8.1]
 - `icebergDataSource` accepts `snapshotId` and forwards it to `icebergManifests`, so SQL sources can time-travel like `icebergRead`
 - `icebergQuery`'s `tables` map now accepts either a tableUrl string or a pre-built `AsyncDataSource`. Pre-built sources let callers pin a specific snapshot, metadata file, or resolver via `icebergDataSource(...)` before handing the source to `icebergQuery`

## [0.8.0]
 - REST catalog: read routing prefix from `overrides.prefix` per the Iceberg REST spec; fixes Cloudflare R2 Data Catalog
 - `icebergRead` accepts `snapshotId` for time travel; defaults to the current snapshot
 - Snapshot ids exceeding `Number.MAX_SAFE_INTEGER` (2^53-1) are now preserved as `BigInt` instead of being truncated. Affected fields are typed `number | bigint` and comparisons coerce to `BigInt`
 - Pass raw `s3://` paths to custom resolvers on the write path instead of pre-translating to AWS hostnames; lets custom resolvers (R2, MinIO, etc.) handle their own URL translation. The default `urlResolver` still maps `s3://` to AWS S3 internally
 - Manifest list `partitions` array now carries the required `element-id`
 - Parquet column metadata now carries the iceberg `field_id`
 - Emit lower/upper bounds for `date` and `time` columns
 - New `s3SignedResolver` for private S3-compatible buckets (AWS, R2, MinIO)
 - Export `collect` so `icebergQuery` results can be materialized
 - Breaking: `icebergManifests` now takes a single options object `{ metadata, resolver, snapshotId }`

## [0.7.0]
 - Breaking: Avro functions moved to `icebird/avro` subpackage and removed from the top-level export
 - Configure commit retries via `commit.retry.*` table properties instead of write-call overrides
 - Avro UUID type read and write support
 - Validate field ids against the reserved range when creating tables
 - List `metadata/` by default for file-catalog metadata discovery
 - Clearer error message when a transaction commit fails
 - Fix commit race conditions

## [0.6.0]
 - Conditional commits via `If-None-Match` for the file catalog
 - Retry concurrent commits under `conditionalCommits` with exponential backoff and jitter
 - New `loadLatestFileCatalogMetadata` discovery primitive

## [0.5.2]
 - Variant type read support
 - Fix deletion vector issues; replace existing position delete files when writing a deletion vector
 - Hash nanosecond timestamps at microsecond precision
 - Fix `rowStart` / `rowEnd` in the presence of deletes
 - Update `last-updated-ms` on snapshot writes
 - Fix partition write edge cases and partition fixed type conversion

## [0.5.1]
 - `icebergQuery` works against non-REST catalogs, including a default file catalog when no resolver is passed

## [0.5.0]
 - SQL query engine via `icebergQuery` and `icebergDataSource`, integrating with squirreling
 - `initial-default` applied for columns added after data was written
 - Thread metadata through write APIs
 - Emit date and time values per spec
 - Parse both `vN.metadata.json` and `NNNNN-<uuid>.metadata.json` filenames
 - `Lister` support in write APIs

## [0.4.1]
 - Transactions: stage multiple writes and commit atomically
 - Partitioned table writes

## [0.4.0]
 - Writer: `icebergCreateTable`, `icebergDropTable`, `icebergAppend`, `icebergDelete` with pluggable catalog type
 - Puffin file reader and writer, including deletion vector support
 - REST Catalog: create/drop/rename tables, register table, update table, create/delete namespaces, load credentials
 - Partition support including hidden partitions and the Void transform
 - Iceberg V3 types, row lineage, and V3 equality delete matching
 - Sort order, geospatial stats, decimal types
 - Parallelized data file reads
 - `Resolver` / `Lister` abstraction for pluggable storage backends
 - Async hyparquet writer
 - Gzip metadata JSON support

## [0.3.1]
 - `icebergCreate` to create new Iceberg tables

## [0.3.0]
 - Avro writer
 - Reorganize files in the repo

## [0.2.0]
 - Rename `IcebergMetadata` to `TableMetadata`
 - Column projection for missing field ids
 - Fix partition types

## [0.1.15]
 - V1 manifests default `sequence_number` to 0
 - Fix sequence number inheritance

## [0.1.14]
 - `icebergListVersions`

## [0.1.13]
 - Support AWS Athena tables

## [0.1.12]
 - Authentication via `requestInit`
 - Use `file_size_in_bytes` from metadata to skip HEAD request
 - Fetch error handling
 - Column rename support

## [0.1.11]
 - Avro logical types
 - Only fetch delete maps once

## [0.1.10]
 - Fix equality deletes
 - Inherit `sequence_number` on manifest entries

## [0.1.0]
 - Initial release
