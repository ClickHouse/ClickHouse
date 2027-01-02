#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeTreeSettingsDisks.h>

#include <Columns/IColumn.h>
#include <Compression/CompressionFactory.h>
#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/BaseSettingsProgramOptions.h>
#include <Core/MergeSelectorAlgorithm.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <Core/SettingsEnums.h>
#include <Core/SettingsChangesHistory.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/System/MutableColumnsAndConstraints.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/NamePrompter.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <cmath>
#include <boost/program_options.hpp>
#include <fmt/ranges.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/Application.h>

#include <Interpreters/DatabaseCatalog.h>

#include "config.h"
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedSystemDatabase.h>
#endif

#if !CLICKHOUSE_CLOUD
constexpr UInt64 default_min_bytes_for_wide_part = 10485760lu;
#else
constexpr UInt64 default_min_bytes_for_wide_part = 1024lu * 1024lu * 1024lu;
#endif

/// ClickHouse Cloud configures the part formats for object storage on its own.
#if !CLICKHOUSE_CLOUD
constexpr UInt64 default_min_bytes_for_full_part_storage_on_object_storage = 1024lu * 1024lu * 1024lu;
#else
constexpr UInt64 default_min_bytes_for_full_part_storage_on_object_storage = 0;
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

// clang-format off

/** These settings represent fine tunes for internal details of MergeTree storages
  * and should not be changed by the user without a reason.
  */
#define MERGE_TREE_SETTINGS(DECLARE, DECLARE_WITH_ALIAS) \
    DECLARE(UInt64, min_compress_block_size, 0, R"(
Minimum size of blocks of uncompressed data required for compression when
writing the next mark. You can also specify this setting in the global settings
(see [min_compress_block_size](/reference/settings/merge-tree-settings/min#min_compress_block_size)
setting). The value specified when the table is created overrides the global value
for this setting.
)", 0) \
    DECLARE(UInt64, max_compress_block_size, 0, R"(
The maximum size of blocks of uncompressed data before compressing for writing
to a table. You can also specify this setting in the global settings
(see [max_compress_block_size](/reference/settings/merge-tree-settings/max#max_compress_block_size)
setting). The value specified when the table is created overrides the global
value for this setting.

For a column of fixed-size values the block size is rounded down to a multiple of the value size in bytes, but not below one value.

A compressed block holds at most 256 MiB of uncompressed data, so values above 256 MiB act as 256 MiB.
)", 0) \
    DECLARE(UInt64, index_granularity, 8192, R"(
Maximum number of data rows between the marks of an index. I.e how many rows
correspond to one primary key value.
)", 0) \
    \
    /** Data storing format settings. */ \
    DECLARE(UInt64, min_bytes_for_wide_part, default_min_bytes_for_wide_part, R"(
Minimum number of bytes/rows in a data part that can be stored in `Wide`
format. You can set one, both or none of these settings.
)", 0) \
    DECLARE(UInt32, min_level_for_wide_part, 0, R"(
Minimal part level to create a data part in `Wide` format instead of `Compact`.
)", 0, \
        {"25.10", 0, 0, "New setting"}) \
    DECLARE(UInt64, min_rows_for_wide_part, 0, R"(
Minimal number of rows to create a data part in `Wide` format instead of `Compact`.
)", 0) \
    DECLARE(UInt64, max_merge_delayed_streams_for_parallel_write, 40, R"(
The maximum number of streams (columns) that can be flushed in parallel
(analog of max_insert_delayed_streams_for_parallel_write for merges). Works
only for Vertical merges.
)", 0, \
        {"25.4", 40, 40, "New setting"}) \
    DECLARE(Float, ratio_of_defaults_for_sparse_serialization, 0.9375f, R"(
Minimal ratio of the number of _default_ values to the number of _all_ values
in a column. Setting this value causes the column to be stored using sparse
serializations.

If a column is sparse (contains mostly zeros), ClickHouse can encode it in
a sparse format and automatically optimize calculations - the data does not
require full decompression during queries. To enable this sparse
serialization, define the `ratio_of_defaults_for_sparse_serialization`
setting to be less than 1.0. If the value is greater than or equal to 1.0,
then the columns will be always written using the normal full serialization.

Possible values:

- Float between `0` and `1` to enable sparse serialization
- `1.0` (or greater) if you do not want to use sparse serialization

**Example**

Notice the `s` column in the following table is an empty string for 95% of
the rows. In `my_regular_table` we do not use sparse serialization, and in
`my_sparse_table` we set `ratio_of_defaults_for_sparse_serialization` to
0.95:

```sql
CREATE TABLE my_regular_table
(
    `id` UInt64,
    `s` String
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO my_regular_table
SELECT
    number AS id,
    number % 20 = 0 ? toString(number): '' AS s
FROM
    numbers(10000000);


CREATE TABLE my_sparse_table
(
    `id` UInt64,
    `s` String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.95;

INSERT INTO my_sparse_table
SELECT
    number,
    number % 20 = 0 ? toString(number): ''
FROM
    numbers(10000000);
```

Notice the `s` column in `my_sparse_table` uses less storage space on disk:

```sql
SELECT table, name, data_compressed_bytes, data_uncompressed_bytes FROM system.columns
WHERE table LIKE 'my_%_table';
```

```response
┌─table────────────┬─name─┬─data_compressed_bytes─┬─data_uncompressed_bytes─┐
│ my_regular_table │ id   │              37790741 │                75488328 │
│ my_regular_table │ s    │               2451377 │                12683106 │
│ my_sparse_table  │ id   │              37790741 │                75488328 │
│ my_sparse_table  │ s    │               2283454 │                 9855751 │
└──────────────────┴──────┴───────────────────────┴─────────────────────────┘
```

You can verify if a column is using the sparse encoding by viewing the
`serialization_kind` column of the `system.parts_columns` table:

```sql
SELECT column, serialization_kind FROM system.parts_columns
WHERE table LIKE 'my_sparse_table';
```

You can see which parts of `s` were stored using the sparse serialization:

```response
┌─column─┬─serialization_kind─┐
│ id     │ Default            │
│ s      │ Default            │
│ id     │ Default            │
│ s      │ Default            │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
│ id     │ Default            │
│ s      │ Sparse             │
└────────┴────────────────────┘
```
)", 0) \
    DECLARE(Bool, compute_exact_num_defaults_for_sparse_columns, true, R"(
Compute the exact count of default values per column during inserts and
merges, instead of the cheaper sampling estimate used to decide on sparse
serialization. Required by `optimize_trivial_count_with_sparsity_filter`,
which consumes the persisted `num_defaults` counter (Nullable columns
additionally need `nullable_serialization_version = 'allow_sparse'`).
Leaving it disabled keeps inserts/merges as fast as before; enabling it
adds an O(rows) pass per sparse-eligible column.
)", BETA, \
        {"26.8", false, true, "Promote to BETA and enable by default: compute the exact per-column `num_defaults` counter during inserts and merges (instead of the sampling estimate), so `optimize_trivial_count_with_sparsity_filter` and sparsity-based pruning can rely on it."}, \
        {"26.7", false, false, "New setting gating exact per-column num_defaults computation for sparsity-based pruning and trivial-count rewrite"}) \
    DECLARE(Bool, skip_empty_columns_on_insert, false, R"(
If enabled, columns whose values are entirely type-defaults in a given INSERT
block are not written to the data part on disk. When the part is later read,
missing columns are filled with the default of their recorded type. This saves
disk space for sparse-update workloads
where most columns in each INSERT are left at their type's default value.
Columns with `DEFAULT`, `MATERIALIZED`, or `ALIAS` expressions are never
skipped, because the read path would evaluate the expression instead of
returning the type-default that was explicitly inserted. Patch parts
(used by lightweight UPDATE) are also excluded.
This optimization records the missing columns in the part's
`serialization.json` using the `with_missing_columns` format version, so it
only takes effect when `serialization_info_version` is set to
`with_missing_columns`. With a lower version (for example pinned to a lower
value for a rolling upgrade so older servers can read freshly written parts)
no columns are skipped.
)", 0, \
        {"26.9", false, false, "New setting to skip writing all type-default columns on INSERT"}) \
    DECLARE(Bool, replace_long_file_name_to_hash, true, R"(
If the file name for column is too long (more than 'max_file_name_length'
bytes) replace it to SipHash128
)", 0) \
    DECLARE(Bool, escape_index_filenames, true, R"(
Prior to 26.1 we didn't escape special symbols in filenames created for secondary indices, which could lead to issues with some
characters in index names producing broken parts. This is added purely for compatibility reasons. It should not be changed unless you
are reading old parts with indices whose names contain characters other than ASCII letters, digits and underscores.

Since version 26.12, the setting is read-only: `ALTER TABLE ... MODIFY SETTING` and `ALTER TABLE ... RESET SETTING` cannot change it.
To use such an old index again, rebuild it with `ALTER TABLE ... MATERIALIZE INDEX`.
)", 0, \
        {"26.1", false, true, "Escape non-ascii characters in filenames created for indices"}) \
    DECLARE(UInt64, max_file_name_length, 127, R"(
The maximal length of the file name to keep it as is without hashing.
Takes effect only if setting `replace_long_file_name_to_hash` is enabled.
The value of this setting does not include the length of file extension. So,
it is recommended to set it below the maximum filename length (usually 255
bytes) with some gap to avoid filesystem errors.
)", 0) \
    DECLARE(UInt64, min_bytes_for_full_part_storage, 0, R"(
    Minimal uncompressed size in bytes to use full type of storage for data part instead of packed
    )", 0) \
    DECLARE(UInt64, min_bytes_for_full_part_storage_on_object_storage, default_min_bytes_for_full_part_storage_on_object_storage, R"(
The value of `min_bytes_for_full_part_storage` for a table that writes new data parts to object storage,
that is, a table whose storage policy has a remote disk (such as S3, Azure Blob Storage, GCS or HDFS)
in its first volume, where inserts go.

On object storage every file of a data part is a separate object, and reading or writing it takes a
separate request. A part in packed storage keeps most of its files in a single object, so by default
such a table keeps the parts smaller than 1 GiB in packed storage.

For such a table this setting is used instead of `min_bytes_for_full_part_storage`, unless
`min_bytes_for_full_part_storage` is set explicitly (in the `SETTINGS` of the table or in the
`merge_tree` section of the server configuration) and this setting is not.
`0` means that there is no separate threshold for object storage.

A mutation of a part in packed storage rewrites all of its columns, because the files of such a part
cannot be shared with the new part one by one.

The data of a part in packed storage is kept in memory until the part is written completely, so an
insert, a merge or a mutation that writes such a part takes more memory, up to the compressed size of
the part. The setting `max_bytes_to_buffer_for_packed_part` limits this memory by moving the data to
temporary files.
)", 0, \
        {"26.12", 0, default_min_bytes_for_full_part_storage_on_object_storage, "New setting. A table that writes new data parts to object storage keeps the parts smaller than 1 GiB in packed storage by default. The previous value (0) keeps `min_bytes_for_full_part_storage` in effect for such tables, so older `compatibility` modes preserve the previous behavior."}) \
    DECLARE(UInt32, min_level_for_full_part_storage, 0, R"(
    Minimal part level to use full type of storage for data part instead of packed
    )", 0, \
        {"25.10", 0, 0, "New setting"}) \
    DECLARE(UInt64, min_rows_for_full_part_storage, 0, R"(
    Minimal number of rows to use full type of storage for data part instead of packed
    )", 0) \
    DECLARE(UInt64, max_bytes_to_buffer_for_packed_part, 0, R"(
    Maximum amount of memory taken by the buffered data of a packed data part while it is written
    by an insert, a merge or a mutation. A packed part keeps the data of all its files in memory until
    the part is finalized. Once the buffered data exceeds this limit, the data of the largest files is
    moved to temporary files in the server temporary storage (`tmp_path`, `tmp_policy` or
    `temporary_data_in_cache`) and read back on finalization. The temporary files are accounted by
    `max_temporary_data_on_disk_size_for_query` and `max_temporary_data_on_disk_size_for_user`.
    The last block (up to 64 KiB) of each file that is still being written cannot be moved, so a part
    with many files written at once, such as a wide part with many columns, can take more memory.
    The data of a part is moved to one temporary file, whose write buffers (about 2 MiB with the default
    `temporary_files_buffer_size`) stay in memory until the part is finalized.
    The limit applies separately to the part and to each of its projections. 0 means unlimited.
    )", 0, \
        {"26.11", 0, 0, "New setting. Bounds the memory taken by the buffered data of a packed part being written by moving it to temporary data. 0 keeps all the data in memory, as before."}) \
    DECLARE(UInt64, compact_parts_max_bytes_to_buffer, 128 * 1024 * 1024, R"(
Only available in ClickHouse Cloud. Maximal number of bytes to write in a
single stripe in compact parts
)", 0) \
    DECLARE(NonZeroUInt64, compact_parts_max_granules_to_buffer, 128, R"(
Only available in ClickHouse Cloud. Maximal number of granules to write in a
single stripe in compact parts
)", 0) \
    DECLARE(UInt64, compact_parts_merge_max_bytes_to_prefetch_part, 16 * 1024 * 1024, R"(
Only available in ClickHouse Cloud. Maximal size of compact part to read it
in a whole to memory during merge or mutation. A bigger part is also read in a
whole if the part is not bigger than the worst-case memory of a read buffer for
each column (the configured buffer size, twice with prefetch). For a part with
small stripes this can take more memory than reading each column separately, but
it sends one request instead of one per column per stripe. 0 disables it.
)", 0) \
    DECLARE(UInt64, merge_max_bytes_to_prewarm_cache, 1ULL * 1024 * 1024 * 1024, R"(
Only available in ClickHouse Cloud. Maximal size of part (compact or packed)
to prewarm cache during merge.
)", 0, \
        {"25.1", 1ULL * 1024 * 1024 * 1024, 1ULL * 1024 * 1024 * 1024, "Cloud sync"}) \
    DECLARE(UInt64, merge_total_max_bytes_to_prewarm_cache, 15ULL * 1024 * 1024 * 1024, R"(
Only available in ClickHouse Cloud. Maximal size of parts in total to prewarm
cache during merge.
)", 0, \
        {"25.1", 15ULL * 1024 * 1024 * 1024, 15ULL * 1024 * 1024 * 1024, "Cloud sync"}) \
    DECLARE(Bool, load_existing_rows_count_for_old_parts, false, R"(
If enabled along with [exclude_deleted_rows_for_part_size_in_merge](#exclude_deleted_rows_for_part_size_in_merge),
deleted rows count for existing data parts will be calculated during table
starting up. Note that it may slow down start up table loading.

Possible values:
- `true`
- `false`

**See Also**
- [exclude_deleted_rows_for_part_size_in_merge](#exclude_deleted_rows_for_part_size_in_merge) setting
)", 0) \
    DECLARE(Bool, use_compact_variant_discriminators_serialization, true, R"(
Enables compact mode for binary serialization of discriminators in Variant
data type.
This mode allows to use significantly less memory for storing discriminators
in parts when there is mostly one variant or a lot of NULL values.
)", 0) \
    DECLARE(Bool, escape_variant_subcolumn_filenames, true, R"(
Escape special symbols in filenames created for subcolumns of Variant data type in Wide parts of MergeTree table. Needed for compatibility.
)", 0, \
        {"25.11", false, true, "Escape special symbols for filenames created for Variant type subcolumns in Wide parts"}) \
    DECLARE(Bool, share_nested_offsets, true, R"(
When enabled (default), Array columns with dotted names that share a common prefix (e.g. n.a and n.b)
are treated as part of a Nested structure: they share a single offsets file on disk (e.g. n.size0),
and their array sizes are validated to be equal during INSERT. As n.size0 names the shared array sizes,
no Array column can be named n.size0 then.

Since version 27.1, a projection is rejected if two of its array or map expressions would share such a file,
e.g. splitByChar('.', host) and splitByChar('.', ver): both have the same text before the first dot.

When disabled, each Array column gets its own independent offset file, dotted names carry no special
semantics, and a scalar column may coexist with dotted Array columns sharing the same prefix
(e.g. n UInt32 alongside n.a Array(String)). This setting is immutable after table creation.
)", 0, \
        {"26.4", true, true, "When set to false, Array columns with dotted names that share a common prefix are treated as independent columns instead of sharing offset files as part of legacy Nested semantics"}) \
    DECLARE(MergeTreeSerializationInfoVersion, serialization_info_version, "with_types", R"(
Serialization info version used when writing `serialization.json`.
This setting is required for compatibility during cluster upgrades.

Possible values:
- `basic` - Basic format.
- `with_types` - Format with additional `types_serialization_versions` field, allowing per-type serialization versions.
This makes settings like `string_serialization_version` effective.
- `with_missing_columns` - Everything `with_types` records, plus a `missing_columns` field
listing omitted columns and the type whose default represents their values.
Required to enable `skip_empty_columns_on_insert`.

During rolling upgrades, set this to `basic` so that new servers produce
data parts compatible with old servers. After the upgrade completes,
switch to `with_types` (or `with_missing_columns`) to enable the corresponding features.
)", 0, \
        {"25.11", "basic", "with_types", "Change to the newer format allowing custom string serialization"}, \
        {"25.10", "basic", "basic", "New setting"}) \
    DECLARE(MergeTreeStringSerializationVersion, string_serialization_version, "with_size_stream", R"(
Controls the serialization format for `String` columns.

This setting is only effective when `serialization_info_version` is set to "with_types" or newer.
When set to `with_size_stream`, `String` columns are serialized with a separate
`.size` subcolumn storing string lengths, rather than inline. This allows real `.size`
subcolumns and can improve compression efficiency.

By default, this setting also applies to `String` types inside nested types, such as
`Array`, `Map`, `Nullable`, `Variant`, and `JSON`. Set
`propagate_types_serialization_versions_to_nested_types` to `false` to restrict it to
top-level columns and `Tuple` elements.

A separate `.size` stream can use more disk space than inline lengths when its compression
codec is ineffective for the string-length distribution. This can be especially noticeable
for `String` values in `Map` columns using a low-level `ZSTD` codec. Use `single_stream` if
its lower storage use for your data outweighs the benefits of a `.size` subcolumn.

Possible values:

- `single_stream` — Use the standard serialization format with inline sizes.
- `with_size_stream` — Use a separate size stream for `String` columns.
)", 0, \
        {"25.11", "single_stream", "with_size_stream", "Change to the newer format with separate sizes"}, \
        {"25.10", "single_stream", "single_stream", "New setting"}) \
    DECLARE(MergeTreeNullableSerializationVersion, nullable_serialization_version, "basic", R"(
Controls the serialization method used for `Nullable(T)` columns.

Possible values:

- basic — Use the standard serialization for `Nullable(T)`.

- allow_sparse — Permit `Nullable(T)` to use sparse encoding.

- compact_null_map — The same as `allow_sparse`, and the null map is written in the compact form:
  a granule without NULLs (or with only NULLs) takes a few bytes in the null map stream instead of a byte per row,
  and it is read without creating the null map in memory. The parts written with this version cannot be read by
  older versions of ClickHouse.

This setting is only effective when `serialization_info_version` is set to "with_types" or newer.
)", 0, \
        {"27.1", "basic", "basic", "New value `compact_null_map`"}, \
        {"25.12", "basic", "basic", "New setting"}) \
    DECLARE(MergeTreeObjectSerializationVersion, object_serialization_version, "v3", R"(
Serialization version for JSON data type. Required for compatibility.

Possible values:
- `v1`
- `v2`
- `v3`

Only version `v3` supports changing the shared data serialization version.
)", 0, \
        {"25.12", "v2", "v3", "Enable v3 serialization version for JSON by default to use advanced shared data serialization"}, \
        {"25.8", "v2", "v2", "Add a setting to control JSON serialization versions"}) \
    DECLARE(MergeTreeObjectSharedDataSerializationVersion, object_shared_data_serialization_version, "advanced", R"(
Serialization version for shared data inside JSON data type.

Possible values:
- `map` - store shared data as `Map(String, String)`
- `map_with_buckets` - store shared data as several separate `Map(String, String)` columns. Using buckets improves reading individual paths from shared data.
- `advanced` - special serialization of shared data designed to significantly improve reading of individual paths from shared data.
Note that this serialization increases the shared data storage size on disk because we store a lot of additional information.
- `advanced_chunked` - the same as `advanced` but with support for splitting rows into smaller chunks during serialization to reduce peak memory during merges of JSON columns with many unique paths. The chunk size is controlled by the [object_shared_data_target_chunk_rows](#object_shared_data_target_chunk_rows) setting.

The number of buckets for `map_with_buckets`, `advanced`, and `advanced_chunked` serializations is determined by settings
[object_shared_data_buckets_for_compact_part](#object_shared_data_buckets_for_compact_part)/[object_shared_data_buckets_for_wide_part](#object_shared_data_buckets_for_wide_part).
)", 0, \
        {"25.12", "map", "advanced", "Enable advanced shared data serialization version by default"}, \
        {"25.8", "map", "map", "Add a setting to control JSON serialization versions"}) \
    DECLARE_WITH_ALIAS(MergeTreeObjectSharedDataSerializationVersion, object_shared_data_serialization_version_for_small_parts, "map_with_buckets", R"(
Serialization version of the shared data inside JSON type for small parts.
A part is small if it is created by an insert and
[use_object_shared_data_serialization_version_for_small_parts_on_insert](/reference/settings/merge-tree-settings/use#use_object_shared_data_serialization_version_for_small_parts_on_insert)
is enabled, or if its uncompressed size is below
[min_bytes_for_object_shared_data_main_serialization_version](/reference/settings/merge-tree-settings/min-bytes#min_bytes_for_object_shared_data_main_serialization_version).
Other parts use the main version from [object_shared_data_serialization_version](#object_shared_data_serialization_version).

Small parts are merged again soon, so it's recommended not to use `advanced` or `advanced_chunked` shared data serialization
for them, because it makes inserts and merges significantly slower.
)", 0, object_shared_data_serialization_version_for_zero_level_parts, \
        {"26.12", "map_with_buckets", "map_with_buckets", "Renamed from object_shared_data_serialization_version_for_zero_level_parts, applies to inserted parts and parts below the size minimum"}, \
        {"25.12", "map", "map_with_buckets", "Enable map_with_buckets shared data serialization version for zero level parts by default"}, \
        {"25.8", "map", "map", "Add a setting to control JSON serialization versions for zero level parts"}) \
    DECLARE(UInt64, min_bytes_for_object_shared_data_main_serialization_version, 0, R"(
Minimal uncompressed size in bytes of a part to write the shared data inside JSON type with the main version from
[object_shared_data_serialization_version](/reference/settings/merge-tree-settings/object-shared#object_shared_data_serialization_version).
Smaller parts use [object_shared_data_serialization_version_for_small_parts](/reference/settings/merge-tree-settings/object-shared#object_shared_data_serialization_version_for_small_parts).
For a merged part, the size is the total size of the merged parts, for a mutated part the size of the source part.
`0` disables the size check.
)", 0, \
        {"26.12", 0, 0, "New setting"}) \
    DECLARE(Bool, use_object_shared_data_serialization_version_for_small_parts_on_insert, true, R"(
Write the shared data inside JSON type of parts created by inserts, including their projections, with
[object_shared_data_serialization_version_for_small_parts](/reference/settings/merge-tree-settings/object-shared#object_shared_data_serialization_version_for_small_parts)
regardless of their size, to keep inserts fast. When disabled, the version of inserted parts is chosen by
[min_bytes_for_object_shared_data_main_serialization_version](/reference/settings/merge-tree-settings/min-bytes#min_bytes_for_object_shared_data_main_serialization_version),
as for merged parts.
)", 0, \
        {"26.12", true, true, "New setting"}) \
    DECLARE(NonZeroUInt64, object_shared_data_buckets_for_compact_part, 8, R"(
The number of buckets for JSON shared data serialization in Compact parts. Works with `map_with_buckets`, `advanced`, and `advanced_chunked` shared data serializations.
The maximum allowed value is 256.
)", 0, \
        {"25.8", 8, 8, "Add a setting to control number of buckets for shared data in JSON serialization in compact parts"}) \
    DECLARE(NonZeroUInt64, object_shared_data_buckets_for_wide_part, 32, R"(
The number of buckets for JSON shared data serialization in Wide parts. Works with `map_with_buckets`, `advanced`, and `advanced_chunked` shared data serializations.
The maximum allowed value is 256.
)", 0, \
        {"25.8", 32, 32, "Add a setting to control number of buckets for shared data in JSON serialization in wide parts"}) \
    DECLARE(NonZeroUInt64, object_shared_data_max_paths_in_statistics, 10000, R"(
The maximum number of paths from the shared data of a JSON column kept in the statistics of a data part: the most frequent ones with their number of values.
Merges use these statistics to choose the paths that are stored as separate dynamic subcolumns.
)", 0, \
        {"27.1", 10000, 10000, "New setting to control the number of shared data paths in the statistics of JSON columns"}) \
    DECLARE(NonZeroUInt64, object_shared_data_target_chunk_rows, 8192, R"(
Target number of rows per chunk during `advanced_chunked` JSON shared data serialization.
This is not a hard limit: if the last chunk would be smaller than half the target, it is merged with the previous chunk,
so actual chunk sizes range from `target/2` to `1.5 * target`.
Smaller values reduce peak memory during merges of JSON columns with many unique paths at the cost of more chunks.
)", 0, \
        {"26.9", 8192, 8192, "New setting"}) \
    DECLARE(MergeTreeObjectTypedSharedDataSerializationVersion, object_typed_shared_data_serialization_version, "v1", R"(
Serialization version of the typed shared data inside JSON data type: the structure that stores the typed paths declared `SHARED` in a part together, in a constant number of files, instead of a separate set of files per path.

Applies to Wide parts, and to Compact parts that do not store their `SHARED` paths separately (see `max_shared_typed_paths_to_store_separately_in_compact_parts`).

Possible values:
- `v1` - for each granule the data of every `SHARED` path in path order, with the start of every path's data recorded in a marks stream, so that a read of some paths decodes only them.
- `v2` - `v1`, and in Wide parts also the regions: the data of each substream of every `SHARED` path stored apart for the whole part, with its own marks, so that a read of some paths reads only their bytes. The regions are written at the end of the part write; the data is buffered until then in memory up to `serialization_spill_max_bytes_to_buffer` and spilled to temporary files beyond it. Compact parts are written as `v1`.
)", 0, \
        {"26.11", "v1", "v1", "New setting"}) \
    DECLARE(UInt64, serialization_spill_max_bytes_to_buffer, 134217728, R"(
The memory a part write uses to buffer serialized data of all its columns together before spilling it to temporary files. The data a part write buffers is the regions of the `SHARED` typed paths of JSON columns written with `object_typed_shared_data_serialization_version = 'v2'`. 0 means no limit (everything is buffered in memory).
)", 0, \
        {"27.1", "134217728", "134217728", "New setting"}) \
    DECLARE(UInt64, serialization_spill_max_temporary_data_size, 0, R"(
The maximum compressed bytes of serialized data that a part write spills to the server's temporary storage. Data that does not fit is spilled to the part's disk. 0 means no limit of its own. The limit is within the server's limit for all part writes together (`max_temporary_data_on_disk_size_for_serialization_spills`, or `max_temporary_data_on_disk_ratio_for_serialization_spills` of the temporary storage) and within `max_temporary_data_on_disk_size`.
)", 0, \
        {"27.1", "0", "0", "New setting"}) \
    DECLARE(MergeTreeSerializationSpillErrorMode, serialization_spill_error_mode, "throw", R"(
What a part write does when an error loses serialized data already spilled to the server's temporary storage.

Possible values:
- `throw` - the part write fails.
- `skip` - the part is written without what the serialization built from the spilled data: for JSON columns, without the regions of the `SHARED` typed paths, which are then read from the plain layout. Data lost while the regions are written leaves the regions written before it in the part, unread until the part is merged: up to the size of the `SHARED` typed paths' data.
)", 0, \
        {"27.1", "throw", "throw", "New setting"}) \
    DECLARE(Bool, serialization_spill_to_part_disk_only, false, R"(
Spill serialized data of a part write to the part's disk from the start, into a temporary directory of the table, without using the server's temporary storage. It is done regardless of this setting when the server's temporary storage is the distributed cache.
)", 0, \
        {"27.1", "false", "false", "New setting"}) \
    DECLARE(UInt64, max_shared_typed_paths_to_store_separately_in_compact_parts, 256, R"(
In Compact parts, the typed paths declared `SHARED` in a JSON type are stored like ordinary typed paths, each in substreams of its own, if the type has at most this many of them; otherwise they are stored together as in Wide parts. A Compact part has a single data file, so separate substreams cost no files, but every substream adds marks and an entry to the list of the part's substreams. A narrow read then decompresses only its paths.

`0` - the `SHARED` paths are always stored together. Parts that store them separately cannot be read by versions before 26.12.
)", 0, \
        {"27.1", 0, 256, "New setting. Compact parts store up to 256 SHARED typed paths of JSON separately; 0 keeps the previous layout, which older versions read"}) \
    DECLARE(MergeTreeDynamicSerializationVersion, dynamic_serialization_version, "v3", R"(
Serialization version for Dynamic data type. Required for compatibility.

Possible values:
- `v1`
- `v2`
- `v3`
)", 0, \
        {"25.12", "v2", "v3", "Enable v3 serialization version for Dynamic by default for better serialization/deserialization"}, \
        {"25.8", "v2", "v2", "Add a setting to control Dynamic serialization versions"}) \
    DECLARE(Bool, propagate_types_serialization_versions_to_nested_types, true, R"(
Controls whether serialization versions, such as `string_serialization_version`, apply to
types nested inside `Array`, `Map`, `Nullable`, `Variant`, and `JSON`.

When disabled, serialization versions apply only to top-level columns and `Tuple` elements.
)", 0, \
        {"26.3", false, true, "Propagate data types serialization version to nested types by default"})\
    DECLARE(MergeTreeMapSerializationVersion, map_serialization_version, "basic", R"(
Controls the serialization method used for `Map` columns.

Possible values:

- basic — Use the standard serialization for `Map`.
- with_buckets — Split keys into buckets during serialization. Using buckets improves reading individual keys from the Map.

The number of buckets in `with_buckets` serialization is determined by [max_buckets_in_map](#max_buckets_in_map) and [map_buckets_strategy](#map_buckets_strategy).
A `Map` whose key type contains `JSON` or `Dynamic` is always written in one bucket, regardless of other bucket settings.
)", 0, \
        {"26.3", "basic", "basic", "Add a setting to control Map serialization version"}) \
    DECLARE(MergeTreeMapSerializationVersion, map_serialization_version_for_zero_level_parts, "basic", R"(
This setting allows to specify a different serialization version of
`Map` columns for zero level parts that are created during inserts.
It can be useful to keep `basic` serialization for zero level parts to avoid
performance degradation during inserts, while using `with_buckets` for merged parts.
)", 0, \
        {"26.3", "basic", "basic", "Add a setting to control Map serialization version for zero-level parts"}) \
    DECLARE(NonZeroUInt64, max_buckets_in_map, 32, R"(
The maximum number of buckets for `Map` serialization. Works with `with_buckets` `Map` serialization.
The actual number of buckets is determined by [map_buckets_strategy](#map_buckets_strategy).
The maximum allowed value is 256.
)", 0, \
        {"26.3", 32, 32, "Add a setting to control the maximum number of buckets for 'with_buckets' Map serialization"}) \
    DECLARE(MergeTreeMapBucketsStrategy, map_buckets_strategy, "sqrt", R"(
Controls the strategy for choosing the number of buckets in `with_buckets` `Map` serialization based on the average map size.

Possible values:

- constant — Always use [max_buckets_in_map](#max_buckets_in_map) as the number of buckets, regardless of the average map size.
- sqrt — Use `round(map_buckets_coefficient * sqrt(avg_map_size))` as the number of buckets, clamped to `[1, max_buckets_in_map]`.
- linear — Use `round(map_buckets_coefficient * avg_map_size)` as the number of buckets, clamped to `[1, max_buckets_in_map]`.
)", 0, \
        {"26.3", "sqrt", "sqrt", "Add a setting to control the strategy for choosing the number of buckets for 'with_buckets' Map serialization"}) \
    DECLARE(Float, map_buckets_coefficient, 1.0, R"(
The coefficient used in `sqrt` and `linear` [map_buckets_strategy](#map_buckets_strategy) to calculate the number of buckets from the average map size.
For `sqrt` strategy: `round(map_buckets_coefficient * sqrt(avg_map_size))`.
For `linear` strategy: `round(map_buckets_coefficient * avg_map_size)`.
Ignored when `map_buckets_strategy` is `constant`.
)", 0, \
        {"26.3", 1.0, 1.0, "Add a setting to control the coefficient used in `sqrt` and `linear` strategy for calculating the number of buckets for 'with_buckets' Map serialization"}) \
    DECLARE(UInt64, map_buckets_min_avg_size, 32, R"(
The minimum average map size (number of keys per row) required to apply `with_buckets` serialization.
If the average map size is less than this value, a single bucket is used regardless of other bucket settings.
A value of `0` disables the threshold and always applies the bucketing strategy.
This setting is useful to avoid the overhead of bucketed serialization for small maps where the benefit is negligible.
)", 0, \
        {"26.3", 32, 32, "Add a setting to control the minimum average map size (number of keys per row) required to apply `with_buckets` serialization"}) \
    DECLARE(Bool, write_marks_for_substreams_in_compact_parts, true, R"(
Enables writing marks per each substream instead of per each column in Compact parts.
It allows to read individual subcolumns from the data part efficiently.

For example, column `t Tuple(a String, b UInt32, c Array(Nullable(UInt32)))` is serialized in the next substreams:
- `t.a` for String data of tuple element `a`
- `t.b` for UInt32 data of tuple element `b`
- `t.c.size0` for array sizes of tuple element `c`
- `t.c.null` for null map of nested array elements of tuple element `c`
- `t.c` for UInt32 data pf nested array elements of tuple element `c`

When this setting is enabled, we will write a mark for each of these 5 substreams, which means that we will be able to read
the data of each individual substream from the granule separately if needed. For example, if we want to read the subcolumn `t.c` we will read only data of
substreams `t.c.size0`, `t.c.null` and `t.c` and won't read data from substreams `t.a` and `t.b`. When this setting is disabled,
we will write a mark only for top-level column `t`, which means that we will always read the whole column data from the granule, even if we need only data of some substreams.
)", 0, \
        {"25.8", false, true, "Enable writing marks for substreams in compact parts by default"}, \
        {"25.5", false, false, "New setting"}) \
    DECLARE(UInt64Auto, merge_max_dynamic_subcolumns_in_wide_part, Field("auto"), R"(
The maximum number of dynamic subcolumns that can be created in every column in the Wide data part after merge.
It allows to reduce number of files created in Wide data part regardless of dynamic parameters specified in the data type.

For example, if the table has a column with the JSON(max_dynamic_paths=1024) type and the setting merge_max_dynamic_subcolumns_in_wide_part is set to 128,
after merge into the Wide data part number of dynamic paths will be decreased to 128 in this part and only 128 paths will be written as dynamic subcolumns.
)", 0, \
        {"25.11", "auto", "auto", "Add a new setting to limit number of dynamic subcolumns in Wide part after merge regardless the parameters specified in the data type"}) \
    \
    DECLARE(UInt64Auto, merge_max_dynamic_subcolumns_in_compact_part, Field("auto"), R"(
The maximum number of dynamic subcolumns that can be created in every column in the Compact data part after merge.
It allows to control the number of dynamic subcolumns in Compact part regardless of dynamic parameters specified in the data type.

For example, if the table has a column with the JSON(max_dynamic_paths=1024) type and the setting merge_max_dynamic_subcolumns_in_compact_part is set to 128,
after merge into the Compact data part number of dynamic paths will be decreased to 128 in this part and only 128 paths will be written as dynamic subcolumns.
)", 0, \
        {"26.1", "auto", "auto", "Add a new setting to limit number of dynamic subcolumns in Compact part after merge regardless the parameters specified in the data type"}) \
    \
    /** Merge selector settings. */ \
    DECLARE(UInt64, merge_selector_blurry_base_scale_factor, 0, R"(
Controls when the logic kicks in relatively to the number of parts in
partition. The bigger the factor the more belated reaction will be.
)", 0) \
    DECLARE(UInt64, merge_selector_window_size, 1000, R"(
How many parts to look at once.
)", 0) \
    \
    /** Merge settings. */ \
    DECLARE(NonZeroUInt64, merge_max_block_size, 8192, R"(
The number of rows that are read from the merged parts into memory.

Possible values:
- Any positive integer.

Merge reads rows from parts in blocks of `merge_max_block_size` rows, then
merges and writes the result into a new part. The read block is placed in RAM,
so `merge_max_block_size` affects the size of the RAM required for the merge.
Thus, merges can consume a large amount of RAM for tables with very wide rows
(if the average row size is 100kb, then when merging 10 parts,
(100kb * 10 * 8192) = ~ 8GB of RAM). By decreasing `merge_max_block_size`,
you can reduce the amount of RAM required for a merge but slow down a merge.
)", 0) \
    DECLARE(UInt64, merge_max_block_size_bytes, 10 * 1024 * 1024, R"(
How many bytes in blocks should be formed for merge operations. By default
has the same value as `index_granularity_bytes`.
)", 0) \
    DECLARE(UInt64, max_bytes_to_merge_at_max_space_in_pool, 150ULL * 1024 * 1024 * 1024, R"(
The maximum total parts size (in bytes) to be merged into one part, if there
are enough resources available. Corresponds roughly to the maximum possible
part size created by an automatic background merge. (0 means merges will be disabled)

Possible values:

- Any non-negative integer.

The merge scheduler periodically analyzes the sizes and number of parts in
partitions, and if there are enough free resources in the pool, it starts
background merges. Merges occur until the total size of the source parts is
larger than `max_bytes_to_merge_at_max_space_in_pool`.

Merges initiated by [OPTIMIZE FINAL](/reference/statements/optimize)
ignore `max_bytes_to_merge_at_max_space_in_pool` (only the free disk space
is taken into account).
)", 0) \
    DECLARE(UInt64, max_bytes_to_merge_at_min_space_in_pool, 1024 * 1024, R"(
The maximum total part size (in bytes) to be merged into one part, with the
minimum available resources in the background pool.

Possible values:
- Any positive integer.

`max_bytes_to_merge_at_min_space_in_pool` defines the maximum total size of
parts which can be merged despite the lack of available disk space (in pool).
This is necessary to reduce the number of small parts and the chance of
`Too many parts` errors.
Merges book disk space by doubling the total merged parts sizes.
Thus, with a small amount of free disk space, a situation may occur in which
there is free space, but this space is already booked by ongoing large merges,
so other merges are unable to start, and the number of small parts grows
with every insert.
)", 0) \
    DECLARE(UInt64, min_unreserved_disk_space_for_merge, 0, R"(
Keeps the specified amount of unreserved disk space (in bytes) out of reach of
background merges, so that they cannot starve inserts. The amount is subtracted
from the free space, and the limit on the total size of a merge's source parts
is derived from what remains with a safety factor on top, so the largest
allowed merge stays well under that. The limit shrinks as the disk fills up and
reaches zero once free space is down to this amount, at which point no
background merge is selected at all. (0 means disabled)

Unlike `keep_free_space_bytes`, the protected space stays usable by ClickHouse
itself - it is only kept out of merge scheduling. Mutations are not limited by
it and can still consume the protected space, and the setting has no effect on
disks with unlimited space (such as object storage).

Merges initiated by [OPTIMIZE](/reference/statements/optimize) with `FINAL` or
with an explicit `PARTITION` ignore this setting. Merges that drop wholly
expired parts are selected whenever the limit is above zero, whatever their
size, and nothing is selected at zero. Every merge reserves at least 1 MiB, so
a merge started with less than 1 MiB left above the protected space can take up
to 1 MiB of it. A `ReplicatedMergeTree` replica also runs queued drops when its
own limit is zero, if a row TTL without `WHERE` is the table's only TTL. With a
`GROUP BY`, `WHERE` or column TTL such a drop rewrites the remaining rows:
`ReplicatedMergeTree` postpones it by the size of its parts, but `MergeTree`
does not and can write them into the protected space.

Once the limit is zero a plain `OPTIMIZE` assigns nothing: it is a no-op, or
throws `CANNOT_ASSIGN_OPTIMIZE` with `optimize_throw_if_noop = 1`. Use `FINAL`
or an explicit `PARTITION` to merge into the protected space. On
`ReplicatedMergeTree` that exemption is recorded in the replication log entry
only when the setting is non-zero on the replica that queues it, so an
`OPTIMIZE` queued while it was 0 still runs under the headroom.

`ALTER TABLE ... MODIFY SETTING` is not replicated, so give every replica the
same value: a replica with a larger headroom re-applies it to merges assigned
elsewhere and can postpone them indefinitely. Keep the value at `0` until every
replica runs a version that knows the setting - an older replica cannot parse
the log entries written for the exempt merges and stops pulling any further
entries for the table, including those for ordinary inserts.
)", 0, \
        {"26.10", 0, 0, "New setting to keep some unreserved disk space out of reach of background merges, so that they cannot starve inserts."}) \
    DECLARE(UInt64, max_replicated_merges_in_queue, 1000, R"(
How many tasks of merging and mutating parts are allowed simultaneously in
ReplicatedMergeTree queue.
)", 0) \
    DECLARE(UInt64, max_replicated_mutations_in_queue, 8, R"(
How many tasks of mutating parts are allowed simultaneously in
ReplicatedMergeTree queue.
)", 0) \
    DECLARE(UInt64, max_replicated_merges_with_ttl_in_queue, 1, R"(
How many tasks of merging parts with TTL are allowed simultaneously in
ReplicatedMergeTree queue.
)", 0) \
    DECLARE(UInt64, number_of_free_entries_in_pool_to_lower_max_size_of_merge, 8, R"(
When there is less than the specified number of free entries in pool
(or replicated queue), start to lower maximum size of merge to process
(or to put in queue).
This is to allow small merges to process - not filling the pool with long
running merges.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, number_of_free_entries_in_pool_to_execute_mutation, 20, R"(
When there is less than specified number of free entries in pool, do not
execute part mutations. This is to leave free threads for regular merges and
to avoid "Too many parts" errors.

Possible values:
- Any positive integer.

**Usage**

The value of the `number_of_free_entries_in_pool_to_execute_mutation` setting
must not exceed the product of [`background_pool_size`](/reference/settings/server-settings/settings/background#background_pool_size)
and [`background_merges_mutations_concurrency_ratio`](/reference/settings/server-settings/settings/background-merges#background_merges_mutations_concurrency_ratio).
Otherwise, ClickHouse will throw an exception.
)", 0) \
    DECLARE(UInt64, max_number_of_mutations_for_replica, 0, R"(
Limit the number of part mutations per replica to the specified amount.
Zero means no limit on the number of mutations per replica (the execution can
still be constrained by other settings).
)", 0) \
    DECLARE(Bool, enable_row_mask_update_coalescing, true, R"(
Coalesce adjacent singleton `UPDATE _row_exists = 0` commands while mutating a
Wide part with Full storage. The persisted mutation commands and their
versions are unchanged.
Set to false to execute each command separately.
)", 0, \
        {"26.10", true, true, "The change was backported to 26.8 and is recorded there."}, \
        {"26.8", false, true, "Enable row-mask update coalescing by default"}) \
    DECLARE(UInt64, max_row_mask_update_coalescing_keys, 256, R"(
Maximum number of keys in one coalesced row-mask update. The effective limit
also respects `max_rows_in_set` in the background query settings. Values below
2 disable coalescing.
)", 0, \
        {"26.10", 256, 256, "New setting"}) \
    DECLARE(UInt64, max_row_mask_update_coalescing_key_bytes, 64 * 1024, R"(
Maximum total number of key-literal bytes in one coalesced row-mask update.
This bounds the size of the generated `IN` predicate. Set to 0 to disable
coalescing.
)", 0, \
        {"26.10", 64 * 1024, 64 * 1024, "New setting"}) \
    DECLARE(UInt64, max_row_mask_update_coalescing_commands, 4096, R"(
Maximum number of part-local mutation commands eligible for row-mask update
coalescing. This bounds the extra command-list copy made by the optimization;
the value is a resource guard, not a semantic limit. Values below 2 disable
coalescing.
)", 0, \
        {"26.10", 4096, 4096, "New setting"}) \
    DECLARE(UInt64, max_row_mask_update_coalescing_ast_bytes, 1024 * 1024, R"(
Maximum sum of the original commands' `ast_text` bytes eligible for row-mask
update coalescing. The command-count limit alone cannot bound this copy when
commands contain large literals. Set to 0 to disable coalescing.
)", 0, \
        {"26.10", 1024 * 1024, 1024 * 1024, "New setting"}) \
    DECLARE(UInt64, max_number_of_merges_with_ttl_in_pool, 2, R"(When there is
    more than specified number of merges with TTL entries in pool, do not assign
    new merge with TTL. This is to leave free threads for regular merges and
    avoid \"Too many parts\"
)", 0) \
    DECLARE(Seconds, old_parts_lifetime, 8 * 60, R"(
The time (in seconds) of storing inactive parts to protect against data loss
during spontaneous server reboots.

Possible values:
- Any positive integer.

After merging several parts into a new part, ClickHouse marks the original
parts as inactive and deletes them only after `old_parts_lifetime` seconds.
Inactive parts are removed if they are not used by current queries, i.e. if
the `refcount` of the part is 1.

`fsync` is not called for new parts, so for some time new parts exist only
in the server's RAM (OS cache). If the server is rebooted spontaneously, new
parts can be lost or damaged. To protect data inactive parts are not deleted
immediately.

During startup ClickHouse checks the integrity of the parts. If the merged
part is damaged ClickHouse returns the inactive parts to the active list,
and later merges them again. Then the damaged part is renamed (the `broken_`
prefix is added) and moved to the `detached` folder. If the merged part is
not damaged, then the original inactive parts are renamed (the `ignored_`
prefix is added) and moved to the `detached` folder.

The default `dirty_expire_centisecs` value (a Linux kernel setting) is 30
seconds (the maximum time that written data is stored only in RAM), but under
heavy loads on the disk system data can be written much later. Experimentally,
a value of 480 seconds was chosen for `old_parts_lifetime`, during which a
new part is guaranteed to be written to disk.
)", 0) \
    DECLARE(Seconds, temporary_directories_lifetime, 86400, R"(
How many seconds to keep tmp_-directories. You should not lower this value
because merges and mutations may not be able to work with low value of this
setting.
)", 0) \
    DECLARE(Seconds, lock_acquire_timeout_for_background_operations, DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC, R"(
For background operations like merges, mutations etc. How many seconds before
failing to acquire table locks.
)", 0) \
    DECLARE(UInt64, min_rows_to_fsync_after_merge, 0, R"(
Minimal number of rows to do fsync for part after merge (0 - disabled)
)", 0) \
    DECLARE(UInt64, min_compressed_bytes_to_fsync_after_merge, 0, R"(
Minimal number of compressed bytes to do fsync for part after merge (0 - disabled)
)", 0) \
    DECLARE(UInt64, min_compressed_bytes_to_fsync_after_fetch, 0, R"(
Minimal number of compressed bytes to do fsync for part after fetch (0 - disabled)
)", 0) \
    DECLARE(UInt64, replicated_fetches_min_part_level, 0, R"(
Minimum part level to fetch from other replicas. Parts with level below this threshold are postponed
(kept in the replication queue and re-evaluated each scheduling cycle, not permanently skipped).
Use 1 to postpone fetching level-0 (unmerged) parts, reducing replication overhead during heavy ingestion.
Default: 0 (fetch all parts regardless of level).
)", 0, \
        {"26.4", 0, 0, "New setting"}) \
    DECLARE(UInt64, replicated_fetches_min_part_level_timeout_seconds, 300, R"(
Timeout in seconds after which a part below replicated_fetches_min_part_level will be fetched anyway.
Use 0 to disable the timeout (parts below the minimum level are postponed indefinitely until merged).
Default: 300 (force fetch after 5 minutes).
)", 0, \
        {"26.4", 300, 300, "New setting"}) \
    DECLARE(Bool, fsync_after_insert, false, R"(
Do fsync for every inserted part, so the data is durable when the `INSERT` query
is acknowledged. Decreases performance of inserts, especially with wide parts.
See also `group_fsync_before_insert_finish`.
)", 0) \
    DECLARE(BoolAuto, group_fsync_before_insert_finish, Field("auto"), R"(
Takes effect with `fsync_after_insert`, if the table is stored on local disks.
An `INSERT` writing many parts does not wait for the fsync after every part: the parts
are committed right after they are written, and the files of all the parts are fsynced
together before the `INSERT` finishes (the parts committed more than 30 seconds ago are
fsynced earlier). In the meantime, the OS writes the data back in the background.
The parts can become visible to queries before they are durable, but the `INSERT`
is acknowledged only after that.

If disabled, every part is fsynced right after it is written, before it is committed.

The default value `auto` enables it only for non-replicated tables. For replicated tables,
another replica can deduplicate an `INSERT` against a part that is committed but not yet
fsynced on this replica, and acknowledge it before the data is durable.
)", 0, \
        {"26.11", false, "auto", "New setting"}) \
    DECLARE(Bool, fsync_part_directory, false, R"(
Do fsync for part directory after all part operations (writes, renames, etc.).
)", 0) \
    DECLARE(UInt64, non_replicated_deduplication_window, 0, R"(
The number of the most recently inserted blocks in the non-replicated
[MergeTree](/reference/engines/table-engines/mergetree-family/mergetree) table
for which hash sums are stored to check for duplicates.

Possible values:
- Any positive integer.
- `0` (disable deduplication).

A deduplication mechanism is used, similar to replicated tables (see
[replicated_deduplication_window](#replicated_deduplication_window) setting): the deduplication
hash sum covers the whole inserted block. The hash sums are written to
a local file on a disk rather than to ClickHouse Keeper.
)", 0) \
    DECLARE(UInt64, max_parts_to_merge_at_once, 100, R"(
Max amount of parts which can be merged at once (0 - disabled). Doesn't affect
OPTIMIZE FINAL query.

Also lowered automatically when merging that many parts of this table would not fit in memory, see
`merge_memory_estimate_per_source_part_column`.
)", 0) \
    DECLARE(UInt64, merge_memory_estimate_per_source_part_column, 4096, R"(
Estimated memory, in bytes, that a merge needs per (source part, column) regardless of how much data the
parts hold, used to lower `max_parts_to_merge_at_once` so that this estimated fixed cost of one merge takes
at most a sixteenth of the server's memory limit (`max_server_memory_usage`). It is not a bound on the peak
memory of a merge: the memory for the rows being read and written comes on top of it, and a merge is never
narrowed below two parts, even when the estimated fixed cost of two parts is above that share.

A merge keeps one block from every source part alive at the same time, and every column of every one of
those blocks costs at least a minimum allocation even when the block holds a handful of rows. For a table
with thousands of columns - `system.metric_log` has over two thousand - merging the default 100 parts at
once takes hundreds of megabytes before a single row is read. On a server with little memory the merge
then fails with `MEMORY_LIMIT_EXCEEDED`, its source parts stay where they were, and the next selection
round picks the same parts again, so the table stops compacting altogether.

The estimate counts every physical column of the table (or of its widest projection), as if the merge
holds all of them at once. A vertical merge (see `enable_vertical_merge_algorithm`) holds only the key
columns, so it is narrowed more than it needs to be. The estimate applies to the regular merges selected
by the `Simple`, `StochasticSimple` and `Trivial` merge selectors, not to the merges that apply TTL, and
not to `OPTIMIZE ... FINAL`. A partition with more parts than the lowered limit is not merged entirely by
`min_age_to_force_merge_on_partition_only`; its parts are merged by the regular merges instead.

Set to `0` to disable this and select merges by `max_parts_to_merge_at_once` alone.
)", 0, \
        {"26.12", 0, 4096, "New setting. Lowers `max_parts_to_merge_at_once` when merging that many parts of a very wide table would not fit in memory, so that such merges stop failing with `MEMORY_LIMIT_EXCEEDED` on small servers. The previous value disables the estimate, preserving pre-26.12 behavior."}) \
    DECLARE(Bool, materialize_statistics_on_merge, true, R"(When enabled, merges will build and store statistics for new parts.
    Otherwise they can be created/stored by explicit [MATERIALIZE STATISTICS](/reference/statements/alter/statistics)
    or [during INSERTs](/reference/settings/session-settings/materialize-statistics-on-insert#materialize_statistics_on_insert).

Mutations do not use this setting. A mutation that rewrites a column, such as `ALTER TABLE ... UPDATE`, builds statistics
for it, and one that rewrites a whole part, such as `ALTER TABLE ... DELETE` or a mutation of a compact part, builds
statistics for all columns.

See also [exclude_materialize_statistics_on_merge](#exclude_materialize_statistics_on_merge) for more fine-grained control.
)", 0, \
        {"26.1", true, true, "New setting"}) \
    DECLARE(String, exclude_materialize_statistics_on_merge, "", R"(
Excludes the listed columns from having their statistics built and stored during merges.

The setting applies to explicitly declared statistics (`STATISTICS` clause) and implicitly created statistics (via setting
[auto_statistics_types](#auto_statistics_types)).

The value is a comma-separated list of column names. Spaces around the commas are optional: `'a,b'` and `'a, b'` are the same list.
Write a column name containing a dot, comma, space, or other special character in backquotes or as a string literal.
Unknown column names are ignored. The list is parsed only when the merge builds statistics.

Example:

```sql
CREATE TABLE tab
(
    a UInt64,
    b UInt64,
    c String
)
ENGINE = MergeTree ORDER BY a
SETTINGS auto_statistics_types = 'basic', exclude_materialize_statistics_on_merge = 'b';

INSERT INTO tab SELECT number, number, toString(number) FROM numbers(100); -- setting has no effect on INSERTs

-- statistics for column `b` will be excluded from update during background or explicit merge via OPTIMIZE TABLE FINAL

-- can exclude multiple columns by providing a list
ALTER TABLE tab MODIFY SETTING exclude_materialize_statistics_on_merge = 'b, c';

-- default setting, no columns excluded from being updated during merge
ALTER TABLE tab MODIFY SETTING exclude_materialize_statistics_on_merge = '';
```
)", 0, \
        {"27.1", "", "", "New setting. Excludes provided columns from statistics materialization during merges"}) \
    DECLARE(Bool, serialize_statistics_bounds_with_column_type, false, R"(
When enabled, the minimum and maximum of `minmax` and `basic` statistics are written with the serialization
of the column type, in statistics file format `V5`, instead of the generic `Field` encoding of `V4`.
Older versions cannot read the statistics files of `V5`, so do not enable it before all replicas are upgraded:
the statistics of the parts written with it have to be rematerialized after a downgrade.
)", 0, \
        {"26.12", false, false, "New setting"}) \
    DECLARE(Bool, materialize_skip_indexes_on_merge, true, R"(
When enabled, merges build and store skip indices for new parts.
Otherwise they can be created/stored by explicit [MATERIALIZE INDEX](/reference/statements/alter/skipping-index#materialize-index)
or [during INSERTs](/reference/settings/session-settings/materialize#materialize_skip_indexes_on_insert).

See also [exclude_materialize_skip_indexes_on_merge](#exclude_materialize_skip_indexes_on_merge) for more fine-grained control.
)", 0, \
        {"25.1", true, true, "New setting"}) \
    DECLARE(String, exclude_materialize_skip_indexes_on_merge, "", R"(
Excludes provided comma delimited list of skip indexes from being built and stored during merges. Has no effect if
[materialize_skip_indexes_on_merge](#materialize_skip_indexes_on_merge) is false.

The excluded skip indexes will still be built and stored by an explicit
[MATERIALIZE INDEX](/reference/statements/alter/skipping-index#materialize-index) query or during INSERTs depending on
the [materialize_skip_indexes_on_insert](/reference/settings/session-settings/materialize#materialize_skip_indexes_on_insert)
session setting.

Example:

```sql
CREATE TABLE tab
(
    a UInt64,
    b UInt64,
    INDEX idx_a a TYPE minmax,
    INDEX idx_b b TYPE set(3)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS exclude_materialize_skip_indexes_on_merge = 'idx_a';

INSERT INTO tab SELECT number, number / 50 FROM numbers(100); -- setting has no effect on INSERTs

-- idx_a will be excluded from update during background or explicit merge via OPTIMIZE TABLE FINAL

-- can exclude multiple indexes by providing a list
ALTER TABLE tab MODIFY SETTING exclude_materialize_skip_indexes_on_merge = 'idx_a, idx_b';

-- default setting, no indexes excluded from being updated during merge
ALTER TABLE tab MODIFY SETTING exclude_materialize_skip_indexes_on_merge = '';
```
)", 0, \
        {"25.10", "", "", "New setting."}) \
    DECLARE(Bool, merge_text_indexes_and_projections_on_delete_only_merges, true, R"(
When enabled, merges that can only delete source rows (e.g. merges in `ReplacingMergeTree` and `CollapsingMergeTree`,
merges applying lightweight deletes or `TTL ... DELETE`) merge text indexes and projections with the `_part_offset` column
instead of rebuilding them for the resulting part. A text index of a column is still built for the resulting part
when a vertical merge keeps at most a tenth of the source rows.
)", 0, \
        {"26.12", false, true, "New setting to merge text indexes and projections with the `_part_offset` column instead of rebuilding them in merges that can only delete rows"}) \
    DECLARE(NonZeroUInt64, text_index_dictionary_block_size, 8192, R"(
Default dictionary block size for text indexes.
Can be overridden by explicit `dictionary_block_size` index argument.
)", 0, \
        {"26.11", 512, 8192, "Increase the default dictionary block size of text indexes"}, \
        {"26.6", 512, 512, "New setting"}) \
    DECLARE(Bool, text_index_dictionary_block_frontcoding_compression, true, R"(
Default front-coding compression for text index dictionary blocks.
Can be overridden by explicit `dictionary_block_frontcoding_compression` index argument.
)", 0, \
        {"26.6", true, true, "New setting"}) \
    DECLARE(NonZeroUInt64, text_index_posting_list_block_size, 1048576, R"(
Default posting list block size for text indexes (rows).
Can be overridden by explicit `posting_list_block_size` index argument.
)", 0, \
        {"26.6", 1048576, 1048576, "New setting"}) \
    DECLARE(NonZeroUInt64, text_index_max_processed_tokens_before_flush, 100000000, R"(
Maximum number of processed tokens accumulated by a text index builder before flushing a temporary segment.
)", 0, \
        {"26.8", 100000000, 100000000, "New setting"}) \
    DECLARE(NonZeroUInt64, text_index_max_memory_usage_before_flush, "1Gi", R"(
Maximum estimated memory retained by a text index builder before flushing a temporary segment.
)", 0, \
        {"26.8", std::numeric_limits<UInt64>::max(), 1073741824, "New setting. The previous value disables memory-based flushing to preserve pre-26.8 behavior"}) \
    DECLARE(TextIndexPostingListCodec, text_index_posting_list_codec, TextIndexPostingListCodec::PFor, R"(
Default posting list codec for text indexes. One of `none`, `bitpacking`, `pfor`.
Can be overridden by explicit `posting_list_codec` index argument.
A text index with `support_phrase_search = 1` cannot use `none`, because phrase search needs a posting list codec.
)", 0, \
        {"26.11", "none", "pfor", "Use the `pfor` posting list codec for text indexes by default"}, \
        {"26.6", "none", "none", "New setting"}) \
    DECLARE_WITH_ALIAS(Bool, enable_text_index_phrase_search, true, R"(
Allow creating text indexes with the `support_phrase_search` argument,
which stores token positions to support exact phrase matching.
)", BETA, allow_experimental_text_index_phrase_search, \
        {"26.12", false, true, "Make phrase search Beta and enable it by default. Added an alias for setting `allow_experimental_text_index_phrase_search`."}, \
        {"26.7", false, false, "New setting"}) \
    DECLARE(Bool, allow_experimental_text_index_scoring, false, R"(
Allow creating text indexes with the experimental `scoring` argument
which stores the per-row weights of the tokens (term frequencies) and document lengths to support BM25 relevance scoring.
)", EXPERIMENTAL, \
        {"27.1", false, false, "New setting to gate the experimental `scoring` text index argument that stores BM25 scoring data in the `v3_with_scoring` text index format."}) \
    DECLARE(MergeTreeTextIndexSerializationVersion, text_index_serialization_version, MergeTreeTextIndexSerializationVersion::V2_WithPositions, R"(
The preferred on-disk serialization format version for writing text indexes.

The setting is a preference rather than a hard constraint: if the configured version cannot
represent an index, a newer version that can represent it is chosen automatically, and
writing a text index never fails because of this setting.

During a rolling upgrade, pin the format with the profile-level `compatibility` setting on
the already upgraded servers, so that they keep writing the format that older servers can still read.

Possible values:

- `v0_initial` — The original format. Does not persist the posting list codec type.
- `v1_with_codec` — Persists the posting list codec type in the text index header.
- `v2_with_positions` — Persists token positions for indexes with `support_phrase_search`.
- `v3_with_scoring` — Persists the per-row weights of the tokens (term frequencies) and document lengths for indexes with `scoring = 'bm25'`.
)", 0, \
        {"26.8", "v1_with_codec", "v2_with_positions", "Allow the 'v2_with_positions' text index format that persists token positions for phrase search. Reverts to 'v1_with_codec' under older compatibility so that newer servers keep writing the format that older servers can read during a rolling upgrade."}, \
        {"26.6", "v0_initial", "v1_with_codec", "New setting. Controls the on-disk format version of text indexes. Reverts to 'v0_initial' under older compatibility so that newer servers keep writing the previous format that older servers can read during a rolling upgrade."}) \
    DECLARE(UInt64, merge_selecting_sleep_ms, 5000, R"(
Minimum time to wait before trying to select parts to merge again after no
parts were selected. A lower setting will trigger selecting tasks in
background_schedule_pool frequently which result in large amount of requests
to zookeeper in large-scale clusters
)", 0) \
    DECLARE(UInt64, max_merge_selecting_sleep_ms, 60000, R"(
Maximum time to wait before trying to select parts to merge again after no
parts were selected. A lower setting will trigger selecting tasks in
background_schedule_pool frequently which result in large amount of
requests to zookeeper in large-scale clusters
)", 0) \
    DECLARE(Float, merge_selecting_sleep_slowdown_factor, 1.2f, R"(
The sleep time for merge selecting task is multiplied by this factor when
there's nothing to merge and divided when a merge was assigned
)", 0) \
    DECLARE(UInt64, delay_merges_after_startup_seconds, 60, R"(
Background merges of a table that the server loads at startup do not start
until this many seconds after the table starts up, so that the first queries
after a restart do not compete with them. The first `INSERT`, `OPTIMIZE`,
mutation or lightweight update of the table on this server ends the delay. A
replica of a `ReplicatedMergeTree` table postpones the merges of its
replication queue, also those it would fetch as a merged part, so
`SYSTEM SYNC REPLICA` and mutations started on another replica can wait on it
until the delay ends. Tables created by `CREATE TABLE`, attached by
`ATTACH TABLE` or restored by `UNDROP TABLE` are not delayed. Merges are not
delayed while a partition has at least `parts_to_delay_insert` active parts.
0 disables the delay.
)", 0, \
        {"26.12", 0, 60, "New setting to delay background merges after the server startup"}) \
    DECLARE(UInt64, merge_tree_clear_old_temporary_directories_interval_seconds, 60, R"(
Sets the interval in seconds for ClickHouse to execute the cleanup of old
temporary directories.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, merge_tree_clear_old_parts_interval_seconds, 1, R"(
Sets the interval in seconds for ClickHouse to execute the cleanup of old
parts, WALs, and mutations.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, min_age_to_force_merge_seconds, 0, R"(
Merge parts if every part in the range is older than the value of
`min_age_to_force_merge_seconds`.

Possible values:
- Positive integer.
)", 0) \
    DECLARE(Bool, min_age_to_force_merge_on_partition_only, false, R"(
Whether `min_age_to_force_merge_seconds` should be applied only on the entire
partition and not on subset.

Possible values:
- true, false
)", false) \
    DECLARE(UInt64, min_partition_age_to_force_merge_seconds, 0, R"(
Merge parts in a partition if every part in it is older than this value, i.e.
the partition no longer receives inserts. Unlike
`min_age_to_force_merge_seconds` with `min_age_to_force_merge_on_partition_only`,
the partition does not have to fit into a single merge: each merge still
respects `max_bytes_to_merge_at_max_space_in_pool`. Works for Simple and
StochasticSimple merge selectors.

The age compared here is the age of the youngest part in the partition
(`now - modification_time`, minimised over its parts), so the rule arms only
once every part has aged past this value. Any new part resets it: an insert, a
mutation, and also each merge this setting itself assigns, because the merged
part is new. Forcing therefore disarms as soon as a forced merge lands and
re-arms only after this value elapses again with no new parts, so a partition
that needs several merges is compacted over successive rounds spaced by this
interval rather than in one continuous pass.

Forcing works exactly like `min_age_to_force_merge_seconds`: it waives the
size-ratio requirement that normally keeps an unbalanced merge from being
assigned, and it also waives the `min_parts_to_merge_at_once` floor, so a
forced merge can cover fewer parts than that floor asks for. No other
heuristic is turned off: `merge_selector_window_size` still bounds which parts
are examined, and `merge_selector_enable_heuristic_to_remove_small_parts_at_right`
still trims a trailing small part from a selected range of three parts or more.
Either of those that a workload needs off must be turned off explicitly through
its own setting.

Under the Simple and StochasticSimple merge selectors, cannot be combined with
`min_age_to_force_merge_seconds` together with
`min_age_to_force_merge_on_partition_only`. That pair merges a whole partition
at once, and only such a merge is marked final, which is what lets a
`ReplacingMergeTree` run `CLEANUP`; forcing regular merges by partition age
would pre-empt it. Use the pair for partitions that fit into a single merge and
this setting for the ones that do not. Other selectors ignore this setting, so
the combination is accepted with them.

Possible values:
- Positive integer.
)", 0, \
        {"26.9", 0, 0, "New setting to force merging of parts in partitions that no longer receive inserts"}) \
    DECLARE(Bool, enable_max_bytes_limit_for_min_age_to_force_merge, true, R"(
If settings `min_age_to_force_merge_seconds` and
`min_age_to_force_merge_on_partition_only` should respect setting
`max_bytes_to_merge_at_max_space_in_pool`.

Possible values:
- `true`
- `false`
)", false, \
        {"26.2", false, true, "Limit part sizes even with min_age_to_force_merge_seconds by default"}, \
        {"25.1", false, false, "New setting"}) \
    DECLARE(UInt64, number_of_free_entries_in_pool_to_execute_optimize_entire_partition, 25, R"(
When there is less than specified number of free entries in pool, do not
execute optimizing entire partition in the background (this task generated
when set `min_age_to_force_merge_seconds` and enable
`min_age_to_force_merge_on_partition_only`). This is to leave free threads
for regular merges and avoid "Too many parts".

Possible values:
- Positive integer.

The value of the `number_of_free_entries_in_pool_to_execute_optimize_entire_partition`
setting must not exceed the product of [`background_pool_size`](/reference/settings/server-settings/settings/background#background_pool_size)
and [`background_merges_mutations_concurrency_ratio`](/reference/settings/server-settings/settings/background-merges#background_merges_mutations_concurrency_ratio).
Otherwise, ClickHouse throws an exception.
)", 0) \
    DECLARE(Bool, remove_rolled_back_parts_immediately, 1, R"(
Setting for an incomplete experimental feature.
)", EXPERIMENTAL) \
    DECLARE(UInt64, replicated_max_mutations_in_one_entry, 10000, R"(
Max number of mutation commands that can be merged together and executed in
one MUTATE_PART entry (0 means unlimited)
)", 0) \
    DECLARE(UInt64, number_of_mutations_to_delay, 500, R"(If table has at least
    that many unfinished mutations, artificially slow down mutations of table.
    Disabled if set to 0
)", 0) \
    DECLARE(UInt64, number_of_mutations_to_throw, 1000, R"(
If table has at least that many unfinished mutations, throw 'Too many mutations'
exception. Disabled if set to 0
)", 0) \
    DECLARE(UInt64, min_delay_to_mutate_ms, 10, R"(
Min delay of mutating MergeTree table in milliseconds, if there are a lot of
unfinished mutations
)", 0) \
    DECLARE(UInt64, max_delay_to_mutate_ms, 1000, R"(
Max delay of mutating MergeTree table in milliseconds, if there are a lot of
unfinished mutations
)", 0) \
    DECLARE(Bool, exclude_deleted_rows_for_part_size_in_merge, false, R"(
If enabled, estimated actual size of data parts (i.e., excluding those rows
that have been deleted through `DELETE FROM`) will be used when selecting
parts to merge. Note that this behavior is only triggered for data parts
affected by `DELETE FROM` executed after this setting is enabled.

Possible values:
- `true`
- `false`

**See Also**
- [load_existing_rows_count_for_old_parts](#load_existing_rows_count_for_old_parts)
  setting
)", 0) \
    DECLARE(String, merge_workload, "", R"(
Used to regulate how resources are utilized and shared between merges and
other workloads. Specified value is used as `workload` setting value for
background merges of this table. If not specified (empty string), then
server setting `merge_workload` is used instead.

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(String, mutation_workload, "", R"(
Used to regulate how resources are utilized and shared between mutations and
other workloads. Specified value is used as `workload` setting value for
background mutations of this table. If not specified (empty string), then
server setting `mutation_workload` is used instead.

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Milliseconds, background_task_preferred_step_execution_time_ms, 50, R"(
Target time to execution of one step of merge or mutation. Can be exceeded if
one step takes longer time
)", 0) \
    DECLARE(Bool, merge_use_batch_sorting_queue, false, R"(
Use the batch sorting queue to reduce per-row queue overhead when merging sorted streams.

Applies only to the merges in `Ordinary` merge mode: the merges of plain `MergeTree` parts, including
the merges that drop or rewrite rows (lightweight deletes, TTL deletes, patch parts of lightweight
updates and `OPTIMIZE ... DEDUPLICATE`), and the merges of normal projection parts. The merge
algorithms of engines with merge-time semantics, such as `ReplacingMergeTree`, `CollapsingMergeTree`,
`SummingMergeTree`, `AggregatingMergeTree`, `CoalescingMergeTree`, `GraphiteMergeTree` and
`VersionedCollapsingMergeTree`, and of aggregate projection parts choose their own sorting queue, so
this setting has no effect on them.
)", 0, \
        {"26.8", false, false, "New setting to use the batch sorting queue for ordinary `MergeTree` merges."}) \
    DECLARE(Bool, enforce_index_structure_match_on_partition_manipulation, false, R"(
If this setting is enabled for destination table of a partition manipulation
query (`ATTACH/MOVE/REPLACE PARTITION`), the indices and projections must be
identical between the source and destination tables. Otherwise, the destination
table can have a superset of the source table's indices and projections.
)", 0, \
        {"24.12", true, false, "New setting"}) \
    DECLARE(MergeSelectorAlgorithm, merge_selector_algorithm, MergeSelectorAlgorithm::SIMPLE, R"(
The algorithm to select parts for merges assignment
)", EXPERIMENTAL) \
    DECLARE(UInt64, merge_selector_heuristic_to_lower_max_parts_to_merge_at_once_exponent, 5, R"(
Controls the exponent value used in formulae building lowering curve. Lowering exponent will
lower merge widths which will trigger increase in write amplification. The reverse is also true.
)", EXPERIMENTAL, \
        {"25.12", 5, 5, "New setting"}) \
    DECLARE(Bool, merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once, true, R"(
Enable heuristic for simple merge selector which will lower maximum limit for merge choice.
By doing so number of concurrent merges will increase which can help with TOO_MANY_PARTS
errors but at the same time this will increase the write amplification.
)", 0, \
        {"26.7", false, true, "Enable by default"}, \
        {"25.12", false, false, "New setting"}) \
    DECLARE(Bool, merge_selector_enable_heuristic_to_remove_small_parts_at_right, true, R"(
Enable heuristic for selecting parts for merge which removes parts from right
side of range, if their size is less than specified ratio (0.01) of sum_size.
Works for Simple and StochasticSimple merge selectors
)", 0) \
    DECLARE(UInt64, merge_selector_min_age_to_disable_right_tail_heuristic, 0, R"(
If greater than zero and `merge_selector_enable_heuristic_to_remove_small_parts_at_right` is enabled,
disables that heuristic for ranges where every part is at least this many seconds old. `0` disables this check.
Works for Simple and StochasticSimple merge selectors.
)", 0, \
        {"26.10", 0, 0, "New setting"}) \
    DECLARE(Float, merge_selector_base, 5.0, R"(Affects write amplification of
    assigned merges (expert level setting, don't change if you don't understand
    what it is doing). Works for Simple and StochasticSimple merge selectors
)", 0) \
    DECLARE(UInt64, min_parts_to_merge_at_once, 0, R"(
Minimal amount of data parts which merge selector can pick to merge at once
(expert level setting, don't change if you don't understand what it is doing).
0 - disabled. Works for Simple and StochasticSimple merge selectors.
)", 0) \
    DECLARE(UInt64, merge_selector_small_parts_threshold, 10 * 1024 * 1024, R"(
Size threshold in bytes: a merge range is considered "all small parts" when every part
is below this size. Used together with `merge_selector_small_parts_min_count`.
Works for Simple and StochasticSimple merge selectors, and only for background merge
selection: aggressive selection (`OPTIMIZE` without `FINAL`) ignores the `small_parts_*`
settings.
)", 0, \
        {"26.10", 10 * 1024 * 1024, 10 * 1024 * 1024, "Size threshold for the small-parts batching heuristic in merge selector"}) \
    DECLARE(UInt64, merge_selector_small_parts_min_count, 0, R"(
When all parts in a merge range are small (below `merge_selector_small_parts_threshold`)
and fresh (below `merge_selector_small_parts_max_age`), require at least this many parts
to allow the merge. Reduces the number of merge operations under rapid small-part insertion.
0 means disabled. Works for Simple and StochasticSimple merge selectors.

The gate applies to background merge selection only. Aggressive selection - `OPTIMIZE`
without `FINAL` - is an explicit user request that ignores part novelty, so it ignores this
setting and merges small fresh parts regardless of their count.

The selector never considers merge candidates wider than `max_parts_to_merge_at_once`, nor
candidates reaching further back than `merge_selector_window_size` parts, so configuring
either of them below this minimum is a contradictory configuration: small fresh parts then
merge only after `merge_selector_small_parts_max_age` (or earlier, once force merge applies by
`min_age_to_force_merge_seconds` or `min_partition_age_to_force_merge_seconds`). Keep both at
or above this minimum.
(If the built-in fullness heuristic temporarily lowers its effective cap below this minimum,
the selector still considers the first all-small, all-fresh candidate of this width. Stale or
large candidates, and candidates that already qualify for force merge by
`min_age_to_force_merge_seconds` or `min_partition_age_to_force_merge_seconds`, retain the
lowered cap.)
)", 0, \
        {"26.10", 0, 0, "Minimum part count to allow merging small fresh parts (0 = disabled)"}) \
    DECLARE(UInt64, merge_selector_small_parts_max_age, 600, R"(
Age limit in seconds for the small-parts restriction: as soon as any part in a range
exceeds this age, the restriction from `merge_selector_small_parts_min_count` is lifted,
so backlogs of stale small parts can still merge even if the range is shorter than
`merge_selector_small_parts_min_count`. Works for Simple and StochasticSimple merge selectors,
and only for background merge selection: aggressive selection (`OPTIMIZE` without `FINAL`)
ignores the `small_parts_*` settings.
)", 0, \
        {"26.10", 600, 600, "Age limit for the small-parts merge restriction"}) \
    DECLARE(Bool, apply_patches_on_merge, true, R"(
If true patch parts are applied on merges
)", 0, \
        {"25.5", true, true, "New setting"}) \
    DECLARE(MergeTreePatchPartsVersion, patch_parts_version, "v2", R"(
On-disk serialization version for patch parts produced by lightweight UPDATE queries.

Possible values:
- `v1` - legacy format: patch parts contain `_part, _part_offset` system columns and are sorted by
`(_part, _part_offset)`. In the worst case, memory usage during apply is bounded by the size of the whole patch part.
- `v2` - patch parts carry the main table's sort-key columns and are sorted by
`(sorting_key_columns..., _block_number, _block_offset)`. Memory usage during apply is bounded by the largest equal-sort-key run.

Old-format patches on disk remain readable regardless of this setting.
)", 0, \
        {"26.8", "v1", "v2", "New setting to control the on-disk serialization version of patch parts produced by lightweight updates. Older compatibility modes keep writing v1 patches, which all replicas in a mixed-version cluster can read."}) \
    \
    DECLARE(UInt64, max_uncompressed_bytes_in_patches, 30ULL * 1024 * 1024 * 1024, R"(
The maximum uncompressed size of data in all patch parts in bytes.
If amount of data in all patch parts exceeds this value, lightweight updates will be rejected.
0 - unlimited.
)", 0, \
        {"25.8", 0, 30ULL * 1024 * 1024 * 1024, "New setting"}) \
    DECLARE(Bool, compress_per_column_in_compact_parts, true, R"(
Controls the physical layout of Compact parts. If true (default), each column in a granule
starts a new compressed block, allowing ClickHouse to skip reading unnecessary columns
from disk. If false, all columns within a granule are packed into the same compressed block,
improving compression ratio but requiring more data to be decompressed during reads.
This is beneficial for workloads that always read all columns (e.g. projections).
)", 0, \
        {"26.4", true, true, "New setting"}) \
    DECLARE(Bool, compress_per_substream_in_compact_parts, true, R"(
Controls the physical layout of Compact parts. If true (default), a column substream in a granule starts
a new compressed block once the current block reached `min_compress_block_size`, so reading a single
subcolumn (e.g. an `Array` size, a `Tuple` element, or a JSON path) decompresses only that substream,
while small substreams still share a block. If false, all substreams of a column in a granule are packed
into the same compressed block, improving compression ratio but requiring more data to be decompressed
when reading a subcolumn. Has an effect only when `write_marks_for_substreams_in_compact_parts` and
`compress_per_column_in_compact_parts` are enabled.
)", 0, \
        {"26.12", false, true, "New setting: start a new compressed block at column substream boundaries in Compact parts for faster subcolumn reads"}) \
    /** Inserts settings. */ \
    DECLARE(UInt64, parts_to_delay_insert, 1000, R"(
If the number of active parts in a single partition exceeds the
`parts_to_delay_insert` value, an `INSERT` is artificially slowed down.

Possible values:
- Any positive integer.

ClickHouse artificially executes `INSERT` longer (adds 'sleep') so that the
background merge process can merge parts faster than they are added.
)", 0) \
    DECLARE(UInt64, inactive_parts_to_delay_insert, 0, R"(
If the number of inactive parts in a single partition in the table exceeds
the `inactive_parts_to_delay_insert` value, an `INSERT` is artificially
slowed down.

<Tip>
It is useful when a server fails to clean up parts quickly enough.
</Tip>

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, parts_to_throw_insert, 3000, R"(
If the number of active parts in a single partition exceeds the
`parts_to_throw_insert` value, `INSERT` is interrupted with the `Too many
parts (N). Merges are processing significantly slower than inserts`
exception.

Possible values:
- Any positive integer.

To achieve maximum performance of `SELECT` queries, it is necessary to
minimize the number of parts processed, see [Merge Tree](/resources/develop-contribute/introduction/architecture#merge-tree).

Prior to version 23.6 this setting was set to 300. You can set a higher
different value, it will reduce the probability of the `Too many parts`
error, but at the same time `SELECT` performance might degrade. Also in case
of a merge issue (for example, due to insufficient disk space) you will
notice it later than you would with the original 300.

)", 0) \
    DECLARE(UInt64, dead_blobs_to_throw_insert, 1000000, R"(
If the number of blobs pending removal in the dead blobs queues of the table's disks is more than the
`dead_blobs_to_throw_insert` value, `INSERT` is interrupted with the following error:

> "Too many dead blobs in queue (N) on disks of table. Blobs cleanup is processing significantly
  slower than inserts"

The dead blobs queue belongs to the disk and is shared by all tables on it (including blobs of already
dropped tables), so size the threshold for the whole disk rather than a single table.

Possible values:
- Any positive integer.
- 0 — disabled.
)", 0, \
        {"26.7", 0, 1000000, "New setting to reject inserts when the dead blobs queues of the table's disks accumulate too many blobs pending removal."}) \
    DECLARE(UInt64, dead_blobs_to_delay_insert, 100000, R"(
If the number of blobs pending removal in the dead blobs queues of the table's disks exceeds the
`dead_blobs_to_delay_insert` value, an `INSERT` is artificially slowed down (up to `max_delay_to_insert`).

The dead blobs queue belongs to the disk and is shared by all tables on it (including blobs of already
dropped tables), so size the threshold for the whole disk rather than a single table.

<Tip>
It is useful when a server fails to clean up blobs quickly enough.
</Tip>

Possible values:
- Any positive integer.
- 0 — disabled.
)", 0, \
        {"26.7", 0, 100000, "New setting to artificially slow down inserts when the dead blobs queues of the table's disks accumulate too many blobs pending removal."}) \
    DECLARE(UInt64, inactive_parts_to_throw_insert, 0, R"(
If the number of inactive parts in a single partition more than the
`inactive_parts_to_throw_insert` value, `INSERT` is interrupted with the
following error:

> "Too many inactive parts (N). Parts cleaning are processing significantly
  slower than inserts" exception."

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, max_avg_part_size_for_too_many_parts, 1ULL * 1024 * 1024 * 1024, R"(
The 'too many parts' check according to 'parts_to_delay_insert' and
'parts_to_throw_insert' will be active only if the average part size (in the
relevant partition) is not larger than the specified threshold. If it is
larger than the specified threshold, the INSERTs will be neither delayed or
rejected. This allows to have hundreds of terabytes in a single table on a
single server if the parts are successfully merged to larger parts. This
does not affect the thresholds on inactive parts or total parts.
)", 0) \
    DECLARE(UInt64, max_delay_to_insert, 1, R"(
The value in seconds, which is used to calculate the `INSERT` delay, if the
number of active parts in a single partition exceeds the
[parts_to_delay_insert](#parts_to_delay_insert) value.

Possible values:
- Any positive integer.

The delay (in milliseconds) for `INSERT` is calculated by the formula:

```code
max_k = parts_to_throw_insert - parts_to_delay_insert
k = 1 + parts_count_in_partition - parts_to_delay_insert
delay_milliseconds = pow(max_delay_to_insert * 1000, k / max_k)
```
For example, if a partition has 299 active parts and parts_to_throw_insert
= 300, parts_to_delay_insert = 150, max_delay_to_insert = 1, `INSERT` is
delayed for `pow( 1 * 1000, (1 + 299 - 150) / (300 - 150) ) = 1000`
milliseconds.

Starting from version 23.1 formula has been changed to:

```code
allowed_parts_over_threshold = parts_to_throw_insert - parts_to_delay_insert
parts_over_threshold = parts_count_in_partition - parts_to_delay_insert + 1
delay_milliseconds = max(min_delay_to_insert_ms, (max_delay_to_insert * 1000)
* parts_over_threshold / allowed_parts_over_threshold)
```

For example, if a partition has 224 active parts and parts_to_throw_insert
= 300, parts_to_delay_insert = 150, max_delay_to_insert = 1,
min_delay_to_insert_ms = 10, `INSERT` is delayed for `max( 10, 1 * 1000 *
(224 - 150 + 1) / (300 - 150) ) = 500` milliseconds.
)", 0) \
    DECLARE(UInt64, min_delay_to_insert_ms, 10, R"(
Min delay of inserting data into MergeTree table in milliseconds, if there
are a lot of unmerged parts in single partition.
)", 0) \
    DECLARE(UInt64, max_parts_in_total, 100000, R"(
If the total number of active parts in all partitions of a table exceeds the
`max_parts_in_total` value `INSERT` is interrupted with the `Too many parts
(N)` exception.

Possible values:
- Any positive integer.

A large number of parts in a table reduces performance of ClickHouse queries
and increases ClickHouse boot time. Most often this is a consequence of an
incorrect design (mistakes when choosing a partitioning strategy - too small
partitions).
)", 0) \
    DECLARE(UInt64, max_table_size_rows, 0, R"(
If the total number of rows in active data parts of the table exceeds this
value, an `INSERT` is interrupted with the `Table size limit exceeded`
exception. The limit is checked at the beginning of `INSERT` and when new
data parts are committed to the working set, including the results of
background merges and mutations (so a mutation that increases the table size
beyond the limit will be retried without finishing). Inserts done by
materialized views are also checked. The limit is not checked on replicated
fetches, which permits a race condition when parallel inserts into multiple
replicas overdraft the limit. Committing empty data parts is always allowed,
so the data can be removed from a table that exceeds the limit, e.g. with
`TRUNCATE` or `ALTER TABLE ... DROP PARTITION`.

Possible values:
- Any positive integer.
- 0 — unlimited.

It is useful for multi-tenant, temporary, and demo services.
)", 0, \
        {"26.9", 0, 0, "New setting to limit the total number of rows in active data parts of the table."}) \
    DECLARE(UInt64, max_table_size_bytes_compressed, 0, R"(
If the total number of compressed bytes (the size on disk) across all active
and inactive data parts of the table exceeds this value, an `INSERT` is
interrupted with the `Table size limit exceeded` exception. Inactive parts
are counted as well because the purpose of this setting is to limit disk
usage. Note that inactive parts are removed in the background (see the
`old_parts_lifetime` setting), so the observed size can decrease over time.
The limit is checked at the beginning of `INSERT` and when new data parts
are committed to the working set, including the results of background merges
and mutations. Inserts done by materialized views are also checked. The
limit is not checked on replicated fetches, which permits a race condition
when parallel inserts into multiple replicas overdraft the limit. Committing
empty data parts is always allowed, so the data can be removed from a table
that exceeds the limit, e.g. with `TRUNCATE` or `ALTER TABLE ... DROP
PARTITION`.

Possible values:
- Any positive integer.
- 0 — unlimited.

It is useful for multi-tenant, temporary, and demo services.
)", 0, \
        {"26.9", 0, 0, "New setting to limit the total number of compressed bytes across all active and inactive data parts of the table."}) \
    DECLARE(UInt64, max_table_size_bytes_uncompressed, 0, R"(
The same as `max_table_size_bytes_compressed`, but the limit is applied to
the total number of uncompressed bytes across all active and inactive data
parts of the table.

Possible values:
- Any positive integer.
- 0 — unlimited.

It is useful for multi-tenant, temporary, and demo services.
)", 0, \
        {"26.9", 0, 0, "New setting to limit the total number of uncompressed bytes across all active and inactive data parts of the table."}) \
    DECLARE(Bool, async_insert, false, R"(
If true, data from INSERT query is stored in queue and later flushed to
table in background.
)", 0) \
    DECLARE(Bool, add_implicit_sign_column_constraint_for_collapsing_engine, true, R"(
If true, inserts into a CollapsingMergeTree or VersionedCollapsingMergeTree table
reject rows whose `sign` column is not `1` or `-1`.
)", 0, \
        {"27.1", false, true, "Reject invalid values of the sign column on insert by default, also with `optimize_on_insert = 0` and for VersionedCollapsingMergeTree. The check fails with `INCORRECT_DATA`, like the insert-time merge, instead of `VIOLATED_CONSTRAINT`."}) \
    DECLARE(Bool, add_implicit_is_deleted_column_constraint_for_replacing_engine, true, R"(
If true, inserts into a ReplacingMergeTree table reject rows whose `is_deleted`
column is not `0` or `1`. A part with another value cannot be merged.
)", 0, \
        {"27.1", false, true, "New setting to reject invalid values of the is_deleted column on insert, also with `optimize_on_insert = 0`."}) \
    DECLARE(Milliseconds, sleep_before_commit_local_part_in_replicated_table_ms, 0, R"(
For testing. Do not change it.
)", 0) \
    DECLARE(Bool, optimize_row_order, false, R"(
Controls if the row order should be optimized during inserts to improve the
compressibility of the newly inserted table part.

Only has an effect for ordinary MergeTree-engine tables. Does nothing for
specialized MergeTree engine tables (e.g. CollapsingMergeTree).

MergeTree tables are (optionally) compressed using [compression codecs](/reference/statements/create/table#column_compression_codec).
Generic compression codecs such as LZ4 and ZSTD achieve maximum compression
rates if the data exposes patterns. Long runs of the same value typically
compress very well.

If this setting is enabled, ClickHouse attempts to store the data in newly
inserted parts in a row order that minimizes the number of equal-value runs
across the columns of the new table part.
In other words, a small number of equal-value runs mean that individual runs
are long and compress well.

Finding the optimal row order is computationally infeasible (NP hard).
Therefore, ClickHouse uses a heuristics to quickly find a row order which
still improves compression rates over the original row order.

<details markdown="1">

<summary>Heuristics for finding a row order</summary>

It is generally possible to shuffle the rows of a table (or table part)
freely as SQL considers the same table (table part) in different row order
equivalent.

This freedom of shuffling rows is restricted when a primary key is defined
for the table. In ClickHouse, a primary key `C1, C2, ..., CN` enforces that
the table rows are sorted by columns `C1`, `C2`, ... `Cn` ([clustered index](https://en.wikipedia.org/wiki/Database_index#Clustered)).
As a result, rows can only be shuffled within "equivalence classes" of row,
i.e. rows which have the same values in their primary key columns.
The intuition is that primary keys with high-cardinality, e.g. primary keys
involving a `DateTime64` timestamp column, lead to many small equivalence
classes. Likewise, tables with a low-cardinality primary key, create few and
large equivalence classes. A table with no primary key represents the extreme
case of a single equivalence class which spans all rows.

The fewer and the larger the equivalence classes are, the higher the degree
of freedom when re-shuffling rows.

The heuristics applied to find the best row order within each equivalence
class is suggested by D. Lemire, O. Kaser in
[Reordering columns for smaller indexes](https://doi.org/10.1016/j.ins.2011.02.002)
and based on sorting the rows within each equivalence class by ascending
cardinality of the non-primary key columns.

It performs three steps:
1. Find all equivalence classes based on the row values in primary key columns.
2. For each equivalence class, calculate (usually estimate) the cardinalities
   of the non-primary-key columns.
3. For each equivalence class, sort the rows in order of ascending
   non-primary-key column cardinality.

</details>

If enabled, insert operations incur additional CPU costs to analyze and
optimize the row order of the new data. INSERTs are expected to take 30-50%
longer depending on the data characteristics.
Compression rates of LZ4 or ZSTD improve on average by 20-40%.

This setting works best for tables with no primary key or a low-cardinality
primary key, i.e. a table with only few distinct primary key values.
High-cardinality primary keys, e.g. involving timestamp columns of type
`DateTime64`, are not expected to benefit from this setting.
)", 0) \
    DECLARE(Bool, use_adaptive_write_buffer_for_dynamic_subcolumns, true, R"(
Allow to use adaptive writer buffers during writing dynamic subcolumns to
reduce memory usage
)", 0) \
    DECLARE(Bool, use_adaptive_write_buffer_for_skip_indexes, true, R"(
Allow to use adaptive write buffers when writing skip index streams to
reduce memory usage
)", 0, \
        {"27.1", false, true, "New setting. Adaptive write buffers for skip index streams"}) \
    DECLARE(Bool, optimize_row_order_if_no_order_by, false, R"(
Controls whether row order optimization (see `optimize_row_order`) is applied
automatically on insert for tables with an empty sorting key, i.e. tables
declared with `ORDER BY ()` or `ORDER BY tuple()`.

Disabled by default. Enable it for tables where improving the compressibility
of newly inserted parts with LZ4 or ZSTD is more important than preserving
insertion order and insert throughput.

As with `optimize_row_order`, inserts incur additional CPU cost to analyze and
optimize the row order of the new data. Disable this setting if preserving the
original insert order of the rows or maximizing insert throughput matters more
than compression.

An explicitly set `optimize_row_order = 0` takes precedence: such a table is
never row-order optimized, regardless of this setting.

As with `optimize_row_order`, the optimization applies to ordinary
`MergeTree`-family tables only, including `ReplicatedMergeTree`. Specialized
engines of the family, e.g. `ReplacingMergeTree`,
`CollapsingMergeTree` or `AggregatingMergeTree`, are never row-order optimized
and keep the order of the inserted rows.
)", 0, \
        {"26.10", false, false, "New setting to enable row order optimization automatically for ordinary MergeTree-family tables without a sorting key."}) \
    DECLARE(UInt64, min_columns_to_activate_adaptive_write_buffer, 500, R"(
Allow to reduce memory usage for tables with lots of columns by using adaptive writer buffers.

Compared against the number of streams a wide part writes, which can greatly exceed its number
of columns: a `Map` with many buckets, or a deeply nested `Array` or `Tuple`, writes many streams
for a single column, and one write buffer is allocated per stream.

Possible values:
- 0 - disabled
- 1 - always enabled
)", 0, \
        {"26.1", 500, 500, "New setting"}) \
    DECLARE(Float, max_memory_ratio_to_activate_adaptive_write_buffer, 1.f / 32, R"(
Also activate adaptive write buffers when the buffers a wide part preallocates would take at least this
fraction of the server's memory limit (`max_server_memory_usage`), regardless of
`min_columns_to_activate_adaptive_write_buffer`.

A wide part preallocates two buffers of `max_compress_block_size` for every stream it writes - the file
buffer and the compressor's block buffer - so a table with many columns reserves hundreds of megabytes
before writing a single byte, and every concurrent merge reserves it again. That is negligible on a large
server but a significant share of the budget on a small one, where it can make an `INSERT` fail with
`MEMORY_LIMIT_EXCEEDED`.

It applies to inserts and to merges and mutations of non-replicated tables. Merges and mutations of replicated
tables ignore it: adaptive write buffers change the offsets stored in the marks, and replicas compare the checksums
of the parts they merge, so the buffers must not depend on the memory limit of a replica.

Set to `0` to disable this trigger and select adaptive write buffers by column count only.
)", 0, \
        {"26.11", 0., 1. / 32, "New setting. Activate adaptive write buffers when the buffers a wide part preallocates would take at least this fraction of the server memory limit, so that a many-column table does not reserve hundreds of megabytes of write buffers on a small server. The previous value disables the trigger, preserving pre-26.11 behavior."}) \
    DECLARE(NonZeroUInt64, adaptive_write_buffer_initial_size, 16 * 1024, R"(
Sets the initial size, in bytes, of each adaptive write buffer used when writing MergeTree data. Buffers grow automatically as needed. Lower values reduce initial memory use, especially for tables with many columns, but may cause more frequent buffer flushes. This is a starting size, not a memory limit.

Adaptive write buffers are only used in wide parts, as controlled by [`min_columns_to_activate_adaptive_write_buffer`](#min_columns_to_activate_adaptive_write_buffer) and [`use_adaptive_write_buffer_for_dynamic_subcolumns`](#use_adaptive_write_buffer_for_dynamic_subcolumns).
)", 0) \
    DECLARE(UInt64, min_free_disk_bytes_to_perform_insert, 0, R"(
The minimum number of bytes that should be free in disk space in order to
insert data. If the number of available free bytes is less than
`min_free_disk_bytes_to_perform_insert` then an exception is thrown and the
insert is not executed. Note that this setting:
- takes into account the `keep_free_space_bytes` setting.
- does not take into account the amount of data that will be written by the
  `INSERT` operation.
- is only checked if a positive (non-zero) number of bytes is specified

Possible values:
- Any positive integer.

<Note>
If both `min_free_disk_bytes_to_perform_insert` and `min_free_disk_ratio_to_perform_insert`
are specified, ClickHouse will count on the value that will allow to perform
inserts on a bigger amount of free memory.
</Note>
)", 0) \
    DECLARE(Float, min_free_disk_ratio_to_perform_insert, 0.0, R"(
The minimum free to total disk space ratio to perform an `INSERT`. Must be a
floating point value between 0 and 1. Note that this setting:
- takes into account the `keep_free_space_bytes` setting.
- does not take into account the amount of data that will be written by the
  `INSERT` operation.
- is only checked if a positive (non-zero) ratio is specified

Possible values:
- Float, 0.0 - 1.0

Note that if both `min_free_disk_ratio_to_perform_insert` and
`min_free_disk_bytes_to_perform_insert` are specified, ClickHouse will count
on the value that will allow to perform inserts on a bigger amount of free
memory.
)", 0) \
    \
    /* Part removal settings. */ \
    DECLARE(UInt64, simultaneous_parts_removal_limit, 0, R"(
If there are a lot of outdated parts cleanup thread will try to delete up to
`simultaneous_parts_removal_limit` parts during one iteration.
`simultaneous_parts_removal_limit` set to `0` means unlimited.
)", 0) \
    DECLARE(UInt64, reduce_blocking_parts_sleep_ms, 5000, R"(
Only available in ClickHouse Cloud. Minimum time to wait before trying to
reduce blocking parts again after no ranges were dropped/replaced. A lower
setting will trigger tasks in background_schedule_pool frequently which
results in large amount of requests to zookeeper in large-scale clusters
)", 0, \
        {"25.1", 5000, 5000, "Cloud sync"}) \
    \
    /** Replication settings. */ \
    DECLARE(UInt64, replicated_deduplication_window, 10000, R"(
The number of most recently inserted blocks for which ClickHouse Keeper stores
hash sums to check for duplicates.

Possible values:
- Any positive integer.
- 0 (disable deduplication)

For [insert deduplication](/reference/engines/table-engines/mergetree-family/replication),
when writing into replicated tables, ClickHouse writes deduplication hash sums into
ClickHouse Keeper. Hash sums are stored only for the most recent
`replicated_deduplication_window` blocks. The oldest hash sums are removed from
ClickHouse Keeper.

The hash sum covers the whole inserted block, so an insert is deduplicated only when its
entire data matches a previous insert (a retry), not per individual part.

A large number for `replicated_deduplication_window` slows down `Inserts` because more
entries need to be compared.
)", 0, \
        {"25.9", 1000, 10000, "increase default value"}) \
    DECLARE(UInt64, replicated_deduplication_window_seconds, 60 * 60 /* one hour */, R"(
The number of seconds after which the hash sums of the inserted blocks are
removed from ClickHouse Keeper.

Possible values:
- Any positive integer.

Similar to [replicated_deduplication_window](#replicated_deduplication_window),
`replicated_deduplication_window_seconds` specifies how long to store hash
sums of blocks for insert deduplication. Hash sums older than
`replicated_deduplication_window_seconds` are removed from ClickHouse Keeper,
even if they are less than ` replicated_deduplication_window`.

The time is relative to the time of the most recent record, not to the wall
time. If it's the only record it will be stored forever.
)", 0, \
        {"25.10", 7 * 24 * 60 * 60, 60*60, "decrease default value"}) \
    DECLARE(UInt64, replicated_deduplication_window_for_async_inserts, 10000, R"(
Legacy setting retained for mixed-version rolling upgrades. New inserts deduplicate with the
unified hash governed by `replicated_deduplication_window`; this setting now only bounds how many
legacy async-insert hashes are kept in the `async_blocks` directory in ClickHouse Keeper, which is
still written by older replicas during a rolling upgrade and cleaned up by the current leader.
A value of `0` retains none of them — the next cleanup pass removes every entry — so keep the
default (or a larger value) to preserve the legacy async deduplication window during the upgrade.
)", 0) \
    DECLARE(UInt64, replicated_deduplication_window_seconds_for_async_inserts, 7 * 24 * 60 * 60 /* one week */, R"(
Legacy setting retained for mixed-version rolling upgrades. Together with
`replicated_deduplication_window_for_async_inserts` it bounds how long legacy async-insert hashes
are kept in the `async_blocks` directory in ClickHouse Keeper (written by older replicas during a
rolling upgrade and cleaned up by the current leader). New inserts use
`replicated_deduplication_window_seconds`.
)", 0) \
    DECLARE(Milliseconds, deduplication_hashes_cache_update_wait_ms, 100, R"(
How long each insert iteration waits for the in-memory `deduplication_hashes` cache to refresh to a
newer version before re-checking it for already-inserted blocks. The cache mirrors the
`deduplication_hashes` directory in ClickHouse Keeper so inserts can detect duplicates without a
Keeper round-trip.
)", 0, \
        {"26.7", 100, 100, "New setting. The properly-named replacement for async_block_ids_cache_update_wait_ms; controls how long an insert waits for the unified deduplication_hashes cache to refresh."}) \
    DECLARE(Milliseconds, async_block_ids_cache_update_wait_ms, 100, R"(
Deprecated alias of `deduplication_hashes_cache_update_wait_ms`, kept for one release for backward
compatibility. It is honored only when `deduplication_hashes_cache_update_wait_ms` is left at its
default; this setting will be removed in a future release.
)", 0) \
    DECLARE(NonZeroUInt64, max_replicated_logs_to_keep, 1000, R"(
How many records may be in the ClickHouse Keeper log if there is inactive
replica. An inactive replica becomes lost when this number exceed.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, min_replicated_logs_to_keep, 10, R"(
Keep about this number of last records in ZooKeeper log, even if they are
obsolete. It doesn't affect work of tables: used only to diagnose ZooKeeper
log before cleaning.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Seconds, prefer_fetch_merged_part_time_threshold, 3600, R"(
If the time passed since a replication log (ClickHouse Keeper or ZooKeeper)
entry creation exceeds this threshold, and the sum of the size of parts is
greater than `prefer_fetch_merged_part_size_threshold`, then prefer fetching
merged part from a replica instead of doing merge locally. This is to speed
up very long merges.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, prefer_fetch_merged_part_size_threshold, 10ULL * 1024 * 1024 * 1024, R"(
If the sum of the size of parts exceeds this threshold and the time since a
replication log entry creation is greater than
`prefer_fetch_merged_part_time_threshold`, then prefer fetching merged part
from a replica instead of doing merge locally. This is to speed up very long
merges.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Seconds, execute_merges_on_single_replica_time_threshold, 0, R"(
When this setting has a value greater than zero, only a single replica starts
the merge immediately, and other replicas wait up to that amount of time to
download the result instead of doing merges locally. If the chosen replica
doesn't finish the merge during that amount of time, fallback to standard
behavior happens.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Seconds, remote_fs_execute_merges_on_single_replica_time_threshold, 3 * 60 * 60, R"(
When this setting has a value greater than zero only a single replica starts
the merge immediately if merged part on shared storage.

<Note>
Zero-copy replication is not ready for production
Zero-copy replication is disabled by default in ClickHouse version 22.8 and
higher.

This feature is not recommended for production use.
</Note>

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Seconds, try_fetch_recompressed_part_timeout, 7200, R"(
Timeout (in seconds) before starting merge with recompression. During this
time ClickHouse tries to fetch recompressed part from replica which assigned
this merge with recompression.

Recompression works slow in most cases, so we don't start merge with
recompression until this timeout and trying to fetch recompressed part from
replica which assigned this merge with recompression.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Bool, always_fetch_merged_part, false, R"(
If true, this replica never merges parts and always downloads merged parts
from other replicas.

Possible values:
- true, false
)", 0) \
    DECLARE(Bool, always_fetch_mutated_part, false, R"(
If true, this replica never executes `MUTATE_PART` replication log entries
(regular mutations such as `ALTER TABLE ... UPDATE/DELETE`) and always
downloads the resulting mutated parts from other replicas.

At least one replica must have this setting disabled; otherwise mutations
cannot finish.

This setting does not affect patch parts created by lightweight updates:
they are still applied locally when parts are merged. Enable
`always_fetch_merged_part` as well to also offload merges (including the
application of patch parts) to other replicas.

Because this replica does not execute mutations, and mutation failure
status is local to each replica, a synchronous wait on this replica
cannot observe mutation failures that happen on the replicas executing
the mutation. Therefore synchronous mutations (`mutations_sync` = 1
or 2) and synchronous `ALTER` queries that mutate data
(`alter_sync` = 1 or 2) are rejected on such a replica with a
`SUPPORT_IS_DISABLED` error instead of a wait that would hang if the
mutation fails. Use `mutations_sync` = 0 (`alter_sync` = 0), or issue
these queries on a replica that executes mutations.

Possible values:
- true, false
)", 0, \
        {"26.8", false, false, "New setting to make a replica fetch mutated parts instead of executing mutations locally"}) \
    DECLARE(UInt64, number_of_partitions_to_consider_for_merge, 10, R"(
Only available in ClickHouse Cloud. Up to top N partitions which we will
consider for merge. Partitions picked in a random weighted way where weight
is amount of data parts which can be merged in this partition.
)", 0, \
        {"25.1", 10, 10, "Cloud sync"}) \
    DECLARE(UInt64, max_suspicious_broken_parts, 100, R"(
If the number of broken parts in a single partition exceeds the
`max_suspicious_broken_parts` value, automatic deletion is denied.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, max_suspicious_broken_parts_bytes, 1ULL * 1024 * 1024 * 1024, R"(
Max size of all broken parts, if more - deny automatic deletion.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(UInt64, shared_merge_tree_max_suspicious_broken_parts, 0, R"(
Max broken parts for SMT, if more - deny automatic detach.
)", 0, \
        {"25.2", 0, 0, "Max broken parts for SMT, if more - deny automatic detach"}) \
    DECLARE(UInt64, shared_merge_tree_max_suspicious_broken_parts_bytes, 0, R"(
Max size of all broken parts for SMT, if more - deny automatic detach.
)", 0, \
        {"25.2", 0, 0, "Max size of all broken parts for SMT, if more - deny automatic detach"}) \
    DECLARE(UInt64, max_files_to_modify_in_alter_columns, 75, R"(
Do not apply ALTER if number of files for modification(deletion, addition)
is greater than this setting.

Possible values:

- Any positive integer.

Default value: 75
)", 0) \
    DECLARE(UInt64, max_files_to_remove_in_alter_columns, 50, R"(
Do not apply ALTER, if the number of files for deletion is greater than this
setting.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Float, replicated_max_ratio_of_wrong_parts, 0.5, R"(
If the ratio of wrong parts to total number of parts is less than this -
allow to start.

Possible values:
- Float, 0.0 - 1.0
)", 0) \
    DECLARE(Bool, replicated_can_become_leader, true, R"(
If true, replicated tables replicas on this node will try to acquire
leadership.

Possible values:
- `true`
- `false`
)", 0) \
    DECLARE(Seconds, zookeeper_session_expiration_check_period, 60, R"(
ZooKeeper session expiration check period, in seconds.

Possible values:
- Any positive integer.
)", 0) \
    DECLARE(Seconds, initialization_retry_period, 60, R"(
Retry period for table initialization, in seconds.
)", 0) \
    DECLARE(Bool, detach_old_local_parts_when_cloning_replica, true, R"(
Do not remove old local parts when repairing lost replica.

Possible values:
- `true`
- `false`
)", 0) \
    DECLARE(Bool, detach_not_byte_identical_parts, false, R"(
Enables or disables detaching a data part on a replica after a merge or a
mutation, if it is not byte-identical to data parts on other replicas. If
disabled, the data part is removed. Activate this setting if you want to
analyze such parts later.

The setting is applicable to `MergeTree` tables with enabled
[data replication](/reference/engines/table-engines/mergetree-family/replacingmergetree).

Possible values:

- `0` — Parts are removed.
- `1` — Parts are detached.
)", 0) \
    DECLARE(UInt64, max_replicated_fetches_network_bandwidth, 0, R"(
Limits the maximum speed of data exchange over the network in bytes per
second for [replicated](/reference/engines/table-engines/mergetree-family/replication)
fetches. This setting is applied to a particular table, unlike the
[`max_replicated_fetches_network_bandwidth_for_server`](/reference/settings/server-settings/settings/max-replicated#max_replicated_fetches_network_bandwidth_for_server)
setting, which is applied to the server.

You can limit both server network and network for a particular table, but for
this the value of the table-level setting should be less than server-level
one. Otherwise the server considers only the
`max_replicated_fetches_network_bandwidth_for_server` setting.

The setting isn't followed perfectly accurately.

Possible values:

- Positive integer.
- `0` — Unlimited.

Default value: `0`.

**Usage**

Could be used for throttling speed when replicating data to add or replace
new nodes.
)", 0) \
    DECLARE(UInt64, max_replicated_sends_network_bandwidth, 0, R"(
Limits the maximum speed of data exchange over the network in bytes per
second for [replicated](/reference/engines/table-engines/mergetree-family/replacingmergetree)
sends. This setting is applied to a particular table, unlike the
[`max_replicated_sends_network_bandwidth_for_server`](/reference/settings/server-settings/settings/max-replicated#max_replicated_sends_network_bandwidth_for_server)
setting, which is applied to the server.

You can limit both server network and network for a particular table, but
for this the value of the table-level setting should be less than
server-level one. Otherwise the server considers only the
`max_replicated_sends_network_bandwidth_for_server` setting.

The setting isn't followed perfectly accurately.

Possible values:

- Positive integer.
- `0` — Unlimited.

**Usage**

Could be used for throttling speed when replicating data to add or replace
new nodes.
)", 0) \
    DECLARE(Milliseconds, wait_for_unique_parts_send_before_shutdown_ms, 0, R"(
Before shutdown table will wait for required amount time for unique parts
(exist only on current replica) to be fetched by other replicas (0 means
disabled).
)", 0) \
    DECLARE(Float, fault_probability_before_part_commit, 0, R"(
For testing. Do not change it.
)", 0) \
    DECLARE(Float, fault_probability_after_part_commit, 0, R"(
For testing. Do not change it.
)", 0) \
    DECLARE(Bool, shared_merge_tree_disable_merges_and_mutations_assignment, false, R"(
Stop merges assignment for shared merge tree. Only available in ClickHouse
Cloud
)", 0) \
    DECLARE(Bool, shared_merge_tree_use_zookeeper_connection_pool, false, R"(
If enabled, SharedMergeTree uses one of server-level pooled ZooKeeper sessions.
)", 0, \
        {"26.3", false, false, "New setting"}) \
    DECLARE(Bool, shared_merge_tree_enable_outdated_parts_check, true, R"(
Enables the `SharedMergeTree` background check that detects data parts which are no longer current and passes them to the parts-update process. Only available in ClickHouse Cloud.
)", 0, \
        {"25.1", true, true, "Cloud sync"}) \
    DECLARE(Float, shared_merge_tree_partitions_hint_ratio_to_reload_merge_pred_for_mutations, 0.5, R"(
Will reload merge predicate in merge/mutate selecting task when `<candidate
partitions for mutations only (partitions that cannot be merged)>/<candidate
partitions for mutations>` ratio is higher than the setting. Only available
in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, shared_merge_tree_parts_load_batch_size, 32, R"(
Amount of fetch parts metadata jobs to schedule at once. Only available in
ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, shared_merge_tree_max_parts_update_leaders_in_total, 6, R"(
Maximum number of replicas across the service that may concurrently hold the parts-update leader role. Only available in ClickHouse Cloud.
)", 0, \
        {"25.1", 6, 6, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_max_parts_update_leaders_per_az, 2, R"(
Maximum number of replicas within one availability zone that may concurrently hold the parts-update leader role. Both this limit and `shared_merge_tree_max_parts_update_leaders_in_total` apply. Only available in ClickHouse Cloud.
)", 0, \
        {"25.1", 2, 2, "Cloud sync"}) \
    DECLARE(Float, shared_merge_tree_parts_update_leader_tables_budget_factor, 2.0, R"(
A replica does not take new parts update leader locks once it holds `factor * attached SharedMergeTree tables * shared_merge_tree_max_parts_update_leaders_per_az / active replicas in its AZ` of them. 0 disables the limit. Only available in ClickHouse Cloud.
)", 0, \
        {"26.11", 0, 2.0, "New setting"}) \
    DECLARE(UInt64, shared_merge_tree_leader_update_period_seconds, 30, R"(
Maximum period to recheck leadership for parts update. Only available in
ClickHouse Cloud
)", 0, \
        {"25.1", 30, 30, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_leader_update_period_random_add_seconds, 10, R"(
Add uniformly distributed value from 0 to x seconds to
shared_merge_tree_leader_update_period to avoid thundering
herd effect. Only available in ClickHouse Cloud
)", 0, \
        {"25.1", 10, 10, "Cloud sync"}) \
    DECLARE(Bool, shared_merge_tree_read_virtual_parts_from_leader, true, R"(
Read virtual parts from leader when possible. Only available in ClickHouse
Cloud
)", 0, \
        {"25.1", true, true, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_max_noop_updates_from_leader, 16, R"(
Number of consecutive metadata updates that changed neither virtual parts nor
mutations, after which a follower reads metadata from Keeper instead of the
parts update leader until something changes again. 0 disables the switch. Only
available in ClickHouse Cloud
)", 0, \
        {"26.11", 16, 16, "New setting: after this many consecutive no-op metadata updates a follower reads metadata from Keeper instead of the parts update leader"}) \
    DECLARE(UInt64, shared_merge_tree_initial_parts_update_backoff_ms, 50, R"(
Initial delay, in milliseconds, before retrying a `SharedMergeTree` parts-update operation. Repeated retries increase the delay up to `shared_merge_tree_max_parts_update_backoff_ms`. Only available in ClickHouse Cloud.
)", 0, \
        {"25.2", 50, 50, "New setting"}) \
    DECLARE(UInt64, shared_merge_tree_max_parts_update_backoff_ms, 5000, R"(
Maximum delay, in milliseconds, between retries of a `SharedMergeTree` parts-update operation. Only available in ClickHouse Cloud.
)", 0, \
        {"25.2", 5000, 5000, "New setting"}) \
    DECLARE(UInt64, shared_merge_tree_interserver_http_connection_timeout_ms, 100, R"(
Timeouts for interserver HTTP connection. Only available in ClickHouse Cloud
)", 0, \
        {"25.2", 100, 100, "New setting"}) \
    DECLARE(UInt64, shared_merge_tree_interserver_http_timeout_ms, 10000, R"(
Timeouts for interserver HTTP communication. Only available in ClickHouse
Cloud
)", 0, \
        {"25.1", 10000, 10000, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_metadata_cache_hint_receive_timeout_ms, 1000, R"(
Timeout for receiving a metadata cache hint for a part from another replica. After it the next replica is asked, and
then the metadata is read from Keeper. Only available in ClickHouse Cloud
)", 0, \
        {"26.12", 10000, 1000, "New setting. The previous value is the timeout that `shared_merge_tree_interserver_http_timeout_ms` gave to these requests."}) \
    DECLARE(UInt64, shared_merge_tree_max_replicas_for_parts_deletion, 10, R"(
Max replicas which will participate in parts deletion (killer thread). Only
available in ClickHouse Cloud
)", 0, \
        {"25.1", 10, 10, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range, 5, R"(
Max replicas which will try to assign potentially conflicting merges (allow
to avoid redundant conflicts in merges assignment). 0 means disabled. Only
available in ClickHouse Cloud
)", 0, \
        {"25.1", 5, 5, "Cloud sync"}) \
    DECLARE(Bool, shared_merge_tree_use_outdated_parts_compact_format, true, R"(
Use compact format for outdated parts: reduces load to Keeper, improves
outdated parts processing. Only available in ClickHouse Cloud
)", 0, \
        {"25.9", false, true, "Enable outdated parts v3 by default"}, \
        {"25.1", false, false, "Cloud sync"}) \
    DECLARE(Int64, shared_merge_tree_memo_ids_remove_timeout_seconds, 1800, R"(
How long we store insert memoization ids to avoid wrong actions during
insert retries. Only available in ClickHouse Cloud
)", 0, \
        {"25.1", 1800, 1800, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_idle_parts_update_seconds, 3600, R"(
Interval in seconds for parts update without being triggered by ZooKeeper
watch in the shared merge tree. Only available in ClickHouse Cloud
)", 0, \
        {"25.1", 3600, 3600, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_max_outdated_parts_to_process_at_once, 1000, R"(
Maximum amount of outdated parts leader will try to confirm for removal at
one HTTP request. Only available in ClickHouse Cloud.
)", 0, \
        {"25.1", 1000, 1000, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_outdated_parts_group_size, 2, R"(
How many replicas will be in the same rendezvous hash group for outdated parts cleanup.
Only available in ClickHouse Cloud.
)", 0, \
        {"25.9", 2, 2, "New setting"}) \
    DECLARE(UInt64, shared_merge_tree_postpone_next_merge_for_locally_merged_parts_rows_threshold, 1000000, R"(
Minimum size of part (in rows) to postpone assigning a next merge just after
merging it locally. Only available in ClickHouse Cloud.
)", 0, \
        {"25.1", 1000000, 1000000, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_postpone_next_merge_for_locally_merged_parts_ms, 0, R"(
Time to keep a locally merged part without starting a new merge containing
this part. Gives other replicas a chance fetch the part and start this merge.
Only available in ClickHouse Cloud.
)", 0, \
        {"25.1", 0, 0, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_range_for_merge_window_size, 10, R"(
Window size (in block numbers) used to distribute merge assignment across
replicas. Parts within the same window are assigned to the same replicas.
Only available in ClickHouse Cloud
)", 0, \
        {"25.1", 10, 10, "Cloud sync"}) \
    DECLARE(Bool, shared_merge_tree_use_too_many_parts_count_from_virtual_parts, 0, R"(
If enabled too many parts counter will rely on shared data in Keeper, not on
local replica state. Only available in ClickHouse Cloud
)", 0, \
        {"25.1", 0, 0, "Cloud sync"}) \
    DECLARE(Bool, shared_merge_tree_create_per_replica_metadata_nodes, false, R"(
Enables creation of per-replica /metadata and /columns nodes in ZooKeeper.
Only available in ClickHouse Cloud
)", 0, \
        {"25.11", true, false, "Reduce the amount of metadata in Keeper."}, \
        {"25.1", true, true, "Cloud sync"}) \
    DECLARE(Bool, shared_merge_tree_use_metadata_hints_cache, true, R"(
Enables requesting FS cache hints from in-memory
cache on other replicas. Only available in ClickHouse Cloud
)", 0, \
        {"25.1", true, true, "Cloud sync"}) \
    DECLARE(Bool, shared_merge_tree_use_blobs_list_for_parts, false, R"(
Store parts of a SharedMergeTree table (both Wide and Compact) as a single
consolidated blob-list metadata node instead of one Keeper node per file.
Collapses per-part Keeper metadata from O(files) to a small constant while
keeping one object-storage blob per file. Only available in ClickHouse Cloud.
)", 0, \
        {"26.9", false, false, "New setting which stores a SharedMergeTree part's per-file blob map in one consolidated Keeper node instead of one node per file"}) \
    DECLARE(UInt64, shared_merge_tree_blobs_list_inline_file_max_bytes, 0, R"(
Store files of a blob-list part that are at most this many bytes long (e.g.
count.txt, metadata_version.txt, minmax indexes) directly inside the
consolidated blobs.list file instead of a separate object-storage blob,
saving one blob write and read per small file. 0 disables inlining. Takes
effect only for parts using the blob-list storage (see
shared_merge_tree_use_blobs_list_for_parts). Only available in ClickHouse Cloud.
)", 0, \
        {"26.9", 0, 0, "New setting which stores small files of a blob-list part inline in the consolidated blobs.list instead of separate blobs"}) \
    DECLARE(Bool, shared_merge_tree_try_fetch_part_in_memory_data_from_replicas, false, R"(
If enabled all the replicas try to fetch part in memory data (like primary
key, partition info and so on) from other replicas where it already exists.
)", 0, \
        {"25.1", false, false, "New setting to fetch parts data from other replicas"}) \
    DECLARE(Bool, shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup, false, R"(
If enabled all the replicas try to fetch part in memory data (like primary
key, partition info and so on) on startup from other replicas where it already exists.
)", 0, \
        {"26.6", false, false, "New setting which allows SMT download parts data from replicas instead of S3 on startup"}) \
    DECLARE(Milliseconds, shared_merge_tree_update_replica_flags_delay_ms, 30000, R"(
How often replica will try to reload it's flags according to background schedule.
)", 0, \
        {"25.8", 30000, 30000, "New setting"}) \
    DECLARE(Seconds, shared_merge_tree_replica_set_max_lifetime_seconds, 1800, R"(
How often replicas will try to update replica set in background. Next run is jittered
uniformly in [0, value] seconds. Exception: value = 0 does not follow that contract;
the implementation applies a minimum of 200 ms, so the next run is jittered in [0, 200] ms.
)", 0, \
        {"26.4", 300, 1800, "Increase default replica set background update interval to 30 minutes"}, \
        {"26.2", 300, 300, "New setting"}) \
    DECLARE(Seconds, shared_merge_tree_inactive_replica_cutoff_seconds, 0, R"(
For how long an inactive replica is still taken into account by the background cleanup
(`OutdatedPartsQuorumThread`): while a replica has been inactive for less than this many seconds,
it still holds back removal of outdated parts and truncation of finished mutations. A value of 0
means use the default of two ZooKeeper session timeouts.
Only in ClickHouse Cloud
)", 0, \
        {"26.6", 0, 0, "New setting which controls for how long an inactive replica is taken into account by the background cleanup (0 means two ZooKeeper session timeouts)"}) \
    DECLARE(Bool, allow_reduce_blocking_parts_task, true, R"(
Background task which reduces blocking parts for shared merge tree tables.
Only in ClickHouse Cloud
)", 0, \
        {"25.2", false, true, "Now SMT will remove stale blocking parts from ZooKeeper by default"}, \
        {"25.1", false, false, "Cloud sync"}) \
    DECLARE(Seconds, refresh_parts_interval, 0, R"(
If it is greater than zero - refresh the list of data parts from the underlying filesystem to check if the data was updated under the hood.
It can be set only if the table is located on readonly disks (which means that this is a readonly replica, while data is being written by another replica).
)", 0, \
        {"25.4", 0, 0, "A new setting"}) \
    \
    /** Check delay of replicas settings. */ \
    DECLARE(UInt64, min_relative_delay_to_measure, 120, R"(
Calculate relative replica delay only if absolute delay is not less that
this value.
)", 0) \
    DECLARE(UInt64, cleanup_delay_period, 30, R"(
Minimum period to clean old queue logs, blocks hashes and parts.
)", 0) \
    DECLARE(UInt64, max_cleanup_delay_period, 300, R"(
Maximum period to clean old queue logs, blocks hashes and parts.
)", 0) \
    DECLARE(UInt64, cleanup_delay_period_random_add, 10, R"(
Add uniformly distributed value from 0 to x seconds to cleanup_delay_period
to avoid thundering herd effect and subsequent DoS of ZooKeeper in case of
very large number of tables.
)", 0) \
    DECLARE(UInt64, cleanup_thread_preferred_points_per_iteration, 150, R"(
Preferred batch size for background cleanup (points are abstract but 1 point
is approximately equivalent to 1 inserted block).
)", 0) \
    DECLARE(UInt64, min_relative_delay_to_close, 300, R"(
Minimal delay from other replicas to close, stop serving
requests and not return Ok during status check.
)", 0) \
    DECLARE(UInt64, min_absolute_delay_to_close, 0, R"(
Minimal absolute delay to close, stop serving requests and not
return Ok during status check.
)", 0) \
    DECLARE(Bool, enable_merge_checkpoints, false, R"(
Save checkpoints of eligible merges, so that an interrupted merge continues from them instead of starting over.
Only vertical merges into `Wide` parts of at least `merge_checkpoints_min_bytes` are checkpointed for now.
The first checkpoint is saved once the key columns are merged, the next ones after completed columns,
at most once per `merge_checkpoints_min_interval_seconds`.
A checkpoint is removed when a current part covers its result part,
or when no merge saves it for `temporary_directories_lifetime`.
Merges with TTL, projections, secondary indexes, patch parts, or non-adaptive marks (`index_granularity_bytes = 0`) are not checkpointed.
)", EXPERIMENTAL, \
        {"26.11", false, false, "New setting for durable merge checkpoints"}) \
    DECLARE(UInt64, merge_checkpoints_min_bytes, 10_GiB, R"(
The minimum total size of the source parts of a merge, in bytes, to checkpoint it with `enable_merge_checkpoints`.
Smaller merges are not checkpointed: they are cheap to repeat.
)", EXPERIMENTAL, \
        {"26.11", 10_GiB, 10_GiB, "New setting for durable merge checkpoints"}) \
    DECLARE(Seconds, merge_checkpoints_min_interval_seconds, 60, R"(
The minimum time between two checkpoints of a merge with `enable_merge_checkpoints`.
A vertical merge always checkpoints once its key columns are merged. After that, it checkpoints after a completed column
only when this much time has passed since its previous checkpoint.
)", EXPERIMENTAL, \
        {"26.11", 60, 60, "New setting for durable merge checkpoints"}) \
    DECLARE(UInt64, distributed_replicas_per_part, 3, R"(
Only for `DistributedMergeTree`. The minimum number of replicas that store a data part.
A replica of a `DistributedMergeTree` table has only some of the parts of the table: a part is stored by the replica that has written it
and by the replicas that are chosen by the placement of parts, until that many replicas have it.
The replicas that do not store parts (see `distributed_store_parts`) do not count.

The value must be the same on all replicas of a table.
)", EXPERIMENTAL, \
        {"27.1", 3, 3, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(UInt64, distributed_availability_zones_per_part, 1, R"(
Only for `DistributedMergeTree`. The minimum number of availability zones of the replicas that store a data part.
For example, with `distributed_replicas_per_part = 3` and `distributed_availability_zones_per_part = 2` a part is stored
by at least three replicas, and they are in at least two availability zones.
The availability zone of a replica is set by `distributed_availability_zone`.

The value must be the same on all replicas of a table.
)", EXPERIMENTAL, \
        {"27.1", 1, 1, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(UInt64, distributed_shared_disks_per_part, 1, R"(
Only for `DistributedMergeTree`. A data part that is on at least that many shared disks (see `distributed_shared_disks`)
does not have to be stored by `distributed_replicas_per_part` replicas: every replica reads it from a shared disk.
For example, the value 2 with two disks in different buckets requires a part to be in both buckets.
Zero: the shared disks do not count, and the number of replicas is always required.

The value must be the same on all replicas of a table.
)", EXPERIMENTAL, \
        {"27.1", 1, 1, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(String, distributed_shared_disks, "", R"(
Only for `DistributedMergeTree`. The names of the disks, separated by commas, that are shared between the replicas:
a disk with the same name on another replica is the same storage (the same bucket and path), so a part that one replica
has written to such a disk can be read by every replica directly. The configuration of these disks must be the same on all replicas.
A replica that writes its parts to such a disk has the disk in its storage policy, and the other replicas only need the disk
to be configured on their servers.
)", EXPERIMENTAL, \
        {"27.1", "", "", "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(Bool, distributed_store_parts, true, R"(
Only for `DistributedMergeTree`. Whether the replica stores data parts.
A replica with the value `false` is a stateless compute replica: it observes the common set of parts and processes queries,
reading the parts from the replicas that store them (or asking those replicas to process their parts),
but the placement of parts never chooses it. A part that such a replica has written by an `INSERT` is kept by it
only until the replicas that store parts have obtained it.
)", EXPERIMENTAL, \
        {"27.1", true, true, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(String, distributed_availability_zone, "", R"(
Only for `DistributedMergeTree`. The availability zone of the replica for `distributed_availability_zones_per_part`.
If it is empty, the availability zone of the server is used (the `placement` section of the server configuration).
)", EXPERIMENTAL, \
        {"27.1", "", "", "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(String, distributed_placement_key, "part", R"(
Only for `DistributedMergeTree`. What decides which replicas store a data part:
- `part`: the partition and the first block number of the part. The parts are spread over all replicas evenly,
  so a query is processed by many replicas, and a merge reads most of its source parts from other replicas.
- `partition`: the partition. All parts of a partition are stored by the same replicas: the merges read their source parts locally,
  and a query that needs one partition is processed by one replica.
- `table`: nothing. All parts of the table are stored by the same replicas, and the other replicas only process queries.

See also `distributed_placement_groups`. The value must be the same on all replicas of a table.
)", EXPERIMENTAL, \
        {"27.1", "part", "part", "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(UInt64, distributed_placement_groups, 0, R"(
Only for `DistributedMergeTree`. If it is not zero, the parts of the table are divided into that many groups
by a hash of `distributed_placement_key`, and all parts of a group are stored by the same replicas.
It bounds the number of replicas that a query has to ask: no more than one replica for every group.
Zero: every value of the key is placed on its own.

The value must be the same on all replicas of a table.
)", EXPERIMENTAL, \
        {"27.1", 0, 0, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(Seconds, distributed_inactive_replica_timeout, 300, R"(
Only for `DistributedMergeTree`. A replica that is not working for longer than that many seconds does not count
as a replica that stores its parts: the other replicas obtain these parts to satisfy `distributed_replicas_per_part`.
A replica that is restarted within this time keeps its parts, and nothing is copied.
)", EXPERIMENTAL, \
        {"27.1", 300, 300, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(UInt64, distributed_sync_period_per_replica_ms, 1, R"(
Only for `DistributedMergeTree`. A replica updates what it knows about the parts of the table from ClickHouse Keeper
not more often than once in this number of milliseconds multiplied by the number of replicas of the table.
Every change of the set of parts notifies all replicas, and a replica rarely needs a new part (only if it is chosen to store it),
so with many replicas each of them looks at the changes less often: with 1000 replicas and the value 1, once a second.
It is also how soon a replica starts to obtain a part that it has to store, and how soon its queries see the parts
that are written by the other replicas. Zero: the replica reacts to every change at once.
)", EXPERIMENTAL, \
        {"27.1", 1, 1, "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(String, distributed_queries_cluster, "", R"(
Only for `DistributedMergeTree`. The name of a cluster of the server configuration (`remote_servers`) whose user, password and secret
are used for the queries that the replica sends to the other replicas of the table. The hosts of the cluster are not used:
the addresses of the replicas are in ClickHouse Keeper. With a secret, the queries run on the other replicas as the user of the initial query.
If it is empty, the queries are sent as the user `default` without a password.
)", EXPERIMENTAL, \
        {"27.1", "", "", "New setting for the experimental `DistributedMergeTree` table engine"}) \
    DECLARE(UInt64, enable_vertical_merge_algorithm, 1, R"(
Allows eligible background merges to use the vertical merge algorithm. Vertical merges process columns separately to reduce peak memory usage for wide tables, potentially at the cost of merge speed. Setting this to `0` forces horizontal merges; a non-zero value only permits vertical merges—the part format, table engine, `TTL` operation, and `vertical_merge_algorithm_min_*` thresholds still determine whether it is selected.
)", 0) \
    DECLARE(UInt64, vertical_merge_algorithm_min_rows_to_activate, 16 * 8192, R"(
Minimal (approximate) sum of rows in
merging parts to activate Vertical merge algorithm.
)", 0) \
    DECLARE(UInt64, vertical_merge_algorithm_min_bytes_to_activate, 0, R"(
Minimal (approximate) uncompressed size in bytes in merging parts to activate
Vertical merge algorithm.
)", 0) \
    DECLARE(UInt64, vertical_merge_algorithm_min_columns_to_activate, 11, R"(
Minimal amount of non-PK columns to activate Vertical merge algorithm.
)", 0) \
    DECLARE(Bool, vertical_merge_remote_filesystem_prefetch, true, R"(
If true prefetching of data from remote filesystem is used for the next
column during merge
)", 0) \
    DECLARE(Bool, vertical_merge_optimize_lightweight_delete, true, R"(
If true, lightweight delete is optimized on vertical merge.
)", 0, \
        {"25.9", false, true, "New setting"}) \
    DECLARE(Bool, vertical_merge_optimize_ttl_delete, true, R"(
If true, a rows-TTL merge can use the vertical merge algorithm instead of falling back to a
horizontal merge. Applies only in `MergeTree`, `Replacing`, `Collapsing` or `VersionedCollapsing`
merging mode, to a table with a rows TTL and no column or `GROUP BY` TTL. Any other TTL merge stays
horizontal.
)", 0, \
        {"26.3", false, true, "Allow vertical merge algorithm for merges that need to remove rows expired by TTL"}) \
    DECLARE(UInt64, max_postpone_time_for_failed_mutations_ms, 5ULL * 60 * 1000, R"(
Maximum exponential backoff, in milliseconds, before retrying a failed mutation on the same data part. The delay increases after repeated failures and is capped by this value. Set to `0` to retry without postponement.
)", 0) \
    \
    DECLARE(UInt64, max_postpone_time_for_failed_replicated_fetches_ms, 1ULL * 60 * 1000, R"(
Maximum exponential backoff, in milliseconds, before retrying a failed `GET_PART` task in a `ReplicatedMergeTree` replication queue. The delay increases after repeated failures and is capped by this value. Set to `0` to disable postponement.
)", 0, \
        {"25.4", 0, 1ULL * 60 * 1000, "Added new setting to enable postponing fetch tasks in the replication queue."}) \
    DECLARE(UInt64, max_postpone_time_for_failed_replicated_merges_ms, 1ULL * 60 * 1000, R"(
Maximum exponential backoff, in milliseconds, before retrying a failed `MERGE_PARTS` task in a `ReplicatedMergeTree` replication queue. The delay increases after repeated failures and is capped by this value. Set to `0` to disable postponement.
)", 0, \
        {"25.4", 0, 1ULL * 60 * 1000, "Added new setting to enable postponing merge tasks in the replication queue."}) \
    DECLARE(UInt64, max_postpone_time_for_failed_replicated_tasks_ms, 5ULL * 60 * 1000, R"(
The maximum postpone time for failed replicated task. The value is used if the task is not a fetch, merge or mutation.
)", 0, \
        {"25.4", 0, 5ULL * 60 * 1000, "Added new setting to enable postponing tasks in the replication queue."}) \
    /** Compatibility settings */ \
    DECLARE(Bool, allow_suspicious_indices, false, R"(
Reject primary/secondary indexes and sorting keys with identical expressions, and sorting, primary or sampling key, secondary index or projection sorting key expressions with the name of a stored column
    )", 0) \
    DECLARE(Bool, allow_minmax_index_for_json, false, R"(
Allow creating minmax skip indexes on JSON (Object) columns. Disabled by default because the minmax
index serialization path cannot handle heterogeneous Field values that JSON columns may contain.

A JSON column of such an index is never used to skip granules: its bounds may not cover all the values of a granule.
    )", 0, \
        {"26.7", true, false, "Forbid creating minmax skip index on JSON columns by default because the index serialization cannot handle heterogeneous Field values"}) \
    DECLARE(Bool, allow_tuple_element_aggregation, false, R"(
When enabled, individual elements within Tuple columns participate in
aggregation during merge in SummingMergeTree, AggregatingMergeTree, and
CoalescingMergeTree. Nested Tuples are expanded recursively so that all
leaf elements are aggregated independently. This setting is immutable
and must be specified at table creation time.
)", 0, \
        {"26.6", false, false, "New setting"}) \
    DECLARE(Bool, compatibility_allow_sampling_expression_not_in_primary_key, false, R"(
Allow to create a table with sampling expression not in primary key. This is
needed only to temporarily allow to run the server with wrong tables for
backward compatibility.
)", 0) \
    DECLARE(UInt64, finished_mutations_to_keep, 100, R"(
How many records about mutations that are done to keep. If zero, then no
finished mutation entries are kept: the entry of a mutation is removed by the
background cleanup once the mutation is finished. To keep all the entries, set
a large value instead (in previous versions, zero meant keeping all of them).
)", 0) \
    DECLARE(Bool, count_affected_rows_in_mutations, true, R"(
Count the rows affected by each `ALTER TABLE ... DELETE` and `ALTER TABLE ... UPDATE` command and show them in
the `affected_rows` column of [system.mutations](/reference/system-tables/mutations). The parts mutated while it is
disabled add nothing to `affected_rows`.

Counting adds a temporary column with the index of the command to each block of a mutated part, and one more read of
a part whose rows are all deleted by several `DELETE` commands. Disable it if this cost matters more than the counts.
)", 0, \
        {"26.12", true, true, "New setting"}) \
    DECLARE(UInt64, min_merge_bytes_to_use_direct_io, 10ULL * 1024 * 1024 * 1024, R"(
The minimum data volume for merge operation that is required for using direct
I/O access to the storage disk. When merging data parts, ClickHouse calculates
the total storage volume of all the data to be merged. If the volume exceeds
`min_merge_bytes_to_use_direct_io` bytes, ClickHouse reads and writes the
data to the storage disk using the direct I/O interface (`O_DIRECT` option).
If `min_merge_bytes_to_use_direct_io = 0`, then direct I/O is disabled.
)", 0) \
    DECLARE(Bool, check_part_use_direct_io, true, R"(
When checking a data part on a local disk (`CHECK TABLE`, the check of a part that failed to be read,
recalculation of missing checksums), read its files with direct I/O (`O_DIRECT` option),
bypassing the OS page cache, so that wrong data in the page cache does not make a healthy part look broken.
Parts in packed storage (see `min_bytes_for_full_part_storage`) and the part written by `OPTIMIZE ... DRY RUN`
are still read through the page cache.
If the filesystem does not support direct I/O, the files are read through the page cache.

Disable this setting where direct reads are slower than reads through the page cache.
Direct reads always go to the storage device, even if the data is already cached.
For example, on an Amazon EBS volume, checking a table that fits in the page cache can be several times slower.
)", 0, \
        {"26.12", false, true, "New setting. Check data parts on local disks with direct I/O, bypassing the OS page cache."}) \
    DECLARE(UInt64, index_granularity_bytes, 10 * 1024 * 1024, R"(
Maximum size of data granules in bytes.

To restrict the granule size only by number of rows, set to `0` (not recommended).
)", 0) \
    DECLARE(UInt64, min_index_granularity_bytes, 1024, R"(
Min allowed size of data granules in bytes.

To provide a safeguard against accidentally creating tables with very low
`index_granularity_bytes`.
)", 1024) \
    DECLARE(Bool, use_const_adaptive_granularity, false, R"(
Non-const adaptive granularity (the default, `index_granularity_bytes` is not `0`) keeps
granules at a constant size in bytes, so their row count varies: for every
written block, rows per granule is `index_granularity_bytes` divided by the
average size of a row in that block, capped at `index_granularity`. Because it differs
from granule to granule, the row count of every granule in the part has to be kept in
memory, 8 bytes each, which on large tables adds up to tens of gigabytes.

Enabling constant adaptive granularity (this setting) keeps granules at a constant number of rows instead,
so their size in bytes varies. The number is computed once from the average size of a
row in the part being written, and a part stores that single value
instead of one value per granule. Because all granules contain the same number of rows,
no additional row count per granule needs to be stored.

The amount of memory currently spent on these values is reported by the
`TotalIndexGranularityBytesInMemory` metric in `system.asynchronous_metrics`,
and per part in `system.parts.index_granularity_bytes_in_memory`.

The setting is applied only to parts written after it was changed. Use
[ALTER TABLE ... REWRITE PARTS](/reference/statements/alter/partition#rewrite-parts)
to apply it to existing parts. `Compact` parts always use adaptive granularity.
)", 0) \
    DECLARE(Bool, enable_index_granularity_compression, true, R"(
Compress in memory values of index granularity if it is possible
)", 0) \
    DECLARE(Int64, merge_with_ttl_timeout, 3600 * 4, R"(
Minimum delay in seconds before repeating a merge with delete TTL in the same partition.
The merges with `GROUP BY` TTL are delayed in the same way, separately from the merges with delete TTL.
With `persist_ttl_merge_times`, the delay is kept after a server restart too.
)", 0) \
    DECLARE(Int64, merge_with_recompression_ttl_timeout, 3600 * 4, R"(
Minimum delay in seconds before repeating a merge with recompression TTL in the same partition.
With `persist_ttl_merge_times`, the delay is kept after a server restart too.
)", 0) \
    DECLARE(Bool, persist_ttl_merge_times, false, R"(
Store the time of the last merge with delete TTL, with `GROUP BY` TTL and with recompression TTL in the
`ttl.txt` file of the parts, and count `merge_with_ttl_timeout` and `merge_with_recompression_ttl_timeout`
from it. Without it, the time is kept only in memory: after a server restart every partition with expired
rows gets a TTL merge at once, and every replica of a `ReplicatedMergeTree` table counts the timeout
from the TTL merges it assigned itself.

When disabled, the stored times are ignored, and the merges and the mutations that write `ttl.txt` again
do not carry them over to the new parts.

Enable it only after all replicas are upgraded to a version that knows this setting: the older versions
write `ttl.txt` without the time, so a TTL merge executed by them is not byte-identical to the same merge
executed with this setting, and the replica that commits it later has to fetch the merged part.

Use the same value on all replicas: `ALTER TABLE ... MODIFY SETTING` is not replicated, so use `ON CLUSTER`.
With different values, a merged or mutated part can get a different checksum, and the replica has to fetch it.
)", 0, \
        {"26.12", false, false, "New setting to store the time of the last TTL merge in the parts, so that `merge_with_ttl_timeout` survives a restart."}) \
    DECLARE(Bool, ttl_only_drop_parts, false, R"(
Controls whether data parts are fully dropped in MergeTree tables when all
rows in that part have expired according to their `TTL` settings.

When `ttl_only_drop_parts` is disabled (by default), only the rows that have
expired based on their TTL settings are removed.

When `ttl_only_drop_parts` is enabled, the entire part is dropped if all
rows in that part have expired according to their `TTL` settings.

This applies only to the TTLs that delete rows. A column `TTL` can only be
honoured by rewriting the part, so the merges that clear expired columns are
still assigned when this setting is enabled. Such a merge rewrites the part
anyway, and therefore also removes the rows that have expired in it.
)", 0) \
    DECLARE(Bool, ttl_group_by_only_fully_expired_parts, false, R"(
Controls when a background merge is started to apply a `GROUP BY` rule of the
table `TTL`.

When disabled (by default), a part is merged as soon as some of its rows have
expired for a rule, and again every `merge_with_ttl_timeout` while it has both
expired and unexpired rows. Each of these merges rewrites the whole part.
With `ttl_only_drop_parts`, a part is merged only when its rows have expired
for every rule of the `TTL`.

When enabled, a part is merged only when all its rows have expired for a
rule, so it is rewritten once per rule. Each rule is considered separately:
the part is merged even if other rules of the `TTL` are not due for it yet.
A row whose `TTL` is 0 never expires, so it is not waited for: the part is
merged when all its other rows have expired for the rule.
These merges are started with `ttl_only_drop_parts` too; such a merge rewrites
the part anyway, and therefore also removes the rows that have expired in it.

The setting only chooses when to start a merge: a merge started for another
reason still applies the `GROUP BY` rules to the expired rows.
)", 0, \
        {"26.12", false, false, "New setting to apply a `GROUP BY` rule of the table `TTL` to a part only once, when all its rows have expired for the rule."}) \
    DECLARE(Bool, materialize_ttl_recalculate_only, false, R"(
When enabled, `MATERIALIZE TTL` recalculates the stored `TTL` metadata for each data part without removing expired data during that operation. When disabled, normal TTL materialization usually applies the configured row, column, or `GROUP BY` TTL actions. For tables with only row TTL and `ttl_only_drop_parts` enabled, it instead recalculates `TTL` metadata and drops only fully expired parts.
)", 0) \
    DECLARE(Bool, enable_mixed_granularity_parts, true, R"(
Enables or disables transitioning to control the granule size with the
`index_granularity_bytes` setting. Before version 19.11, there was only the
`index_granularity` setting for restricting granule size. The
`index_granularity_bytes` setting improves ClickHouse performance when
selecting data from tables with big rows (tens and hundreds of megabytes).
If you have tables with big rows, you can enable this setting for the tables
to improve the efficiency of `SELECT` queries.
)", 0) \
    DECLARE(UInt64, concurrent_part_removal_threshold, 100, R"(
Activate concurrent part removal (see 'max_part_removal_threads') only if
the number of inactive data parts is at least this.
)", 0) \
    DECLARE(UInt64, concurrent_part_removal_threshold_for_remote_disk, 16, R"(
Same as `concurrent_part_removal_threshold`, but used when at least one
part being removed is stored on a remote disk. The default is lower
because each part removal on remote storage typically requires a network
round-trip (e.g. one HTTP `DELETE` per part on object storage), so a
serial removal of even 100 parts can stall a `DROP TABLE` for tens of
seconds.
)", 0, \
        {"26.5", 100, 16, "New setting. Lower threshold to enter the concurrent part removal path when any part being removed is on a remote disk, where each removal is typically one network round-trip. The old value (100) matches the legacy `concurrent_part_removal_threshold` default, so older `compatibility` modes preserve the previous behavior."}) \
    DECLARE(UInt64, zero_copy_concurrent_part_removal_max_split_times, 5, R"(
Max recursion depth for splitting independent Outdated parts ranges into
smaller subranges. Recommended not to change.
)", 0) \
    DECLARE(Float, zero_copy_concurrent_part_removal_max_postpone_ratio, static_cast<Float32>(0.05), R"(
Max percentage of top level parts to postpone removal in order to get
smaller independent ranges. Recommended not to change.
)", 0) \
    DECLARE(String, storage_policy, "default", R"(
Name of storage disk policy
)", 0) \
    DECLARE(String, disk, "", R"(
Name of storage disk. Can be specified instead of storage policy.
)", 0) \
    DECLARE(Bool, table_disk, false, R"(
This is table disk: the path/endpoint points to the table data, not the database data.
Supported for object-storage disks whose metadata lives on the object storage itself
(s3_plain, s3_plain_rewritable, web, web_index) and their cached variants. Encrypted
variants are supported only over the writable s3_plain / s3_plain_rewritable disks, not
over the read-only web / web_index disks.
A writable disk holds the data of only one table: the other tables over the same path,
or over a path inside or above it, have to use a read-only disk.
`ALTER` cannot change the disk of a table with this setting.
The parts already present under the path are trusted to match the columns and the sorting
key this table declares. Nothing records the sorting key a part was written with, so a
table declaring a different one over the same parts returns wrong results or an error.
)", 0, \
        {"25.2", false, false, "New setting"}) \
    DECLARE(Bool, allow_nullable_key, false, R"(
Allow Nullable types as primary keys.
)", 0) \
    DECLARE(Bool, allow_part_offset_column_in_projections, true, R"(
Allow usage of '_part_offset' column in projections select query.
)", 0, \
        {"25.8", false, true, "Now projections can use _part_offset column."}, \
        {"25.5", false, false, "New setting, it protects from creating projections with parent part offset column until it is stabilized."}) \
    DECLARE(Bool, remove_empty_parts, true, R"(
Remove empty parts after they were pruned by TTL, mutation, or collapsing
merge algorithm.
)", 0) \
    DECLARE(Seconds, empty_parts_lifetime, 0, R"(
Minimal age in seconds of an empty part before `remove_empty_parts` removes it. The age is counted from the part's
`modification_time`, so a merge or a mutation that produces a new empty part starts it again. It does not delay
other ways to replace the part: a merge that includes it, or a `TRUNCATE` or `DROP` that covers it, makes it outdated
as for any other part. 0 removes empty parts without waiting.
)", 0, \
        {"26.11", 0, 0, "New setting"}) \
    DECLARE(Bool, remove_unused_patch_parts, true, R"(
Remove in background patch parts which are applied for all active parts.
)", 0, \
        {"25.5", true, true, "New setting"}) \
    DECLARE(Bool, assign_part_uuids, false, R"(
When enabled, a unique part identifier will be assigned for every new part.
Before enabling, check that all replicas support UUID version 4.
)", 0) \
    DECLARE(Int64, max_partitions_to_read, -1, R"(
Limits the maximum number of partitions that can be accessed in one query.

The setting value specified when the table is created can be overridden via
query-level setting.

Possible values:
- Any positive integer.

You can also specify a query complexity setting [max_partitions_to_read](/reference/settings/session-settings/max-partitions#max_partitions_to_read)
at a query / session / profile level.
)", 0) \
    DECLARE(UInt64, max_concurrent_queries, 0, R"(
Max number of concurrently executed queries related to the MergeTree table.
Queries will still be limited by other `max_concurrent_queries` settings.

All readers of one query on a server count as one query, for example the secondary queries
and the distributed plan tasks of one distributed query. They are matched by the initial query ID.

Queries that run at the same time with the same `query_id` also count as one query.
Do not reuse a `query_id` for queries that can run at the same time.

Possible values:
- Positive integer.
- `0` — No limit.

Default value: `0` (no limit).

**Example**

```xml
<max_concurrent_queries>50</max_concurrent_queries>
```
)", 0) \
    DECLARE(UInt64, min_marks_to_honor_max_concurrent_queries, 0, R"(
The minimal number of marks read by the query for applying the [max_concurrent_queries](#max_concurrent_queries)
setting.

<Note>
Queries will still be limited by other `max_concurrent_queries` settings.
</Note>

Possible values:
- Positive integer.
- `0` — Disabled (`max_concurrent_queries` limit applied to no queries).

**Example**

```xml
<min_marks_to_honor_max_concurrent_queries>10</min_marks_to_honor_max_concurrent_queries>
```
)", 0) \
    DECLARE(UInt64, min_bytes_to_rebalance_partition_over_jbod, 0, R"(
Sets minimal amount of bytes to enable balancing when distributing new big
parts over volume disks [JBOD](https://en.wikipedia.org/wiki/Non-RAID_drive_architectures).

Possible values:

- Positive integer.
- `0` — Balancing is disabled.

**Usage**

The value of the `min_bytes_to_rebalance_partition_over_jbod` setting should
not be less than the value of the
[max_bytes_to_merge_at_max_space_in_pool](/reference/settings/merge-tree-settings/max-bytes#max_bytes_to_merge_at_max_space_in_pool)
/ 1024. Otherwise, ClickHouse throws an exception.
)", 0) \
    DECLARE(Bool, check_sample_column_is_correct, true, R"(
Enables the check at table creation, that the data type of a column for
sampling or sampling expression is correct. The data type must be one of unsigned
[integer types](/reference/data-types/int-uint): `UInt8`, `UInt16`,
`UInt32`, `UInt64`.

Possible values:
- `true`  — The check is enabled.
- `false` — The check is disabled at table creation.

Default value: `true`.

By default, the ClickHouse server checks at table creation the data type of
a column for sampling or sampling expression. If you already have tables with
incorrect sampling expression and do not want the server to raise an exception
during startup, set `check_sample_column_is_correct` to `false`.
)", 0) \
    DECLARE(Bool, allow_vertical_merges_from_compact_to_wide_parts, true, R"(
Allows vertical merges from compact to wide parts. This settings must have
the same value on all replicas.
)", 0) \
    DECLARE(Bool, enable_the_endpoint_id_with_zookeeper_name_prefix, false, R"(
Enable the endpoint id with zookeeper name prefix for the replicated merge
tree table.
)", 0) \
    DECLARE(UInt64, zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock, 0, R"(
If zero copy replication is enabled sleep random amount of time up to 500ms
before trying to lock for merge or mutation.
)", 0, \
        {"25.3", 0, 0, "New setting"}) \
    DECLARE(UInt64, zero_copy_merge_mutation_min_parts_size_sleep_before_lock, 1ULL * 1024 * 1024 * 1024, R"(
If zero copy replication is enabled sleep random amount of time before trying
to lock depending on parts size for merge or mutation
)", 0) \
    DECLARE(Bool, allow_floating_point_partition_key, false, R"(
Enables to allow floating-point number as a partition key.

Possible values:
- `0` — Floating-point partition key not allowed.
- `1` — Floating-point partition key allowed.
)", 0) \
    DECLARE(UInt64, sleep_before_loading_outdated_parts_ms, 0, R"(
For testing. Do not change it.
)", 0) \
    DECLARE(Bool, always_use_copy_instead_of_hardlinks, false, R"(
Always copy data instead of hardlinking during mutations/replaces/detaches
and so on.
)", 0) \
    DECLARE(Bool, disable_freeze_partition_for_zero_copy_replication, true, R"(
Disable FREEZE PARTITION query for zero copy replication.
)", 0) \
    DECLARE(Bool, disable_detach_partition_for_zero_copy_replication, true, R"(
Disable DETACH PARTITION query for zero copy replication.
)", 0) \
    DECLARE(Bool, disable_fetch_partition_for_zero_copy_replication, true, R"(
Disable FETCH PARTITION query for zero copy replication.
)", 0) \
    DECLARE_WITH_ALIAS(Bool, enable_block_number_column, false, R"(
Enable persisting column _block_number for each row.

The setting can be set only when the table is created. It cannot be changed with `ALTER TABLE ... MODIFY SETTING` or `RESET SETTING`.
The only exception is disabling `enable_block_number_column` and `enable_block_offset_column` at once for a table that has both enabled.

<Note>
Before disabling them, apply the lightweight updates that are not materialized yet with [`ALTER TABLE ... APPLY PATCHES`](/reference/statements/alter/apply-patches).
Once the settings are disabled, merges no longer keep `_block_number` and `_block_offset` of the rows, so the remaining patch parts stop matching them and these updates are lost.
</Note>
)", 0, allow_experimental_block_number_column) \
    DECLARE(Bool, enable_block_offset_column, false, R"(
Persists virtual column `_block_offset` on merges.

The setting can be set only when the table is created. It cannot be changed with `ALTER TABLE ... MODIFY SETTING` or `RESET SETTING`.
The only exception is disabling `enable_block_number_column` and `enable_block_offset_column` at once for a table that has both enabled.

<Note>
Before disabling them, apply the lightweight updates that are not materialized yet with [`ALTER TABLE ... APPLY PATCHES`](/reference/statements/alter/apply-patches).
Once the settings are disabled, merges no longer keep `_block_number` and `_block_offset` of the rows, so the remaining patch parts stop matching them and these updates are lost.
</Note>
)", 0) \
    DECLARE(MergeTreePartMinMaxIndexColumns, part_minmax_index_columns, MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY, R"(
Selects which columns the per-part min-max index covers. Each value enables an additional group of columns on top of the previous one.

Possible values:
- `partition_key_only` — only the partition-key columns are tracked.
- `with_block_number_offset` — partition-key columns plus the persisted `_block_number` and `_block_offset` virtual columns. Enables part-level pruning by these columns.
)", 0, \
        {"26.5", "partition_key_only", "partition_key_only", "New setting."}) \
    DECLARE(Bool, add_minmax_index_for_numeric_columns, false, R"(
When enabled, min-max (skipping) indices are added for all numeric columns
of the table.
)", 0, \
        {"25.1", false, false, "New setting"}) \
    DECLARE(Bool, add_minmax_index_for_string_columns, false, R"(
When enabled, min-max (skipping) indices are added for all string columns of the table.
)", 0, \
        {"25.1", false, false, "New setting"}) \
    DECLARE(Bool, add_minmax_index_for_temporal_columns, false, R"(
When enabled, min-max (skipping) indices are added for all Date, Date32, Time, Time64, DateTime and DateTime64 columns of the table
)", 0, \
        {"26.2", false, false, "New setting"}) \
    DECLARE(Bool, add_minmax_index_for_block_number_column, false, R"(
When enabled, an implicit min-max (skipping) index is added for the persistent virtual column `_block_number`.
Requires `enable_block_number_column = 1` to take effect. The index is built only during merges,
not during inserts: at insert time the block number is provisional and would index a constant.
)", 0, \
        {"26.5", false, false, "New setting."}) \
    DECLARE(Bool, add_minmax_index_for_block_offset_column, false, R"(
When enabled, an implicit min-max (skipping) index is added for the persistent virtual column `_block_offset`.
Requires `enable_block_offset_column = 1` to take effect. The index is built only during merges,
not during inserts.
)", 0, \
        {"26.5", false, false, "New setting."}) \
    DECLARE(String, auto_statistics_types, "basic, uniq_v2", R"(
Comma-separated list of statistics types to calculate automatically on all suitable columns.
Supported statistics types: basic, tdigest, countmin, uniq, uniq_v2.
The `minmax` statistics type is deprecated: it is a subset of `basic`, which should be used instead.
)", 0, \
        {"26.7", "basic, uniq_v2", "basic, uniq_v2", "26.7 replaced `minmax, uniq` with `basic, uniq_v2` (`basic` is a superset of the deprecated `minmax`, `uniq_v2` has less overhead on inserts, merges and memory). The change is recorded at 26.4, so that `compatibility` with 26.4 to 26.6 does not bring back `minmax, uniq`."}, \
        {"26.4", "", "basic, uniq_v2", "Enable auto statistics by default. 26.4 to 26.6 shipped `minmax, uniq`, but `compatibility` with these versions gives `basic, uniq_v2`: statistics affect only query planning, not results, and merging the large `uniq` states of every part makes query planning many times slower in newer versions."}, \
        {"25.10", "", "", "New setting"}) \
    DECLARE(UInt64, packed_skip_index_max_bytes, 1024 * 1024, R"(
Threshold (serialized on-disk bytes, i.e. after the substream's compression and hashing
chain) below which a skip-index substream is bundled into a single `skp_idx.packed`
archive per part instead of being written as a separate `skp_idx_<name>.idx2` / `.mrk2`
file. Substreams larger than this stay in the legacy per-file layout. The decision is
made independently per substream at write time, so a single part can have small indices
(e.g. `minmax`) packed and large ones (e.g. a heavy `bloom_filter`) per-file. Set to 0
to disable packing entirely. Defaults to 1 MiB, which bundles the typically small skip
indices into one archive per part and cuts the object count (and read requests) on object
storage, while leaving genuinely large substreams in the per-file layout.

Each skip-index substream actually consists of a data file and a marks file; both buffer
in memory up to the threshold before the spill decision is made. So peak memory while
writing scales with `2 * packed_skip_index_max_bytes * (number of substreams that stay
below the threshold)`.

Full-text indices are not supported by this setting and are never packed.

Packing reduces inode pressure when many skip indices are defined on a table (for example
with `add_minmax_index_for_numeric_columns`).

The on-disk format is self-describing: readers detect `skp_idx.packed` and serve packed
substreams from inside it transparently. Changing this setting affects newly written parts
only; existing parts retain whatever layout they had at write time.
)", BETA, \
        {"26.8", 0, 1024 * 1024, "Promote to BETA and enable by default: pack skip-index substreams whose serialized on-disk size is at most 1 MiB into a single `skp_idx.packed` archive per part, cutting object count and read requests on object storage. Larger substreams keep the standalone `skp_idx_<name>.idx2` / `.mrk2` layout. Set to 0 to restore the previous behavior (no packing)."}, \
        {"26.6", 0, 0, "New setting. Pack any skip-index substream whose serialized on-disk size is at most this many bytes into a single skp_idx.packed archive per part; larger substreams stay in the standalone skp_idx_<name>.idx2 / .mrk2 layout. Decision is made per substream at write time."}) \
    DECLARE(Bool, allow_summing_columns_in_partition_or_order_key, false, R"(
When enabled, allows summing columns in a SummingMergeTree table to be used in
the partition or sorting key.
)", 0, \
        {"25.4", true, false, "New setting to allow summing of partition or sorting key columns"}) \
    DECLARE(Bool, allow_coalescing_columns_in_partition_or_order_key, false, R"(
When enabled, allows coalescing columns in a CoalescingMergeTree table to be used in
the partition or sorting key.
)", 0, \
        {"25.6", false, false, "New setting to allow coalescing of partition or sorting key columns."}) \
    DECLARE(Bool, allow_dimensions_outside_sorting_key, false, R"(
In `AggregatingMergeTree`, background merges collapse rows that share the same value of the sorting
key, combining their aggregate states. A column that is neither part of the sorting key nor an
aggregate-state *measure* (`AggregateFunction` or `SimpleAggregateFunction`) is a *dimension*: after
a merge it keeps an arbitrary value of one of the collapsed rows, which silently produces wrong
results for queries that `GROUP BY` or filter on it (see
https://github.com/ClickHouse/ClickHouse/issues/751).

By default, such a schema is rejected when the table is created. Enable this setting if the column is
functionally dependent on the sorting key (so all collapsed rows share the same value) and the
behavior is intentional.

The check applies only to tables that actually aggregate (those with at least one aggregate-state
column) and is skipped when `allow_tuple_element_aggregation` is enabled.
)", 0, \
        {"26.7", true, false, "AggregatingMergeTree now rejects, at table creation, schemas where a column is neither part of the sorting key nor an aggregate-state measure; previously such schemas were accepted (the old behavior corresponds to the value 'true')."}) \
    DECLARE(Bool, shared_merge_tree_enable_keeper_parts_extra_data, true, R"(
Enables writing attributes into virtual parts and committing blocks in keeper
)", 0, \
        {"26.6", false, true, "Enable coordinated merges by default"}, \
        {"25.3", false, false, "New setting"}) \
    DECLARE(Bool, shared_merge_tree_activate_coordinated_merges_tasks, false, R"(
Activates rescheduling of coordinated merges tasks. It can be useful even when
shared_merge_tree_enable_coordinated_merges=0 because this will populate merge coordinator
statistics and help with cold start.
)", 0, \
        {"25.10", false, false, "New settings"}, \
        {"25.9", false, false, "New settings"}, \
        {"25.8", false, false, "New settings"}, \
        {"25.7", false, false, "New settings"}, \
        {"25.6", false, false, "New settings"}) \
    DECLARE(Bool, shared_merge_tree_enable_coordinated_merges, true, R"(
Enables coordinator-driven merge assignment for `SharedMergeTree`. The merge coordinator prepares merge entries and distributes them among active merge workers instead of relying only on independent merge selection.
)", 0, \
        {"26.6", false, true, "Enable coordinated merges by default"}, \
        {"25.5", false, false, "New setting"}) \
    DECLARE(UInt64Auto, shared_merge_tree_merge_coordinator_merges_prepare_count, Field("auto"), R"(
Number of merge entries that coordinator should prepare and distribute across workers.
When set to 'auto', equals the max number of merge tasks allowed on a single replica multiplied by the number of active replicas.
)", 0, \
        {"26.4", 100, "auto", "Make setting auto: max merge tasks per replica * number of active replicas"}, \
        {"25.5", 100, 100, "New setting"}) \
    DECLARE(Milliseconds, shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms, 10000, R"(
How often merge coordinator should sync with zookeeper to take fresh metadata
)", 0, \
        {"25.5", 10000, 10000, "New setting"}) \
    DECLARE(UInt64, shared_merge_tree_merge_coordinator_max_merge_request_size, 20, R"(
Number of merges that coordinator can request from MergerMutator at once
)", 0, \
        {"25.5", 20, 20, "New setting"}) \
    DECLARE(Milliseconds, shared_merge_tree_merge_coordinator_election_check_period_ms, 30000, R"(
Time between runs of merge coordinator election thread
)", 0, \
        {"25.5", 30000, 30000, "New setting"}) \
    DECLARE(Milliseconds, shared_merge_tree_merge_coordinator_min_period_ms, 1, R"(
Minimum time between runs of merge coordinator thread
)", 0, \
        {"25.5", 1, 1, "New setting"}) \
    DECLARE(Milliseconds, shared_merge_tree_merge_coordinator_max_period_ms, 10000, R"(
Maximum time between runs of merge coordinator thread
)", 0, \
        {"25.5", 10000, 10000, "New setting"}) \
    DECLARE(Float, shared_merge_tree_merge_coordinator_factor, 1.1f, R"(
Time changing factor for delay of coordinator thread
)", 0, \
        {"25.10", 1.1f, 1.1f, "Lower coordinator sleep time after load"}, \
        {"25.5", 1.1f, 1.1f, "New setting"}) \
    DECLARE(MergeCoordinatorDistributionAlgorithm, shared_merge_tree_merge_coordinator_distribution_algorithm, MergeCoordinatorDistributionAlgorithm::SAINTE_LAGUE, R"(
The algorithm used by the merge coordinator thread to distribute merges between replicas.

Possible values:

- `water_filling`
- `sainte_lague`
)", 0, \
        {"26.9", "sainte_lague", "sainte_lague", "Keep Sainte-Lague distribution regardless of `compatibility`.", CompatibilitySetting::Ignore}, \
        {"26.8", "water_filling", "sainte_lague", "Enable Sainte-Lague distribution by default."}, \
        {"26.7", "water_filling", "water_filling", "New setting which controls what algorithm is used by the merge coordinator to distribute merges between replicas"}) \
    DECLARE(Milliseconds, shared_merge_tree_merge_worker_fast_timeout_ms, 100, R"(
Timeout that merge worker thread will use if it is needed to update it's state after immediate action
)", 0, \
        {"25.5", 100, 100, "New setting"}) \
    DECLARE(Milliseconds, shared_merge_tree_merge_worker_regular_timeout_ms, 10000, R"(
Time between runs of merge worker thread
)", 0, \
        {"25.5", 10000, 10000, "New setting"}) \
    \
    /** Experimental/work in progress feature. Unsafe for production. */ \
    DECLARE(UInt64, part_moves_between_shards_enable, 0, R"(
Experimental/Incomplete feature to move parts between shards. Does not take
into account sharding expressions.
)", EXPERIMENTAL) \
    DECLARE(UInt64, part_moves_between_shards_delay_seconds, 30, R"(
Time to wait before/after moving parts between shards.
)", EXPERIMENTAL) \
    DECLARE(Bool, allow_remote_fs_zero_copy_replication, false, R"(
Don't use this setting in production, because it is not ready.
)", EXPERIMENTAL) \
    DECLARE(String, remote_fs_zero_copy_zookeeper_path, "/clickhouse/zero_copy", R"(
ZooKeeper path for zero-copy table-independent info.
)", EXPERIMENTAL) \
    DECLARE(Bool, remote_fs_zero_copy_path_compatible_mode, false, R"(
Run zero-copy in compatible mode during conversion process.
)", EXPERIMENTAL) \
    DECLARE(Bool, cache_temporarily_for_merges, false, R"(
Background merge and mutation reads use the filesystem cache as a temporary buffer: a miss is read into the cache and served from it, and the cache removes it when nobody holds it anymore, unless a reader or writer outside this mode used it. Only the experimental `ReaderExecutor` supports it; other readers bypass the cache. `force_read_through_cache_for_merges` takes precedence.
)", EXPERIMENTAL, \
        {"26.11", false, false, "New experimental setting."}) \
    DECLARE(Bool, force_read_through_cache_for_merges, false, R"(
Controls how background merge and mutation reads handle cache misses. When disabled, existing cached ranges are used, but missing ranges are read directly from the underlying storage without populating the cache. When enabled, missing ranges are read through and stored in the filesystem cache, and in the distributed cache when enabled. This can warm data for later reads, but also consumes cache capacity.
)", 0, \
        {"27.1", false, false, "The setting is production-ready. The default is unchanged."}) \
    DECLARE(Bool, cache_populated_by_fetch, false, R"(
<Note>
This setting applies only to ClickHouse Cloud.
</Note>

When `cache_populated_by_fetch` is disabled (the default setting), new data
parts are loaded into the filesystem cache only when a query is run that requires
those parts.

If enabled, `cache_populated_by_fetch` will instead cause all nodes to load
new data parts from storage into their filesystem cache without requiring a query
to trigger such an action.

**See Also**

- [ignore_cold_parts_seconds](/reference/settings/session-settings/ignore#ignore_cold_parts_seconds)
- [prefer_warmed_unmerged_parts_seconds](/reference/settings/session-settings/prefer#prefer_warmed_unmerged_parts_seconds)
- [cache_warmer_threads](/reference/settings/session-settings/other#cache_warmer_threads)
)", 0) \
    DECLARE(String, cache_populated_by_fetch_filename_regexp, "", R"(
<Note>
This setting applies only to ClickHouse Cloud.
</Note>

If not empty, only files that match this regex will be prewarmed into the cache after fetch (if `cache_populated_by_fetch` is enabled).
)", 0, \
        {"25.6", "", "", "New setting"}) \
    DECLARE(Bool, allow_experimental_replacing_merge_with_cleanup, false, R"(
Allow experimental CLEANUP merges for ReplacingMergeTree with `is_deleted`
column. When enabled, allows using `OPTIMIZE ... FINAL CLEANUP` to manually
merge all parts in a partition down to a single part and removing any
deleted rows.

Also allows enabling such merges to happen automatically in the background
with settings `min_age_to_force_merge_seconds`,
`min_age_to_force_merge_on_partition_only` and
`enable_replacing_merge_with_cleanup_for_min_age_to_force_merge`.
)", EXPERIMENTAL) \
    DECLARE(Bool, enable_replacing_merge_with_cleanup_for_min_age_to_force_merge, false, R"(
Whether to use CLEANUP merges for ReplacingMergeTree when merging partitions
down to a single part. Requires `allow_experimental_replacing_merge_with_cleanup`,
`min_age_to_force_merge_seconds` and `min_age_to_force_merge_on_partition_only`
to be enabled.

Possible values:
- `true`
- `false`
)", EXPERIMENTAL, \
        {"25.3", false, false, "New setting to allow automatic cleanup merges for ReplacingMergeTree"}) \
    DECLARE(Bool, allow_commit_order_projection, false, R"(
Enables commit-order projections that store `_block_number` and `_block_offset` virtual columns, preserving original insertion order through merges.
Requires `enable_block_number_column` and `enable_block_offset_column` to be enabled.
)", EXPERIMENTAL, \
        {"26.4", false, false, "New setting"}) \
    DECLARE(Bool, enable_adaptive_codec_selection, true, R"(
When enabled, merges and mutations choose a codec per block for columns that use the default codec (no `CODEC` clause, or `CODEC(Default)`).
The candidates are the table's default codec (see the `default_compression_codec` setting), `NONE`, and specialized codecs suited to the column type, each on its own and, when the default codec is a general-purpose compression such as `LZ4` or `ZSTD`, followed by it.
The smallest output wins and incompressible blocks are stored raw. The choice is made on one block in every `adaptive_codec_selection_period` blocks and reused for the blocks in between.
A column whose default codec includes encryption (e.g. `AES_128_GCM_SIV`) is never selected adaptively, so encryption is always applied.
Per-block codecs are reported by the [`mergeTreeCodecBlockCounts`](/reference/functions/table-functions/mergeTreeCodecBlockCounts) table function.
The [adaptive codec selection guide](/guides/clickhouse/data-modelling/compression/adaptive-codec-selection) has examples.
)", 0, \
        {"26.12", false, true, "Adaptive codec selection is production-ready and enabled by default."}, \
        {"26.11", false, false, "Adaptive codec selection was moved to Beta."}, \
        {"26.8", false, false, "New setting."}) \
    DECLARE(NonZeroUInt64, adaptive_codec_selection_period, 8, R"(
Pricing a block means compressing it with every candidate codec and keeping the smallest output. With `enable_adaptive_codec_selection`, a column stream is split into windows of this many blocks. One block per window is the sample, it is priced and the other blocks reuse its winner.
A block reusing the winner is re-priced when the winner writes more per source byte than the runner-up did on the priced block. When nothing shrank the priced block there is no winner, so the next block is priced.
A priced block is never larger than the default codec would make it, a block reusing the winner may be.
`1` prices every block. Compact parts always price every block.
The profile events `AdaptiveCodecBlocksPriced`, `AdaptiveCodecBlocksRepriced` and `AdaptiveCodecBlocksReused` count the blocks of each kind per merge or mutation in `system.part_log`.
`AdaptiveCodecBytesDefault` and `AdaptiveCodecBytesWritten` sum the default codec's size and the written size of the sample blocks, so their ratio is the saving of adaptive selection, exact with period `1`.
Streams whose only candidates are the default codec and `NONE` are not counted.
)", 0, \
        {"26.12", 8, 8, "Adaptive codec selection is production-ready. The default is unchanged."}, \
        {"26.11", 8, 8, "New setting"}) \
    DECLARE(Bool, notify_newest_block_number, false, R"(
Notify newest block number to SharedJoin or SharedSet. Only in ClickHouse Cloud.
)", EXPERIMENTAL, \
        {"25.1", false, false, "Cloud sync"}) \
    DECLARE(UInt64, shared_merge_tree_virtual_parts_discovery_batch, 16, R"(
How many partition discoveries should be packed into batch
)", 0, \
        {"26.11", 1, 16, "Increase the default", CompatibilitySetting::Ignore}, \
        {"25.8", 1, 1, "New setting"}) \
    DECLARE(Bool, shared_merge_tree_enable_automatic_empty_partitions_cleanup, true, R"(
Enabled cleanup of Keeper entries of empty partition.
)", 0, \
        {"26.2", false, true, "Enable by default"}, \
        {"25.9", false, false, "New setting"}) \
    DECLARE(Seconds, shared_merge_tree_empty_partition_lifetime, 86400, R"(
How many seconds partition will be stored in keeper if it has no parts.
)", 0, \
        {"25.9", 86400, 86400, "New setting"}) \
    \
    /** Compress marks and primary key. */ \
    DECLARE(Bool, compress_marks, true, R"(
Marks support compression, reduce mark file size and speed up network
transmission.
)", 0) \
    DECLARE(Bool, compress_primary_key, true, R"(
Primary key support compression, reduce primary key file size and speed up
network transmission.
)", 0) \
    DECLARE(String, marks_compression_codec, "ZSTD(3)", R"(
Compression encoding used by marks, marks are small enough and cached, so
the default compression is ZSTD(3).
)", 0) \
    DECLARE(String, primary_key_compression_codec, "ZSTD(3)", R"(
Compression encoding used by primary, primary key is small enough and cached,
so the default compression is ZSTD(3).
)", 0) \
    DECLARE(NonZeroUInt64, marks_compress_block_size, 65536, R"(
Size, in uncompressed bytes, of blocks used when writing compressed mark files for new or rewritten data parts. Applies only when `compress_marks` is enabled. This controls compression framing and buffering; it does not change index granularity.
)", 0) \
    DECLARE(NonZeroUInt64, primary_key_compress_block_size, 65536, R"(
Size, in uncompressed bytes, of blocks used when writing a compressed primary-key index for new or rewritten data parts. Applies only when `compress_primary_key` is enabled. This controls compression framing and buffering; it does not change the primary key or index granularity.
)", 0) \
    DECLARE(Bool, primary_key_lazy_load, true, R"(Load primary key in memory on
    first use instead of on table initialization. This can save memory in the
    presence of a large number of tables.
)", 0) \
    DECLARE(Float, primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns, 0.9f, R"(
If the value of a column of the primary key in data part changes at least in
this ratio of times, skip loading next columns in memory. This allows to save
memory usage by not loading useless columns of the primary key.
)", 0) \
    DECLARE(Bool, use_primary_key_cache, false, R"(Use cache for primary index
    instead of saving all indexes in memory. Can be useful for very large tables
)", 0, \
        {"24.12", false, false, "New setting"}) \
    DECLARE(Bool, prewarm_primary_key_cache, false, R"(If true primary index
    cache will be prewarmed by saving marks to mark cache on inserts, merges,
    fetches and on startup of server
)", 0, \
        {"24.12", false, false, "New setting"}) \
    DECLARE(Bool, prewarm_mark_cache, false, R"(If true mark cache will be
    prewarmed by saving marks to mark cache on inserts, merges, fetches and on
    startup of server
)", 0) \
    DECLARE(Bool, prewarm_statistics_cache, false, R"(If true the statistics cache
    will be prewarmed by loading the column statistics of data parts on inserts,
    merges, fetches and on startup of server. Without it the statistics of a part
    are loaded into the cache by the first query that needs them.
)", 0, \
        {"26.11", false, false, "New setting to prewarm the statistics cache with the column statistics of new data parts and on startup. The statistics cache is now per data part and column instead of a snapshot of the whole table; the settings `refresh_statistics_interval` and `use_statistics_cache` are obsolete."}) \
    DECLARE(String, columns_to_prewarm_mark_cache, "", R"(
List of columns to prewarm mark cache for (if enabled). Empty means all columns
)", 0) \
    DECLARE(UInt64, min_bytes_to_prewarm_caches, 0, R"(
Minimal size (uncompressed bytes) to prewarm mark cache and primary index cache
for new parts
)", 0, \
        {"24.12", 0, 0, "New setting"}) \
    /** Projection settings. */ \
    DECLARE(UInt64, max_projections, 25, R"(
The maximum number of merge tree projections.
)", 0) \
    DECLARE(LightweightMutationProjectionMode, lightweight_mutation_projection_mode, LightweightMutationProjectionMode::THROW, R"(
By default, lightweight delete `DELETE` does not work for tables with
projections. This is because rows in a projection may be affected by a
`DELETE` operation. So the default value would be `throw`. However, this
option can change the behavior. With the value either `drop` or `rebuild`,
deletes will work with projections. `drop` would delete the projection so it
might be fast in the current query as projection gets deleted but slow in
future queries as no projection attached. `rebuild` would rebuild the
projection which might affect the performance of the current query, but
might speedup for future queries. A good thing is that these options would
only work in the part level, which means projections in the part that don't
get touched would stay intact instead of triggering any action like
drop or rebuild.

Possible values:
- `throw`
- `drop`
- `rebuild`
)", 0) \
    DECLARE(DeduplicateMergeProjectionMode, deduplicate_merge_projection_mode, DeduplicateMergeProjectionMode::THROW, R"(
Whether to allow create projection for the table with non-classic MergeTree,
that is not (Replicated, Shared) MergeTree. Ignore option is purely for
compatibility which might result in incorrect answer. Otherwise, if allowed,
what is the action when merge projections, either drop or rebuild. So classic
MergeTree would ignore this setting. It also controls `OPTIMIZE DEDUPLICATE`
as well, but has effect on all MergeTree family members. Similar to the
option `lightweight_mutation_projection_mode`, it is also part level.

Possible values:
- `ignore`
- `throw`
- `drop`
- `rebuild`
)", 0, \
        {"24.8", "ignore", "throw", "Do not allow to create inconsistent projection"}) \
    DECLARE(Bool, allow_vector_similarity_index_in_specialized_merge_tree, false, R"(
Whether a `vector_similarity` index may be created on a `MergeTree`-family engine other than `MergeTree` / `ReplicatedMergeTree`,
e.g. `ReplacingMergeTree` or `CollapsingMergeTree`. With such engines, `SELECT ... FINAL` that uses the index may return wrong results.
The setting is checked only when an index is created, so existing tables and `ATTACH` are not affected.
)", 0, \
        {"26.11", true, false, "New setting. Vector similarity indexes are no longer allowed on specialized MergeTree engines by default"}) \
    DECLARE(AlterColumnSecondaryIndexMode, alter_column_secondary_index_mode, AlterColumnSecondaryIndexMode::REBUILD, R"(
Configures whether to allow `ALTER` commands that modify columns covered by secondary indices, and what action to take if
they are allowed. By default, such `ALTER` commands are allowed and the indices are rebuilt.

Possible values:
- `rebuild` (default): Rebuilds any secondary indices affected by the column in the `ALTER` command.
- `throw`: Prevents any `ALTER` of columns covered by **explicit** secondary indices by throwing an exception. Implicit indices are excluded from this restriction and will be rebuilt.
- `drop`: Drop the dependent secondary indices. The new parts won't have the indices, requiring `MATERIALIZE INDEX` to recreate them.
- `compatibility`: Matches the original behaviour: `throw` on `ALTER ... MODIFY COLUMN` and `rebuild` on `ALTER ... UPDATE/DELETE`.
- `ignore`: Intended for expert usage. It will leave the indices in an inconsistent state, allowing incorrect query results.
)", 0, \
        {"25.12", "compatibility", "rebuild", "Change the behaviour to allow ALTER `column` when they have dependent secondary indices"}) \
    /** Part loading settings. */           \
    DECLARE(Bool, columns_and_secondary_indices_sizes_lazy_calculation, true, R"(
Calculate columns and secondary indices sizes lazily on first request instead
of on table initialization.
)", 0, \
        {"25.2", true, true, "New setting to calculate columns and indices sizes lazily"}) \
    DECLARE(String, default_compression_codec, "", R"(
Specifies the default compression codec to be used if none is defined for a particular column in the table declaration.
Compression codec selecting order for a column:
    1. Compression codec defined for the column in the table declaration
    2. Compression codec defined in `default_compression_codec` (this setting)
    3. Default compression codec defined in `compression` settings

The codec combinator `FirstApplicable` selects a codec for the data type of every column (and every stream of it),
e.g. `FirstApplicable(PCO, ZSTD(3))` compresses numbers with `PCO` and other data with `ZSTD(3)`. At least one of its
alternatives must be applicable to any data type, and lossy codecs are not allowed among them.

Since version 27.1, a codec that is applicable only to some data types, such as `T64`, `DoubleDelta` or `FPC`, is
rejected here unless it is inside `FirstApplicable`, because the other columns could not be compressed with it.
`Delta` and `Gorilla` are accepted: without a data type they compress values of one byte.
Enabling `allow_suspicious_codecs` skips this check.

Default value: an empty string (not defined).
)", 0, \
        {"25.4", "", "", "New setting"}) \
    DECLARE(SearchOrphanedPartsDisks, search_orphaned_parts_disks, SearchOrphanedPartsDisks::ANY, R"(
ClickHouse scans all disks for orphaned parts upon any ATTACH or CREATE table
in order to not allow to miss data parts at undefined (not included in policy) disks.
Orphaned parts originates from potentially unsafe storage reconfiguration, e.g. if a disk was excluded from storage policy.
This setting limits scope of disks to search by traits of the disks.

Possible values:
- any - scope is not limited.
- local - scope is limited by local disks .
- none - empty scope, do not search
)", 0, \
        {"25.8", "any", "any", "New setting"}) \
    DECLARE(UniqueKeyConflictAction, unique_key_conflict_action, UniqueKeyConflictAction::Overwrite, R"(
For `UNIQUE KEY` tables, how an INSERT resolves a key that already exists live in the partition:

- `overwrite` — the incoming row supersedes the existing live row (UPSERT). Default.
- `ignore` — the existing row is kept and the conflicting incoming row is dropped.
- `abort` — the INSERT fails on the first live duplicate and publishes nothing.

The policy is a property of the table, so every writer is held to it. Note that an INSERT is
atomic only when it produces a single part, so `abort` may reject one part of a multi-part
INSERT after earlier parts committed, exactly as plain MergeTree does.
)", EXPERIMENTAL, \
        {"26.10", "overwrite", "overwrite", "New table setting: how an INSERT on a UNIQUE KEY table resolves a key already live in the partition (overwrite / ignore / abort)"}) \
    DECLARE(UInt64, distributed_index_analysis_min_parts_to_activate, 10, R"(
Minimal number of parts to activated distributed index analysis
)", EXPERIMENTAL, \
        {"26.2", 10, 10, "New setting"}) \
    DECLARE(UInt64, distributed_index_analysis_min_indexes_bytes_to_activate, 1_GiB, R"(
Minimal index sizes (data skipping and primary key) on disk (but uncompressed) to activated distributed index analysis
)", EXPERIMENTAL, \
        {"26.2", 1_GiB, 1_GiB, "New setting"}) \
    DECLARE(NonZeroUInt64, clone_replica_zookeeper_create_get_part_batch_size, zkutil::MULTI_BATCH_SIZE, R"(
Batch size for ZooKeeper multi-create get-part requests when cloning replica.
)", 0, \
        {"26.2", 1, 100, "New setting"}) \
    DECLARE(Bool, table_readonly, false, R"(
If set to true, the table is in read-only mode.

All foreground operations that would modify the table are rejected: inserts, mutations, `OPTIMIZE`, and the data-mutating partition commands
(`ATTACH`/`MOVE`/`DROP`/`DROP DETACHED`/`FETCH`/`REPLACE PARTITION`, as well as `MOVE PARTITION ... TO TABLE` targeting this table). Operations
that do not modify the table's data, such as `FREEZE`/`UNFREEZE` and `FORGET PARTITION`, remain allowed.

Since version 26.12, a `RESTORE` of data into the table is rejected as well. Only a `RESTORE` with the setting
`create_table = 'create'` is allowed, because it creates the table. Use that setting to restore a backup of a read-only table.

Background work that modifies table data is not scheduled: regular merges, TTL merges (`DELETE`/`MOVE`/recompression), recompression merges, background mutations,
and background part moves are all suppressed. As a consequence, a table with a TTL no longer reclaims or moves its expired data while this setting
is enabled. Cleanup is stopped, waiting for an active cleanup iteration to finish. The asynchronous loading of outdated (inactive) parts that a
writable table performs after start is suspended if it is still pending: no further part is loaded, including the loads that were already queued
but had not started, and the parts that remain unloaded are loaded once the setting is turned off again. The background workers are disabled
before the `ALTER` that enables the setting commits it, so no cleanup or part load starts on a table that is already durably read-only. Other
operations already in progress, including the loading of the parts that had already started, may finish.

Streaming reads (`SELECT ... STREAM`) keep working: the background job that serves their subscriptions only reads parts and runs on read-only tables as well.

The setting can always be toggled back with `ALTER TABLE ... MODIFY SETTING table_readonly = 0` (or `RESET SETTING`). The background workers
that a read-only table never started are started at that point, so merges, mutations, moves, TTL, and cleanup resume without a server restart.
Outdated (inactive) parts are loaded before cleanup can remove empty parts that cover them. The table stays read-only for concurrent queries for
the whole duration of that `ALTER`: it accepts writes again only once the statement returned, not already when its metadata was committed.
This setting is not supported for `ReplicatedMergeTree`.
)", 0, \
        {"26.3", false, false, "New setting to mark table as read-only, preventing inserts and modifications"}) \
    DECLARE(Bool, leader_election, false, R"(
Enable leader election for non-replicated MergeTree tables on shared `S3` object storage.
When enabled, the table uses conditional writes on the object storage to elect a single leader among
multiple server instances sharing the same data. Only the leader can perform writes and merges.
Mutations (`ALTER TABLE ... UPDATE`/`DELETE`) and lightweight updates are not supported: they are rejected on every node.
Follower instances act as read-only replicas. The leader removes a part replaced by a merge
from storage after `old_parts_lifetime` has passed, and it does not know which parts the queries on the followers
still read: a query on a follower that still reads such a part can fail with an exception.
Requires every disk in the storage policy to be an `S3`
object storage disk with `metadata_type = plain_rewritable` — the only metadata layout currently
accepted — so that after a failover the new leader sees the parts written by the previous leader.
The storage policy must have exactly one disk: a policy with several disks is rejected at creation.
The disks must also have the metadata snapshot disabled (`metadata_snapshot_enabled = false`, which is not the default),
because every node that writes to the disk publishes the snapshot of the whole disk without coordination.
The disks must also have hard links disabled (`enable_hard_links = false`, which is not the default),
because the link counts of blobs shared between directories are not coordinated between nodes.
Tables on disks with any other metadata layout, including the default per-replica
`metadata_type = local`, are rejected at creation.
(`Azure` object storage is implemented but not yet test-covered, so it is rejected for now.)
This setting is not supported for `ReplicatedMergeTree`: such a table is rejected at create and attach whenever its
effective value of the setting is on, including when it is only inherited from a server-wide default.
The setting has to be stated in the `SETTINGS` clause of the table: a table of the `MergeTree` family whose definition
does not state it is rejected at create and attach when the server-wide `merge_tree` section enables it, because the
ownership of the data of a table must not change with the configuration of the server. So do not enable the setting
in the server-wide `merge_tree` section: the tables of the server, the tables of the `system` database included,
would fail to attach on the next restart.
)", EXPERIMENTAL, \
        {"27.1", false, false, "New setting to enable leader election for non-replicated MergeTree tables on shared object storage"}) \
    DECLARE(Seconds, leader_election_heartbeat_interval, 10, R"(
Interval in seconds between leader election heartbeats. The leader renews its lease at this interval,
and followers check for an expired lease at this interval. Only takes effect when `leader_election` is enabled.
)", EXPERIMENTAL, \
        {"27.1", 10, 10, "New setting to control leader lease renewal interval"}) \
    DECLARE(Seconds, leader_election_session_timeout, 30, R"(
Session timeout in seconds for leader election. If the leader does not renew its lease within this period,
a follower will assume that the leader is dead and try to claim leadership. Must be at least 3x
`leader_election_heartbeat_interval`. Only takes effect when `leader_election` is enabled.
Expiry is measured on each node's own monotonic clock, from the moment it first observed the
current version of the lease, so the wall clocks of the participating nodes do not need to be
synchronized. A node that has just started waits a full session timeout before it can take over
an orphaned lease. The lease records the session timeout of the node that wrote it, and if the nodes
sharing the table use different values, a node waits for the longer of its own and the writer's.
)", EXPERIMENTAL, \
        {"27.1", 30, 30, "New setting to control leader lease expiry threshold"}) \
    DECLARE(Bool, materialize_projections_on_insert, true, R"(
When enabled, INSERTs create new parts with projections.
Otherwise, they can be created by explicit [MATERIALIZE PROJECTION](/reference/statements/alter/projection#materialize-projection)
or during merges with [materialize_projections_on_merge](/reference/settings/merge-tree-settings/materialize-projections#materialize_projections_on_merge).
)", 0, \
        {"26.6", true, true, "New setting"}) \
    DECLARE(Bool, materialize_projections_on_merge, false, R"(
When enabled, a merge rebuilds a projection that is missing from all of its source parts (for example because they were
inserted with `materialize_projections_on_insert = 0`), so the merged part has the projection.

Merges still only combine parts that share the same set of projections. To backfill a projection to all existing parts,
use an explicit [MATERIALIZE PROJECTION](/reference/statements/alter/projection#materialize-projection). Projections
are also created during INSERTs with [materialize_projections_on_insert](/reference/settings/merge-tree-settings/materialize-projections#materialize_projections_on_insert).
)", 0, \
        {"26.6", false, false, "New setting"}) \

#define MAKE_OBSOLETE_MERGE_TREE_SETTING(M, TYPE, NAME, DEFAULT, ...) \
    M(TYPE, NAME, DEFAULT, "Obsolete setting, does nothing.", SettingsTierType::OBSOLETE __VA_OPT__(,) __VA_ARGS__)

#define OBSOLETE_MERGE_TREE_SETTINGS(M, ALIAS) \
    /** Obsolete settings that do nothing but left for compatibility reasons. */ \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, min_relative_delay_to_yield_leadership, 120) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Seconds, refresh_statistics_interval, 300, \
        {"26.2", 0, 300, "Enable statistics cache"}, \
        {"25.11", 0, 0, "New setting"}) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, check_delay_period, 60) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, replicated_max_parallel_sends, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, replicated_max_parallel_sends_for_table, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, replicated_max_parallel_fetches, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, replicated_max_parallel_fetches_for_table, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, write_final_mark, true) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, min_bytes_for_compact_part, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, min_rows_for_compact_part, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, in_memory_parts_enable_wal, true) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, write_ahead_log_max_bytes, 1024 * 1024 * 1024) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, write_ahead_log_bytes_to_fsync, 100ULL * 1024 * 1024) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, write_ahead_log_interval_ms_to_fsync, 100) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, in_memory_parts_insert_sync, false) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, MaxThreads, max_part_loading_threads, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, MaxThreads, max_part_removal_threads, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, use_metadata_cache, false) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, merge_tree_enable_clear_old_broken_detached, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, merge_tree_clear_old_broken_detached_parts_ttl_timeout_seconds, 1ULL * 3600 * 24 * 30) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Seconds, replicated_fetches_http_connection_timeout, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Seconds, replicated_fetches_http_send_timeout, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Seconds, replicated_fetches_http_receive_timeout, 0) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, replicated_max_parallel_fetches_for_host, DEFAULT_COUNT_OF_HTTP_CONNECTIONS_PER_ENDPOINT) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, CleanDeletedRows, clean_deleted_rows, CleanDeletedRows::Never) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, max_digestion_size_per_segment, 256_MiB, \
        {"25.8", 256_MiB, 256_MiB, "Obsolete setting"}) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, kill_delay_period, 30) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, kill_delay_period_random_add, 10) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, kill_threads, 128) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, UInt64, cleanup_threads, 128) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, allow_experimental_reverse_key, false, \
        {"24.12", false, false, "New setting"}) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, use_async_block_ids_cache, true) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, shared_merge_tree_virtual_parts_partition_atomic_discovery, true, \
        {"26.7", false, true, "New setting"}) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, use_minimalistic_checksums_in_zookeeper, true) \
    MAKE_OBSOLETE_MERGE_TREE_SETTING(M, Bool, use_minimalistic_part_header_in_zookeeper, true) \

    /// Settings that should not change after the creation of a table.
    /// NOLINTNEXTLINE
#define APPLY_FOR_IMMUTABLE_MERGE_TREE_SETTINGS(MACRO) \
    MACRO(index_granularity)                           \

#define LIST_OF_MERGE_TREE_SETTINGS(M, ALIAS) \
    MERGE_TREE_SETTINGS(M, ALIAS)             \
    OBSOLETE_MERGE_TREE_SETTINGS(M, ALIAS)

// clang-format on

DECLARE_SETTINGS_TRAITS(MergeTreeSettingsTraits, LIST_OF_MERGE_TREE_SETTINGS, MERGETREE_SETTINGS_SUPPORTED_TYPES)

/** Settings for the MergeTree family of engines.
  * Could be loaded from config or from a CREATE TABLE query (SETTINGS clause).
  */
struct MergeTreeSettingsImpl : public BaseSettings<MergeTreeSettingsTraits>
{
    /// NOTE: will rewrite the AST to add immutable settings.
    void loadFromQuery(ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database, bool stored_definition);

    void addImmutableSettingsIfAbsent(SettingsChanges & changes) const;

    /// Check that the values are sane taking also query-level settings into account.
    void sanityCheck(size_t background_pool_tasks, bool background_pool_auto_lowered) const;

    /// Subscript operators so that MergeTreeSetting::NAME can be used inside Impl methods.
    /// Delegate to `BaseSettings::operator[]` so the Impl->Data subobject offset is handled
    /// by a real derived-to-base static_cast (offsets are stored relative to `Data`, not Impl).
#define IMPL_SUBSCRIPT_OP_(CLASS_NAME, TYPE) \
    const SettingField##TYPE & operator[](CLASS_NAME##TYPE t) const \
    { return BaseSettings::operator[](t); } \
    SettingField##TYPE & operator[](CLASS_NAME##TYPE t) \
    { return BaseSettings::operator[](t); }
    MERGETREE_SETTINGS_SUPPORTED_TYPES(MergeTreeSettings, IMPL_SUBSCRIPT_OP_)
#undef IMPL_SUBSCRIPT_OP_
};


IMPLEMENT_SETTINGS_TRAITS_CUSTOM_IMPL(MergeTreeSettingsTraits, LIST_OF_MERGE_TREE_SETTINGS, MergeTreeSettings, MergeTreeSetting)

void MergeTreeSettingsImpl::loadFromQuery(
    ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database, bool stored_definition)
{
    if (storage_def.settings)
    {
        try
        {
            auto changes = storage_def.settings->changes;
            MergeTreeSettings::resolveDiskSetting(changes, context, is_loading_from_existing_metadata, for_system_database, stored_definition);

            if (checkMergeTreeDiskSettings(changes, context, is_loading_from_existing_metadata) && has("storage_policy"))
                resetToDefault("storage_policy");

            applyChanges(changes);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::UNKNOWN_SETTING)
                e.addMessage("for storage " + storage_def.engine->name);
            throw;
        }
    }
    else
    {
        auto settings_ast = make_intrusive<ASTSetQuery>();
        settings_ast->is_standalone = false;
        storage_def.set(storage_def.settings, settings_ast);
    }

    addImmutableSettingsIfAbsent(storage_def.settings->changes);
}

void MergeTreeSettingsImpl::addImmutableSettingsIfAbsent(SettingsChanges & changes) const
{
#define ADD_IF_ABSENT(NAME)                                                                                   \
    if (std::find_if(changes.begin(), changes.end(),                                                          \
                  [](const SettingChange & c) { return c.name == #NAME; })                                    \
            == changes.end())                                                                                 \
        changes.push_back(SettingChange{#NAME, (*this)[MergeTreeSetting::NAME].value});

    APPLY_FOR_IMMUTABLE_MERGE_TREE_SETTINGS(ADD_IF_ABSENT)
#undef ADD_IF_ABSENT

    /// `leader_election` decides who owns the table's shared data: a node that loads the same table with
    /// it disabled accepts unfenced writes and deletes the shared data on `DROP TABLE`, and the cleanup of a
    /// dropped table whose storage cannot be loaded learns the setting from the stored definition
    /// (`DatabaseCatalog::enqueueDroppedTableCleanup`). So the definition of the table is the only place that
    /// enables it: a table does not take the enabled value from the server's `merge_tree` section.
    if ((*this)[MergeTreeSetting::leader_election]
        && std::find_if(changes.begin(), changes.end(), [](const SettingChange & c) { return c.name == "leader_election"; })
            == changes.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The definition of the table does not state the `leader_election` setting, while the server-wide "
            "default (the `merge_tree` section of the configuration) enables it. A table does not take "
            "this setting from the server-wide default, because the ownership of its data must not change with "
            "the configuration of the server. Add `leader_election = 1` or `leader_election = 0` to the `SETTINGS` "
            "of the table definition, or remove the setting from the server-wide default");
}

void MergeTreeSettingsImpl::sanityCheck(size_t background_pool_tasks, bool background_pool_auto_lowered) const
{
    /// Skip these checks when the background pool was auto-lowered by the low-memory heuristic
    /// AND the corresponding table-level threshold is at its default. On small systems the pool
    /// may be tuned below the default thresholds, and we do not want to fail table creation in
    /// that mode. However, if the operator explicitly overrides one of these thresholds at the
    /// table level, the check must still fire so a misconfiguration that would silently disable
    /// mutations or merge sizing is caught early.
    if ((*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_mutation] > background_pool_tasks
        && !(background_pool_auto_lowered && !(*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_mutation].changed))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of 'number_of_free_entries_in_pool_to_execute_mutation' setting"
            " ({}) (default values are defined in <merge_tree> section of config.xml"
            " or the value can be specified per table in SETTINGS section of CREATE TABLE query)"
            " is greater than the value of 'background_pool_size'*'background_merges_mutations_concurrency_ratio'"
            " ({}) (the value is defined in users.xml for default profile)."
            " This indicates incorrect configuration because mutations cannot work with these settings.",
            (*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_mutation].value,
            background_pool_tasks);
    }

    if ((*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_lower_max_size_of_merge] > background_pool_tasks
        && !(background_pool_auto_lowered && !(*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_lower_max_size_of_merge].changed))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of 'number_of_free_entries_in_pool_to_lower_max_size_of_merge' setting"
            " ({}) (default values are defined in <merge_tree> section of config.xml"
            " or the value can be specified per table in SETTINGS section of CREATE TABLE query)"
            " is greater than the value of 'background_pool_size'*'background_merges_mutations_concurrency_ratio'"
            " ({}) (the value is defined in users.xml for default profile)."
            " This indicates incorrect configuration because the maximum size of merge will be always lowered.",
            (*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_lower_max_size_of_merge].value,
            background_pool_tasks);
    }

    if ((*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_optimize_entire_partition] > background_pool_tasks
        && !(background_pool_auto_lowered && !(*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_optimize_entire_partition].changed))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of 'number_of_free_entries_in_pool_to_execute_optimize_entire_partition' setting"
            " ({}) (default values are defined in <merge_tree> section of config.xml"
            " or the value can be specified per table in SETTINGS section of CREATE TABLE query)"
            " is greater than the value of 'background_pool_size'*'background_merges_mutations_concurrency_ratio'"
            " ({}) (the value is defined in users.xml for default profile)."
            " This indicates incorrect configuration because the maximum size of merge will be always lowered.",
            (*this)[MergeTreeSetting::number_of_free_entries_in_pool_to_execute_optimize_entire_partition].value,
            background_pool_tasks);
    }

    /// Only the Simple and StochasticSimple selectors read min_partition_age_to_force_merge_seconds,
    /// so only they can pre-empt the whole-partition (final) merge with a regular one.
    const auto merge_selector_algorithm = (*this)[MergeTreeSetting::merge_selector_algorithm].value;
    if ((*this)[MergeTreeSetting::min_partition_age_to_force_merge_seconds]
        && (*this)[MergeTreeSetting::min_age_to_force_merge_on_partition_only]
        && (*this)[MergeTreeSetting::min_age_to_force_merge_seconds]
        && (merge_selector_algorithm == MergeSelectorAlgorithm::SIMPLE
            || merge_selector_algorithm == MergeSelectorAlgorithm::STOCHASTIC_SIMPLE))
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Setting 'min_partition_age_to_force_merge_seconds' cannot be combined with "
            "'min_age_to_force_merge_seconds' + 'min_age_to_force_merge_on_partition_only' under the Simple or "
            "StochasticSimple merge selector: the latter merges a whole partition at once, and only that merge is "
            "marked final, which is what enables ReplacingMergeTree cleanup. Use one of the two mechanisms: "
            "'min_age_to_force_merge_on_partition_only' for partitions that fit into a single merge, "
            "'min_partition_age_to_force_merge_seconds' for partitions that do not.");
    }

    // Zero index_granularity is nonsensical.
    if ((*this)[MergeTreeSetting::index_granularity] < 1)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "index_granularity: value {} makes no sense",
            (*this)[MergeTreeSetting::index_granularity].value);
    }

    if ((*this)[MergeTreeSetting::shared_merge_tree_range_for_merge_window_size] < 1)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "shared_merge_tree_range_for_merge_window_size: value {} makes no sense",
            (*this)[MergeTreeSetting::shared_merge_tree_range_for_merge_window_size].value);
    }

    // The min_index_granularity_bytes value is 1024 b and index_granularity_bytes is 10 mb by default.
    // If index_granularity_bytes is not disabled i.e > 0 b, then always ensure that it's greater than
    // min_index_granularity_bytes. This is mainly a safeguard against accidents whereby a really low
    // index_granularity_bytes SETTING of 1b can create really large parts with large marks.
    if ((*this)[MergeTreeSetting::index_granularity_bytes] > 0 && (*this)[MergeTreeSetting::index_granularity_bytes] < (*this)[MergeTreeSetting::min_index_granularity_bytes])
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "index_granularity_bytes: {} is lower than specified min_index_granularity_bytes: {}",
            (*this)[MergeTreeSetting::index_granularity_bytes].value,
            (*this)[MergeTreeSetting::min_index_granularity_bytes].value);
    }

    // If min_bytes_to_rebalance_partition_over_jbod is not disabled i.e > 0 b, then always ensure that
    // it's not less than min_bytes_to_rebalance_partition_over_jbod. This is a safeguard to avoid tiny
    // parts to participate JBOD balancer which will slow down the merge process.
    if ((*this)[MergeTreeSetting::min_bytes_to_rebalance_partition_over_jbod] > 0
        && (*this)[MergeTreeSetting::min_bytes_to_rebalance_partition_over_jbod] < (*this)[MergeTreeSetting::max_bytes_to_merge_at_max_space_in_pool] / 1024)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "min_bytes_to_rebalance_partition_over_jbod: {} is lower than specified max_bytes_to_merge_at_max_space_in_pool / 1024: {}",
            (*this)[MergeTreeSetting::min_bytes_to_rebalance_partition_over_jbod].value,
            (*this)[MergeTreeSetting::max_bytes_to_merge_at_max_space_in_pool] / 1024);
    }

    if ((*this)[MergeTreeSetting::max_cleanup_delay_period] < (*this)[MergeTreeSetting::cleanup_delay_period])
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of max_cleanup_delay_period setting ({}) must be greater than the value of cleanup_delay_period setting ({})",
            (*this)[MergeTreeSetting::max_cleanup_delay_period].value, (*this)[MergeTreeSetting::cleanup_delay_period].value);
    }

    if ((*this)[MergeTreeSetting::max_merge_selecting_sleep_ms] < (*this)[MergeTreeSetting::merge_selecting_sleep_ms])
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of max_merge_selecting_sleep_ms setting ({}) must be greater than the value of merge_selecting_sleep_ms setting ({})",
            (*this)[MergeTreeSetting::max_merge_selecting_sleep_ms].value, (*this)[MergeTreeSetting::merge_selecting_sleep_ms].value);
    }

    if ((*this)[MergeTreeSetting::merge_selecting_sleep_slowdown_factor] < 1.f)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of merge_selecting_sleep_slowdown_factor setting ({}) cannot be less than 1.0",
            (*this)[MergeTreeSetting::merge_selecting_sleep_slowdown_factor].value);
    }

    static constexpr UInt64 max_allowed_buckets = 256;

    if ((*this)[MergeTreeSetting::max_buckets_in_map] > max_allowed_buckets)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of max_buckets_in_map setting ({}) exceeds the maximum allowed value of {}",
            (*this)[MergeTreeSetting::max_buckets_in_map].value,
            max_allowed_buckets);
    }

    if (!std::isfinite((*this)[MergeTreeSetting::map_buckets_coefficient]) || (*this)[MergeTreeSetting::map_buckets_coefficient] <= 0)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of map_buckets_coefficient setting ({}) must be positive and finite",
            (*this)[MergeTreeSetting::map_buckets_coefficient].value);
    }

    /// The reader validates the on-wire bucket count against the same bound
    /// (`MAX_OBJECT_SHARED_DATA_BUCKETS`), so keep this cap and that guard in sync via the constant.
    if ((*this)[MergeTreeSetting::object_shared_data_buckets_for_compact_part] > MAX_OBJECT_SHARED_DATA_BUCKETS)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of object_shared_data_buckets_for_compact_part setting ({}) exceeds the maximum allowed value of {}",
            (*this)[MergeTreeSetting::object_shared_data_buckets_for_compact_part].value,
            MAX_OBJECT_SHARED_DATA_BUCKETS);
    }

    if ((*this)[MergeTreeSetting::object_shared_data_buckets_for_wide_part] > MAX_OBJECT_SHARED_DATA_BUCKETS)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The value of object_shared_data_buckets_for_wide_part setting ({}) exceeds the maximum allowed value of {}",
            (*this)[MergeTreeSetting::object_shared_data_buckets_for_wide_part].value,
            MAX_OBJECT_SHARED_DATA_BUCKETS);
    }

    if ((*this)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_before_lock] != 0
        && (*this)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_before_lock] < (*this)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock])
    {
        throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The value of zero_copy_merge_mutation_min_parts_size_sleep_before_lock setting ({}) cannot be less than"
                " the value of zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock ({})",
                (*this)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_before_lock].value,
                (*this)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock].value);
    }

    if ((*this)[MergeTreeSetting::part_minmax_index_columns] >= MergeTreePartMinMaxIndexColumns::WITH_BLOCK_NUMBER_OFFSET)
    {
        if (!(*this)[MergeTreeSetting::enable_block_number_column])
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting 'part_minmax_index_columns = with_block_number_offset' requires 'enable_block_number_column' to be enabled");

        if (!(*this)[MergeTreeSetting::enable_block_offset_column])
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting 'part_minmax_index_columns = with_block_number_offset' requires 'enable_block_offset_column' to be enabled");
    }

    if ((*this)[MergeTreeSetting::leader_election])
    {
        /// In milliseconds: the setting can have a fraction of a second, and `0.5` must not be truncated to `0`.
        if ((*this)[MergeTreeSetting::leader_election_heartbeat_interval].totalMilliseconds() <= 0)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The value of `leader_election_heartbeat_interval` must be a positive number of seconds, got {} s",
                static_cast<double>((*this)[MergeTreeSetting::leader_election_heartbeat_interval].totalMilliseconds()) / 1000.0);
        }

        /// In milliseconds: the setting can have a fraction of a second, and `0.5` must not be truncated to `0`.
        if ((*this)[MergeTreeSetting::leader_election_session_timeout].totalMilliseconds() <= 0)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The value of `leader_election_session_timeout` must be a positive number of seconds, got {} s",
                static_cast<double>((*this)[MergeTreeSetting::leader_election_session_timeout].totalMilliseconds()) / 1000.0);
        }

        /// Compared in milliseconds, as the table uses them: a setting in seconds can have a fraction, and whole seconds
        /// would accept `1.9` and `3`. The leader considers its lease valid for two heartbeat intervals after a renewal
        /// (`MergeTreeLeaderElection::isLeader`), and the other servers take the lease over once it was not renewed for
        /// the session timeout, so with these values two servers would accept writes at the same time.
        const Int64 heartbeat_interval_ms = (*this)[MergeTreeSetting::leader_election_heartbeat_interval].totalMilliseconds();
        const Int64 session_timeout_ms = (*this)[MergeTreeSetting::leader_election_session_timeout].totalMilliseconds();
        if (session_timeout_ms < heartbeat_interval_ms * 3)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The value of `leader_election_session_timeout` ({} s) must be at least 3x"
                " the value of `leader_election_heartbeat_interval` ({} s)",
                static_cast<double>(session_timeout_ms) / 1000.0,
                static_cast<double>(heartbeat_interval_ms) / 1000.0);
        }
    }

    /// The marks, primary key and default compression codec settings are applied without a column data type, so
    /// each codec is built with a null type. A lossy codec (currently only `SZ3`, a floating-point codec) can not
    /// be used in that context: there is no floating-point column to validate against, and applying it would
    /// silently corrupt the data. `CompressionCodecFactory::get` rejects a lossy codec built with a null type, so
    /// validating the settings here reports the misconfiguration when the table metadata is created or altered,
    /// instead of accepting it (and even replicating it to other replicas) and then failing later on the first
    /// part write. This mirrors how `TTL ... RECOMPRESS CODEC(...)` is already validated at metadata-creation time.
    if (auto codec = (*this)[MergeTreeSetting::marks_compression_codec].value; !codec.empty())
        (void)CompressionCodecFactory::instance().get(codec);
    if (auto codec = (*this)[MergeTreeSetting::primary_key_compression_codec].value; !codec.empty())
        (void)CompressionCodecFactory::instance().get(codec);
    if (auto codec = (*this)[MergeTreeSetting::default_compression_codec].value; !codec.empty())
        (void)CompressionCodecFactory::instance().get(codec);
}

void MergeTreeColumnSettings::validate(const SettingsChanges & changes)
{
    static const MergeTreeSettings merge_tree_settings;
    static const std::set<String> allowed_column_level_settings =
    {
        "min_compress_block_size",
        "max_compress_block_size"
    };

    for (const auto & change : changes)
    {
        if (!allowed_column_level_settings.contains(change.name))
            throw Exception(
                ErrorCodes::UNKNOWN_SETTING,
                "Setting {} is unknown or not supported at column level, supported settings: {}",
                change.name,
                fmt::join(allowed_column_level_settings, ", "));
        MergeTreeSettingsImpl::checkCanSet(change.name, change.value);
    }
}

MergeTreeSettings::MergeTreeSettings() : impl(std::make_unique<MergeTreeSettingsImpl>())
{
}

MergeTreeSettings::MergeTreeSettings(const MergeTreeSettings & settings) : impl(std::make_unique<MergeTreeSettingsImpl>(*settings.impl))
{
}

MergeTreeSettings::MergeTreeSettings(MergeTreeSettings && settings) noexcept = default;

MergeTreeSettings::~MergeTreeSettings() = default;

MERGETREE_SETTINGS_SUPPORTED_TYPES(MergeTreeSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

bool MergeTreeSettings::has(std::string_view name) const
{
    return impl->has(name);
}

bool MergeTreeSettings::isChanged(std::string_view name) const
{
    return impl->isChanged(name);
}

bool MergeTreeSettings::tryGet(std::string_view name, Field & value) const
{
    return impl->tryGet(name, value);
}

Field MergeTreeSettings::get(std::string_view name) const
{
    return impl->get(name);
}

void MergeTreeSettings::set(std::string_view name, const Field & value)
{
    impl->set(name, value);
}

SettingsChanges MergeTreeSettings::changes() const
{
    return impl->changes();
}

SettingsChanges MergeTreeSettings::changesFrom(const MergeTreeSettings & base) const
{
    SettingsChanges res;
    for (const auto & setting : impl->all())
    {
        auto value = setting.getValue();
        if (value != base.impl->get(setting.getName()))
            res.emplace_back(String{setting.getName()}, value);
    }
    return res;
}

bool MergeTreeSettings::isSystemDatabaseForDisks(const String & database_name)
{
#if CLICKHOUSE_CLOUD
    /// The tables of the former local `system` database keep its exemption.
    if (SharedSystemDatabase::isLocalDatabase(database_name))
        return true;
#endif
    return database_name == DatabaseCatalog::SYSTEM_DATABASE;
}

void MergeTreeSettings::applyChanges(const SettingsChanges & changes, ContextPtr context, bool is_loading_from_existing_metadata)
{
    auto resolved_changes = changes;
    resolveDiskSetting(resolved_changes, context, is_loading_from_existing_metadata);
    impl->applyChanges(resolved_changes);
}

void MergeTreeSettings::applyChangesLeavingDiskUnresolved(const SettingsChanges & changes)
{
    SettingsChanges changes_without_disk;
    changes_without_disk.reserve(changes.size());
    for (const auto & change : changes)
        if (change.name != "disk")
            changes_without_disk.push_back(change);
    impl->applyChanges(changes_without_disk);
}

void MergeTreeSettings::applyChange(const SettingChange & change, ContextPtr context, bool is_loading_from_existing_metadata)
{
    auto resolved_change = change;
    resolveDiskSetting(resolved_change, context, is_loading_from_existing_metadata);
    impl->applyChange(resolved_change);
}


const VersionToSettingsChangesMap & getMergeTreeSettingsChangesHistory()
{
    static const VersionToSettingsChangesMap history = []
    {
        using CompatibilitySetting [[maybe_unused]] = SettingsChangesHistory::SettingChange::CompatibilitySetting;
        VersionToSettingsChangesMap result;
/// One non-inlined lambda per setting: the records of all settings in one frame exceed the frame size
/// limit on targets where the stack slots of the temporary arrays are not reused (wasm64).
#define SETTING_HISTORY_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ...) \
    __VA_OPT__([&]() __attribute__((noinline)) { addSettingChangesHistory(result, #NAME, {__VA_ARGS__}); }();)
#define SETTING_HISTORY_WITH_ALIAS_(TYPE, NAME, DEFAULT, DESCRIPTION, FLAGS, ALIAS, ...) \
    __VA_OPT__([&]() __attribute__((noinline)) { addSettingChangesHistory(result, #NAME, {__VA_ARGS__}); }();)
        LIST_OF_MERGE_TREE_SETTINGS(SETTING_HISTORY_, SETTING_HISTORY_WITH_ALIAS_)
#undef SETTING_HISTORY_
#undef SETTING_HISTORY_WITH_ALIAS_
        return result;
    }();
    return history;
}

bool MergeTreeSettings::isDiskSettingChanged(const SettingsChanges & old_changes, const SettingsChanges & new_changes)
{
    const Field * new_value = new_changes.tryGet("disk");
    if (!new_value)
        return false;

    const Field * old_value = old_changes.tryGet("disk");
    if (!old_value)
        return true;

    return applyVisitor(FieldVisitorToString(), *old_value) != applyVisitor(FieldVisitorToString(), *new_value);
}

void MergeTreeSettings::applyCompatibilitySetting(const String & compatibility_value)
{
    /// If setting value is empty, we don't need to change settings
    if (compatibility_value.empty())
        return;

    ClickHouseVersion version(compatibility_value);
    const auto & settings_changes_history = getMergeTreeSettingsChangesHistory();
    /// Keep blockers across versions to skip earlier changes to the same setting.
    std::unordered_set<std::string_view> blocked_settings;
    /// Iterate through ClickHouse version in descending order and apply reversed
    /// changes for each version that is higher that version from compatibility setting
    for (auto it = settings_changes_history.rbegin(); it != settings_changes_history.rend(); ++it)
    {
        if (version >= it->first)
            break;

        /// Apply reversed changes from this version.
        for (const auto & change : it->second)
        {
            /// In case the alias is being used (e.g. use enable_analyzer) we must change the original setting
            auto final_name = MergeTreeSettingsTraits::resolveName(change.name);

            if (change.compatibility_mode == SettingsChangesHistory::SettingChange::CompatibilitySetting::Ignore)
                blocked_settings.insert(final_name);

            if (blocked_settings.contains(final_name))
                continue;

            auto setting_index = MergeTreeSettingsTraits::Accessor::instance().find(final_name);
            if (setting_index == static_cast<size_t>(-1))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown setting in history: {}", final_name);
            auto previous_value = MergeTreeSettingsTraits::Accessor::instance().castValueUtil(setting_index, change.previous_value);

            if (get(final_name) != previous_value)
                set(final_name, previous_value);
        }
    }
}

VectorWithMemoryTracking<std::string_view> MergeTreeSettings::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<std::string_view> setting_names;
    for (const auto & setting : impl->all())
    {
        setting_names.emplace_back(setting.getName());
    }
    return setting_names;
}

std::vector<std::string_view> MergeTreeSettings::getAllAliasNames()
{
    std::vector<std::string_view> alias_names;
    const auto & settings_to_aliases = MergeTreeSettingsImpl::Traits::settingsToAliases();
    for (const auto & [_, aliases] : settings_to_aliases)
        alias_names.insert(alias_names.end(), aliases.begin(), aliases.end());
    return alias_names;
}

std::string_view MergeTreeSettings::getDescription(std::string_view name) const
{
    return impl->getDescription(name);
}

std::string_view MergeTreeSettings::getTypeName(std::string_view name) const
{
    return impl->getTypeName(name);
}

String MergeTreeSettings::getDefaultValueString(std::string_view name) const
{
    return impl->getDefaultValueString(name);
}

SettingsTierType MergeTreeSettings::getTier(std::string_view name) const
{
    return impl->getTier(name);
}

void MergeTreeSettings::loadFromQuery(
    ASTStorage & storage_def, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database, bool stored_definition)
{
    impl->loadFromQuery(storage_def, context, is_loading_from_existing_metadata, for_system_database, stored_definition);
}

void MergeTreeSettings::addImmutableSettingsIfAbsent(SettingsChanges & changes) const
{
    impl->addImmutableSettingsIfAbsent(changes);
}

void MergeTreeSettings::loadFromConfig(const String & config_elem, const Poco::Util::AbstractConfiguration & config)
{
    if (!config.has(config_elem))
        return;

    Poco::Util::AbstractConfiguration::Keys config_keys;
    config.keys(config_elem, config_keys);

    try
    {
        for (const String & key : config_keys)
            impl->set(key, config.getString(config_elem + "." + key));
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_SETTING)
            e.addMessage("in MergeTree config");
        throw;
    }
}

bool MergeTreeSettings::needSyncPart(size_t input_rows, size_t input_bytes) const
{
    return (
        ((*this)[MergeTreeSetting::min_rows_to_fsync_after_merge] && input_rows >= (*this)[MergeTreeSetting::min_rows_to_fsync_after_merge])
        || ((*this)[MergeTreeSetting::min_compressed_bytes_to_fsync_after_merge] && input_bytes >= (*this)[MergeTreeSetting::min_compressed_bytes_to_fsync_after_merge]));
}

void MergeTreeSettings::sanityCheck(size_t background_pool_tasks, bool background_pool_auto_lowered) const
{
    impl->sanityCheck(background_pool_tasks, background_pool_auto_lowered);
}

void MergeTreeSettings::dumpToSystemMergeTreeSettingsColumns(MutableColumnsAndConstraints & params) const
{
    const auto & constraints = params.constraints;
    MutableColumns & res_columns = params.res_columns;

    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        size_t col = 0;
        res_columns[col]->insert(setting_name);
        ++col;
        res_columns[col]->insert(setting.getValueString(/* show_secrets */ true));
        ++col;
        res_columns[col]->insert(setting.getDefaultValueString(/* show_secrets */ true));
        ++col;
        res_columns[col]->insert(setting.isValueChanged());
        ++col;
        res_columns[col]->insert(setting.getDescription());
        ++col;
        Field min;
        Field max;
        VectorWithMemoryTracking<Field> disallowed_values;
        SettingConstraintWritability writability = SettingConstraintWritability::WRITABLE;
        constraints.get(*this, setting_name, min, max, disallowed_values, writability);

        /// Certain merge tree settings are unconditionally read-only
        if (isReadonlySetting(setting_name))
            writability = SettingConstraintWritability::CONST;

        /// These two columns can accept strings only.
        if (!min.isNull())
            min = MergeTreeSettings::valueToStringUtil(setting_name, min);
        if (!max.isNull())
            max = MergeTreeSettings::valueToStringUtil(setting_name, max);

        Array disallowed_array;
        for (const auto & value : disallowed_values)
                disallowed_array.emplace_back(MergeTreeSettings::valueToStringUtil(setting_name, value));

        res_columns[col]->insert(min);
        ++col;
        res_columns[col]->insert(max);
        ++col;
        res_columns[col]->insert(disallowed_array);
        ++col;
        res_columns[col]->insert(writability == SettingConstraintWritability::CONST);
        ++col;
        res_columns[col]->insert(setting.getTypeName());
        ++col;
        res_columns[col]->insert(setting.getTier() == SettingsTierType::OBSOLETE);
        ++col;
        res_columns[col]->insert(setting.getTier());
        ++col;
    }
}

void MergeTreeSettings::dumpToSystemCompletionsColumns(MutableColumns & res_columns) const
{
    static constexpr const char * MERGE_TREE_SETTING_CONTEXT = "merge tree setting";
    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        res_columns[0]->insert(setting_name);
        res_columns[1]->insert(MERGE_TREE_SETTING_CONTEXT);
        res_columns[2]->insertDefault();
    }
}

namespace
{
/// Define transparent hash to we can use
/// std::string_view with the containers
struct TransparentStringHash
{
    using is_transparent = void;
    size_t operator()(std::string_view txt) const { return std::hash<std::string_view>{}(txt); }
};
}

void MergeTreeSettings::addToProgramOptionsIfNotPresent(
    boost::program_options::options_description & main_options, bool allow_repeated_settings)
{
    /// Add merge tree settings manually, because names of some settings
    /// may clash. Query settings have higher priority and we just
    /// skip ambiguous merge tree settings.

    std::unordered_set<std::string, TransparentStringHash, std::equal_to<>> main_option_names;
    for (const auto & option : main_options.options())
        main_option_names.insert(option->long_name());

    const auto & settings_to_aliases = MergeTreeSettingsImpl::Traits::settingsToAliases();
    for (const auto & setting : impl->all())
    {
        const auto add_setting = [&](const std::string_view name)
        {
            if (auto it = main_option_names.find(name); it != main_option_names.end())
                return;

            if (allow_repeated_settings)
                addProgramOptionAsMultitoken(*impl, main_options, name, setting);
            else
                addProgramOption(*impl, main_options, name, setting);
        };

        const auto & setting_name = setting.getName();
        add_setting(setting_name);

        if (auto it = settings_to_aliases.find(setting_name); it != settings_to_aliases.end())
        {
            for (const auto alias : it->second)
            {
                add_setting(alias);
            }
        }
    }
}

Field MergeTreeSettings::castValueUtil(std::string_view name, const Field & value)
{
    return MergeTreeSettingsImpl::castValueUtil(name, value);
}

String MergeTreeSettings::valueToStringUtil(std::string_view name, const Field & value)
{
    return MergeTreeSettingsImpl::valueToStringUtil(name, value);
}

Field MergeTreeSettings::stringToValueUtil(std::string_view name, const String & str)
{
    return MergeTreeSettingsImpl::stringToValueUtil(name, str);
}

bool MergeTreeSettings::hasBuiltin(std::string_view name)
{
    return MergeTreeSettingsImpl::hasBuiltin(name);
}

std::optional<SettingsTierType> MergeTreeSettings::tryGetTierOfBuiltin(std::string_view name)
{
    return MergeTreeSettingsImpl::tryGetTierOfBuiltin(name);
}

std::string_view MergeTreeSettings::resolveName(std::string_view name)
{
    return MergeTreeSettingsImpl::Traits::resolveName(name);
}

bool MergeTreeSettings::isReadonlySetting(const String & name)
{
    return name == "index_granularity"
        || name == "index_granularity_bytes"
        || name == "enable_mixed_granularity_parts"
        || name == "add_minmax_index_for_numeric_columns"
        || name == "add_minmax_index_for_string_columns"
        || name == "add_minmax_index_for_temporal_columns"
        || name == "add_minmax_index_for_block_number_column"
        || name == "add_minmax_index_for_block_offset_column"
        || name == "table_disk"
        || name == "leader_election"
        || name == "leader_election_heartbeat_interval"
        || name == "leader_election_session_timeout"
        || name == "allow_tuple_element_aggregation"
        || name == "share_nested_offsets"
        || name == "escape_index_filenames"
    ;
}

/// Cloud only
bool MergeTreeSettings::isSMTReadonlySetting(const String & name)
{
    /// SharedMergeTree additionally allows altering the index granularity: each part carries its
    /// own granularity, so parts written under different values coexist fine. Everything else
    /// that is read-only for the other MergeTree engines is read-only here as well, so that a
    /// setting added to `isReadonlySetting` does not silently stay alterable on SharedMergeTree.
    if (name == "index_granularity" || name == "index_granularity_bytes")
        return false;

    return isReadonlySetting(name);
}

void MergeTreeSettings::checkCanSet(std::string_view name, const Field & value)
{
    MergeTreeSettingsImpl::checkCanSet(name, value);
}

bool MergeTreeSettings::isPartFormatSetting(const String & name)
{
    return name == "min_bytes_for_wide_part" || name == "min_rows_for_wide_part" || name == "min_level_for_wide_part";
}
}
