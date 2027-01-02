#pragma once

#include <cstdint>

namespace DB
{

enum class MergeTreeSerializationInfoVersion : uint8_t
{
    BASIC = 0,
    WITH_TYPES = 1,
    WITH_MISSING_COLUMNS = 2,
};

enum class MergeTreeStringSerializationVersion : uint8_t
{
    SINGLE_STREAM = 0,
    WITH_SIZE_STREAM = 1,
};

enum class MergeTreeNullableSerializationVersion : uint8_t
{
    BASIC = 0,
    ALLOW_SPARSE = 1,
    /// Includes `ALLOW_SPARSE`, and the null map is serialized with `SerializationCompactNullMap`.
    COMPACT_NULL_MAP = 2,
};

enum class MergeTreeObjectSerializationVersion : uint8_t
{
    V1,
    V2,
    V3,
};

enum class MergeTreeObjectSharedDataSerializationVersion : uint8_t
{
    MAP,
    MAP_WITH_BUCKETS,
    ADVANCED,
    ADVANCED_CHUNKED,
};

enum class MergeTreeDynamicSerializationVersion : uint8_t
{
    V1,
    V2,
    V3,
};

/// Serialization version of the typed shared data (SHARED typed paths) of JSON columns. 0 is reserved.
enum class MergeTreeObjectTypedSharedDataSerializationVersion : uint8_t
{
    V1 = 1,
    V2 = 2,
};

/// What an error that loses serialized data a part write spilled to temporary storage does to the part write.
enum class MergeTreeSerializationSpillErrorMode : uint8_t
{
    /// The part write fails.
    THROW,
    /// The part is written without what the serialization built from the spilled data (for JSON columns, the regions
    /// of the `SHARED` typed paths).
    SKIP,
};

enum class MergeTreePatchPartsVersion : uint8_t
{
    V1,
    V2,
};

enum class MergeTreeMapSerializationVersion : uint8_t
{
    BASIC = 0,
    WITH_BUCKETS = 1,
};

enum class MergeTreeMapBucketsStrategy : uint8_t
{
    CONSTANT = 0,
    SQRT = 1,
    LINEAR = 2,
};

/// The maximum number of buckets in the shared data of a `JSON` / `Object` column
/// (`MAP_WITH_BUCKETS` / `ADVANCED` shared-data serialization). Legitimate bucket counts are written
/// from the small MergeTree settings `object_shared_data_buckets_for_compact_part` /
/// `object_shared_data_buckets_for_wide_part`, both non-zero and capped at this value, so a bucket
/// count read from a stream that is outside `1 .. MAX_OBJECT_SHARED_DATA_BUCKETS` can only be data
/// corruption. This constant is the single source of truth for both the writer-side setting bound
/// and the reader-side validation.
inline constexpr uint64_t MAX_OBJECT_SHARED_DATA_BUCKETS = 256;

/// The maximum number of buckets in the `with_buckets` serialization of a `Map` column.
/// Legitimate bucket counts are written from the MergeTree setting `max_buckets_in_map`,
/// which is non-zero and capped at this value, and the writer additionally clamps the
/// computed count to `[1, max_buckets_in_map]`. A bucket count read from a `buckets_info`
/// stream that is outside `1 .. MAX_MAP_BUCKETS` can therefore only be data corruption.
/// This constant is the single source of truth for both the writer-side setting bound
/// and the reader-side validation.
inline constexpr uint64_t MAX_MAP_BUCKETS = 256;


}
