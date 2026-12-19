#pragma once

#include <base/types.h>
#include <base/extended_types.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ProtobufWire.h>

#include <optional>
#include <string>
#include <string_view>

/// Structures of the ORC file metadata, which is serialized with Protocol Buffers.
/// See `orc_proto.proto` in the ORC specification: https://orc.apache.org/specification/ORCv1/
///
/// Only the messages and the fields that are used by the reader and the writer are represented.
/// The parser skips the unknown fields, as required by the Protocol Buffers rules, so the files
/// written by newer writers can be read.

namespace DB::ORC::Proto
{

using WireReader = ProtobufWireReader;
using WireWriter = ProtobufWireWriter;


enum class CompressionKind : UInt8
{
    NONE = 0,
    ZLIB = 1,
    SNAPPY = 2,
    LZO = 3,
    LZ4 = 4,
    ZSTD = 5,
    BROTLI = 6,
};

struct PostScript
{
    UInt64 footer_length = 0;
    CompressionKind compression = CompressionKind::NONE;
    /// The default value in the specification.
    UInt64 compression_block_size = 256 * 1024;
    VectorWithMemoryTracking<UInt64> version;
    UInt64 metadata_length = 0;
    UInt32 writer_version = 0;
    std::string magic;

    void parse(std::string_view data);
    [[nodiscard]] std::string serialize() const;
};

struct IntegerStatistics
{
    std::optional<Int64> minimum;
    std::optional<Int64> maximum;
    std::optional<Int64> sum;
};

struct DoubleStatistics
{
    std::optional<double> minimum;
    std::optional<double> maximum;
    std::optional<double> sum;
};

struct StringStatistics
{
    std::optional<std::string> minimum;
    std::optional<std::string> maximum;
    std::optional<Int64> sum;
    std::optional<std::string> lower_bound;
    std::optional<std::string> upper_bound;

    /// The minimum, or the bound that the writer stored instead of a long minimum.
    [[nodiscard]] const std::optional<std::string> & getLowerBound() const { return minimum ? minimum : lower_bound; }
    /// The maximum, or the bound that the writer stored instead of a long maximum.
    [[nodiscard]] const std::optional<std::string> & getUpperBound() const { return maximum ? maximum : upper_bound; }
};

struct BucketStatistics
{
    VectorWithMemoryTracking<UInt64> count;
};

struct DecimalStatistics
{
    std::optional<std::string> minimum;
    std::optional<std::string> maximum;
    std::optional<std::string> sum;
};

struct DateStatistics
{
    std::optional<Int32> minimum;
    std::optional<Int32> maximum;
};

struct TimestampStatistics
{
    /// In milliseconds, in the local time zone of the writer (deprecated).
    std::optional<Int64> minimum;
    std::optional<Int64> maximum;
    /// In milliseconds since the epoch in UTC.
    std::optional<Int64> minimum_utc;
    std::optional<Int64> maximum_utc;
    /// The sub-millisecond part of the nanoseconds plus one, if not zero. Unvalidated when read from a file.
    std::optional<UInt64> minimum_nanos;
    std::optional<UInt64> maximum_nanos;
};

struct BinaryStatistics
{
    std::optional<Int64> sum;
};

struct CollectionStatistics
{
    std::optional<UInt64> min_children;
    std::optional<UInt64> max_children;
    std::optional<UInt64> total_children;
};

struct ColumnStatistics
{
    std::optional<UInt64> number_of_values;
    std::optional<IntegerStatistics> int_statistics;
    std::optional<DoubleStatistics> double_statistics;
    std::optional<StringStatistics> string_statistics;
    std::optional<BucketStatistics> bucket_statistics;
    std::optional<DecimalStatistics> decimal_statistics;
    std::optional<DateStatistics> date_statistics;
    std::optional<BinaryStatistics> binary_statistics;
    std::optional<TimestampStatistics> timestamp_statistics;
    std::optional<bool> has_null;
    std::optional<UInt64> bytes_on_disk;
    std::optional<CollectionStatistics> collection_statistics;

    void parse(std::string_view data);
    [[nodiscard]] std::string serialize() const;
};

struct RowIndexEntry
{
    VectorWithMemoryTracking<UInt64> positions;
    std::optional<ColumnStatistics> statistics;
};

struct RowIndex
{
    VectorWithMemoryTracking<RowIndexEntry> entry;

    /// The limits of the number of the repeated objects keep a small malformed message from allocating much memory.
    void parse(std::string_view data, size_t max_entries);
    [[nodiscard]] std::string serialize() const;
};

struct BloomFilter
{
    UInt32 num_hash_functions = 0;
    VectorWithMemoryTracking<UInt64> bitset;
    std::optional<std::string> utf8bitset;
};

struct BloomFilterIndex
{
    VectorWithMemoryTracking<BloomFilter> bloom_filter;

    void parse(std::string_view data, size_t max_entries);
};

enum class StreamKind : UInt32
{
    PRESENT = 0,
    DATA = 1,
    LENGTH = 2,
    DICTIONARY_DATA = 3,
    DICTIONARY_COUNT = 4,
    SECONDARY = 5,
    ROW_INDEX = 6,
    BLOOM_FILTER = 7,
    BLOOM_FILTER_UTF8 = 8,
    ENCRYPTED_INDEX = 9,
    ENCRYPTED_DATA = 10,
    STRIPE_STATISTICS = 100,
    FILE_STATISTICS = 101,
};

struct Stream
{
    std::optional<UInt32> kind;
    UInt32 column = 0;
    UInt64 length = 0;
};

enum class ColumnEncodingKind : UInt32
{
    DIRECT = 0,
    DICTIONARY = 1,
    DIRECT_V2 = 2,
    DICTIONARY_V2 = 3,
};

struct ColumnEncoding
{
    ColumnEncodingKind kind = ColumnEncodingKind::DIRECT;
    UInt32 dictionary_size = 0;
    /// 1 means the bloom filters use UTF-8 for the strings and UTC for the timestamps.
    std::optional<UInt32> bloom_encoding;
};

struct StripeFooter
{
    VectorWithMemoryTracking<Stream> streams;
    VectorWithMemoryTracking<ColumnEncoding> columns;
    std::optional<std::string> writer_timezone;
    /// Non-zero if the stripe has encrypted columns, which are not supported.
    size_t encryption_variants = 0;

    void parse(std::string_view data, size_t max_columns);
    [[nodiscard]] std::string serialize() const;
};

struct StringPair
{
    std::string key;
    std::string value;
};

struct Type
{
    UInt32 kind = 0;
    VectorWithMemoryTracking<UInt64> subtypes;
    VectorWithMemoryTracking<std::string> field_names;
    std::optional<UInt32> maximum_length;
    std::optional<UInt32> precision;
    std::optional<UInt32> scale;
    VectorWithMemoryTracking<StringPair> attributes;
    /// Only for GEOMETRY and GEOGRAPHY.
    std::optional<std::string> crs;
    std::optional<UInt32> algorithm;
};

struct StripeInformation
{
    UInt64 offset = 0;
    UInt64 index_length = 0;
    UInt64 data_length = 0;
    UInt64 footer_length = 0;
    UInt64 number_of_rows = 0;
};

struct UserMetadataItem
{
    std::string name;
    std::string value;
};

struct StripeStatistics
{
    VectorWithMemoryTracking<ColumnStatistics> col_stats;

    void parse(std::string_view data, size_t max_columns);
};

struct Metadata
{
    VectorWithMemoryTracking<StripeStatistics> stripe_stats;

    /// Finds the statistics of the stripes in the message without parsing them: their offsets and sizes in `data`.
    static VectorWithMemoryTracking<std::pair<size_t, size_t>> findStripeStatistics(std::string_view data, size_t max_stripes);
    void parse(std::string_view data, size_t max_stripes, size_t max_columns);
    [[nodiscard]] std::string serialize() const;
};

struct Footer
{
    UInt64 header_length = 0;
    UInt64 content_length = 0;
    VectorWithMemoryTracking<StripeInformation> stripes;
    VectorWithMemoryTracking<Type> types;
    VectorWithMemoryTracking<UserMetadataItem> metadata;
    UInt64 number_of_rows = 0;
    VectorWithMemoryTracking<ColumnStatistics> statistics;
    UInt32 row_index_stride = 0;
    std::optional<UInt32> writer;
    bool has_encryption = false;
    std::optional<std::string> software_version;

    void parse(std::string_view data);
    [[nodiscard]] std::string serialize() const;
};

}
