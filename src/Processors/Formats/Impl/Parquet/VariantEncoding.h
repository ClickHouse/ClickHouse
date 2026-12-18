#pragma once

#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Defines.h>
#include <DataTypes/IDataType.h>
#include <Common/transformEndianness.h>
#include <base/types.h>
#include <Interpreters/castColumn.h>

#include <algorithm>
#include <optional>
#include <bit>
#include <memory>
#include <string_view>

/// Shared constants and types for the Parquet Variant (V3) binary encoding format.
/// Used by both the read path (`VariantBinaryDecoder.cpp`) and write path (`VariantWrite.cpp`).

namespace DB
{
struct FormatSettings;
class DataTypeVariant;
}

namespace DB::Parquet
{

constexpr UInt8 VARIANT_BASIC_TYPE_MASK = 0x03;
constexpr UInt8 VARIANT_VALUE_HEADER_SHIFT = 2;
constexpr UInt8 VARIANT_FIELD_OFFSET_SIZE_MINUS_ONE_MASK = 0x03;
constexpr UInt8 VARIANT_FIELD_ID_SIZE_MINUS_ONE_MASK = 0x03;
constexpr UInt8 VARIANT_FIELD_ID_SIZE_MINUS_ONE_SHIFT = 2;
constexpr UInt8 VARIANT_OBJECT_IS_LARGE_SHIFT = 4;
constexpr UInt8 VARIANT_ARRAY_IS_LARGE_SHIFT = 2;
constexpr UInt8 VARIANT_METADATA_VERSION_MASK = 0x0F;
constexpr UInt8 VARIANT_METADATA_SORTED_STRINGS_SHIFT = 4;
constexpr UInt8 VARIANT_METADATA_OFFSET_SIZE_MINUS_ONE_SHIFT = 6;

enum class VariantBasicType : UInt8
{
    Primitive = 0,
    ShortString = 1,
    Object = 2,
    Array = 3,
};

/// Full set of primitive type tags defined by the Parquet Variant spec.
enum class VariantPrimitiveType : UInt8
{
    Null = 0,
    BooleanTrue = 1,
    BooleanFalse = 2,
    Int8 = 3,
    Int16 = 4,
    Int32 = 5,
    Int64 = 6,
    Double = 7,
    Decimal4 = 8,
    Decimal8 = 9,
    Decimal16 = 10,
    Date = 11,
    TimestampMicros = 12,
    TimestampNtzMicros = 13,
    Float = 14,
    Binary = 15,
    String = 16,
    TimeNtzMicros = 17,
    TimestampNanos = 18,
    TimestampNtzNanos = 19,
    UUID = 20,
};

/// Returns the minimum number of bytes needed to represent `value` in little-endian.
inline UInt8 variantByteLength(UInt64 value)
{
    const UInt8 length = static_cast<UInt8>(std::max<size_t>(1, (std::bit_width(value) + 7) / 8));
    chassert(length <= sizeof(value));
    return length;
}

inline void appendVariantLittleEndian(UInt64 value, size_t size, String & out)
{
    chassert(size <= sizeof(value));
    transformEndianness<std::endian::little>(value);
    out.append(reinterpret_cast<const char *>(&value), size);
}

template <typename T>
void appendVariantPOD(T value, String & out)
{
    transformEndianness<std::endian::little>(value);
    out.append(reinterpret_cast<const char *>(&value), sizeof(value));
}

class JSONPathsFilter;

struct VariantSettings
{
    VariantSettings() = default;
    explicit VariantSettings(const FormatSettings & format_settings);

    size_t max_depth = DBMS_DEFAULT_MAX_PARSER_DEPTH;
    bool escape_dots_in_json_keys = false;
    bool use_partial_match_to_skip_paths_by_regexp = true;
    bool check_conversion_from_numbers_to_enum = true;
};

using TypedPathCasts = UnorderedMapWithMemoryTracking<String, CastColumnToType>;

/// Decodes variant values, given as their `metadata` and `value` blobs, into a column of `output_type`,
/// which is `Dynamic`, `JSON` or `Nullable(JSON)`.
class VariantValueDecoder
{
public:
    VariantValueDecoder(DataTypePtr output_type_, String column_name_, const VariantSettings & settings_);

    /// Both blobs must hold an encoded value; a variant null is encoded too.
    void decode(std::string_view metadata_blob, std::string_view value_blob, IColumn & output);

private:
    DataTypePtr output_type;
    String column_name;
    VariantSettings settings;
    /// Set for `JSON`.
    std::shared_ptr<const JSONPathsFilter> filter;
    TypedPathCasts typed_path_casts;
};

class VariantValueEncoder
{
public:
    VariantValueEncoder(String column_name_, const VariantSettings & settings_);

    void encode(const IColumn & column, const IDataType & type, size_t row, String & metadata, String & value);

private:
    String column_name;
    VariantSettings settings;
    UnorderedMapWithMemoryTracking<String, UInt32> key_ids;
    VectorWithMemoryTracking<std::string_view> keys;
};

/// `output` must be a column of `output_type`, which is one of the types of `VariantValueDecoder` or an ordinary `Variant`.
void decodeVariantColumn(
    const IColumn & metadata,
    const IColumn & value,
    IColumn & output,
    const DataTypePtr & output_type,
    const String & column_name,
    size_t num_rows,
    const VariantSettings & settings);

/// Encodes every row of `column` as an unshredded variant. With `null_map`, a NULL row of a `Dynamic` or
/// `Variant` column is marked there and gets empty blobs, otherwise it is a variant null.
void encodeVariantColumn(
    const IColumn & column,
    const DataTypePtr & type,
    const String & column_name,
    const VariantSettings & settings,
    ColumnString & metadata,
    ColumnString & value,
    PaddedPODArray<UInt8> * null_map);

/// Throws if the values of the members of an ordinary `Variant` written as a `Parquet` `VARIANT` cannot be read
/// back into the members they came from: a member cannot be restored, or several members are written as the
/// same type and none of them is of exactly this type.
void checkVariantMembersCanBeReadBack(const DataTypeVariant & type, std::string_view column_name);

/// The member of an ordinary `Variant` that the writer puts the values read back as `written_type_name` into (see
/// `checkVariantMembersCanBeReadBack`): the member of exactly this type, or the only member written as this type.
/// For example, an `Enum8` member is written as a `String`. Returns `nullopt` if there is no such member.
std::optional<size_t> tryGetVariantMemberOfWrittenType(const DataTypeVariant & type, std::string_view written_type_name);

}
