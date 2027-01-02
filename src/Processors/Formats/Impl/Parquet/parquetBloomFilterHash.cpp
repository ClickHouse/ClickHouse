#include <Processors/Formats/Impl/Parquet/parquetBloomFilterHash.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/castTypeToEither.h>
#include <base/unaligned.h>

#include <fmt/format.h>

#if USE_PARQUET

#include <xxhash.h>

namespace DB
{

using Parquet::parq::SchemaElement;
using Parquet::parq::ConvertedType;

namespace
{

uint64_t hashBytes(const void * data, size_t size)
{
/// With XXH_INLINE_ALL (from contrib/xxHash) every XXH function is marked as unused,
/// so any actual use triggers this warning.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
    return XXH_INLINE_XXH64(data, size, /*seed*/ 0);
#pragma clang diagnostic pop
}

/// Parquet bloom filters hash the `PLAIN`-encoded bytes of the value, which are little-endian
/// for fixed-width numbers, so hash a little-endian copy to get the same digest on big-endian hosts.
template <typename T>
uint64_t hashValue(T value)
{
    char le_bytes[sizeof(T)];
    unalignedStoreLittleEndian<T>(le_bytes, value);
    return hashBytes(le_bytes, sizeof(T));
}

/// Parquet stores a `UUID` as its 16 bytes in the order they are written in text (big-endian), while
/// ClickHouse stores it as two `UInt64` numbers (the first and the last 8 bytes), each in the byte order
/// of the CPU. Hash the bytes as they are in the file, the same bytes `ConverterUUID` writes.
uint64_t hashUUID(const UUID & uuid)
{
    char be_bytes[sizeof(UUID)];
    unalignedStoreBigEndian<UInt64>(be_bytes, UUIDHelpers::getHighBytes(uuid));
    unalignedStoreBigEndian<UInt64>(be_bytes + sizeof(UInt64), UUIDHelpers::getLowBytes(uuid));
    return hashBytes(be_bytes, sizeof(be_bytes));
}

}

/// A column without a logical or converted type is eligible for both string and integer hashing.
/// A logical type, if present, takes precedence over the legacy converted type.
static bool isParquetStringTypeSupportedForBloomFilters(const SchemaElement & schema_element)
{
    if (schema_element.__isset.logicalType)
    {
        const auto & logical_type = schema_element.logicalType;
        return logical_type.__isset.STRING || logical_type.__isset.JSON || logical_type.__isset.BSON;
    }

    if (schema_element.__isset.converted_type)
    {
        const auto converted_type = schema_element.converted_type;
        return converted_type == ConvertedType::UTF8 || converted_type == ConvertedType::JSON || converted_type == ConvertedType::BSON;
    }

    return true;
}

static bool isParquetIntegerTypeSupportedForBloomFilters(const SchemaElement & schema_element)
{
    if (schema_element.__isset.logicalType)
        return schema_element.logicalType.__isset.INTEGER;

    if (schema_element.__isset.converted_type)
    {
        switch (schema_element.converted_type)
        {
            case ConvertedType::INT_8:
            case ConvertedType::INT_16:
            case ConvertedType::INT_32:
            case ConvertedType::INT_64:
            case ConvertedType::UINT_8:
            case ConvertedType::UINT_16:
            case ConvertedType::UINT_32:
            case ConvertedType::UINT_64:
                return true;
            default:
                return false;
        }
    }

    return true;
}

template <typename T>
uint64_t hashSpecialFLBATypes(const Field & field)
{
    const T & value = field.safeGet<T>();
    return hashBytes(&value, sizeof(T));
};

static std::optional<uint64_t> tryHashStringWithoutCompatibilityCheck(const Field & field)
{
    const auto field_type = field.getType();

    if (field_type != Field::Types::Which::String)
    {
        return std::nullopt;
    }

    const auto & value = field.safeGet<std::string>();
    return hashBytes(value.data(), value.size());
}

static std::optional<uint64_t> tryHashString(const Field & field, const SchemaElement & schema_element)
{
    if (!isParquetStringTypeSupportedForBloomFilters(schema_element))
    {
        return std::nullopt;
    }

    return tryHashStringWithoutCompatibilityCheck(field);
}

/// A 16-byte fixed array annotated as `UUID`, or not annotated at all (read as `UUID` by a type hint).
static bool isParquetUUIDTypeSupportedForBloomFilters(const SchemaElement & schema_element)
{
    if (schema_element.type != Parquet::parq::Type::FIXED_LEN_BYTE_ARRAY || schema_element.type_length != sizeof(UUID))
        return false;
    if (schema_element.__isset.logicalType)
        return schema_element.logicalType.__isset.UUID;
    return !schema_element.__isset.converted_type;
}

static std::optional<uint64_t> tryHashFLBA(const Field & field, const SchemaElement & schema_element)
{
    if (field.getType() == Field::Types::UUID)
    {
        if (!isParquetUUIDTypeSupportedForBloomFilters(schema_element))
            return std::nullopt;
        return hashUUID(field.safeGet<UUID>());
    }

    /// `DECIMAL`-annotated fixed arrays are deliberately ineligible. `parquetTryHashColumn` sees
    /// ClickHouse's native little-endian wide integers, while the Parquet bloom filter hashes the
    /// canonical big-endian decimal bytes; hashing either representation here would mismatch the
    /// other side of the predicate.
    if (!isParquetStringTypeSupportedForBloomFilters(schema_element))
    {
        return std::nullopt;
    }

    const auto field_type = field.getType();

    if (field_type == Field::Types::Which::IPv6 && schema_element.type_length == sizeof(IPv6))
    {
        return hashSpecialFLBATypes<IPv6>(field);
    }

    return tryHashStringWithoutCompatibilityCheck(field);
}

template <typename ParquetPhysicalType>
std::optional<ParquetPhysicalType> tryGetInt(const Field & field, const SchemaElement & schema_element)
{
    if (!isParquetIntegerTypeSupportedForBloomFilters(schema_element))
    {
        return std::nullopt;
    }

    if (field.getType() == Field::Types::Which::Int64)
    {
        return static_cast<ParquetPhysicalType>(field.safeGet<int64_t>());
    }
    else if (field.getType() == Field::Types::Which::UInt64)
    {
        return static_cast<ParquetPhysicalType>(field.safeGet<uint64_t>());
    }
    else if (field.getType() == Field::Types::IPv4)
    {
        /*
         * In theory, we could accept IPv4 over 64 bits variables. It would only be a problem in case it was hashed using the byte array api
         * with a zero-ed buffer that had a 32 bits variable copied into it.
         *
         * To be on the safe side, accept only in case physical type is 32 bits.
         * */
        if constexpr (std::is_same_v<int32_t, ParquetPhysicalType>)
        {
            return static_cast<ParquetPhysicalType>(field.safeGet<IPv4>());
        }
    }

    return std::nullopt;
}

template <typename ParquetPhysicalType>
std::optional<uint64_t> tryHashInt(const Field & field, const SchemaElement & schema_element)
{
    const auto value = tryGetInt<ParquetPhysicalType>(field, schema_element);
    if (!value)
        return std::nullopt;
    return hashValue(*value);
}

template <typename ParquetPhysicalType, typename T>
static bool tryHashIntegerColumnTyped(const IColumn & column, VectorWithMemoryTracking<uint64_t> & hashes)
{
    const auto * typed = checkAndGetColumn<ColumnVector<T>>(&column);
    if (!typed)
        return false;
    for (T value : typed->getData())
        hashes.emplace_back(hashValue(static_cast<ParquetPhysicalType>(value)));
    return true;
}

/// Hash a whole integer column the way `tryHashInt` hashes one query constant. Going through the
/// native data array must produce the same digests as going through `Field`: the `Field` path
/// widens the value to `Int64`/`UInt64` (sign- or zero-extending by the value's own signedness)
/// and then narrows to the physical type, which keeps exactly the low bits - the same result as
/// `static_cast`ing the native value to the physical type directly.
template <typename ParquetPhysicalType>
static bool tryHashIntegerColumn(const IColumn & column, VectorWithMemoryTracking<uint64_t> & hashes)
{
    return tryHashIntegerColumnTyped<ParquetPhysicalType, Int8>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, Int16>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, Int32>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, Int64>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, UInt8>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, UInt16>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, UInt32>(column, hashes)
        || tryHashIntegerColumnTyped<ParquetPhysicalType, UInt64>(column, hashes);
}

std::optional<uint64_t> parquetTryHashField(const Field & field, const SchemaElement & schema_element)
{
    switch (schema_element.type)
    {
        case Parquet::parq::Type::INT32:
            return tryHashInt<int32_t>(field, schema_element);
        case Parquet::parq::Type::INT64:
            return tryHashInt<int64_t>(field, schema_element);
        case Parquet::parq::Type::BYTE_ARRAY:
            return tryHashString(field, schema_element);
        case Parquet::parq::Type::FIXED_LEN_BYTE_ARRAY:
            return tryHashFLBA(field, schema_element);
        default:
            return std::nullopt;
    }
}

std::optional<VectorWithMemoryTracking<uint64_t>> parquetTryHashColumn(const IColumn * data_column, const SchemaElement & schema_element)
{
    const IColumn * column = data_column;
    if (const auto & nullable_column = checkAndGetColumn<ColumnNullable>(column))
    {
        /// Bloom filters and dictionaries hold only non-null values, so a NULL can't be looked up in them.
        if (!memoryIsZero(nullable_column->getNullMapRawDataOrZeros(), 0, nullable_column->size()))
            return std::nullopt;
        column = nullable_column->getNestedColumnPtr().get();
    }

    VectorWithMemoryTracking<uint64_t> hashes;
    /// Allocate the exact capacity up front rather than growing geometrically via `emplace_back`.
    /// The dictionary-filter pruning path budgets this vector as exactly `size() * sizeof(UInt64)`
    /// against `input_format_parquet_memory_high_watermark` (see `hashDictionaryValues`); a geometric
    /// growth would transiently allocate up to twice that and overshoot the reservation.
    hashes.reserve(column->size());

    /// Hash string columns directly from their underlying buffers. The generic `Field` path below
    /// copies every value into the `std::string` inside `Field` - a heap scratch allocation of up to
    /// the longest value, which the dictionary-filter pruning path does not budget (its reservation in
    /// `hashDictionaryValues` covers only the materialized column, this `hashes` vector, and the
    /// value-set `HashSet`). All the other hashable types (integers, IPv4/IPv6) are stored inline in
    /// `Field` and allocate nothing. The digest must stay identical to what `parquetTryHashField`
    /// produces for query constants: `tryHashString`/`tryHashFLBA` hash the raw value bytes after the
    /// same string-type check, so equal values keep hashing equal on both sides.
    const auto physical_type = schema_element.type;
    if ((physical_type == Parquet::parq::Type::BYTE_ARRAY || physical_type == Parquet::parq::Type::FIXED_LEN_BYTE_ARRAY)
        && (checkAndGetColumn<ColumnString>(column) || checkAndGetColumn<ColumnFixedString>(column)))
    {
        if (!isParquetStringTypeSupportedForBloomFilters(schema_element))
        {
            return std::nullopt;
        }

        for (size_t i = 0u; i < column->size(); i++)
        {
            std::string_view value = column->getDataAt(i);
            hashes.emplace_back(hashBytes(value.data(), value.size()));
        }

        return hashes;
    }

    /// Hash integer columns directly from their data arrays. The generic `Field` path below spends
    /// most of its time constructing a `Field` and re-dispatching on the type for every value; for
    /// dictionaries of hundreds of thousands of entries per row group that dominates the whole
    /// pruning stage. The type check is the same one `tryHashInt` applies per value, hoisted out of
    /// the loop; a column the dispatch below does not recognize (e.g. `IPv4`) falls through to the
    /// generic path unchanged.
    if (physical_type == Parquet::parq::Type::INT32 || physical_type == Parquet::parq::Type::INT64)
    {
        if (isParquetIntegerTypeSupportedForBloomFilters(schema_element))
        {
            bool done = physical_type == Parquet::parq::Type::INT32
                ? tryHashIntegerColumn<int32_t>(*column, hashes)
                : tryHashIntegerColumn<int64_t>(*column, hashes);
            if (done)
                return hashes;
        }
    }

    for (size_t i = 0u; i < column->size(); i++)
    {
        Field f;
        column->get(i, f);

        auto hashed_value = parquetTryHashField(f, schema_element);

        if (!hashed_value)
        {
            return std::nullopt;
        }

        hashes.emplace_back(*hashed_value);
    }

    return hashes;
}

std::optional<Int64> parquetTryGetInteger(const Field & field, const SchemaElement & schema_element)
{
    switch (schema_element.type)
    {
        case Parquet::parq::Type::INT32:
            return tryGetInt<int32_t>(field, schema_element);
        case Parquet::parq::Type::INT64:
            return tryGetInt<int64_t>(field, schema_element);
        default:
            return std::nullopt;
    }
}

template <typename ParquetPhysicalType, typename T>
static bool containsInteger(std::span<const char> values, ParquetPhysicalType integer)
{
    /// The inner loop has no early exit, so that it can be vectorized.
    constexpr size_t block_bytes = 64 * sizeof(T);
    for (size_t begin = 0; begin < values.size(); begin += block_bytes)
    {
        const size_t end = std::min(begin + block_bytes, values.size());
        bool found = false;
        for (size_t offset = begin; offset < end; offset += sizeof(T))
            found |= static_cast<ParquetPhysicalType>(unalignedLoad<T>(values.data() + offset)) == integer;
        if (found)
            return true;
    }
    return false;
}

template <typename ParquetPhysicalType, typename T>
static void hashIntegersFoundIn(std::span<const char> values, const ParquetIntegers & integers, VectorWithMemoryTracking<uint64_t> & hashes)
{
    /// For so few integers, a scan of the array for each of them is faster than a lookup of each value.
    static constexpr size_t max_integers_to_scan_for = 8;
    if (integers.size() <= max_integers_to_scan_for)
    {
        for (const auto & cell : integers)
            if (const auto integer = static_cast<ParquetPhysicalType>(cell.getValue()); containsInteger<ParquetPhysicalType, T>(values, integer))
                hashes.push_back(hashValue(integer));
        return;
    }

    for (size_t offset = 0; offset < values.size(); offset += sizeof(T))
    {
        const auto value = static_cast<ParquetPhysicalType>(unalignedLoad<T>(values.data() + offset));
        if (!integers.has(value))
            continue;
        /// A dictionary can repeat a value.
        const uint64_t hash = hashValue(value);
        if (std::find(hashes.begin(), hashes.end(), hash) == hashes.end())
            hashes.push_back(hash);
    }
}

VectorWithMemoryTracking<uint64_t> parquetHashIntegersFoundIn(
    std::span<const char> values, const IDataType & type, const SchemaElement & schema_element, const ParquetIntegers & integers)
{
    VectorWithMemoryTracking<uint64_t> hashes;
    hashes.reserve(integers.size());
    const bool hashed = castTypeToEither<
        DataTypeInt8, DataTypeInt16, DataTypeInt32, DataTypeInt64,
        DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64>(&type, [&](const auto & integer_type)
    {
        using T = typename std::decay_t<decltype(integer_type)>::FieldType;
        if (schema_element.type == Parquet::parq::Type::INT32)
            hashIntegersFoundIn<int32_t, T>(values, integers, hashes);
        else
            hashIntegersFoundIn<int64_t, T>(values, integers, hashes);
        return true;
    });
    chassert(hashed);
    return hashes;
}

String parquetHashKind(const SchemaElement & schema_element)
{
    return fmt::format("{} {} {} {}",
        Parquet::thriftEnumToInt(schema_element.type),
        schema_element.type_length,
        isParquetStringTypeSupportedForBloomFilters(schema_element),
        isParquetIntegerTypeSupportedForBloomFilters(schema_element));
}

}

#endif
