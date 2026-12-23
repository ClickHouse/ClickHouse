#include <Processors/Formats/Impl/Puffin/PuffinHllSketch.h>

#include "config.h"

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <base/unaligned.h>

#if USE_DATASKETCHES
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>

#include <algorithm>
#include <cmath>

#include <hll.hpp>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

#if USE_DATASKETCHES

namespace
{

constexpr uint8_t HLL_LG_K = 12;

bool isSupportedNestedType(const DataTypePtr & type)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::UInt8:
        case TypeIndex::UInt16:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
        case TypeIndex::Float32:
        case TypeIndex::Float64:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::String:
        case TypeIndex::FixedString:
        case TypeIndex::UUID:
            return true;
        default:
            return false;
    }
}

PuffinColumnHllSketch::Serialized serializeSketch(const datasketches::hll_sketch & sketch)
{
    const datasketches::hll_sketch compact(sketch, datasketches::HLL_4);
    const auto bytes = compact.serialize_compact();
    return {
        .bytes = String(reinterpret_cast<const char *>(bytes.data()), bytes.size()),
        .ndv = static_cast<UInt64>(std::llround(compact.get_estimate()))};
}

void checkSerializedHllSketch(std::string_view bytes)
{
    namespace constants = datasketches::hll_constants;

    const auto check = [](bool condition, std::string_view reason)
    {
        if (!condition)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize HLL sketch: {}", reason);
    };
    const auto byte_at = [&](size_t offset) { return static_cast<uint8_t>(bytes[offset]); };

    check(bytes.size() >= constants::EMPTY_SKETCH_SIZE_BYTES, "the header is truncated");
    check(byte_at(constants::LG_K_BYTE) == HLL_LG_K, "unexpected number of registers");
    check((byte_at(constants::FLAGS_BYTE) & constants::COMPACT_FLAG_MASK) != 0, "the sketch is not compact");

    const uint8_t mode = byte_at(constants::MODE_BYTE);
    check(((mode >> 2) & 0x3) == datasketches::HLL_4, "the registers are not 4-bit");

    if ((mode & 0x3) == datasketches::SET)
    {
        check(bytes.size() >= constants::HASH_SET_INT_ARR_START, "the coupon set is truncated");
        const auto coupon_count = unalignedLoad<UInt32>(bytes.data() + constants::HASH_SET_COUNT_INT);
        check(coupon_count <= (1U << (HLL_LG_K - 3)) * constants::RESIZE_NUMER / constants::RESIZE_DENOM, "too many coupons in the set");
    }

    if ((mode & 0x3) != datasketches::HLL)
        return;

    const size_t registers_size = 1ULL << (HLL_LG_K - 1);
    check(bytes.size() >= constants::HLL_BYTE_ARR_START + registers_size, "the registers are truncated");

    const uint32_t cur_min = byte_at(constants::HLL_CUR_MIN_BYTE);
    uint32_t num_at_cur_min = 0;
    uint32_t aux_count = 0;
    uint32_t max_value = cur_min;
    for (const char registers : bytes.substr(constants::HLL_BYTE_ARR_START, registers_size))
    {
        const uint32_t byte = static_cast<uint8_t>(registers);
        for (const uint32_t value : {byte & constants::loNibbleMask, byte >> 4})
        {
            if (value == constants::AUX_TOKEN)
            {
                ++aux_count;
                continue;
            }
            num_at_cur_min += value == 0;
            max_value = std::max(max_value, cur_min + value);
        }
    }

    check(max_value <= constants::VAL_MASK_6, "a register is out of range");
    check(
        num_at_cur_min == unalignedLoad<UInt32>(bytes.data() + constants::CUR_MIN_COUNT_INT),
        "the number of minimal registers does not match the registers");
    check(
        aux_count == unalignedLoad<UInt32>(bytes.data() + constants::AUX_COUNT_INT),
        "the number of auxiliary entries does not match the registers");
}

datasketches::hll_sketch deserializeHllSketch(std::string_view bytes)
{
    checkSerializedHllSketch(bytes);

    try
    {
        return datasketches::hll_sketch::deserialize(bytes.data(), bytes.size());
    }
    catch (const std::logic_error & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize HLL sketch: {}", e.what());
    }
    catch (const std::runtime_error & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize HLL sketch: {}", e.what());
    }
}

}

struct PuffinColumnHllSketch::Impl
{
    explicit Impl(DataTypePtr type_)
        : type(std::move(type_))
        , sketch(HLL_LG_K, datasketches::HLL_8)
    {
    }

    template <typename T>
    void updateNumbers(const IColumn & column, const std::optional<NullMapView> & null_map)
    {
        const auto & data = assert_cast<const ColumnVectorOrDecimal<T> &>(column).getData();
        for (size_t i = 0; i < data.size(); ++i)
        {
            if (null_map && (*null_map)[i])
                continue;
            if constexpr (is_decimal<T>)
                sketch.update(static_cast<int64_t>(data[i].value));
            else if constexpr (is_floating_point<T>)
                sketch.update(static_cast<double>(data[i]));
            else
                sketch.update(static_cast<int64_t>(data[i]));
        }
    }

    void updateBytes(const IColumn & column, const std::optional<NullMapView> & null_map)
    {
        for (size_t i = 0; i < column.size(); ++i)
        {
            if (null_map && (*null_map)[i])
                continue;
            const auto value = column.getDataAt(i);
            sketch.update(value.empty() ? "" : value.data(), value.size());
        }
    }

    void update(const IColumn & column, const std::optional<NullMapView> & null_map)
    {
        switch (type->getTypeId())
        {
            case TypeIndex::Int8: updateNumbers<Int8>(column, null_map); break;
            case TypeIndex::Int16: updateNumbers<Int16>(column, null_map); break;
            case TypeIndex::Int32: updateNumbers<Int32>(column, null_map); break;
            case TypeIndex::Int64: updateNumbers<Int64>(column, null_map); break;
            case TypeIndex::UInt8: updateNumbers<UInt8>(column, null_map); break;
            case TypeIndex::UInt16: updateNumbers<UInt16>(column, null_map); break;
            case TypeIndex::UInt32: updateNumbers<UInt32>(column, null_map); break;
            case TypeIndex::UInt64: updateNumbers<UInt64>(column, null_map); break;
            case TypeIndex::Enum8: updateNumbers<Int8>(column, null_map); break;
            case TypeIndex::Enum16: updateNumbers<Int16>(column, null_map); break;
            case TypeIndex::Date: updateNumbers<UInt16>(column, null_map); break;
            case TypeIndex::Date32: updateNumbers<Int32>(column, null_map); break;
            case TypeIndex::DateTime: updateNumbers<UInt32>(column, null_map); break;
            case TypeIndex::DateTime64: updateNumbers<DateTime64>(column, null_map); break;
            case TypeIndex::Float32: updateNumbers<Float32>(column, null_map); break;
            case TypeIndex::Float64: updateNumbers<Float64>(column, null_map); break;
            case TypeIndex::Decimal32: updateNumbers<Decimal32>(column, null_map); break;
            case TypeIndex::Decimal64: updateNumbers<Decimal64>(column, null_map); break;
            default: updateBytes(column, null_map); break;
        }
    }

    DataTypePtr type;
    datasketches::hll_sketch sketch;
};

bool PuffinColumnHllSketch::isSupportedType(const DataTypePtr & type)
{
    return isSupportedNestedType(removeNullable(removeLowCardinality(type)));
}

PuffinColumnHllSketch::PuffinColumnHllSketch(const DataTypePtr & type_)
{
    auto type = removeNullable(removeLowCardinality(type_));
    if (!isSupportedNestedType(type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot build an HLL sketch for type {}", type_->getName());
    impl = std::make_unique<Impl>(std::move(type));
}

void PuffinColumnHllSketch::updateNotNull(const ColumnPtr & column, std::optional<NullMapView> null_map)
{
    impl->update(*column, null_map);
}

PuffinColumnHllSketch::Serialized PuffinColumnHllSketch::serialize() const
{
    return serializeSketch(impl->sketch);
}

void PuffinColumnHllSketch::reset()
{
    impl->sketch.reset();
}

PuffinColumnHllSketch::Serialized unionHllSketches(const VectorWithMemoryTracking<std::string_view> & sketches)
{
    datasketches::hll_union sketch_union(HLL_LG_K);
    for (const auto bytes : sketches)
    {
        auto sketch = deserializeHllSketch(bytes);
        try
        {
            sketch_union.update(std::move(sketch));
        }
        catch (const std::logic_error & e)
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot union HLL sketches: {}", e.what());
        }
        catch (const std::runtime_error & e)
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot union HLL sketches: {}", e.what());
        }
    }
    return serializeSketch(sketch_union.get_result(datasketches::HLL_4));
}

#else

struct PuffinColumnHllSketch::Impl
{
};

bool PuffinColumnHllSketch::isSupportedType(const DataTypePtr &)
{
    return false;
}

PuffinColumnHllSketch::PuffinColumnHllSketch(const DataTypePtr &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "HLL sketches are disabled, ClickHouse was built without DataSketches");
}

void PuffinColumnHllSketch::updateNotNull(const ColumnPtr &, std::optional<ColumnUInt8::ContainerView>)
{
}

PuffinColumnHllSketch::Serialized PuffinColumnHllSketch::serialize() const
{
    return {};
}

void PuffinColumnHllSketch::reset()
{
}

PuffinColumnHllSketch::Serialized unionHllSketches(const VectorWithMemoryTracking<std::string_view> &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "HLL sketches are disabled, ClickHouse was built without DataSketches");
}

#endif

PuffinColumnHllSketch::PuffinColumnHllSketch(PuffinColumnHllSketch && other) noexcept = default;
PuffinColumnHllSketch & PuffinColumnHllSketch::operator=(PuffinColumnHllSketch && other) noexcept = default;
PuffinColumnHllSketch::~PuffinColumnHllSketch() = default;

PuffinBlob makeHllSketchBlobMetadata(Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv)
{
    return makeSketchBlobMetadata(PUFFIN_DATASKETCHES_HLL_BLOB_TYPE, field_id, snapshot_id, sequence_number, ndv);
}

}
