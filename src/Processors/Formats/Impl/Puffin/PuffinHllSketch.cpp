#include <Processors/Formats/Impl/Puffin/PuffinHllSketch.h>

#include "config.h"

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#if USE_DATASKETCHES
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>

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

datasketches::hll_sketch deserializeHllSketch(std::string_view bytes)
{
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
            if (!value.empty())
                sketch.update(value.data(), value.size());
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

void PuffinColumnHllSketch::update(const IColumn & column)
{
    const ColumnPtr full_column = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(full_column.get()))
        impl->update(*nullable->getNestedColumnPtr(), nullable->tryGetNullMapData());
    else
        impl->update(*full_column, std::nullopt);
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

void PuffinColumnHllSketch::update(const IColumn &)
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
    PuffinBlob blob;
    blob.type = PUFFIN_DATASKETCHES_HLL_BLOB_TYPE;
    blob.fields = {field_id};
    blob.snapshot_id = snapshot_id;
    blob.sequence_number = sequence_number;
    blob.properties.emplace("ndv", toString(ndv));
    return blob;
}

}
