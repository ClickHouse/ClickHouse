#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <Processors/Formats/Impl/Puffin/PuffinWriter.h>

#include "config.h"

#include <Core/Block.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/WriteHelpers.h>
#include <Processors/Chunk.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#if USE_DATASKETCHES
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/castColumn.h>
#include <base/sort.h>
#include <base/unaligned.h>

#include <limits>
#include <theta_sketch.hpp>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

#if USE_DATASKETCHES

constexpr UInt32 ICEBERG_TIMESTAMP_SCALE = 6;
constexpr size_t NOMINAL_SIZE = size_t{1} << datasketches::theta_constants::DEFAULT_LG_K;

std::optional<DataTypePtr> getCastType(const DataTypePtr & type)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::Float32:
        case TypeIndex::Float64:
        case TypeIndex::Date32:
        case TypeIndex::String:
        case TypeIndex::FixedString:
        case TypeIndex::UUID:
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
            return DataTypePtr{};
        case TypeIndex::UInt8:
            if (isBool(type))
                return DataTypePtr{};
            return make_intrusive<DataTypeInt32>();
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::UInt16:
        case TypeIndex::Date:
            return make_intrusive<DataTypeInt32>();
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
            return make_intrusive<DataTypeInt64>();
        case TypeIndex::DateTime:
            return make_intrusive<DataTypeDateTime64>(ICEBERG_TIMESTAMP_SCALE);
        case TypeIndex::DateTime64:
        {
            const auto scale = assert_cast<const DataTypeDateTime64 &>(*type).getScale();
            if (scale > ICEBERG_TIMESTAMP_SCALE)
                return {};
            if (scale == ICEBERG_TIMESTAMP_SCALE)
                return DataTypePtr{};
            return make_intrusive<DataTypeDateTime64>(ICEBERG_TIMESTAMP_SCALE);
        }
        default:
            return {};
    }
}

template <typename NativeType>
size_t storeMinimalBigEndian(char * buf, NativeType value)
{
    UInt8 bytes[sizeof(NativeType)];
    for (size_t i = 0; i < sizeof(NativeType); ++i)
        bytes[sizeof(NativeType) - 1 - i] = static_cast<UInt8>(static_cast<UInt64>((value >> (8 * i)) & NativeType(0xFF)));

    size_t first = 0;
    while (first + 1 < sizeof(NativeType)
           && ((bytes[first] == 0x00 && (bytes[first + 1] & 0x80) == 0) || (bytes[first] == 0xFF && (bytes[first + 1] & 0x80) != 0)))
        ++first;

    const size_t size = sizeof(NativeType) - first;
    memcpy(buf, bytes + first, size);
    return size;
}

template <typename Decimal>
ColumnPtr encodeDecimals(const IColumn & column)
{
    const auto & data = assert_cast<const ColumnDecimal<Decimal> &>(column).getData();
    auto result = ColumnString::create();
    result->reserve(data.size());
    char buf[sizeof(typename Decimal::NativeType)];
    for (const auto & value : data)
        result->insertData(buf, storeMinimalBigEndian(buf, value.value));
    return result;
}

ColumnPtr encodeUUIDs(const IColumn & column)
{
    const auto & data = assert_cast<const ColumnUUID &>(column).getData();
    auto result = ColumnFixedString::create(sizeof(UUID));
    auto & chars = result->getChars();
    chars.resize(data.size() * sizeof(UUID));
    for (size_t i = 0; i < data.size(); ++i)
    {
        unalignedStoreBigEndian<UInt64>(&chars[i * sizeof(UUID)], UUIDHelpers::getHighBytes(data[i]));
        unalignedStoreBigEndian<UInt64>(&chars[i * sizeof(UUID) + sizeof(UInt64)], UUIDHelpers::getLowBytes(data[i]));
    }
    return result;
}

#endif

}

#if USE_DATASKETCHES

struct PuffinColumnThetaSketch::Impl
{
    Impl(DataTypePtr type_, DataTypePtr cast_to_)
        : type(std::move(type_))
        , cast_to(std::move(cast_to_))
    {
    }

    [[nodiscard]] ColumnPtr encode(const ColumnPtr & column) const
    {
        if (cast_to)
            return castColumn({column, type, ""}, cast_to);
        switch (type->getTypeId())
        {
            case TypeIndex::Decimal32: return encodeDecimals<Decimal32>(*column);
            case TypeIndex::Decimal64: return encodeDecimals<Decimal64>(*column);
            case TypeIndex::Decimal128: return encodeDecimals<Decimal128>(*column);
            case TypeIndex::Decimal256: return encodeDecimals<Decimal256>(*column);
            case TypeIndex::UUID: return encodeUUIDs(*column);
            default: return column;
        }
    }

    void update(const ColumnPtr & column, std::optional<NullMapView> null_map)
    {
        const auto encoded = encode(column);
        chassert(!isColumnConst(*encoded));
        if (encoded->isFixedAndContiguous())
        {
            const char * data = encoded->getRawData().data();
            const size_t width = encoded->sizeOfValueIfFixed();
            /// With a constant width, the hash of a value compiles without its loop over blocks and its tail.
            switch (width)
            {
                case 4: updateFixed(data, encoded->size(), 4, null_map); break;
                case 8: updateFixed(data, encoded->size(), 8, null_map); break;
                case 16: updateFixed(data, encoded->size(), 16, null_map); break;
                default: updateFixed(data, encoded->size(), width, null_map); break;
            }
            return;
        }
        for (size_t i = 0; i < encoded->size(); ++i)
        {
            if (null_map && (*null_map)[i])
                continue;
            const auto value = encoded->getDataAt(i);
            if (!value.empty())
                updateValue(value.data(), value.size());
        }
    }

    /// Row `i` is the `width` bytes at `data + i * width`.
    ALWAYS_INLINE void updateFixed(const char * data, size_t rows, size_t width, const std::optional<NullMapView> & null_map)
    {
        for (size_t i = 0; i < rows; ++i)
            if (!null_map || !(*null_map)[i])
                updateValue(data + i * width, width);
    }

    ALWAYS_INLINE void updateValue(const char * data, size_t size)
    {
        empty = false;
        const uint64_t hash = datasketches::compute_hash(data, size, datasketches::DEFAULT_SEED);
        if (hash == 0 || hash >= theta)
            return;
        auto * slot = hash_index.empty() ? nullptr : &findSlot(hash);
        if (slot && *slot)
            return;
        hashes.push_back(hash);
        if (slot)
            *slot = static_cast<uint16_t>(hashes.size());
        if (hashes.size() == 2 * NOMINAL_SIZE)
            trimAndReindex();
    }

    void trimAndReindex()
    {
        /// All-distinct columns need neither the index nor the probes on subsequent updates.
        const bool had_duplicates = trim(hashes, theta);
        if (!had_duplicates && hash_index.empty())
            return;

        /// `trim` sorts the buffer, so rebuild the index with the new positions.
        hash_index.assign(INDEX_SIZE, 0);
        for (size_t i = 0; i < hashes.size(); ++i)
            findSlot(hashes[i]) = static_cast<uint16_t>(i + 1);
    }

    ALWAYS_INLINE uint16_t & findSlot(uint64_t hash)
    {
        size_t pos = hash % INDEX_SIZE;
        while (hash_index[pos] && hashes[hash_index[pos] - 1] != hash)
            pos = (pos + 1) % INDEX_SIZE;
        return hash_index[pos];
    }

    static bool trim(VectorWithMemoryTracking<uint64_t> & hashes, uint64_t & theta)
    {
        ::sort(hashes.begin(), hashes.end());
        const auto end = std::unique(hashes.begin(), hashes.end());
        const bool had_duplicates = end != hashes.end();
        hashes.erase(end, hashes.end());
        if (hashes.size() > NOMINAL_SIZE)
        {
            theta = hashes[NOMINAL_SIZE];
            hashes.resize(NOMINAL_SIZE);
        }
        return had_duplicates;
    }

    [[nodiscard]] datasketches::compact_theta_sketch compact() const;

    void reset()
    {
        empty = true;
        theta = datasketches::theta_constants::MAX_THETA;
        hashes.clear();
        hash_index = VectorWithMemoryTracking<uint16_t>{};
    }

    static constexpr size_t INDEX_SIZE = 4 * NOMINAL_SIZE;
    static_assert(2 * NOMINAL_SIZE <= std::numeric_limits<uint16_t>::max());

    DataTypePtr type;
    DataTypePtr cast_to;
    bool empty = true;
    /// After `trim`, `hashes` are the k = `NOMINAL_SIZE` smallest distinct hashes seen, and `theta` is the (k + 1)-th once more than k were seen.
    /// `theta_union` of an `update_theta_sketch` fed the same values keeps the same, as that sketch holds every distinct hash below its theta.
    uint64_t theta = datasketches::theta_constants::MAX_THETA;
    VectorWithMemoryTracking<uint64_t> hashes;
    /// Once `trim` finds duplicates, index every buffered hash so colliding repeats cannot keep filling the buffer.
    /// One-based positions in `hashes` (0 means empty) keep the table at 32 KiB and at most half full.
    VectorWithMemoryTracking<uint16_t> hash_index;
};

bool PuffinColumnThetaSketch::isSupportedType(const DataTypePtr & type)
{
    return getCastType(removeNullable(removeLowCardinality(type))).has_value();
}

PuffinColumnThetaSketch::PuffinColumnThetaSketch(const DataTypePtr & type_)
{
    auto type = removeNullable(removeLowCardinality(type_));
    auto cast_to = getCastType(type);
    if (!cast_to)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Cannot build a Theta sketch for type {}: it has no Iceberg single-value serialization", type_->getName());
    impl = std::make_unique<Impl>(std::move(type), std::move(*cast_to));
}

void PuffinColumnThetaSketch::update(const IColumn & column)
{
    const ColumnPtr full_column = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    ColumnPtr nested = full_column;
    std::optional<NullMapView> null_map;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(full_column.get()))
    {
        /// `std::nullopt` if the column has no null map, which means it has no NULLs.
        null_map = nullable->tryGetNullMapData();
        nested = nullable->getNestedColumnPtr();
    }
    impl->update(nested, null_map);
}

namespace
{

PuffinColumnThetaSketch::Serialized serializeCompact(const datasketches::compact_theta_sketch & compact)
{
    const auto bytes = compact.serialize();
    PuffinColumnThetaSketch::Serialized result{
        .bytes = String(reinterpret_cast<const char *>(bytes.data()), bytes.size()), .ndv = static_cast<UInt64>(compact.get_estimate())};
    if (static_cast<UInt8>(result.bytes[0]) >= 2)
        unalignedStoreLittleEndian<Float32>(result.bytes.data() + 12, 1.0f);
    return result;
}

datasketches::compact_theta_sketch deserializeThetaSketch(std::string_view bytes)
{
    try
    {
        auto sketch = datasketches::compact_theta_sketch::deserialize(bytes.data(), bytes.size());
        /// A zero theta, or hashes not below theta, give an estimate the UInt64 `ndv` property cannot hold.
        const double estimate = sketch.get_estimate();
        if (!(estimate < 0x1p64))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Theta sketch: theta {}, {} hashes, estimate {}",
                sketch.get_theta64(), sketch.get_num_retained(), estimate);
        return sketch;
    }
    catch (const std::logic_error & e)
    {
        /// `datasketches` throws `std::logic_error` on malformed input, which `tryLogCurrentException` reports as a bug.
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize Theta sketch: {}", e.what());
    }
}

/// Adapter for the public converting constructor of `compact_theta_sketch`; its constructor from raw fields is private.
struct MergedThetaSketch
{
    bool empty = true;
    uint64_t theta = datasketches::theta_constants::MAX_THETA;
    VectorWithMemoryTracking<uint64_t> hashes;

    [[nodiscard]] bool is_empty() const { return empty; }
    [[nodiscard]] bool is_ordered() const { return true; }
    [[nodiscard]] uint16_t get_seed_hash() const { return compute_seed_hash(datasketches::DEFAULT_SEED); }
    [[nodiscard]] uint64_t get_theta64() const { return theta; }
    [[nodiscard]] uint32_t get_num_retained() const { return static_cast<uint32_t>(hashes.size()); }
    [[nodiscard]] std::allocator<uint64_t> get_allocator() const { return {}; }
    [[nodiscard]] auto begin() const { return hashes.begin(); }
    [[nodiscard]] auto end() const { return hashes.end(); }
};

/// The sketch of `theta_union` with `get_result(true)`, bit for bit, by merging in each input's sorted hashes, without its hash table and final sort.
datasketches::compact_theta_sketch mergeThetaSketches(const VectorWithMemoryTracking<std::string_view> & sketches)
{
    MergedThetaSketch result;
    auto & hashes = result.hashes;
    for (const auto bytes : sketches)
    {
        const auto sketch = deserializeThetaSketch(bytes);
        if (sketch.is_empty())
            continue;
        result.empty = false;
        result.theta = std::min(result.theta, sketch.get_theta64());
        const auto middle = static_cast<ptrdiff_t>(hashes.size());
        hashes.insert(hashes.end(), sketch.begin(), sketch.end());
        ::sort(hashes.begin() + middle, hashes.end());
        std::inplace_merge(hashes.begin(), hashes.begin() + middle, hashes.end());
        hashes.erase(std::unique(hashes.begin(), hashes.end()), hashes.end());
        hashes.erase(std::lower_bound(hashes.begin(), hashes.end(), result.theta), hashes.end());
        if (hashes.size() > NOMINAL_SIZE + 1)
            hashes.resize(NOMINAL_SIZE + 1);
    }
    if (hashes.size() > NOMINAL_SIZE)
    {
        result.theta = hashes[NOMINAL_SIZE];
        hashes.resize(NOMINAL_SIZE);
    }
    return datasketches::compact_theta_sketch(result, /*ordered=*/ true);
}

}

datasketches::compact_theta_sketch PuffinColumnThetaSketch::Impl::compact() const
{
    MergedThetaSketch result{.empty = empty, .theta = theta, .hashes = hashes};
    trim(result.hashes, result.theta);
    return datasketches::compact_theta_sketch(result, /*ordered=*/ true);
}

PuffinColumnThetaSketch::Serialized PuffinColumnThetaSketch::serialize() const
{
    return serializeCompact(impl->compact());
}

PuffinColumnThetaSketch::Serialized unionThetaSketches(const VectorWithMemoryTracking<std::string_view> & sketches)
{
    /// A union keeps at most the default number of hashes, which would drop precision from a single larger sketch.
    if (sketches.size() == 1)
        return serializeCompact(deserializeThetaSketch(sketches.front()));
    return serializeCompact(mergeThetaSketches(sketches));
}

void PuffinColumnThetaSketch::reset()
{
    impl->reset();
}

#else

struct PuffinColumnThetaSketch::Impl
{
};

bool PuffinColumnThetaSketch::isSupportedType(const DataTypePtr &)
{
    return false;
}

PuffinColumnThetaSketch::PuffinColumnThetaSketch(const DataTypePtr &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Theta sketches are disabled, ClickHouse was built without DataSketches");
}

void PuffinColumnThetaSketch::update(const IColumn &)
{
}

PuffinColumnThetaSketch::Serialized PuffinColumnThetaSketch::serialize() const
{
    return {};
}

PuffinColumnThetaSketch::Serialized unionThetaSketches(const VectorWithMemoryTracking<std::string_view> &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Theta sketches are disabled, ClickHouse was built without DataSketches");
}

void PuffinColumnThetaSketch::reset()
{
}

#endif

PuffinColumnThetaSketch::PuffinColumnThetaSketch(PuffinColumnThetaSketch && other) noexcept = default;
PuffinColumnThetaSketch & PuffinColumnThetaSketch::operator=(PuffinColumnThetaSketch && other) noexcept = default;
PuffinColumnThetaSketch::~PuffinColumnThetaSketch() = default;

PuffinBlob makeThetaSketchBlobMetadata(Int32 field_id, Int64 snapshot_id, Int64 sequence_number, UInt64 ndv)
{
    PuffinBlob blob;
    blob.type = PUFFIN_DATASKETCHES_THETA_BLOB_TYPE;
    blob.fields = {field_id};
    blob.snapshot_id = snapshot_id;
    blob.sequence_number = sequence_number;
    blob.properties.emplace("ndv", toString(ndv));
    return blob;
}

#if USE_DATASKETCHES

namespace
{

void checkThetaSketchColumnType(const String & column_name, const DataTypePtr & type)
{
    if (PuffinColumnThetaSketch::isSupportedType(type))
        return;

    const auto nested_type = removeNullable(removeLowCardinality(type));
    if (const auto * datetime64 = typeid_cast<const DataTypeDateTime64 *>(nested_type.get());
        datetime64 && datetime64->getScale() > ICEBERG_TIMESTAMP_SCALE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot write a Theta sketch for column {} of type {}: Iceberg timestamps have microsecond precision, "
            "cast the column to DateTime64(6)",
            column_name,
            type->getName());

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Cannot write a Theta sketch for column {} of type {}: the type has no Iceberg single-value serialization",
        column_name,
        type->getName());
}

class PuffinThetaSketchBuilder final : public IPuffinBlobBuilder
{
public:
    PuffinThetaSketchBuilder(const Block & header, PuffinThetaSketchBlobOptions options_)
        : options(std::move(options_))
    {
        if (options.field_ids.size() != header.columns())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Got {} field ids for {} columns of Theta sketches: {}",
                options.field_ids.size(),
                header.columns(),
                header.dumpNames());

        sketches.reserve(header.columns());
        for (const auto & column : header)
        {
            checkThetaSketchColumnType(column.name, column.type);
            sketches.emplace_back(column.type);
        }
    }

    void consume(const Chunk & chunk) override
    {
        const auto & columns = chunk.getColumns();
        for (size_t i = 0; i < columns.size(); ++i)
            sketches[i].update(*columns[i]);
    }

    void write(PuffinWriter & writer) override
    {
        for (size_t i = 0; i < sketches.size(); ++i)
        {
            const auto serialized = sketches[i].serialize();
            writer.addBlob(
                makeThetaSketchBlobMetadata(options.field_ids[i], options.snapshot_id, options.sequence_number, serialized.ndv),
                serialized.bytes);
        }
    }

    void clear() override
    {
        for (auto & sketch : sketches)
            sketch.reset();
    }

private:
    VectorWithMemoryTracking<PuffinColumnThetaSketch> sketches;
    PuffinThetaSketchBlobOptions options;
};

}

#endif

PuffinBlobBuilderPtr createPuffinThetaSketchBuilder(const Block & header, PuffinThetaSketchBlobOptions options)
{
    if (header.columns() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Writing Theta sketches requires at least one column");
#if USE_DATASKETCHES
    return std::make_unique<PuffinThetaSketchBuilder>(header, std::move(options));
#else
    UNUSED(options);
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED, "Writing Theta sketches to Puffin files is disabled, ClickHouse was built without DataSketches");
#endif
}

}
