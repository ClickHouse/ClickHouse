#include <algorithm>
#include <type_traits>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/IColumnImpl.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Compares rows in the same order as `ColumnArray` over `ColumnTuple`. If `Column` is `ColumnString`, no call is virtual.
template <typename Column>
struct MapRows
{
    const Column & keys;
    const Column & values;
    ColumnArray::OffsetsView offsets;

    explicit MapRows(const ColumnMap & map)
        : keys(castColumn(map.getNestedData().getColumn(0)))
        , values(castColumn(map.getNestedData().getColumn(1)))
        , offsets(map.getNestedColumn().getOffsets())
    {
    }

    /// `assert_cast` needs the exact type, so it cannot cast to `IColumn`.
    static const Column & castColumn(const IColumn & column)
    {
        if constexpr (std::is_same_v<Column, IColumn>)
            return column; /// NOLINT(bugprone-return-const-ref-from-parameter)
        else
            return assert_cast<const Column &>(column);
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t n, const MapRows & rhs, size_t m, int nan_direction_hint) const
    {
        const size_t begin = offsets[static_cast<ssize_t>(n) - 1];
        const size_t rhs_begin = rhs.offsets[static_cast<ssize_t>(m) - 1];
        const size_t size = offsets[n] - begin;
        const size_t rhs_size = rhs.offsets[m] - rhs_begin;
        const size_t min_size = std::min(size, rhs_size);

        for (size_t i = 0; i < min_size; ++i)
        {
            if (int res = keys.compareAt(begin + i, rhs_begin + i, rhs.keys, nan_direction_hint))
                return res;
            if (int res = values.compareAt(begin + i, rhs_begin + i, rhs.values, nan_direction_hint))
                return res;
        }

        return size < rhs_size ? -1 : static_cast<int>(size > rhs_size);
    }
};

template <typename Column>
struct MapComparatorBase
{
    MapRows<Column> rows;
    int nan_direction_hint;

    MapComparatorBase(const ColumnMap & map, int nan_direction_hint_) : rows(map), nan_direction_hint(nan_direction_hint_) { }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const { return rows.compare(lhs, rows, rhs, nan_direction_hint); }
};

ALWAYS_INLINE bool isMapOfStrings(const ColumnMap & map)
{
    const auto & data = map.getNestedData();
    return typeid_cast<const ColumnString *>(&data.getColumn(1)) && typeid_cast<const ColumnString *>(&data.getColumn(0));
}

/// Calls `f` with the comparator for the sorting and the comparator for equality.
template <typename Column, typename F>
void dispatchMapComparator(
    const ColumnMap & map, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability, int nan_direction_hint, F && f)
{
    using Base = MapComparatorBase<Column>;
    const ComparatorEqualImpl<Base> equal(map, nan_direction_hint);
    const bool ascending = direction == IColumn::PermutationSortDirection::Ascending;
    const bool stable = stability == IColumn::PermutationSortStability::Stable;
    if (ascending && stable)
        f(ComparatorAscendingStableImpl<Base>(map, nan_direction_hint), equal);
    else if (ascending)
        f(ComparatorAscendingUnstableImpl<Base>(map, nan_direction_hint), equal);
    else if (stable)
        f(ComparatorDescendingStableImpl<Base>(map, nan_direction_hint), equal);
    else
        f(ComparatorDescendingUnstableImpl<Base>(map, nan_direction_hint), equal);
}

}

ColumnMap::Ptr ColumnMap::create(const ColumnPtr & keys, const ColumnPtr & values, const ColumnPtr & offsets, const StatisticsPtr & statistics_)
{
    auto nested_column = ColumnArray::create(ColumnTuple::create(Columns{keys, values}), offsets);
    return ColumnMap::create(nested_column, statistics_);
}

std::string ColumnMap::getName() const
{
    WriteBufferFromOwnString res;
    const auto & nested_tuple = getNestedData();
    res << "Map(" << nested_tuple.getColumn(0).getName()
        << ", " << nested_tuple.getColumn(1).getName() << ")";

    return res.str();
}

ColumnMap::ColumnMap(MutableColumnPtr && nested_, const StatisticsPtr & statistics_)
    : nested(std::move(nested_)), statistics(statistics_)
{
    /// Use the const `ColumnPtr` accessor `getNestedColumnPtr` rather than `nested.get()`. The
    /// latter goes through `WrappedPtr::get` → `assumeMutableRef`, which now
    /// `chassert(use_count() == 1)`. When this constructor is reached via
    /// `ColumnMap::create(const ColumnPtr &, ...)`, the caller still holds an immutable reference
    /// to the underlying column, so `use_count()` is at least 2 and the assertion would fire.
    const auto * column_array = typeid_cast<const ColumnArray *>(getNestedColumnPtr().get());
    if (!column_array)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnMap can be created only from array of tuples");

    const auto * column_tuple = typeid_cast<const ColumnTuple *>(column_array->getDataPtr().get());
    if (!column_tuple)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnMap can be created only from array of tuples");

    if (column_tuple->getColumns().size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnMap should contain only 2 subcolumns: keys and values");

    for (const auto & column : column_tuple->getColumns())
        if (isColumnConst(*column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "ColumnMap cannot have ColumnConst as its element");
}

MutableColumnPtr ColumnMap::cloneEmpty() const
{
    return ColumnMap::create(nested->cloneEmpty(), statistics);
}

MutableColumnPtr ColumnMap::cloneResized(size_t new_size) const
{
    return ColumnMap::create(nested->cloneResized(new_size), statistics);
}

Field ColumnMap::operator[](size_t n) const
{
    Field res;
    get(n, res);
    return res;
}

void ColumnMap::get(size_t n, Field & res) const
{
    const auto & offsets = getNestedColumn().getOffsets();
    size_t offset = offsets[static_cast<ssize_t>(n) - 1];
    size_t size = offsets[n] - offsets[static_cast<ssize_t>(n) - 1];

    res = Map();
    auto & map = res.safeGet<Map>();
    map.reserve(size);

    for (size_t i = 0; i < size; ++i)
        map.push_back(getNestedData()[offset + i]);
}

void ColumnMap::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    const auto & offsets = getNestedColumn().getOffsets();
    size_t offset = offsets[static_cast<ssize_t>(n) - 1];
    size_t size = offsets[n] - offsets[static_cast<ssize_t>(n) - 1];

    if (options.notFull(name_buf))
        name_buf << "[";

    for (size_t i = 0; i < size; ++i)
    {
        if (options.notFull(name_buf) && i > 0)
            name_buf << ", ";
        getNestedData().getValueNameImpl(name_buf, offset + i, options);
        if (!options.notFull(name_buf))
            break;
    }

    if (options.notFull(name_buf))
        name_buf << "]";
}

bool ColumnMap::isDefaultAt(size_t n) const
{
    return nested->isDefaultAt(n);
}

UInt64 ColumnMap::getNumberOfDefaultRows() const
{
    /// One vcall, served by `ColumnArray::getNumberOfDefaultRows`. The IColumnHelper
    /// default would call `isDefaultAt` per row.
    return nested->getNumberOfDefaultRows();
}

bool ColumnMap::hasOnlyTypeDefaults() const
{
    return nested->hasOnlyTypeDefaults();
}

std::string_view ColumnMap::getDataAt(size_t) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getDataAt is not supported for {}", getName());
}

void ColumnMap::insertData(const char *, size_t)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method insertData is not supported for {}", getName());
}

void ColumnMap::insert(const Field & x)
{
    const auto & map = x.safeGet<Map>();
    nested->insert(Array(map.begin(), map.end()));
}

bool ColumnMap::tryInsert(const Field & x)
{
    if (x.getType() != Field::Types::Which::Map)
        return false;

    const auto & map = x.safeGet<Map>();
    return nested->tryInsert(Array(map.begin(), map.end()));
}

void ColumnMap::insertDefault()
{
    nested->insertDefault();
}
void ColumnMap::popBack(size_t n)
{
    nested->popBack(n);
}

std::string_view ColumnMap::serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    return nested->serializeValueIntoArena(n, arena, begin, settings);
}

char * ColumnMap::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    return nested->serializeValueIntoMemory(n, memory, settings);
}

std::optional<size_t> ColumnMap::getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const
{
    return nested->getSerializedValueSize(n, settings);
}

void ColumnMap::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    nested->deserializeAndInsertFromArena(in, settings);
}

void ColumnMap::updateHashWithValue(size_t n, SipHash & hash) const
{
    nested->updateHashWithValue(n, hash);
}

void ColumnMap::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    nested->updateHashWithValueRange(begin, end, hash);
}

void ColumnMap::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    nested->computeHashInto(row_begin, row_end, hash_out, initial);
}

void ColumnMap::updateHashFast(SipHash & hash) const
{
    nested->updateHashFast(hash);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnMap::insertFrom(const IColumn & src, size_t n)
#else
void ColumnMap::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    nested->insertFrom(assert_cast<const ColumnMap &>(src).getNestedColumn(), n);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnMap::insertManyFrom(const IColumn & src, size_t position, size_t length)
#else
void ColumnMap::doInsertManyFrom(const IColumn & src, size_t position, size_t length)
#endif
{
    assert_cast<ColumnArray &>(*nested).insertManyFrom(assert_cast<const ColumnMap &>(src).getNestedColumn(), position, length);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnMap::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnMap::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    nested->insertRangeFrom(
        assert_cast<const ColumnMap &>(src).getNestedColumn(),
        start, length);
}

ColumnPtr ColumnMap::filter(FilterView filt, ssize_t result_size_hint) const
{
    auto filtered = nested->filter(filt, result_size_hint);
    return ColumnMap::create(filtered, statistics);
}

void ColumnMap::filter(FilterView filt)
{
    nested->filter(filt);
}

void ColumnMap::expand(IColumn::FilterView mask, bool inverted)
{
    nested->expand(mask, inverted);
}

ColumnPtr ColumnMap::permute(PermutationView perm, size_t limit) const
{
    auto permuted = nested->permute(perm, limit);
    return ColumnMap::create(std::move(permuted), statistics);
}

ColumnPtr ColumnMap::index(const IColumn & indexes, size_t limit) const
{
    auto res = nested->index(indexes, limit);
    return ColumnMap::create(std::move(res), statistics);
}

ColumnPtr ColumnMap::replicate(OffsetsView offsets) const
{
    auto replicated = nested->replicate(offsets);
    return ColumnMap::create(std::move(replicated), statistics);
}

VectorWithMemoryTracking<MutableColumnPtr> ColumnMap::scatter(size_t num_columns, SelectorView selector) const
{
    auto scattered_columns = nested->scatter(num_columns, selector);
    VectorWithMemoryTracking<MutableColumnPtr> res;
    res.reserve(num_columns);
    for (auto && scattered : scattered_columns)
        res.push_back(ColumnMap::create(std::move(scattered), statistics));

    return res;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnMap::compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#else
int ColumnMap::doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#endif
{
    const auto & rhs_map = assert_cast<const ColumnMap &>(rhs);
    if (isMapOfStrings(*this))
        return MapRows<ColumnString>(*this).compare(n, MapRows<ColumnString>(rhs_map), m, nan_direction_hint);
    return MapRows<IColumn>(*this).compare(n, MapRows<IColumn>(rhs_map), m, nan_direction_hint);
}

void ColumnMap::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                            size_t limit, int nan_direction_hint, IColumn::Permutation & res) const
{
    auto sort = [&](const auto & less, const auto &) { getPermutationImpl(limit, res, less, DefaultSort(), DefaultPartialSort()); };

    if (isMapOfStrings(*this))
        dispatchMapComparator<ColumnString>(*this, direction, stability, nan_direction_hint, sort);
    else
        dispatchMapComparator<IColumn>(*this, direction, stability, nan_direction_hint, sort);
}

void ColumnMap::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                size_t limit, int nan_direction_hint, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    auto sort = [&](const auto & less, const auto & equal)
    {
        updatePermutationImpl(limit, res, equal_ranges, less, equal, DefaultSort(), DefaultPartialSort());
    };

    if (isMapOfStrings(*this))
        dispatchMapComparator<ColumnString>(*this, direction, stability, nan_direction_hint, sort);
    else
        dispatchMapComparator<IColumn>(*this, direction, stability, nan_direction_hint, sort);
}

void ColumnMap::reserve(size_t n)
{
    nested->reserve(n);
}

size_t ColumnMap::capacity() const
{
    return nested->capacity();
}

void ColumnMap::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_map = typeid_cast<const ColumnMap *>(source_column.get());
        if (!source_map)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for squashing of {} is not Map, but {}", getName(), source_column->getName());

        nested_source_columns.push_back(source_map->getNestedColumnPtr());
    }
    nested->prepareForSquashing(nested_source_columns, factor);
}

void ColumnMap::shrinkToFit()
{
    nested->shrinkToFit();
}

void ColumnMap::ensureOwnership()
{
    nested->ensureOwnership();
}

size_t ColumnMap::byteSize() const
{
    return nested->byteSize();
}

size_t ColumnMap::byteSizeAt(size_t n) const
{
    return nested->byteSizeAt(n);
}

size_t ColumnMap::allocatedBytes() const
{
    return nested->allocatedBytes();
}

void ColumnMap::protect()
{
    nested->protect();
}

void ColumnMap::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    Field nested_min;
    Field nested_max;

    nested->getExtremes(nested_min, nested_max, start, end);

    /// Convert result Array fields to Map fields because client expect min and max field to have type Map

    Array nested_min_value = nested_min.safeGet<Array>();
    Array nested_max_value = nested_max.safeGet<Array>();

    Map map_min_value(nested_min_value.begin(), nested_min_value.end());
    Map map_max_value(nested_max_value.begin(), nested_max_value.end());

    min = std::move(map_min_value);
    max = std::move(map_max_value);
}

ColumnCheckpointPtr ColumnMap::getCheckpoint() const
{
    return nested->getCheckpoint();
}

void ColumnMap::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    nested->updateCheckpoint(checkpoint);
}

void ColumnMap::rollback(const ColumnCheckpoint & checkpoint)
{
    nested->rollback(checkpoint);
}

void ColumnMap::forEachMutableSubcolumn(MutableColumnCallback callback)
{
    callback(nested);
}

void ColumnMap::forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback)
{
    callback(*nested);
    nested->forEachMutableSubcolumnRecursively(callback);
}

void ColumnMap::forEachSubcolumn(ColumnCallback callback) const
{
    callback(nested);
}

void ColumnMap::forEachSubcolumnRecursively(RecursiveColumnCallback callback) const
{
    callback(*nested);
    nested->forEachSubcolumnRecursively(callback);
}

bool ColumnMap::structureEquals(const IColumn & rhs) const
{
    if (const auto * rhs_map = typeid_cast<const ColumnMap *>(&rhs))
        return nested->structureEquals(*rhs_map->nested);
    return false;
}

bool ColumnMap::dynamicStructureEquals(const IColumn & rhs) const
{
    if (const auto * rhs_map = typeid_cast<const ColumnMap *>(&rhs))
        return nested->dynamicStructureEquals(*rhs_map->nested);
    return false;
}

const ColumnArray & ColumnMap::getNestedColumn() const
{
    return assert_cast<const ColumnArray &>(*nested);
}

ColumnArray & ColumnMap::getNestedColumn()
{
    return assert_cast<ColumnArray &>(*nested);
}

const ColumnTuple & ColumnMap::getNestedData() const
{
    return assert_cast<const ColumnTuple &>(getNestedColumn().getData());
}

ColumnTuple & ColumnMap::getNestedData()
{
    return assert_cast<ColumnTuple &>(getNestedColumn().getData());
}

ColumnPtr ColumnMap::compress(bool force_compression) const
{
    auto compressed = nested->compress(force_compression);
    const auto byte_size = compressed->byteSize();
    Columns parts{compressed};
    /// The order of evaluation of function arguments is unspecified
    /// and could cause interacting with object in moved-from state
    return ColumnCompressed::create(size(), byte_size, [my_compressed = std::move(compressed), my_statistics=statistics]
    {
        return ColumnMap::create(my_compressed->decompress(), my_statistics);
    }, std::move(parts));
}

void ColumnMap::Statistics::merge(const Statistics & other)
{
    if (other.count == 0)
        return;

    avg = avg + (other.avg - avg) * static_cast<Float64>(other.count) / static_cast<Float64>(count + other.count);
    count += other.count;
}

void ColumnMap::chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_column_map = typeid_cast<const ColumnMap *>(source_column.get());
        if (!source_column_map)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for merge of {} is not Map, but {}", getName(), source_column->getName());

        nested_source_columns.push_back(source_column_map->getNestedColumnPtr());
    }
    nested->chooseDynamicStructureForMerge(nested_source_columns, max_dynamic_subcolumns);
}

void ColumnMap::takeExactDynamicStructureFrom(const IColumn & source)
{
    const auto * source_map = typeid_cast<const ColumnMap *>(&source);
    if (!source_map)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot take dynamic structure for {} from {}: it is not Map", getName(), source.getName());

    nested->takeExactDynamicStructureFrom(*source_map->getNestedColumnPtr());
}

ColumnMap::Statistics ColumnMap::calculateStatisticsForRange(size_t start, size_t end) const
{
    const auto & offsets = getNestedColumn().getOffsets();
    size_t total_maps_size = offsets[ssize_t(end) - 1] - offsets[ssize_t(start) - 1];
    return Statistics(start == end ? 0 : static_cast<Float64>(total_maps_size) / static_cast<Float64>(end - start), end - start);
}

ColumnMap::StatisticsPtr ColumnMap::getOrCalculateStatistics() const
{
    if (statistics)
        return statistics;
    return std::make_shared<Statistics>(calculateStatisticsForRange(0, size()));
}

void ColumnMap::takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings)
{
    auto new_statistics = std::make_shared<Statistics>();
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        if (!source_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column is invalid");

        const auto * source_map = typeid_cast<const ColumnMap *>(source_column.get());
        if (!source_map)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column is not Map, but {}", source_column->getName());

        auto source_statistics = source_map->getOrCalculateStatistics();
        if (!source_statistics)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source statistics is invalid");

        new_statistics->merge(*source_statistics);
        nested_source_columns.push_back(source_map->getNestedColumnPtr());
    }

    statistics = std::move(new_statistics);
    if (!nested)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Nested column is not initialized");

    nested->takeOrCalculateStatisticsFrom(nested_source_columns, settings);
}


ColumnPlanes ColumnMap::getPlanes() const
{
    ColumnPlanes planes(ColumnPlanes::Shape::Map);
    planes.children = {&getNestedColumn()};
    return planes;
}
}
