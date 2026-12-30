#include <mutex>
#include <shared_mutex>
#include <Processors/TopKThresholdTracker.h>
#include <Columns/Collator.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Core/CompareHelper.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <Common/findExtreme.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace
{

/// Initial threshold that lets every value pass. For floating point types the maximum
/// finite value is not enough: a published threshold of +inf must not exclude +inf values.
template <typename T>
constexpr T sentinel(int direction)
{
    if constexpr (std::is_floating_point_v<T>)
        return direction == 1 ? std::numeric_limits<T>::infinity() : -std::numeric_limits<T>::infinity();
    else
        return direction == 1 ? std::numeric_limits<T>::max() : std::numeric_limits<T>::min();
}

/// The first row that sorts first, for the column types `findExtreme*Index` supports; nullopt for others.
template <typename... ColumnTypes>
std::optional<size_t> findBestRowOfNumbers(const IColumn & column, int direction)
{
    std::optional<size_t> best_row;
    auto try_column = [&]<typename ColumnType>(std::type_identity<ColumnType>)
    {
        const auto * typed_column = typeid_cast<const ColumnType *>(&column);
        if (!typed_column)
            return false;
        const auto * data = typed_column->getData().data();
        best_row = direction > 0 ? findExtremeMinIndex(data, 0, typed_column->size())
                                 : findExtremeMaxIndex(data, 0, typed_column->size());
        return true;
    };
    (try_column(std::type_identity<ColumnTypes>{}) || ...);
    return best_row;
}

}

int ITopKThresholdTracker::compareRows(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row) const
{
    const int res = sort_desc.collator
        ? lhs.compareAtWithCollation(lhs_row, rhs_row, rhs, sort_desc.nulls_direction, *sort_desc.collator)
        : lhs.compareAt(lhs_row, rhs_row, rhs, sort_desc.nulls_direction);
    return sort_desc.direction * res;
}

size_t ITopKThresholdTracker::findBestRow(const IColumn & column) const
{
    chassert(!column.empty());
    if (!sort_desc.collator)
    {
        if (auto best_row = findBestRowOfNumbers<
                ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnUInt64, ColumnInt8, ColumnInt16, ColumnInt32, ColumnInt64,
                ColumnDecimal<Decimal32>, ColumnDecimal<Decimal64>, ColumnDecimal<DateTime64>>(column, sort_desc.direction))
            return *best_row;
    }

    size_t best_row = 0;
    for (size_t row = 1; row < column.size(); ++row)
        if (compareRows(column, row, column, best_row) < 0)
            best_row = row;
    return best_row;
}

/// Comparing rows with the threshold costs more than it saves while almost no row is dropped. So if both this comparison and all
/// of them together dropped less than 10% of their rows, as many next rows as were compared so far are read without it.
/// The rows of all threads count together: a thread that reads the best values passes all its rows while the others drop theirs.
void ITopKThresholdTracker::recordFilteredRows(size_t rows, size_t rows_dropped)
{
    /// Read before this comparison is counted: a thread that stores the end late must not renew rows that others have already skipped.
    const UInt64 rows_skipped = filter_rows_skipped.load();
    /// The dropped rows are added before the compared ones and read after them: the total has the drops of each comparison it counts.
    filter_rows_dropped.fetch_add(rows_dropped);
    const UInt64 total_rows = filter_rows_compared.fetch_add(rows) + rows;
    /// The heap gives up at the same ratio, see `TopKAggregationHeapBase::shouldFreeze`.
    if (10 * rows_dropped < rows && 10 * filter_rows_dropped.load() < total_rows)
        filter_rows_skip_end.store(rows_skipped + total_rows);
}

bool ITopKThresholdTracker::shouldSkipFilter(size_t rows)
{
    const UInt64 skip_end = filter_rows_skip_end.load();
    return filter_rows_skipped.load() + rows <= skip_end && filter_rows_skipped.fetch_add(rows) + rows <= skip_end;
}

template <typename T>
TopKThresholdTrackerNumeric<T>::TopKThresholdTrackerNumeric(const SortColumnDescription & sort_desc_, DataTypePtr data_type_)
    : ITopKThresholdTracker(sort_desc_, std::move(data_type_))
    , threshold(sentinel<T>(sort_desc_.direction))
{
}

template <typename T>
void TopKThresholdTrackerNumeric<T>::testAndSet(const Field & value)
{
    T candidate = value.safeGet<T>();

    /// A NaN boundary must never become the threshold.
    if constexpr (std::is_floating_point_v<T>)
    {
        if (isNaN(candidate))
            return;
    }

    T current = threshold.load(std::memory_order_relaxed);

    if (sort_desc.direction == 1)
    {
        while (CompareHelper<T>::less(candidate, current, sort_desc.nulls_direction))
        {
            if (threshold.compare_exchange_weak(current, candidate, std::memory_order_relaxed))
            {
                version.fetch_add(1, std::memory_order_relaxed);
                break;
            }
        }
    }
    else
    {
        while (CompareHelper<T>::greater(candidate, current, sort_desc.nulls_direction))
        {
            if (threshold.compare_exchange_weak(current, candidate, std::memory_order_relaxed))
            {
                version.fetch_add(1, std::memory_order_relaxed);
                break;
            }
        }
    }
}

template <typename T>
bool TopKThresholdTrackerNumeric<T>::isSet() const
{
    /// The sentinel initial value can never be stored by `testAndSet` (a candidate equal to it
    /// fails the strict comparison), so `threshold != sentinel` means a real value was published.
    return threshold.load(std::memory_order_relaxed) != sentinel<T>(sort_desc.direction);
}

template <typename T>
bool TopKThresholdTrackerNumeric<T>::isValueInsideThreshold(const Field & value) const
{
    T current = threshold.load(std::memory_order_relaxed);
    if (current == sentinel<T>(sort_desc.direction))
        return true;

    T candidate = value.safeGet<T>();

    if (sort_desc.direction == 1)
        return !CompareHelper<T>::greater(candidate, current, sort_desc.nulls_direction);

    return !CompareHelper<T>::less(candidate, current, sort_desc.nulls_direction);
}

template <typename T>
bool TopKThresholdTrackerNumeric<T>::isValueStrictlyInsideThreshold(const Field & value) const
{
    T current = threshold.load(std::memory_order_relaxed);
    if (current == sentinel<T>(sort_desc.direction))
        return true;

    T candidate = value.safeGet<T>();

    if (sort_desc.direction == 1)
        return CompareHelper<T>::less(candidate, current, sort_desc.nulls_direction);

    return CompareHelper<T>::greater(candidate, current, sort_desc.nulls_direction);
}

template class TopKThresholdTrackerNumeric<UInt64>;
template class TopKThresholdTrackerNumeric<Int64>;
template class TopKThresholdTrackerNumeric<Float64>;

TopKThresholdTrackerGeneric::TopKThresholdTrackerGeneric(const SortColumnDescription & sort_desc_, DataTypePtr data_type_)
    : ITopKThresholdTracker(sort_desc_, std::move(data_type_))
{
    if (sort_desc.collator || anyInTypeTree(*data_type, [](const IDataType & node) { return node.isNullable() || isFloat(node); }))
        empty_column = data_type->createColumn();
}

void TopKThresholdTrackerGeneric::testAndSet(const Field & value)
{
    std::unique_lock lock(mutex);

    if (!is_set)
    {
        threshold = value;
        version.fetch_add(1, std::memory_order_relaxed);
        is_set = true;
        return;
    }

    int cmp = compareFields(value, threshold);
    if ((sort_desc.direction == 1 && cmp < 0) || (sort_desc.direction == -1 && cmp > 0))
    {
        threshold = value;
        version.fetch_add(1, std::memory_order_relaxed);
    }
}

bool TopKThresholdTrackerGeneric::isValueInsideThreshold(const Field & value) const
{
    if (!is_set)
        return true;

    std::shared_lock lock(mutex);
    int cmp = compareFields(value, threshold);

    if (sort_desc.direction == 1 && cmp > 0)
        return false;
    if (sort_desc.direction == -1 && cmp < 0)
        return false;

    return true;
}

bool TopKThresholdTrackerGeneric::isValueStrictlyInsideThreshold(const Field & value) const
{
    if (!is_set)
        return true;

    std::shared_lock lock(mutex);
    int cmp = compareFields(value, threshold);
    return sort_desc.direction == 1 ? cmp < 0 : cmp > 0;
}

Field TopKThresholdTrackerGeneric::getValue() const
{
    std::shared_lock lock(mutex);
    return threshold;
}

int TopKThresholdTrackerGeneric::compareFields(const Field & lhs, const Field & rhs) const
{
    bool lhs_null = lhs.isNull();
    bool rhs_null = rhs.isNull();

    if (lhs_null && rhs_null)
        return 0;
    if (lhs_null)
        return sort_desc.nulls_direction;
    if (rhs_null)
        return -sort_desc.nulls_direction;

    if (empty_column)
    {
        auto column = empty_column->cloneEmpty();
        column->insert(lhs);
        column->insert(rhs);
        return sort_desc.collator ? column->compareAtWithCollation(0, 1, *column, sort_desc.nulls_direction, *sort_desc.collator)
                                  : column->compareAt(0, 1, *column, sort_desc.nulls_direction);
    }

    if (lhs < rhs)
        return -1;
    if (rhs < lhs)
        return 1;
    return 0;
}

TopKThresholdTrackerPtr createTopKThresholdTracker(const SortColumnDescription & sort_desc, const IDataType & data_type)
{
    /// Use the lock-free implementation when values of the type
    /// are represented in a `Field` by a plain 64-bit numeric type.
    if (data_type.isValueRepresentedByNumber())
    {
        switch (data_type.getDefault().getType())
        {
            case Field::Types::UInt64:
                return std::make_shared<TopKThresholdTrackerNumeric<UInt64>>(sort_desc, data_type.getPtr());
            case Field::Types::Int64:
                return std::make_shared<TopKThresholdTrackerNumeric<Int64>>(sort_desc, data_type.getPtr());
            case Field::Types::Float64:
                return std::make_shared<TopKThresholdTrackerNumeric<Float64>>(sort_desc, data_type.getPtr());
            default:
                break;
        }
    }

    return std::make_shared<TopKThresholdTrackerGeneric>(sort_desc, data_type.getPtr());
}

}
