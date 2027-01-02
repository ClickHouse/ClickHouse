#include <Processors/QueryPlan/PartsSplitter.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <base/sort.h>

#include <Core/Field.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/TreeRewriter.h>
#include <IO/Operators.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterSortedStreamByRange.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Common/FieldAccurateComparison.h>

#include <algorithm>
#include <list>
#include <ranges>

#include <boost/functional/hash.hpp>

using namespace DB;

namespace
{

using Values = VectorWithMemoryTracking<Field>;

} /// end anonymous namespace

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/** We rely that FieldVisitorAccurateLess will have strict weak ordering for any Field values including
  * NaN, Null and containers (Array, Tuple, Map) that contain NaN or Null. But right now it does not properly
  * support NaN and Nulls inside containers, because it uses Field operator< or accurate::lessOp for comparison
  * that compares Nulls and NaNs differently than FieldVisitorAccurateLess.
  * TODO: Update Field operator< to compare NaNs and Nulls the same way as FieldVisitorAccurateLess.
  */
bool isSafePrimaryDataKeyType(const IDataType & data_type)
{
    auto type_id = data_type.getTypeId();
    switch (type_id)
    {
        case TypeIndex::Float32:
        case TypeIndex::Float64:
        case TypeIndex::BFloat16:
        case TypeIndex::Nullable:
        case TypeIndex::Object:
        case TypeIndex::Variant:
        case TypeIndex::Dynamic:
            return false;
        case TypeIndex::Array:
        {
            const auto & data_type_array = static_cast<const DataTypeArray &>(data_type);
            return isSafePrimaryDataKeyType(*data_type_array.getNestedType());
        }
        case TypeIndex::Tuple:
        {
            const auto & data_type_tuple = static_cast<const DataTypeTuple &>(data_type);
            const auto & data_type_tuple_elements = data_type_tuple.getElements();
            for (const auto & data_type_tuple_element : data_type_tuple_elements)
                if (!isSafePrimaryDataKeyType(*data_type_tuple_element))
                    return false;

            return true;
        }
        case TypeIndex::LowCardinality:
        {
            const auto & data_type_low_cardinality = static_cast<const DataTypeLowCardinality &>(data_type);
            return isSafePrimaryDataKeyType(*data_type_low_cardinality.getDictionaryType());
        }
        case TypeIndex::Map:
        {
            const auto & data_type_map = static_cast<const DataTypeMap &>(data_type);
            return isSafePrimaryDataKeyType(*data_type_map.getKeyType()) && isSafePrimaryDataKeyType(*data_type_map.getValueType());
        }
        default:
        {
            break;
        }
    }

    return true;
}

bool isSafePrimaryKey(const KeyDescription & primary_key)
{
    for (const auto & type : primary_key.data_types)
    {
        if (!isSafePrimaryDataKeyType(*type))
            return false;
    }

    return true;
}

}

namespace
{

int compareValues(const Values & lhs, const Values & rhs, bool in_reverse_order)
{
    size_t size = std::min(lhs.size(), rhs.size());

    if (in_reverse_order)
    {
        for (size_t i = 0; i < size; ++i)
        {
            if (accurateLess(rhs[i], lhs[i]))
                return -1;

            if (!accurateEquals(rhs[i], lhs[i]))
                return 1;
        }
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
        {
            if (accurateLess(lhs[i], rhs[i]))
                return -1;

            if (!accurateEquals(lhs[i], rhs[i]))
                return 1;
        }
    }

    return 0;
}

/// A part's marks are ordered by the sorting key it was written with, so in the order this table declares the primary
/// key value at a range's end mark can precede the one at its start mark, which the event ordering below cannot
/// represent. The values stay out of the message: the splitter reads every primary key column, ungranted ones included.
void checkPartRangeMatchesKeyOrder(
    const String & part_name,
    const MarkRange & range,
    const Values & range_start_value,
    const Values & range_end_value,
    bool in_reverse_order)
{
    if (compareValues(range_start_value, range_end_value, in_reverse_order) <= 0)
        return;

    throw Exception(
        ErrorCodes::INCORRECT_DATA,
        "Part {} is not sorted by the sorting key declared by this table: in the declared order its primary key "
        "value at mark {} is greater than the value at mark {}",
        part_name,
        range.begin,
        range.end);
}

/// Adaptor to access PK values from index.
class IndexAccess
{
public:
    explicit IndexAccess(const RangesInDataParts & parts_, size_t max_columns_in_index = std::numeric_limits<size_t>::max())
        : parts(parts_), loaded_columns(max_columns_in_index)
    {
        /// Indices might be reloaded during the process and the reload might produce a different value
        /// (change in `primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`). Also, some suffix of index
        /// columns might not be loaded (same setting) so we keep a reference to the current indices and
        /// track the minimal subset of loaded columns across all parts.
        indices.reserve(parts.size());
        for (const auto & part : parts)
            indices.push_back(part.data_part->getIndex());

        for (const auto & index : indices)
            loaded_columns = std::min(loaded_columns, index->size());
    }

    [[nodiscard]] Values getValue(size_t part_idx, size_t mark) const
    {
        const auto & index = indices[part_idx];
        Values values(std::min(loaded_columns, index->size()));
        for (size_t i = 0; i < values.size(); ++i)
        {
            index->at(i)->get(mark, values[i]);
            if (values[i].isNull())
                values[i] = POSITIVE_INFINITY;
        }
        return values;
    }

    [[nodiscard]] std::optional<size_t> findRightmostMarkLessThanValueInRange(
        size_t part_index, const Values & value, size_t range_begin, size_t range_end, bool in_reverse_order) const
    {
        size_t left = range_begin;
        size_t right = range_end;

        while (left < right)
        {
            size_t middle = left + (right - left) / 2;
            int compare_result = compareValues(getValue(part_index, middle), value, in_reverse_order);
            if (compare_result != -1)
                right = middle;
            else
                left = middle + 1;
        }

        if (right == range_begin)
            return {};

        return right - 1;
    }

    [[nodiscard]] std::optional<size_t>
    findRightmostMarkLessThanValueInRange(size_t part_index, const Values & value, MarkRange mark_range, bool in_reverse_order) const
    {
        return findRightmostMarkLessThanValueInRange(part_index, value, mark_range.begin, mark_range.end, in_reverse_order);
    }

    [[nodiscard]] std::optional<size_t> findLeftmostMarkGreaterThanValueInRange(
        size_t part_index, const Values & value, size_t range_begin, size_t range_end, bool in_reverse_order) const
    {
        size_t left = range_begin;
        size_t right = range_end;

        while (left < right)
        {
            size_t middle = left + (right - left) / 2;
            int compare_result = compareValues(getValue(part_index, middle), value, in_reverse_order);
            if (compare_result != 1)
                left = middle + 1;
            else
                right = middle;
        }

        if (left == range_end)
            return {};

        return left;
    }

    [[nodiscard]] std::optional<size_t>
    findLeftmostMarkGreaterThanValueInRange(size_t part_index, const Values & value, MarkRange mark_range, bool in_reverse_order) const
    {
        return findLeftmostMarkGreaterThanValueInRange(part_index, value, mark_range.begin, mark_range.end, in_reverse_order);
    }

    [[nodiscard]] size_t getMarkRows(size_t part_idx, size_t mark) const
    {
        return parts[part_idx].data_part->index_granularity->getMarkRows(mark);
    }

    [[nodiscard]] size_t getNumColumns() const { return loaded_columns; }

    /// With more columns than some part has in memory, `getValue` returns only the columns that the part has.
    void setNumColumns(size_t num_columns) { loaded_columns = num_columns; }

    [[nodiscard]] bool hasAllColumns(size_t part_idx) const { return indices[part_idx]->size() >= loaded_columns; }

    /// The most columns that the parts have in memory, without the parts with fewer columns that have at most `max_rows` rows together.
    [[nodiscard]] size_t getNumColumnsWithoutSmallParts(size_t max_rows, size_t max_columns_in_index) const
    {
        MapWithMemoryTracking<size_t, size_t> rows_by_num_columns;
        for (size_t part_idx = 0; part_idx < parts.size(); ++part_idx)
            rows_by_num_columns[std::min(indices[part_idx]->size(), max_columns_in_index)] += parts[part_idx].getRowsCount();

        size_t num_columns = loaded_columns;
        size_t rows = 0;
        for (const auto & [part_columns, part_rows] : rows_by_num_columns)
        {
            num_columns = part_columns;
            rows += part_rows;
            if (rows > max_rows)
                break;
        }
        return num_columns;
    }

private:
    const RangesInDataParts & parts;
    VectorWithMemoryTracking<IMergeTreeDataPart::IndexPtr> indices;
    size_t loaded_columns;
};

class RangesInDataPartsBuilder
{
public:
    explicit RangesInDataPartsBuilder(const RangesInDataParts & initial_ranges_in_data_parts_) : initial_ranges_in_data_parts(initial_ranges_in_data_parts_) { }

    void addRange(size_t part_index, MarkRange mark_range)
    {
        auto [it, inserted] = part_index_to_current_ranges_in_data_parts_index.emplace(part_index, ranges_in_data_parts.size());

        if (inserted)
        {
            ranges_in_data_parts.emplace_back(
                initial_ranges_in_data_parts[part_index].data_part,
                initial_ranges_in_data_parts[part_index].parent_part,
                initial_ranges_in_data_parts[part_index].part_index_in_query,
                initial_ranges_in_data_parts[part_index].part_starting_offset_in_query,
                MarkRanges{mark_range},
                initial_ranges_in_data_parts[part_index].read_hints);
            part_index_to_initial_ranges_in_data_parts_index[it->second] = part_index;
            return;
        }

        if (ranges_in_data_parts[it->second].ranges.back().end == mark_range.begin)
            ranges_in_data_parts[it->second].ranges.back().end = mark_range.end;
        else
            ranges_in_data_parts[it->second].ranges.push_back(mark_range);
    }

    RangesInDataParts & getCurrentRangesInDataParts()
    {
        return ranges_in_data_parts;
    }

private:
    UnorderedMapWithMemoryTracking<size_t, size_t> part_index_to_current_ranges_in_data_parts_index;
    UnorderedMapWithMemoryTracking<size_t, size_t> part_index_to_initial_ranges_in_data_parts_index;
    RangesInDataParts ranges_in_data_parts;
    const RangesInDataParts & initial_ranges_in_data_parts;
};

struct PartsRangesIterator
{
    enum class EventType : uint8_t
    {
        RangeStart = 0,
        RangeEnd,
    };

    [[maybe_unused]] bool operator<(const PartsRangesIterator & other) const
    {
        int compare_result = compareValues(value, other.value, in_reverse_order);
        if (compare_result == -1)
            return true;
        if (compare_result == 1)
            return false;

        if (event == other.event)
        {
            if (part_index == other.part_index)
            {
                /// Within the same part we should process events in order of mark numbers,
                /// because they already ordered by value and range ends have greater mark numbers than the beginnings.
                /// Otherwise we could get invalid ranges with the right bound that is less than the left bound.
                const auto ev_mark = event == EventType::RangeStart ? range.begin : range.end;
                const auto other_ev_mark = other.event == EventType::RangeStart ? other.range.begin : other.range.end;
                return ev_mark < other_ev_mark;
            }

            return part_index < other.part_index;
        }

        // Start event always before end event
        return event < other.event;
    }

    [[maybe_unused]] bool operator==(const PartsRangesIterator & other) const
    {
        if (value.size() != other.value.size())
            return false;

        for (size_t i = 0; i < value.size(); ++i)
            if (!accurateEquals(value[i], other.value[i]))
                return false;

        return range == other.range && part_index == other.part_index && event == other.event;
    }

    [[maybe_unused]] bool operator>(const PartsRangesIterator & other) const
    {
        if (operator<(other) || operator==(other))
            return false;

        return true;
    }

    /// No key values: logs can be sent to a client that may not read the key columns.
    void dump(WriteBuffer & buffer) const
    {
        buffer << "Part index " << part_index;
        buffer << " event " << (event == PartsRangesIterator::EventType::RangeStart ? "Range Start" : "Range End");
        buffer << " range begin " << range.begin;
        buffer << " end " << range.end << '\n';
    }

    [[nodiscard]] [[maybe_unused]] String toString() const
    {
        WriteBufferFromOwnString buffer;
        dump(buffer);
        return buffer.str();
    }

    Values value;
    bool in_reverse_order{};
    MarkRange range{};
    size_t part_index{};
    EventType event{};
};

struct PartRangeIndex
{
    explicit PartRangeIndex(PartsRangesIterator & ranges_iterator)
        : part_index(ranges_iterator.part_index)
        , range(ranges_iterator.range)
    {}

    bool operator==(const PartRangeIndex & other) const
    {
        return std::tie(part_index, range.begin, range.end) == std::tie(other.part_index, other.range.begin, other.range.end);
    }

    bool operator<(const PartRangeIndex & other) const
    {
        return std::tie(part_index, range.begin, range.end) < std::tie(other.part_index, other.range.begin, other.range.end);
    }

    size_t part_index;
    MarkRange range;
};

struct PartRangeIndexHash
{
    size_t operator()(const PartRangeIndex & part_range_index) const noexcept
    {
        size_t result = 0;

        boost::hash_combine(result, part_range_index.part_index);
        boost::hash_combine(result, part_range_index.range.begin);
        boost::hash_combine(result, part_range_index.range.end);

        return result;
    }
};


void dump(const VectorWithMemoryTracking<PartsRangesIterator> & ranges_iterators, WriteBuffer & buffer)
{
    for (const auto & range_iterator : ranges_iterators)
        range_iterator.dump(buffer);
}

String toString(const VectorWithMemoryTracking<PartsRangesIterator> & ranges_iterators)
{
    WriteBufferFromOwnString buffer;
    dump(ranges_iterators, buffer);
    return buffer.str();
}

SplitPartsRangesResult splitPartsRangesImpl(RangesInDataParts ranges_in_data_parts, bool in_reverse_order, const LoggerPtr & logger)
{
    /** Split ranges in data parts into intersecting ranges in data parts and non intersecting ranges in data parts.
      *
      * For each marks range we will create 2 events (RangeStart, RangeEnd), add these events into array and sort them by primary key index
      * value at this event.
      *
      * After that we will scan sorted events and maintain current intersecting parts ranges.
      * If current intersecting parts ranges is 1, for each event (RangeStart, RangeEnd) we can extract non intersecting range
      * from single part range.
      *
      * There can be 4 possible cases:
      *
      * 1. RangeStart after RangeStart:
      *
      * Example:
      *
      * range 1 [----            ...
      * range 2      [(value_1)    ...
      *
      * In this scenario we can extract non intersecting part of range 1. This non intersecting part will have start
      * of range 1 and end with rightmost mark from range 1 that contains value less than value_1.
      *
      * 2. RangeStart after RangeEnd:
      *
      * Example:
      *
      * range 1   [              ----              ...
      * range 2   [   (value_1)]
      * range 3                      [(value_2)    ...
      *
      * In this case we can extract non intersecting part of range 1. This non intersecting part will have start
      * of leftmost mark from range 1 that contains value greater than value_1 and end with rightmost mark from range 1
      * that contains value less than value_2.
      *
      * 3. RangeEnd after RangeStart:
      *
      * Example:
      *
      * range 1   [----]
      *
      * In this case we can extract range 1 as non intersecting.
      *
      * 4. RangeEnd after RangeEnd
      *
      * Example:
      *
      * range 1    [    ...              ----]
      * range 2    [    ...    (value_1)]
      *
      * In this case we can extract non intersecting part of range 1. This non intersecting part will have start
      * of leftmost mark from range 1 that contains value greater than value_1 and end with range 1 end.
      *
      * Additional details:
      *
      * 1. If part level is 0, we must process all ranges from this part, because they can contain duplicate primary keys.
      * 2. If non intersecting range is small, it is better to not add it to non intersecting ranges, to avoid expensive seeks.
      */

    IndexAccess index_access(ranges_in_data_parts);
    VectorWithMemoryTracking<PartsRangesIterator> parts_ranges;

    for (size_t part_index = 0; part_index < ranges_in_data_parts.size(); ++part_index)
    {
        for (const auto & range : ranges_in_data_parts[part_index].ranges)
        {
            const auto & index_granularity = ranges_in_data_parts[part_index].data_part->index_granularity;
            parts_ranges.push_back(
                {index_access.getValue(part_index, range.begin),
                 in_reverse_order,
                 range,
                 part_index,
                 PartsRangesIterator::EventType::RangeStart});

            const bool value_is_defined_at_end_mark = range.end < index_granularity->getMarksCount();
            if (!value_is_defined_at_end_mark)
                continue;

            auto range_end_value = index_access.getValue(part_index, range.end);

            checkPartRangeMatchesKeyOrder(
                ranges_in_data_parts[part_index].data_part->name,
                range,
                parts_ranges.back().value,
                range_end_value,
                in_reverse_order);

            parts_ranges.push_back(
                {std::move(range_end_value),
                 in_reverse_order,
                 range,
                 part_index,
                 PartsRangesIterator::EventType::RangeEnd});
        }
    }

    LOG_TEST(logger, "Parts ranges before sort {}", toString(parts_ranges));

    ::sort(parts_ranges.begin(), parts_ranges.end());

    LOG_TEST(logger, "Parts ranges after sort {}", toString(parts_ranges));

    RangesInDataPartsBuilder intersecting_ranges_in_data_parts_builder(ranges_in_data_parts);
    RangesInDataPartsBuilder non_intersecting_ranges_in_data_parts_builder(ranges_in_data_parts);

    static constexpr size_t min_number_of_marks_for_non_intersecting_range = 2;

    auto add_non_intersecting_range = [&](size_t part_index, MarkRange mark_range)
    {
        non_intersecting_ranges_in_data_parts_builder.addRange(part_index, mark_range);
    };

    auto add_intersecting_range = [&](size_t part_index, MarkRange mark_range)
    {
        intersecting_ranges_in_data_parts_builder.addRange(part_index, mark_range);
    };

    UnorderedMapWithMemoryTracking<PartRangeIndex, MarkRange, PartRangeIndexHash> part_index_start_to_range;

    chassert(!parts_ranges.empty());
    chassert(parts_ranges[0].event == PartsRangesIterator::EventType::RangeStart);
    part_index_start_to_range[PartRangeIndex(parts_ranges[0])] = parts_ranges[0].range;

    size_t parts_ranges_size = parts_ranges.size();
    for (size_t i = 1; i < parts_ranges_size; ++i)
    {
        auto & previous_part_range = parts_ranges[i - 1];
        PartRangeIndex previous_part_range_index(previous_part_range);
        auto & current_part_range = parts_ranges[i];
        PartRangeIndex current_part_range_index(current_part_range);
        size_t intersecting_parts = part_index_start_to_range.size();
        bool range_start = current_part_range.event == PartsRangesIterator::EventType::RangeStart;

        if (range_start)
        {
            auto [it, inserted] = part_index_start_to_range.emplace(current_part_range_index, current_part_range.range);
            if (!inserted)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "PartsSplitter expected unique range");

            if (intersecting_parts != 1)
                continue;

            if (previous_part_range.event == PartsRangesIterator::EventType::RangeStart)
            {
                /// If part level is 0, we must process whole previous part because it can contain duplicate primary keys
                if (ranges_in_data_parts[previous_part_range.part_index].data_part->info.level == 0)
                    continue;

                /// Case 1 Range Start after Range Start
                size_t begin = previous_part_range.range.begin;
                std::optional<size_t> end_optional = index_access.findRightmostMarkLessThanValueInRange(
                    previous_part_range.part_index, current_part_range.value, previous_part_range.range, in_reverse_order);

                if (!end_optional)
                    continue;

                size_t end = *end_optional;

                if (end - begin >= min_number_of_marks_for_non_intersecting_range)
                {
                    part_index_start_to_range[previous_part_range_index].begin = end;
                    add_non_intersecting_range(previous_part_range.part_index, MarkRange{begin, end});
                }

                continue;
            }

            auto other_interval_it = part_index_start_to_range.begin();
            for (; other_interval_it != part_index_start_to_range.end(); ++other_interval_it)
            {
                if (other_interval_it != it)
                    break;
            }

            if (!(other_interval_it != part_index_start_to_range.end() && other_interval_it != it))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "PartsSplitter expected single other interval");

            size_t other_interval_part_index = other_interval_it->first.part_index;
            MarkRange other_interval_range = other_interval_it->second;

            /// If part level is 0, we must process whole other intersecting part because it can contain duplicate primary keys
            if (ranges_in_data_parts[other_interval_part_index].data_part->info.level == 0)
                continue;

            /// Case 2 Range Start after Range End
            std::optional<size_t> begin_optional = index_access.findLeftmostMarkGreaterThanValueInRange(
                other_interval_part_index, previous_part_range.value, other_interval_range, in_reverse_order);
            if (!begin_optional)
                continue;

            std::optional<size_t> end_optional = index_access.findRightmostMarkLessThanValueInRange(
                other_interval_part_index, current_part_range.value, other_interval_range, in_reverse_order);
            if (!end_optional)
                continue;

            size_t begin = *end_optional;
            size_t end = *end_optional;

            if (end - begin >= min_number_of_marks_for_non_intersecting_range)
            {
                other_interval_it->second.begin = end;
                add_intersecting_range(other_interval_part_index, MarkRange{other_interval_range.begin, begin});
                add_non_intersecting_range(other_interval_part_index, MarkRange{begin, end});
            }
            continue;
        }

        chassert(current_part_range.event == PartsRangesIterator::EventType::RangeEnd);
        chassert(part_index_start_to_range.contains(current_part_range_index));

        /** If there are more than 1 part ranges that we are currently processing
          * that means that this part range is intersecting with other range.
          *
          * If part level is 0, we must process whole part because it can contain duplicate primary keys.
          */
        if (intersecting_parts != 1 || ranges_in_data_parts[current_part_range.part_index].data_part->info.level == 0)
        {
            add_intersecting_range(current_part_range.part_index, part_index_start_to_range[current_part_range_index]);
            part_index_start_to_range.erase(current_part_range_index);
            continue;
        }

        if (previous_part_range.event == PartsRangesIterator::EventType::RangeStart)
        {
            chassert(current_part_range.part_index == previous_part_range.part_index);
            chassert(current_part_range.range == previous_part_range.range);

            /// Case 3 Range End after Range Start
            add_non_intersecting_range(current_part_range.part_index, current_part_range.range);
            part_index_start_to_range.erase(current_part_range_index);
            continue;
        }

        chassert(previous_part_range.event == PartsRangesIterator::EventType::RangeEnd);

        /// Case 4 Range End after Range End
        std::optional<size_t> begin_optional = index_access.findLeftmostMarkGreaterThanValueInRange(
            current_part_range.part_index, previous_part_range.value, current_part_range.range, in_reverse_order);
        size_t end = current_part_range.range.end;

        if (begin_optional && end - *begin_optional >= min_number_of_marks_for_non_intersecting_range)
        {
            size_t begin = *begin_optional;
            add_intersecting_range(current_part_range.part_index, MarkRange{part_index_start_to_range[current_part_range_index].begin, begin});
            add_non_intersecting_range(current_part_range.part_index, MarkRange{begin, end});
        }
        else
        {
            add_intersecting_range(current_part_range.part_index, MarkRange{part_index_start_to_range[current_part_range_index].begin, end});
        }

        part_index_start_to_range.erase(current_part_range_index);
    }

    /// Process parts ranges with undefined value at end mark
    /// The last parts ranges could be non-intersect only if: (1) there is only one part range left, (2) it belongs to a non-L0 part,
    /// and (3) the begin value of this range is larger than the largest end value of all previous ranges. This is too complicated
    /// to check, so we just add the last part ranges to the intersecting ranges.
    for (const auto & [part_range_index, mark_range] : part_index_start_to_range)
        add_intersecting_range(part_range_index.part_index, mark_range);

    auto && non_intersecting_ranges_in_data_parts = std::move(non_intersecting_ranges_in_data_parts_builder.getCurrentRangesInDataParts());
    auto && intersecting_ranges_in_data_parts = std::move(intersecting_ranges_in_data_parts_builder.getCurrentRangesInDataParts());

    ::stableSort(
        non_intersecting_ranges_in_data_parts.begin(),
        non_intersecting_ranges_in_data_parts.end(),
        [](const auto & lhs, const auto & rhs) { return lhs.part_index_in_query < rhs.part_index_in_query; });

    ::stableSort(
        intersecting_ranges_in_data_parts.begin(),
        intersecting_ranges_in_data_parts.end(),
        [](const auto & lhs, const auto & rhs) { return lhs.part_index_in_query < rhs.part_index_in_query; });

    LOG_TEST(logger, "Non intersecting ranges in data parts {}", non_intersecting_ranges_in_data_parts.getDescriptions().describe());
    LOG_TEST(logger, "Intersecting ranges in data parts {}", intersecting_ranges_in_data_parts.getDescriptions().describe());

    return {std::move(non_intersecting_ranges_in_data_parts), std::move(intersecting_ranges_in_data_parts)};
}
}

namespace DB
{

SplitPartsRangesResult splitPartsRanges(RangesInDataParts ranges_in_data_parts, bool in_reverse_order, const LoggerPtr & logger)
{
    return splitPartsRangesImpl(std::move(ranges_in_data_parts), in_reverse_order, logger);
}


namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

bool canSplitIntoLayersLikeStreams(
    const RangesInDataParts & ranges_in_data_parts, size_t max_layers, size_t max_columns_in_index, bool in_reverse_order)
{
    if (max_layers <= 1)
        return false;

    IndexAccess index_access(ranges_in_data_parts, max_columns_in_index);

    struct PartBounds
    {
        size_t part_index;
        Values first;
        /// The value at the last mark read: the last granule can hold larger values.
        Values last;
    };

    VectorWithMemoryTracking<PartBounds> parts;
    parts.reserve(ranges_in_data_parts.size());
    size_t total_rows = 0;
    for (size_t part_index = 0; part_index < ranges_in_data_parts.size(); ++part_index)
    {
        const auto & ranges = ranges_in_data_parts[part_index].ranges;
        if (ranges.empty())
            continue;

        parts.push_back(
            {part_index, index_access.getValue(part_index, ranges.front().begin), index_access.getValue(part_index, ranges.back().end - 1)});
        total_rows += ranges_in_data_parts[part_index].getRowsCount();
    }

    if (parts.empty())
        return false;

    ::sort(parts.begin(), parts.end(), [&](const auto & lhs, const auto & rhs) { return compareValues(lhs.first, rhs.first, in_reverse_order) < 0; });

    for (size_t i = 1; i < parts.size(); ++i)
    {
        if (compareValues(parts[i].first, parts[i - 1].last, in_reverse_order) < 0)
            return false;
    }

    /// The key has to change at the rows where layers of equal size would end.
    const size_t rows_per_layer = std::max<size_t>(total_rows / max_layers, 1);
    size_t next_border_row = rows_per_layer;
    size_t rows_before_range = 0;
    std::optional<Values> previous_value;
    for (const auto & part : parts)
    {
        const auto & part_ranges = ranges_in_data_parts[part.part_index];
        const auto & index_granularity = *part_ranges.data_part->index_granularity;
        for (const auto & range : part_ranges.ranges)
        {
            const size_t rows_in_range = index_granularity.getRowsCountInRange(range);
            while (next_border_row < total_rows && next_border_row < rows_before_range + rows_in_range)
            {
                const size_t mark = std::min(
                    range.begin + index_granularity.countMarksForRows(range.begin, next_border_row - rows_before_range), range.end - 1);
                auto value = index_access.getValue(part.part_index, mark);
                if (previous_value && compareValues(*previous_value, value, in_reverse_order) == 0)
                    return false;
                previous_value = std::move(value);
                next_border_row += rows_per_layer;
            }
            rows_before_range += rows_in_range;
        }
    }

    /// The key also has to change between most neighbouring marks: check evenly spaced pairs of marks.
    static constexpr size_t mark_pairs_to_check = 64;
    size_t total_marks = 0;
    for (const auto & part_ranges : ranges_in_data_parts)
        total_marks += part_ranges.getMarksCount();

    const size_t step = std::max<size_t>(total_marks / mark_pairs_to_check, 1);
    size_t checked_pairs = 0;
    size_t equal_pairs = 0;
    size_t next_mark = step / 2;
    size_t marks_before_range = 0;
    for (const auto & part : parts)
    {
        for (const auto & range : ranges_in_data_parts[part.part_index].ranges)
        {
            const size_t marks_in_range = range.end - range.begin;
            for (; next_mark < marks_before_range + marks_in_range; next_mark += step)
            {
                const size_t mark = range.begin + (next_mark - marks_before_range);
                if (mark + 1 >= range.end)
                    continue;
                ++checked_pairs;
                if (compareValues(index_access.getValue(part.part_index, mark), index_access.getValue(part.part_index, mark + 1), in_reverse_order) == 0)
                    ++equal_pairs;
            }
            marks_before_range += marks_in_range;
        }
    }
    return equal_pairs * 8 < checked_pairs || checked_pairs == 0;
}

/// Splits the parts that have all the columns of `index_access` in memory.
static SplitPartsByRanges splitIntoLayers(
    const RangesInDataParts & ranges_in_data_parts, const IndexAccess & index_access, size_t max_layers, bool in_reverse_order)
{
    /** We will advance the iterator pointing to the mark with the smallest PK value until
      * there will be not less than rows_per_layer rows in the current layer (roughly speaking).
      * Then we choose the last observed value as the new border, so the current layer will consists
      * of granules with values greater than the previous mark and less or equal than the new border.
      *
      * We use PartRangeIndex to track currently processing ranges, because after sort, RangeStart event is always placed
      * before Range End event and it is possible to encounter overlapping Range Start events for the same part.
      */
    using PartsRangesIteratorWithIndex = std::pair<PartsRangesIterator, PartRangeIndex>;
    std::priority_queue<PartsRangesIteratorWithIndex, VectorWithMemoryTracking<PartsRangesIteratorWithIndex>, std::greater<>> parts_ranges_queue;

    size_t total_intersecting_rows_count = 0;
    for (size_t part_index = 0; part_index < ranges_in_data_parts.size(); ++part_index)
    {
        if (!index_access.hasAllColumns(part_index))
            continue;

        total_intersecting_rows_count += ranges_in_data_parts[part_index].getRowsCount();
        for (const auto & range : ranges_in_data_parts[part_index].ranges)
        {
            const auto & index_granularity = ranges_in_data_parts[part_index].data_part->index_granularity;
            PartsRangesIterator parts_range_start{
                index_access.getValue(part_index, range.begin),
                in_reverse_order,
                range,
                part_index,
                PartsRangesIterator::EventType::RangeStart};
            PartRangeIndex parts_range_start_index(parts_range_start);
            parts_ranges_queue.push({std::move(parts_range_start), std::move(parts_range_start_index)});

            const bool value_is_defined_at_end_mark = range.end < index_granularity->getMarksCount();
            if (!value_is_defined_at_end_mark)
                continue;

            PartsRangesIterator parts_range_end{
                index_access.getValue(part_index, range.end),
                in_reverse_order,
                range,
                part_index,
                PartsRangesIterator::EventType::RangeEnd};
            PartRangeIndex parts_range_end_index(parts_range_end);
            parts_ranges_queue.push({std::move(parts_range_end), std::move(parts_range_end_index)});
        }
    }

    /// The beginning of currently started (but not yet finished) range of marks of a part in the current layer.
    UnorderedMapWithMemoryTracking<PartRangeIndex, size_t, PartRangeIndexHash> current_part_range_begin;
    /// The current ending of a range of marks of a part in the current layer.
    UnorderedMapWithMemoryTracking<PartRangeIndex, size_t, PartRangeIndexHash> current_part_range_end;

    /// Determine borders between layers.
    VectorWithMemoryTracking<Values> borders;
    VectorWithMemoryTracking<RangesInDataParts> result_layers;

    const size_t rows_per_layer = std::max<size_t>(total_intersecting_rows_count / max_layers, 1);

    while (!parts_ranges_queue.empty())
    {
        // New layer should include last granules of still open ranges from the previous layer,
        // because they may already contain values greater than the last border.
        size_t rows_in_current_layer = 0;
        size_t marks_in_current_layer = 0;

        // Intersection between the current and next layers is just the last observed marks of each still open part range. Ratio is empirical.
        auto layers_intersection_is_too_big = [&]()
        {
            const auto intersected_parts = current_part_range_end.size();
            return marks_in_current_layer < intersected_parts * 2;
        };

        RangesInDataPartsBuilder current_layer_builder(ranges_in_data_parts);
        result_layers.emplace_back();

        while (rows_in_current_layer < rows_per_layer || layers_intersection_is_too_big() || result_layers.size() == max_layers)
        {
            // We're advancing iterators until a new value showed up.
            Values last_value;
            while (!parts_ranges_queue.empty() && (last_value.empty() || last_value == parts_ranges_queue.top().first.value))
            {
                auto [current, current_range_index] = parts_ranges_queue.top();
                PartRangeIndex current_part_range_index(current);
                parts_ranges_queue.pop();

                const auto part_index = current.part_index;

                if (current.event == PartsRangesIterator::EventType::RangeEnd)
                {
                    current_layer_builder.addRange(part_index, MarkRange{current_part_range_begin[current_range_index], current.range.end});
                    current_part_range_begin.erase(current_range_index);
                    current_part_range_end.erase(current_range_index);
                    continue;
                }

                last_value = std::move(current.value);
                rows_in_current_layer += index_access.getMarkRows(part_index, current.range.begin);
                ++marks_in_current_layer;

                current_part_range_begin.try_emplace(current_range_index, current.range.begin);
                current_part_range_end[current_range_index] = current.range.begin;

                if (current.range.begin + 1 < current.range.end)
                {
                    ++current.range.begin;
                    current.value = index_access.getValue(part_index, current.range.begin);
                    parts_ranges_queue.push({std::move(current), current_range_index});
                }
            }

            if (parts_ranges_queue.empty())
                break;

            if (rows_in_current_layer >= rows_per_layer && !layers_intersection_is_too_big() && result_layers.size() < max_layers)
                borders.push_back(last_value);
        }

        for (const auto & [current_range_index, last_mark] : current_part_range_end)
        {
            current_layer_builder.addRange(current_range_index.part_index, MarkRange{current_part_range_begin[current_range_index], last_mark + 1});
            current_part_range_begin[current_range_index] = current_part_range_end[current_range_index];
        }

        result_layers.back() = std::move(current_layer_builder.getCurrentRangesInDataParts());
    }

    return {.layers = std::move(result_layers), .borders = std::move(borders), .in_reverse_order = in_reverse_order, .streams = {}};
}

/// The least and the greatest average number of uncompressed bytes that `columns` can take in a row of `part`.
/// They differ if the size of some column is not known: a compact part has only the size of all its columns together.
static std::pair<Float64, Float64> getBytesPerRow(const IMergeTreeDataPart & part, const Names & columns)
{
    const size_t part_bytes = part.getBytesUncompressedOnDisk();
    const auto column_sizes = part.getColumnSizes();

    size_t bytes = 0;
    bool all_sizes_are_known = true;
    for (const auto & name : columns)
    {
        if (const auto it = column_sizes->find(name); it != column_sizes->end())
            bytes += it->second.data_uncompressed;
        else if (const auto column = part.tryGetColumn(name); column && column->type->haveMaximumSizeOfValue())
            bytes += column->type->getMaximumSizeOfValueInMemory() * part.rows_count;
        else
            all_sizes_are_known = false;
    }
    bytes = std::min(bytes, part_bytes);

    const auto rows = static_cast<Float64>(part.rows_count);
    return {static_cast<Float64>(bytes) / rows, static_cast<Float64>(all_sizes_are_known ? bytes : part_bytes) / rows};
}

/// Adds the parts that `splitIntoLayers` skipped: to each layer, the granules that can have its rows, judging by the key columns that
/// the part has in memory. The filters of the layers drop the other rows.
/// Returns false if the layers would read more than `max_repeated_rows` rows again. Rows that are wider than the average row count as more
/// rows, and a granule counts as at least `min_rows_per_granule` rows, because every read has to open the part.
static bool addOtherPartsToLayers(
    SplitPartsByRanges & split,
    const RangesInDataParts & ranges_in_data_parts,
    const IndexAccess & index_access,
    size_t max_repeated_rows,
    const Names & columns_to_read)
{
    static constexpr size_t min_rows_per_granule = 8192;

    Float64 total_rows = 0;
    Float64 total_bytes = 0;
    for (const auto & part : ranges_in_data_parts)
    {
        const auto part_rows = static_cast<Float64>(part.getRowsCount());
        total_rows += part_rows;
        total_bytes += part_rows * getBytesPerRow(*part.data_part, columns_to_read).first;
    }

    Float64 max_rows = static_cast<Float64>(max_repeated_rows);
    Float64 rows = 0;
    for (size_t part_index = 0; part_index < ranges_in_data_parts.size(); ++part_index)
    {
        if (index_access.hasAllColumns(part_index))
            continue;

        const auto & part = ranges_in_data_parts[part_index];
        const auto & index_granularity = part.data_part->index_granularity;
        const Float64 bytes_per_row = getBytesPerRow(*part.data_part, columns_to_read).second;
        const Float64 relative_width = std::max(1., bytes_per_row * total_rows / std::max(1., total_bytes));
        const auto get_rows = [&](const MarkRange & range)
        {
            return std::max(
                static_cast<Float64>(index_granularity->getRowsCountInRange(range)) * relative_width,
                static_cast<Float64>(range.getNumberOfMarks() * min_rows_per_granule));
        };

        for (const auto & range : part.ranges)
            max_rows += get_rows(range);

        for (size_t i = 0; i < split.layers.size(); ++i)
        {
            RangesInDataPartsBuilder builder(ranges_in_data_parts);
            for (const auto & range : part.ranges)
            {
                size_t begin = range.begin;
                size_t end = range.end;

                /// The rows of a granule are between the values at its mark and at the next mark.
                if (i > 0)
                {
                    const bool value_is_defined_at_end_mark = range.end < index_granularity->getMarksCount();
                    begin = index_access.findRightmostMarkLessThanValueInRange(
                        part_index, split.borders[i - 1], begin, end + value_is_defined_at_end_mark, split.in_reverse_order).value_or(begin);
                }
                if (i < split.borders.size())
                    end = index_access.findLeftmostMarkGreaterThanValueInRange(
                        part_index, split.borders[i], range, split.in_reverse_order).value_or(end);

                if (begin < end)
                {
                    builder.addRange(part_index, MarkRange(begin, end));
                    rows += get_rows(MarkRange(begin, end));
                }
            }
            std::ranges::move(builder.getCurrentRangesInDataParts(), std::back_inserter(split.layers[i]));
        }

        if (rows > max_rows)
            return false;
    }
    return true;
}

SplitPartsByRanges splitIntersectingPartsRangesIntoLayers(
    RangesInDataParts ranges_in_data_parts,
    size_t max_layers,
    size_t max_columns_in_index,
    bool in_reverse_order,
    const LoggerPtr & logger,
    const Names & columns_to_read)
{
    IndexAccess index_access(ranges_in_data_parts, max_columns_in_index);
    SplitPartsByRanges split;

    /// A part where a key column changes in almost every mark does not have the next ones in memory (see
    /// `primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`). Usually it is a small part: it has the same values of the first
    /// key column as a large part, but only a few rows for each of them. If the borders had only the columns of such a part, all the rows
    /// with one value of the first column would be in one layer. So find the borders without such parts, if they have a small share of the rows.
    const size_t common_columns = index_access.getNumColumns();
    const size_t max_repeated_rows = ranges_in_data_parts.getRowsCountAllParts() / 4;
    const size_t num_columns = index_access.getNumColumnsWithoutSmallParts(max_repeated_rows, max_columns_in_index);
    if (num_columns > common_columns && !columns_to_read.empty())
    {
        index_access.setNumColumns(num_columns);
        split = splitIntoLayers(ranges_in_data_parts, index_access, max_layers, in_reverse_order);
        if (!addOtherPartsToLayers(split, ranges_in_data_parts, index_access, max_repeated_rows, columns_to_read))
            split.layers.clear();
    }

    if (split.layers.empty())
    {
        index_access.setNumColumns(common_columns);
        split = splitIntoLayers(ranges_in_data_parts, index_access, max_layers, in_reverse_order);
    }

    size_t result_layers_size = split.layers.size();
    LOG_TEST(logger, "Split intersecting ranges into {} layers", result_layers_size);

    for (size_t i = 0; i < result_layers_size; ++i)
    {
        auto & layer = split.layers[i];

        /// No border values: logs can be sent to a client that may not read the key columns.
        LOG_TEST(logger, "Layer {} {}", i, layer.getDescriptions().describe());

        ::stableSort(
            layer.begin(),
            layer.end(),
            [](const auto & lhs, const auto & rhs) { return lhs.part_index_in_query < rhs.part_index_in_query; });
    }

    return split;
}


/// Will return borders.size()+1 filters in total, i-th filter will accept rows with PK values within the range (borders[i-1], borders[i]].
static ASTs buildFilters(const KeyDescription & primary_key, const VectorWithMemoryTracking<Values> & borders, bool in_reverse_order)
{
    auto add_and_condition = [&](ASTPtr & result, const ASTPtr & foo) { result = (!result) ? foo : makeASTFunction("and", result, foo); };

    /// Produces ASTPtr to predicate (pk_col0, pk_col1, ... , pk_colN) > (value[0], value[1], ... , value[N]), possibly with conversions.
    /// For example, if table PK is (a, toDate(d)), where `a` is UInt32 and `d` is DateTime, and PK columns values are (8192, 19160),
    /// it will build the following predicate: greater(tuple(a, toDate(d)), tuple(8192, cast(19160, 'Date'))).
    /// If @in_reverse_order == true, compare values in reverse order.
    auto lexicographically_greater = [&](const Values & values) -> ASTPtr
    {
        ASTs pks_ast;
        ASTs values_ast;
        for (size_t i = 0; i < values.size(); ++i)
        {
            const auto & type = primary_key.data_types.at(i);

            // Refer to the key column by name instead of inlining the key AST. `applyRangeFilterFromAST`
            // composes this predicate with the table's own key expression, so the name resolves to the value
            // the table computed. Inlining the key AST here and re-resolving it in the query context would
            // instead give different values for a key expression whose result type depends on a setting
            // (`CAST(json.b, 'String')` under `cast_keep_nullable`), and rows the table sorted into a layer
            // would fall out of that layer's filter.
            ASTPtr pk_ast = make_intrusive<ASTIdentifier>(primary_key.column_names.at(i));

            // If PK is nullable, prepend a null mask column for > comparison.
            // Also transform the AST into assumeNotNull(pk) so that the result type is not-nullable.
            if (type->isNullable())
            {
                pks_ast.push_back(makeASTFunction("isNull", pk_ast));
                values_ast.push_back(make_intrusive<ASTLiteral>(values[i].isNull() ? 1 : 0));
                pk_ast = makeASTFunction("assumeNotNull", pk_ast);
            }

            pks_ast.push_back(pk_ast);

            // If value is null, the comparison is already complete by looking at the null mask column.
            // Here we put the pk_ast as a placeholder: (pk_null_mask, pk_ast_not_null) > (value_is_null?, pk_ast_not_null).
            if (values[i].isNull())
            {
                values_ast.push_back(pk_ast);
            }
            else
            {
                ASTPtr component_ast = make_intrusive<ASTLiteral>(values[i]);
                auto decayed_type = removeNullable(removeLowCardinality(primary_key.data_types.at(i)));

                // Values of some types (e.g. Date, DateTime) are stored in columns as numbers and we get them as just numbers from the index.
                // So we need an explicit Cast for them.
                component_ast = makeASTFunction("cast", std::move(component_ast), make_intrusive<ASTLiteral>(decayed_type->getName()));

                values_ast.push_back(std::move(component_ast));
            }
        }

        ASTPtr pk_columns_as_tuple = makeASTFunction("tuple", pks_ast);
        ASTPtr values_as_tuple = makeASTFunction("tuple", values_ast);

        return makeASTFunction(in_reverse_order ? "less" : "greater", pk_columns_as_tuple, values_as_tuple);
    };

    ASTs filters(borders.size() + 1);
    for (size_t layer = 0; layer <= borders.size(); ++layer)
    {
        if (layer > 0)
            add_and_condition(filters[layer], lexicographically_greater(borders[layer - 1]));
        if (layer < borders.size())
            add_and_condition(filters[layer], makeASTFunction("not", lexicographically_greater(borders[layer])));
    }
    return filters;
}

/// Granule `m` of a part holds primary key values in the closed interval [value at mark `m`, value at mark `m + 1`].
/// The ranges selected by skip indexes may miss granules of other parts (or of the same part) holding
/// newer versions of the selected rows. Such granules have primary key intervals that intersect the
/// primary key intervals of the selected ranges, so we add back every granule with this property.
///
/// Granules of a part are sorted by the primary key, so the granules of a part that intersect a given
/// interval form one contiguous range of marks, found by two binary searches. A part only visits the
/// intervals that overlap its key range, and the work does not depend on the number of rejected granules.
static RangesInDataParts findPKRangesForFinalAfterSkipIndexImpl(RangesInDataParts & ranges_in_data_parts, bool cannot_sort_primary_key, const LoggerPtr & logger)
{
    IndexAccess index_access(ranges_in_data_parts);

    RangesInDataPartsBuilder result(ranges_in_data_parts);

    auto return_ranges_selected_by_primary_key = [&]()
    {
        RangesInDataParts all_part_ranges(std::move(ranges_in_data_parts));
        for (auto & all_part_range : all_part_ranges)
        {
            if (!all_part_range.ranges_snapshot_after_pk_analysis)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ranges selected by primary key for part {}",
                        all_part_range.data_part->name);
            all_part_range.ranges = *all_part_range.ranges_snapshot_after_pk_analysis;
        }
        std::erase_if(all_part_ranges, [](const auto & part) { return part.ranges.empty(); });
        return all_part_ranges;
    };

    /// The ranges selected by the primary key are what FINAL reads without skip indexes.
    if (cannot_sort_primary_key)
    {
        return return_ranges_selected_by_primary_key();
    }

    /// Closed primary key intervals of the selected ranges.
    struct Interval
    {
        Values lower;
        Values upper;
    };
    VectorWithMemoryTracking<Interval> intervals;
    size_t selected_marks = 0;

    for (size_t part_index = 0; part_index < ranges_in_data_parts.size(); ++part_index)
    {
        const auto & index_granularity = ranges_in_data_parts[part_index].data_part->index_granularity;

        /// The optimization's logic needs the final mark to get the primary key upper bound of this part.
        /// The final mark may not be written under some situations e.g index_granularity_bytes = 0.
        if (!index_granularity->hasFinalMark())
        {
            LOG_TRACE(logger, "use_skip_indexes_if_final_exact_mode processing is not applied, because {} does not have the final mark",
                        ranges_in_data_parts[part_index].data_part->name);
            return return_ranges_selected_by_primary_key();
        }

        for (const auto & range : ranges_in_data_parts[part_index].ranges)
        {
            const bool value_is_defined_at_end_mark = range.end < index_granularity->getMarksCount();
            if (!value_is_defined_at_end_mark)
            {
                return return_ranges_selected_by_primary_key();
            }

            intervals.push_back({index_access.getValue(part_index, range.begin), index_access.getValue(part_index, range.end)});
            selected_marks += range.getNumberOfMarks();
        }
    }

    const size_t selected_ranges = intervals.size();
    if (intervals.empty())
        return result.getCurrentRangesInDataParts();

    /// Merge the intervals into a sorted list of disjoint intervals.
    ::sort(intervals.begin(), intervals.end(), [](const Interval & lhs, const Interval & rhs) { return compareValues(lhs.lower, rhs.lower, false) < 0; });
    size_t merged_size = 0;
    for (size_t i = 1; i < intervals.size(); ++i)
    {
        auto & last = intervals[merged_size];
        if (compareValues(intervals[i].lower, last.upper, false) <= 0)
        {
            if (compareValues(intervals[i].upper, last.upper, false) > 0)
                last.upper = std::move(intervals[i].upper);
        }
        else
        {
            ++merged_size;
            if (merged_size != i)
                intervals[merged_size] = std::move(intervals[i]);
        }
    }
    intervals.resize(merged_size + 1);

    size_t result_marks = 0;

    /// Only the ranges selected by the primary key analysis are candidates, the other ranges are
    /// already rejected by the primary key and don't need to be checked again for intersection.
    for (size_t part_index = 0; part_index < ranges_in_data_parts.size(); ++part_index)
    {
        if (!ranges_in_data_parts[part_index].ranges_snapshot_after_pk_analysis)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ranges selected by primary key for part {}",
                    ranges_in_data_parts[part_index].data_part->name);

        const auto & candidate_ranges = *ranges_in_data_parts[part_index].ranges_snapshot_after_pk_analysis;
        if (candidate_ranges.empty())
            continue;

        const size_t part_begin = candidate_ranges.front().begin;
        const size_t part_end = candidate_ranges.back().end;

        /// The intervals are sorted and disjoint, so their upper bounds are sorted.
        const Values part_begin_value = index_access.getValue(part_index, part_begin);
        const auto first_interval = std::ranges::partition_point(
            intervals, [&](const Interval & interval) { return compareValues(interval.upper, part_begin_value, false) < 0; });

        /// Ranges of marks whose granules intersect one of the intervals, sorted and disjoint.
        MarkRanges intersecting_ranges;
        size_t search_begin = part_begin;
        for (const auto & interval : std::ranges::subrange(first_interval, intervals.end()))
        {
            /// Granule `m` intersects the interval if value(m) <= upper and value(m + 1) >= lower.
            /// The first such mark is the rightmost mark with value < lower, because the next mark has value >= lower.
            /// The value at `part_end` is defined, because `part_end` is at most the index of the final mark.
            const size_t begin = index_access.findRightmostMarkLessThanValueInRange(part_index, interval.lower, search_begin, part_end + 1, false)
                .value_or(search_begin);
            if (begin >= part_end)
                break;

            const size_t end = index_access.findLeftmostMarkGreaterThanValueInRange(part_index, interval.upper, begin, part_end, false)
                .value_or(part_end);
            if (begin >= end)
                continue;

            if (!intersecting_ranges.empty() && intersecting_ranges.back().end >= begin)
                intersecting_ranges.back().end = std::max(intersecting_ranges.back().end, end);
            else
                intersecting_ranges.emplace_back(begin, end);

            search_begin = begin;
        }

        /// Intersect with the candidate ranges.
        const auto * candidate_it = candidate_ranges.begin();
        auto * intersecting_it = intersecting_ranges.begin();
        while (candidate_it != candidate_ranges.end() && intersecting_it != intersecting_ranges.end())
        {
            const size_t begin = std::max(candidate_it->begin, intersecting_it->begin);
            const size_t end = std::min(candidate_it->end, intersecting_it->end);
            if (begin < end)
            {
                result.addRange(part_index, MarkRange(begin, end));
                result_marks += end - begin;
            }

            if (candidate_it->end < intersecting_it->end)
                ++candidate_it;
            else
                ++intersecting_it;
        }
    }

    /// Each selected granule intersects its own interval, so the result contains all selected marks.
    chassert(result_marks >= selected_marks);

    auto result_final_ranges = result.getCurrentRangesInDataParts();
    ::stableSort(
        result_final_ranges.begin(),
        result_final_ranges.end(),
        [](const auto & lhs, const auto & rhs) { return lhs.part_index_in_query < rhs.part_index_in_query; });

    LOG_TRACE(logger, "findPKRangesForFinalAfterSkipIndex : processed {} parts, initially selected {} ranges with {} marks, {} disjoint primary key intervals, more {} marks added",
        ranges_in_data_parts.size(), selected_ranges, selected_marks, intervals.size(), result_marks - selected_marks);

    return result_final_ranges;
}

/// Rewrites `dag` so that it returns the filter column followed by every column of `header`, in order.
/// A header may hold several columns with the same name, so each header position gets its own input
/// node: `ActionsDAG::updateHeader` consumes one input per name occurrence, and a shared node would
/// leave the extra occurrences unconsumed and appended to the result, changing the stream header.
static void reorderColumns(ActionsDAG & dag, const Block & header, const std::string & filter_column)
{
    UnorderedMapWithMemoryTracking<std::string_view, ListWithMemoryTracking<const ActionsDAG::Node *>> inputs_map;
    for (const auto * input : dag.getInputs())
        inputs_map[input->result_name].push_back(input);

    ActionsDAG::NodeRawConstPtrs new_outputs;
    new_outputs.reserve(header.columns() + 1);

    new_outputs.push_back(&dag.findInOutputs(filter_column));
    for (const auto & col : header)
    {
        auto & inputs_list = inputs_map[col.name];
        if (inputs_list.empty())
        {
            new_outputs.push_back(&dag.addInput(col));
        }
        else
        {
            new_outputs.push_back(inputs_list.front());
            inputs_list.pop_front();
        }
    }

    dag.getOutputs() = std::move(new_outputs);
}

std::optional<bool> deriveReverseOrder(const KeyDescription & primary_key, const KeyDescription & sorting_key)
{
    if (sorting_key.reverse_flags.empty())
        return false;

    size_t num_primary_keys = primary_key.expression_list_ast->children.size();
    chassert(sorting_key.reverse_flags.size() >= num_primary_keys);
    bool in_reverse_order = sorting_key.reverse_flags[0];
    for (size_t i = 1; i < num_primary_keys; ++i)
    {
        /// Splitting by primary-key ranges is impossible when some key columns are ascending and
        /// others descending.
        if (in_reverse_order != sorting_key.reverse_flags[i])
            return {};
    }
    return in_reverse_order;
}

SplitPartsWithRangesByPrimaryKeyResult splitPartsWithRangesByPrimaryKey(
    const KeyDescription & primary_key,
    const KeyDescription & sorting_key,
    ExpressionActionsPtr sorting_expr,
    RangesInDataParts parts,
    size_t max_layers,
    ContextPtr context,
    ReadingInOrderStepGetter && in_order_reading_step_getter,
    const Names & columns_to_read,
    bool split_parts_ranges_into_intersecting_and_non_intersecting_final,
    bool split_intersecting_parts_ranges_into_layers)
{
    if (!max_layers)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "max_layers should be greater than 0");

    auto logger = getLogger("PartsSplitter");

    SplitPartsWithRangesByPrimaryKeyResult result;

    RangesInDataParts intersecting_parts_ranges = std::move(parts);

    auto create_merging_pipe = [&](const auto & ranges)
    {
        auto pipe = in_order_reading_step_getter(ranges);

        pipe.addSimpleTransform([sorting_expr](const SharedHeader & header)
        {
            return std::make_shared<ExpressionTransform>(header, sorting_expr);
        });

        return pipe;
    };

    if (!isSafePrimaryKey(primary_key))
    {
        if (!intersecting_parts_ranges.empty())
            result.merging_pipes.emplace_back(create_merging_pipe(intersecting_parts_ranges));
        return result;
    }

    auto in_reverse_order_opt = deriveReverseOrder(primary_key, sorting_key);
    if (!in_reverse_order_opt)
    {
        result.merging_pipes.emplace_back(create_merging_pipe(intersecting_parts_ranges));
        return result;
    }
    bool in_reverse_order = *in_reverse_order_opt;

    if (split_parts_ranges_into_intersecting_and_non_intersecting_final)
    {
        SplitPartsRangesResult split_result = splitPartsRangesImpl(intersecting_parts_ranges, in_reverse_order, logger);
        result.non_intersecting_parts_ranges = std::move(split_result.non_intersecting_parts_ranges);
        intersecting_parts_ranges = std::move(split_result.intersecting_parts_ranges);
    }

    if (!split_intersecting_parts_ranges_into_layers || max_layers == 1)
    {
        if (!intersecting_parts_ranges.empty())
            result.merging_pipes.emplace_back(create_merging_pipe(intersecting_parts_ranges));
        return result;
    }

    auto split_ranges = splitIntersectingPartsRangesIntoLayers(
        intersecting_parts_ranges, max_layers, primary_key.column_names.size(), in_reverse_order, logger, columns_to_read);
    result.borders = split_ranges.borders;
    result.merging_pipes = readByLayers(std::move(split_ranges), primary_key, create_merging_pipe, context);
    return result;
}

/// Applies a FilterSortedStreamByRange built from a per-layer border predicate AST. No-op when the AST
/// is null (the open first/last interval) or when the pipe is empty. `pipe`'s streams must be sorted by
/// the primary key.
static void applyRangeFilterFromAST(Pipe & pipe, ASTPtr & filter_function, const String & description, const KeyDescription & primary_key, ContextPtr context)
{
    /// An empty pipe has no header at all, and there is nothing to filter in it anyway. Skipping it here
    /// is safe: the only step getters that can return an empty pipe are the merging-pipe getters (the
    /// `ReadType::InOrder` getters in `ReadFromMergeTree::spreadMarkRangesAmongStreams` and
    /// `spreadMarkRangesAmongStreamsFinal`, including the distributed `FINAL` lane getter passed to
    /// `buildDistributedFinalPipe`), and their consumers drop the empty per-layer pipes:
    /// the first unites them with `Pipe::unitePipes`, which starts with `removeEmptyPipes`, and the
    /// other two skip them explicitly before attaching the `FINAL` merging transforms.
    /// The join-by-shards path, where an empty layer must keep occupying its output port to preserve
    /// positional shard pairing, never passes an empty pipe here: in `ReadFromMergeTree::readByLayers`
    /// the in-order getter substitutes a `NullSource` placeholder, and the default getter reads through
    /// `readFromPool`, which creates one source per thread regardless of the number of parts.
    if (!filter_function || pipe.empty())
        return;

    /// The filter refers to the key columns by name, see `buildFilters`. It is resolved against the key
    /// sample block and then composed with the table's own key expression, so the values it compares are
    /// the ones the table computed - the ones the layer borders came from. Inlining the key AST into the
    /// filter and resolving it with the query's `ExpressionAnalyzer` instead made a key expression whose
    /// result type depends on a setting a different function: `CAST(json.b, 'String')` is `String` for a
    /// table created under `cast_keep_nullable = 0` and `Nullable(String)` in a session with
    /// `cast_keep_nullable = 1`, the row whose `json.b` is missing is `''` for the table and `NULL` for
    /// the query, and `FilterSortedStreamByRange` dropped it from every layer.
    ///
    /// Composing with the key expression - rather than reading the key columns off the stream header -
    /// is what keeps the two shapes of caller working: `readByLayers` and `MergeTreeFinalMerge` run the
    /// sorting expression on the pipe first, but the join-by-shards layers of
    /// `ReadFromMergeTree::readByLayers` are read without it and carry the plain table columns only.
    /// Either way the key expression needs the same source columns the filter needed before.
    ///
    /// The filter is resolved against `column_names` rather than the names of `sample_block`: the latter
    /// carry the aliases of the key (`PRIMARY KEY (k AS a)` gives `a`), while `column_names` and the
    /// outputs of `primary_key.expression` are alias-free.
    NamesAndTypesList key_columns;
    for (size_t i = 0; i < primary_key.column_names.size(); ++i)
        key_columns.emplace_back(primary_key.column_names[i], primary_key.data_types.at(i));
    auto syntax_result = TreeRewriter(context).analyze(filter_function, key_columns);
    auto filter_actions = ExpressionAnalyzer(filter_function, syntax_result, context).getActionsDAG(false);
    auto actions = ActionsDAG::merge(primary_key.expression->getActionsDAG().clone(), std::move(filter_actions));
    reorderColumns(actions, pipe.getHeader(), filter_function->getColumnName());
    /// The key expression computes every key column, but the filter may use only a prefix of them
    /// (the join-by-shards layers split on the common prefix of the join keys and read only the
    /// columns of the query). Drop the computations of the rest, so that their source columns are not required.
    actions.removeUnusedActions();
    ExpressionActionsPtr expression_actions = std::make_shared<ExpressionActions>(std::move(actions));
    pipe.addSimpleTransform(
        [&](const SharedHeader & header)
        {
            auto step = std::make_shared<FilterSortedStreamByRange>(header, expression_actions, filter_function->getColumnName(), true);
            step->setDescription(description);
            return step;
        });
}

size_t SplitPartsByRanges::numStreams() const
{
    if (streams.empty())
        return layers.size();

    size_t res = 0;
    for (size_t num : streams)
        res += num;
    return res;
}

Pipes readByLayers(
    SplitPartsByRanges split_ranges,
    const KeyDescription & primary_key,
    ReadingInOrderStepGetter && step_getter,
    ContextPtr context)
{
    /// The layers which have several streams have no borders and are not read here.
    chassert(split_ranges.streams.empty());
    auto & layers = split_ranges.layers;
    auto & borders = split_ranges.borders;
    const bool in_reverse_order = split_ranges.in_reverse_order;
    auto filters = buildFilters(primary_key, borders, in_reverse_order);
    Pipes merging_pipes(layers.size());

    for (size_t i = 0; i < layers.size(); ++i)
    {
        merging_pipes[i] = step_getter(layers[i]);

        /// Layers of whole partitions do not overlap, there is no range to filter by.
        if (borders.empty())
            continue;

        /// EXPLAIN shows the description to users who may not read the key columns, so it has no key values.
        applyRangeFilterFromAST(merging_pipes[i], filters[i], "filter values in the primary key range of the layer", primary_key, context);
    }

    return merging_pipes;
}

void addLayerRangeFilterToPipe(
    Pipe & pipe,
    const KeyDescription & primary_key,
    const VectorWithMemoryTracking<VectorWithMemoryTracking<Field>> & borders,
    size_t layer_index,
    bool in_reverse_order,
    ContextPtr context)
{
    auto filters = buildFilters(primary_key, borders, in_reverse_order);
    applyRangeFilterFromAST(pipe, filters.at(layer_index), "filter distributed FINAL layer", primary_key, context);
}

RangesInDataParts findPKRangesForFinalAfterSkipIndex(
    const KeyDescription & primary_key,
    const KeyDescription & sorting_key,
    RangesInDataParts & ranges_in_data_parts,
    bool within_partition,
    const LoggerPtr & logger)
{
    bool cannot_sort_primary_key = false;
    if (!isSafePrimaryKey(primary_key) || !sorting_key.reverse_flags.empty())
    {
        LOG_TRACE(logger, "Primary key is not sortable, using the ranges selected by the primary key due to exact_mode.");
        cannot_sort_primary_key = true;
    }

    if (!within_partition)
        return findPKRangesForFinalAfterSkipIndexImpl(ranges_in_data_parts, cannot_sort_primary_key, logger);

    MapWithMemoryTracking<String, RangesInDataParts> parts_by_partition;
    for (auto & part : ranges_in_data_parts)
        parts_by_partition[part.data_part->info.getPartitionId()].push_back(std::move(part));

    RangesInDataParts result;
    for (auto & [_, partition_parts] : parts_by_partition)
    {
        auto partition_result = findPKRangesForFinalAfterSkipIndexImpl(partition_parts, cannot_sort_primary_key, logger);
        std::move(partition_result.begin(), partition_result.end(), std::back_inserter(result));
    }

    ::stableSort(
        result.begin(),
        result.end(),
        [](const auto & lhs, const auto & rhs) { return lhs.part_index_in_query < rhs.part_index_in_query; });

    return result;
}
}
