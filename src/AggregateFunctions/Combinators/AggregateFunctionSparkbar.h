#pragma once

#include <array>
#include <cstring>
#include <string_view>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/Combinators/AggregateFunctionIf.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Common/NaNUtils.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Common/memory.h>
#include <DataTypes/DataTypeString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

/** Aggregate function combinator -Sparkbar applies another aggregate function independently
  * to each bucket determined by the first (x-axis) argument, and renders the per-bucket
  * results as a Unicode sparkbar string.
  *
  * Usage:
  *   sumSparkbar(width, begin_x, end_x)(x_col, value_col)
  *   countSparkbar(width, begin_x, end_x)(x_col)
  *   uniqSparkbar(width, begin_x, end_x)(x_col, key_col)
  *
  * The first argument is the x-axis (bucket key) column; remaining arguments are forwarded
  * to the nested aggregate function.
  *
  * The explicit range [begin_x, end_x] is always required. Without it, bucketing cannot be
  * performed at aggregation time because the range is not known until all data is seen,
  * and the per-bucket states are irreversible once accumulated.
  *
  * State layout: `width` nested states (each padded to the nested alignment), followed by `width`
  * occupancy flags. A bucket is occupied when at least one row passing the conditions of the nested `-If`s
  * was routed to it. Unoccupied buckets are rendered blank and do not take part in scaling: an empty nested
  * state does not necessarily produce zero (e.g. `groupBitAnd` returns all ones), so its result cannot be used.
  * A bucket that received only rows rejected by the nested `-If`s is touched but not occupied: its nested state
  * may still be nonempty (the key of a `-ArgMin` between `-Sparkbar` and the `-If`), so it is merged and serialized,
  * but not rendered. The flag values are `BUCKET_EMPTY`, `BUCKET_OCCUPIED` and `BUCKET_TOUCHED`.
  */
template <typename Key>
class AggregateFunctionSparkbar final
    : public IAggregateFunctionHelper<AggregateFunctionSparkbar<Key>>
{
private:
    static constexpr size_t BAR_LEVELS = 8;
    static constexpr size_t MAX_WIDTH  = 1024;

    /// The values of the occupancy flags. `BUCKET_OCCUPIED` is 1 for compatibility with the states written
    /// before `BUCKET_TOUCHED` was introduced.
    static constexpr UInt8 BUCKET_EMPTY = 0;
    static constexpr UInt8 BUCKET_OCCUPIED = 1;
    static constexpr UInt8 BUCKET_TOUCHED = 2;

    AggregateFunctionPtr nested_function;

    size_t width;
    Key    begin_x;
    Key    end_x;

    /// Multiplier applied to each key read from the column before bucketing. It is always 1
    /// except for DateTime64 columns whose scale is coarser than the working scale of
    /// `begin_x`/`end_x`, where keys are rescaled up so that all three are in the same unit.
    Key    key_multiplier;

    /// The key column is `Nullable` when the factory did not wrap this function into the `Null`
    /// combinator (nested functions with `is_window_function` set). Rows with a `NULL` key are skipped.
    bool key_is_nullable;

    /// Whether the condition of one of the nested `-If`s is a bare `NULL` (`Nullable(Nothing)`): it rejects every row,
    /// the same way as `AggregateFunctionIf` processes it, and its column is not a `ColumnUInt8`.
    /// Declared before `nested_condition_positions`, whose initializer sets it.
    bool nested_condition_only_null = false;

    /// The positions among the arguments of this function of the conditions of the nested `-If`s, found through
    /// the combinators that pass a prefix of their arguments to their nested functions (`groupBitAndIfSparkbar`,
    /// `groupBitAndIfDistinctIfSparkbar`, `groupBitAndIfArgMinSparkbar`). A row whose condition is false does not
    /// reach the innermost state, so it must not mark its bucket as occupied: an untouched nested state does not
    /// necessarily produce zero (`groupBitAnd` returns all ones), and an occupied bucket with it would be rendered
    /// and change the scale. The row is still passed to the nested function, which filters it out itself:
    /// a combinator between `-Sparkbar` and the `-If` (`-ArgMin`) may still need to see it.
    VectorWithMemoryTracking<size_t> nested_condition_positions;

    size_t align_of_data;
    size_t size_of_data;

    /// Compute the bar level of each bucket from the nested function results, keeping the
    /// scaling arithmetic in the native domain of the result type. Integer and Decimal results
    /// are scaled with exact integer arithmetic (the same way as the `sparkbar` aggregate
    /// function does), because squeezing them through Float64 would merge distinct values
    /// beyond the 53-bit exact range into the same bar. For Decimal the scale factor cancels
    /// out in the value / maximum ratio, so the raw underlying integer values are used.
    /// A bucket's level stays 0 (rendered blank) when it is skipped (unoccupied or a NULL result),
    /// or its result is NaN or not positive.
    template <typename T>
    void computeLevels(
        const typename ColumnVectorOrDecimal<T>::ContainerView data,
        const PaddedPODArray<UInt8> & skip,
        PaddedPODArray<UInt8> & levels) const
    {
        const auto value_of = [&](size_t i)
        {
            if constexpr (is_decimal<T>)
                return data[i].value;
            else
                return data[i];
        };
        using V = decltype(value_of(0));

        V y_max{};
        for (size_t i = 0; i < width; ++i)
        {
            if (skip[i])
                continue;
            const V v = value_of(i);
            if (isNaN(v) || v <= V{})
                continue;
            y_max = std::max(y_max, v);
        }

        if (y_max == V{})
            return;

        for (size_t i = 0; i < width; ++i)
        {
            if (skip[i])
                continue;
            const V v = value_of(i);
            if (isNaN(v) || v <= V{})
                continue;

            if constexpr (is_floating_point<V>)
            {
                /// Widening to Float64 is exact for Float32 and BFloat16. v == y_max maps to
                /// exactly BAR_LEVELS. An infinite maximum makes the ratio NaN (for the
                /// infinite bucket) or 0 (for finite buckets), so the guard below keeps the
                /// infinite bucket blank instead of casting NaN to an out-of-range index.
                const Float64 scaled
                    = static_cast<Float64>(v) / static_cast<Float64>(y_max) * static_cast<Float64>(BAR_LEVELS - 1) + 1;
                if (!std::isnan(scaled) && scaled >= 1 && scaled <= BAR_LEVELS)
                    levels[i] = static_cast<UInt8>(scaled);
            }
            else
            {
                /// Compute floor(v * (BAR_LEVELS - 1) / y_max) exactly without forming the product,
                /// which can overflow the result type: add v to a running remainder modulo y_max
                /// BAR_LEVELS - 1 times and count the wraps. Since 0 < v <= y_max and the remainder
                /// stays in [0, y_max), neither the comparison nor the subtraction can overflow.
                /// Dividing by a truncated y_max / (BAR_LEVELS - 1) instead would overestimate levels.
                V level{1};
                V remainder{};
                for (size_t step = 0; step < BAR_LEVELS - 1; ++step)
                {
                    const V room = static_cast<V>(y_max - remainder);
                    if (v >= room)
                    {
                        remainder = static_cast<V>(v - room);
                        level = static_cast<V>(level + V{1});
                    }
                    else
                        remainder = static_cast<V>(remainder + v);
                }
                levels[i] = level > V{BAR_LEVELS} ? UInt8{BAR_LEVELS} : static_cast<UInt8>(level);
            }
        }
    }

    /// Render one Unicode bar per bucket from precomputed bar levels:
    /// 0 renders as a blank, 1..BAR_LEVELS as increasing bar heights.
    void render(ColumnString & to_column, const PaddedPODArray<UInt8> & levels) const
    {
        static constexpr std::array<std::string_view, BAR_LEVELS + 1> bars{" ", "▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"};

        auto & chars   = to_column.getChars();
        auto & offsets = to_column.getOffsets();

        /// If no bucket has a positive value, the result is an empty string, not `width` blanks.
        bool has_data = false;
        for (UInt8 level : levels)
            has_data |= level > 0;

        if (has_data)
        {
            for (UInt8 level : levels)
            {
                const auto & bar = bars[level];
                chars.insert(bar.begin(), bar.end());
            }
        }

        offsets.push_back(chars.size());
    }

    UInt8 * occupancy(AggregateDataPtr __restrict place) const { return reinterpret_cast<UInt8 *>(place + width * size_of_data); }

    const UInt8 * occupancy(ConstAggregateDataPtr __restrict place) const
    {
        return reinterpret_cast<const UInt8 *>(place + width * size_of_data);
    }

    /// Marks the bucket that a row was routed to as occupied if the row passes the conditions of the nested `-If`s,
    /// and as touched otherwise (unless it is already occupied).
    void markBucket(AggregateDataPtr __restrict place, size_t pos, bool passes) const
    {
        UInt8 & flag = occupancy(place)[pos];
        if (passes)
            flag = BUCKET_OCCUPIED;
        else if (flag == BUCKET_EMPTY)
            flag = BUCKET_TOUCHED;
    }

    /// The key column without `Nullable` and its null map (nullptr if the key is not `Nullable`).
    std::pair<const IColumn *, const UInt8 *> unwrapKeyColumn(const IColumn * key_column) const
    {
        if (!key_is_nullable)
            return {key_column, nullptr};
        /// A bare `NULL` key has the type `Nullable(Nothing)`, but the `Null` combinator passes its nested column:
        /// every row of it is skipped by the null map of the batch.
        const auto * nullable = typeid_cast<const ColumnNullable *>(key_column);
        if (!nullable)
            return {key_column, nullptr};
        return {&nullable->getNestedColumn(), nullable->getNullMapRawDataOrZeros()};
    }

    /// The positions of the conditions of the nested `-If`s, see `nested_condition_positions`.
    /// Sets `only_null` if one of these conditions is a bare `NULL`.
    static VectorWithMemoryTracking<size_t> findNestedConditionPositions(const IAggregateFunction & nested, bool & only_null)
    {
        VectorWithMemoryTracking<size_t> positions;
        only_null = false;
        for (const IAggregateFunction * function = &nested; function;)
        {
            const auto num_passed_arguments = function->getNumberOfArgumentsPassedToNestedFunction();
            if (!num_passed_arguments)
                break;
            /// The condition is the last argument of `-If`. Every function in the chain receives a prefix of
            /// the arguments of the nested function of `-Sparkbar`, which are its own arguments after the key.
            if (typeid_cast<const AggregateFunctionIf *>(function))
            {
                /// The same check as in the constructor of `AggregateFunctionIf`.
                if (function->getArgumentTypes().back()->onlyNull())
                    only_null = true;
                else
                    positions.push_back(*num_passed_arguments + 1);
            }
            /// The nested function is owned by `function`, so the pointer stays valid.
            function = function->getNestedFunction().get();
        }
        return positions;
    }

    /// Whether the row passes the conditions of all nested `-If`s.
    bool passesNestedConditions(const IColumn ** columns, size_t row_num) const
    {
        if (nested_condition_only_null)
            return false;
        for (size_t pos : nested_condition_positions)
        {
            const IColumn * condition = columns[pos];
            /// The condition of `-If` is `Nullable(UInt8)` for nested functions that handle `Nullable` arguments
            /// themselves (`RESPECT NULLS`): the generic `Null` adapter is skipped for them, so the column stays
            /// `Nullable` here. A `NULL` condition rejects the row, as in `AggregateFunctionIf`.
            if (const auto * nullable = typeid_cast<const ColumnNullable *>(condition))
            {
                if (nullable->isNullAt(row_num))
                    return false;
                condition = &nullable->getNestedColumn();
            }
            if (!assert_cast<const ColumnUInt8 &>(*condition).getData()[row_num])
                return false;
        }
        return true;
    }

    /// Maps a key to UInt64 preserving the order, so that the difference of two ordered keys is computed
    /// without an overflow: a signed key is shifted by 2^63 (flipping the sign bit) instead of being
    /// reinterpreted as unsigned, where a negative key would wrap around.
    static UInt64 toOrderedUnsigned(Key key)
    {
        if constexpr (is_signed_v<Key>)
            return static_cast<UInt64>(static_cast<Int64>(key)) ^ (UInt64{1} << 63);
        else
            return static_cast<UInt64>(key);
    }

    /// Finds the bucket of the key in the row. Returns false if the key is outside of [begin_x, end_x].
    bool findBucket(const IColumn & key_column, size_t row_num, size_t & pos) const
    {
        /// Always read via getInt: ColumnDecimal (DateTime64) implements getInt but not getUInt.
        /// For unsigned Key types the static_cast is safe because valid x-axis values fit in
        /// the chosen unsigned type (UInt64 for Date/DateTime/DateTime64/UInt*, Int32/Int64 for
        /// the signed branches).
        Key key = static_cast<Key>(key_column.getInt(row_num));

        /// Rescale the key up to the working scale of begin_x/end_x (DateTime64 with a coarser
        /// column scale). If the rescaled key overflows the Key type it cannot lie inside the
        /// representable [begin_x, end_x] range, so it is safely skipped.
        if (key_multiplier != 1)
        {
            Key scaled = 0;
            if (common::mulOverflow(key, key_multiplier, scaled))
                return false;
            key = scaled;
        }

        if (key < begin_x || key > end_x)
            return false;

        /// Compute the bucket index with exact integer arithmetic. The bounds check above
        /// guarantees begin_x <= key <= end_x and the constructor guarantees begin_x < end_x,
        /// so both unsigned deltas are non-negative and range is positive. Using Float64 here
        /// would lose precision once range or offset exceeds the 53-bit exact integer range,
        /// silently mis-bucketing valid UInt64/Int64/DateTime64 keys near a bucket boundary.
        const UInt64 range  = toOrderedUnsigned(end_x) - toOrderedUnsigned(begin_x);
        const UInt64 offset = toOrderedUnsigned(key)   - toOrderedUnsigned(begin_x);
        /// offset * width can exceed 64 bits (offset up to ~1.8e19, width up to MAX_WIDTH), so the
        /// product is taken in 128 bits. Since offset <= range, the quotient is at most `width`
        /// (reached only when key == end_x), and it is clamped to the last bucket.
        pos = std::min<UInt64>(
            static_cast<UInt64>(static_cast<__uint128_t>(offset) * width / range),
            static_cast<UInt64>(width) - 1);
        return true;
    }

    /// Adds the rows in [row_begin, row_end) to the buckets of the places returned by `get_place(row)` (nullptr to skip the row).
    /// The rows are routed to the nested states of their buckets and passed to the nested function together,
    /// because adding them one by one is slow for some nested functions: for example, the `Variant` arguments
    /// under a nested `-Distinct` (`sumDistinctSparkbar`) would be cast as a one-row column for every row.
    template <typename GetPlace>
    void addBatchToBuckets(
        size_t row_begin, size_t row_end, const IColumn ** columns, const UInt8 * null_map,
        Arena * arena, ssize_t if_argument_pos, GetPlace && get_place) const
    {
        if (row_begin >= row_end)
            return;

        const UInt8 * flags = if_argument_pos >= 0 ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() : nullptr;
        const auto [key_column, key_null_map] = unwrapKeyColumn(columns[0]);

        /// Returns the place of the bucket of the row, or nullptr if the row is skipped.
        const auto route = [&](size_t row) -> AggregateDataPtr
        {
            if ((flags && !flags[row]) || (null_map && null_map[row])
                || (key_null_map && key_null_map[row]))
                return nullptr;

            size_t pos = 0;
            if (!findBucket(*key_column, row, pos))
                return nullptr;

            AggregateDataPtr place = get_place(row);
            if (!place)
                return nullptr;

            markBucket(place, pos, passesNestedConditions(columns, row));
            return place + pos * size_of_data;
        };

        /// A window frame adds rows one by one (`[0, 1)`, `[1, 2)`, ...): do not allocate the array of places for them.
        if (row_end - row_begin == 1)
        {
            if (AggregateDataPtr bucket_place = route(row_begin))
                nested_function->add(bucket_place, columns + 1, row_begin, arena);
            return;
        }

        /// Indexed by the row number, as the nested function expects. The skipped rows have no place.
        /// Only the entries of [row_begin, row_end) are initialized: the nested function does not read the others.
        PaddedPODArray<AggregateDataPtr> bucket_places;
        bucket_places.resize(row_end);
        bool has_rows = false;
        for (size_t row = row_begin; row < row_end; ++row)
        {
            bucket_places[row] = route(row);
            has_rows |= bucket_places[row] != nullptr;
        }

        /// First argument (columns[0]) is the x-axis key; the rest go to the nested function.
        if (has_rows)
            nested_function->addBatch(row_begin, row_end, bucket_places.data(), 0, columns + 1, arena);
    }

public:
    AggregateFunctionSparkbar(
        AggregateFunctionPtr nested_function_,
        size_t width_,
        Key begin_x_,
        Key end_x_,
        Key key_multiplier_,
        const DataTypes & arguments,
        const Array & params)
        : IAggregateFunctionHelper<AggregateFunctionSparkbar<Key>>{arguments, params, make_intrusive<DataTypeString>()}
        , nested_function{nested_function_}
        , width{width_}
        , begin_x{begin_x_}
        , end_x{end_x_}
        , key_multiplier{key_multiplier_}
        , key_is_nullable{arguments[0]->isNullable()}
        , nested_condition_positions{findNestedConditionPositions(*nested_function, nested_condition_only_null)}
        , align_of_data{nested_function->alignOfData()}
        , size_of_data{(nested_function->sizeOfData() + align_of_data - 1) / align_of_data * align_of_data}
    {
        if (width < 2 || width > MAX_WIDTH)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Parameter width for aggregate function {} must be in range [2, {}]",
                getName(), MAX_WIDTH);

        if (begin_x >= end_x)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Parameter begin_x must be strictly less than end_x for aggregate function {}",
                getName());
    }

    [[nodiscard]] String getName() const override
    {
        return nested_function->getName() + "Sparkbar";
    }

    [[nodiscard]] bool isState() const override { return nested_function->isState(); }

    /// Keep the explicit state version of the nested function (e.g. `uniq`, `quantileDeterministic`),
    /// otherwise fresh states would be serialized with the unversioned (old) layout.
    [[nodiscard]] DataTypePtr getStateType() const override { return this->getStateTypeWithVersionOf(*nested_function); }

    [[nodiscard]] bool isVersioned() const override { return nested_function->isVersioned(); }

    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override
    {
        return nested_function->getVersionFromRevision(revision);
    }

    [[nodiscard]] size_t getDefaultVersion() const override { return nested_function->getDefaultVersion(); }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return nested_function->allocatesMemoryInArena(); }

    [[nodiscard]] bool hasTrivialDestructor() const override { return nested_function->hasTrivialDestructor(); }

    [[nodiscard]] size_t sizeOfData() const override { return width * size_of_data + width; }

    [[nodiscard]] size_t alignOfData() const override { return align_of_data; }

    void create(AggregateDataPtr __restrict place) const override
    {
        for (size_t i = 0; i < width; ++i)
        {
            try
            {
                nested_function->create(place + i * size_of_data);
            }
            catch (...)
            {
                for (size_t j = 0; j < i; ++j)
                    nested_function->destroy(place + j * size_of_data);
                throw;
            }
        }
        memset(occupancy(place), 0, width);
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        for (size_t i = 0; i < width; ++i)
            nested_function->destroy(place + i * size_of_data);
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        for (size_t i = 0; i < width; ++i)
            nested_function->destroyUpToState(place + i * size_of_data);
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        const auto [key_column, key_null_map] = unwrapKeyColumn(columns[0]);
        if (key_null_map && key_null_map[row_num])
            return;

        size_t pos = 0;
        if (!findBucket(*key_column, row_num, pos))
            return;

        /// First argument (columns[0]) is the x-axis key; the rest go to the nested function.
        nested_function->add(place + pos * size_of_data, columns + 1, row_num, arena);
        markBucket(place, pos, passesNestedConditions(columns, row_num));
    }

    void addBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchToBuckets(row_begin, row_end, columns, nullptr, arena, if_argument_pos,
            [&](size_t row) -> AggregateDataPtr { return places[row] ? places[row] + place_offset : nullptr; });
    }

    void addBatchWithNonNullPlaces(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchToBuckets(row_begin, row_end, columns, nullptr, arena, if_argument_pos,
            [&](size_t row) -> AggregateDataPtr { return places[row] + place_offset; });
    }

    void addBatchSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchToBuckets(row_begin, row_end, columns, nullptr, arena, if_argument_pos, [&](size_t) -> AggregateDataPtr { return place; });
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place,
        const IColumn ** columns, const UInt8 * null_map, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchToBuckets(row_begin, row_end, columns, null_map, arena, if_argument_pos, [&](size_t) -> AggregateDataPtr { return place; });
    }

    void addBatchLookupTable8(
        size_t row_begin, size_t row_end, AggregateDataPtr * map, size_t place_offset,
        std::function<void(AggregateDataPtr &)> init, const UInt8 * key, const IColumn ** columns, Arena * arena) const override
    {
        /// The aggregator relies on this method to create the state of every key, including the keys
        /// whose rows are all outside of [begin_x, end_x], so create them before the rows are filtered.
        for (size_t row = row_begin; row < row_end; ++row)
        {
            AggregateDataPtr & place = map[key[row]];
            if (unlikely(!place))
                init(place);
        }

        addBatchToBuckets(row_begin, row_end, columns, nullptr, arena, -1,
            [&](size_t row) -> AggregateDataPtr { return map[key[row]] + place_offset; });
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        UInt8 * place_occupancy = occupancy(place);
        const UInt8 * rhs_occupancy = occupancy(rhs);
        for (size_t i = 0; i < width; ++i)
        {
            /// A touched bucket is merged too: its nested state may be nonempty (see the description of the state layout).
            if (rhs_occupancy[i] == BUCKET_EMPTY)
                continue;
            nested_function->merge(place + i * size_of_data, rhs + i * size_of_data, arena);
            if (rhs_occupancy[i] == BUCKET_OCCUPIED)
                place_occupancy[i] = BUCKET_OCCUPIED;
            else if (place_occupancy[i] == BUCKET_EMPTY)
                place_occupancy[i] = BUCKET_TOUCHED;
        }
    }

    /// The occupancy flags are written first, followed by the nested states of the occupied and touched buckets only.
    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        const UInt8 * place_occupancy = occupancy(place);
        buf.write(reinterpret_cast<const char *>(place_occupancy), width);
        for (size_t i = 0; i < width; ++i)
            if (place_occupancy[i] != BUCKET_EMPTY)
                nested_function->serialize(place + i * size_of_data, buf, version);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        UInt8 * place_occupancy = occupancy(place);
        buf.readStrict(reinterpret_cast<char *>(place_occupancy), width);
        for (size_t i = 0; i < width; ++i)
        {
            if (place_occupancy[i] > BUCKET_TOUCHED)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Incorrect occupancy flag {} of bucket {} in the state of aggregate function {}",
                    static_cast<UInt32>(place_occupancy[i]), i, getName());
            if (place_occupancy[i] != BUCKET_EMPTY)
                nested_function->deserialize(place + i * size_of_data, buf, version, arena);
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        /// Collect the nested function result for each bucket into a temporary column.
        auto result_col = nested_function->getResultType()->createColumn();
        result_col->reserve(width);

        for (size_t i = 0; i < width; ++i)
            nested_function->insertResultInto(place + i * size_of_data, *result_col, arena);

        /// Unoccupied buckets and buckets with a `NULL` result are rendered blank and excluded from scaling.
        const UInt8 * place_occupancy = occupancy(place);
        PaddedPODArray<UInt8> skip(width);
        for (size_t i = 0; i < width; ++i)
            skip[i] = place_occupancy[i] != BUCKET_OCCUPIED;

        const IColumn * data_col = result_col.get();
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(data_col))
        {
            if (const auto null_map = nullable->tryGetNullMapData())
                for (size_t i = 0; i < width; ++i)
                    skip[i] |= (*null_map)[i];
            data_col = &nullable->getNestedColumn();
        }

        /// Bar level of each bucket: 0 renders as a blank, 1..BAR_LEVELS as increasing heights.
        PaddedPODArray<UInt8> levels(width, 0);

        /// Dispatch by the concrete result type: the combinator accepts every type for which
        /// WhichDataType::isNumber holds, and each of them is stored either in a ColumnVector
        /// or in a ColumnDecimal.
        const auto dispatch = [&]<typename T>(T) -> bool
        {
            const auto * col = checkAndGetColumn<ColumnVectorOrDecimal<T>>(data_col);
            if (!col)
                return false;
            computeLevels<T>(col->getData(), skip, levels);
            return true;
        };

        /// A nested `nothingNull` (a bare `NULL` forwarded argument) returns `NULL` for every bucket.
        if (checkAndGetColumn<ColumnNothing>(data_col))
        {
            render(assert_cast<ColumnString &>(to), levels);
            return;
        }

        const bool dispatched = dispatch(UInt8{}) || dispatch(UInt16{}) || dispatch(UInt32{}) || dispatch(UInt64{})
            || dispatch(UInt128{}) || dispatch(UInt256{}) || dispatch(UInt512{})
            || dispatch(Int8{}) || dispatch(Int16{}) || dispatch(Int32{}) || dispatch(Int64{})
            || dispatch(Int128{}) || dispatch(Int256{}) || dispatch(Int512{})
            || dispatch(BFloat16{}) || dispatch(Float32{}) || dispatch(Float64{})
            || dispatch(Decimal32{}) || dispatch(Decimal64{}) || dispatch(Decimal128{}) || dispatch(Decimal256{})
            || dispatch(Decimal512{});

        if (!dispatched)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Aggregate function {} got unexpected result column {} from the nested function",
                getName(), data_col->getName());

        render(assert_cast<ColumnString &>(to), levels);
    }

    /// Any argument may be a bare `NULL`: the `Null` adapter skips every row with a `NULL` in it,
    /// so the result is the empty sparkbar. Without this, the generic `Null` combinator would
    /// replace the whole function with `nothingNull` / `nothingUInt64` and return `NULL` or `0`
    /// instead of a `String`. The same holds when `-Sparkbar` is wrapped into outer combinators (`avgSparkbarIf`).
    [[nodiscard]] UnorderedSetWithMemoryTracking<size_t> getArgumentsThatCanBeOnlyNullThroughCombinators() const override
    {
        const size_t num_arguments = this->argument_types.size();
        UnorderedSetWithMemoryTracking<size_t> result;
        result.reserve(num_arguments);
        for (size_t i = 0; i < num_arguments; ++i)
            result.insert(i);
        return result;
    }

    [[nodiscard]] AggregateFunctionPtr getNestedFunction() const override { return nested_function; }
};

}
