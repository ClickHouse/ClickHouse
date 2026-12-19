#pragma once

#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/QuantilesCommon.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Common/assert_cast.h>

#include <type_traits>


namespace DB
{
struct Settings;

template <typename> class QuantileTiming;
template <typename> class QuantileGK;
template <typename> class QuantileDD;

/** Latest serialization version of a quantile data structure, or 0 for the ones that never changed
  * their state format. A data structure opts in by declaring `static constexpr size_t state_version`,
  * and then takes the version as the second argument of `serialize` and `deserialize`.
  */
template <typename Data>
constexpr size_t quantileStateVersion()
{
    if constexpr (requires { Data::state_version; })
        return Data::state_version;
    else
        return 0;
}

/// What the second argument of a function of the quantile family is.
enum class QuantileSecondArgument : uint8_t
{
    None,
    /// An unsigned integer that is used as `UInt64`.
    Weight,
    /// An unsigned integer, any value of its type.
    Determinator,
    Float,
};

/** The code of `AggregateFunctionQuantile` that does not depend on its template arguments. It is in AggregateFunctionQuantile.cpp,
  * so that it is compiled once instead of once for every type of the argument and every data structure.
  */

/// Checks the number of the levels and the arguments.
/// Returns true if the second argument is a weight of the type `UInt128`, `UInt256` or `UInt512`.
bool checkQuantileFunctionArguments(
    const char * name, bool returns_many, size_t num_levels, const DataTypes & argument_types, QuantileSecondArgument second_argument);

/// The first parameter of `quantileDD` and `quantilesDD`.
Float64 getQuantileRelativeAccuracyParameter(const char * name, const Array & params);

/// The first parameter of `quantileGK` and `quantilesGK`.
ssize_t getQuantileAccuracyParameter(const char * name, const Array & params);

/// The weights are `UInt64`: throws if the weight of a wider type does not fit.
void checkQuantileWeightFitsInUInt64(const IColumn & column, size_t row_num, const char * name);

bool haveSameQuantileStateRepresentation(const IAggregateFunction & lhs, const IAggregateFunction & rhs);

/// The type of the state of `quantiles*(1)(...)` for the function `name`: what `getNormalizedStateType` returns.
DataTypePtr getNormalizedQuantileStateType(const char * name, const DataTypes & argument_types);
/// The same for `quantileDD` and `quantileGK`, which have a parameter before the level.
DataTypePtr getNormalizedQuantileDDStateType(const char * name, const DataTypes & argument_types, Float64 relative_accuracy);
DataTypePtr getNormalizedQuantileGKStateType(const char * name, const DataTypes & argument_types, ssize_t accuracy);

/** Generic aggregate function for calculation of quantiles.
  * It depends on quantile calculation data structure. Look at Quantile*.h for various implementations.
  *
  * The name of the function and whether it returns many quantiles are arguments of the constructor, not of the template:
  * `quantileExact` and `quantilesExact` differ only in how the result is returned, so they are the same class,
  * and all the code that calculates is compiled once for both. See `AggregateFunctionQuantileCreator`.
  */

template <
    /// Type of first argument.
    typename Value,
    /// Data structure and implementation of calculation. Look at QuantileExact.h for example.
    typename Data,
    /// Type of the second argument. If there is no second argument, this should be void.
    typename SecondArgumentType,
    /// If non-void, the function will return float of specified type with possibly interpolated results and NaN if there was no values.
    /// Otherwise it will return Value type and default value if there was no values.
    /// As an example, the function cannot return floats, if the SQL type of argument is Date or DateTime.
    typename FloatReturnType,
    /// If the first parameter (before level) is accuracy.
    bool has_accuracy_parameter>
class AggregateFunctionQuantile final
    : public IAggregateFunctionDataHelper<Data, AggregateFunctionQuantile<Value, Data, SecondArgumentType, FloatReturnType, has_accuracy_parameter>>
{
private:
    using ColVecType = ColumnVectorOrDecimal<Value>;
    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionQuantile<Value, Data, SecondArgumentType, FloatReturnType, has_accuracy_parameter>>;

    static constexpr bool has_add_many = std::is_same_v<SecondArgumentType, void>
        && requires(Data & data, const Value * values) { data.addMany(values, size_t{}); };

    static constexpr bool has_add_many_same = std::is_same_v<SecondArgumentType, void>
        && requires(Data & data, const Value & value) { data.addManySame(value, size_t{}); };

    static constexpr bool returns_float = !std::is_same_v<FloatReturnType, void>;
    static constexpr bool is_quantile_ddsketch = std::is_same_v<Data, QuantileDD<Value>>;
    static constexpr size_t state_version = quantileStateVersion<Data>();
    static_assert(!is_decimal<Value> || !returns_float);

    /// Only a weight is checked: the determinator of `quantileDeterministic` may be any value of its type.
    static constexpr QuantileSecondArgument second_argument
        = std::is_same_v<SecondArgumentType, UInt64>
            ? (requires { Data::second_argument_is_determinator; } ? QuantileSecondArgument::Determinator : QuantileSecondArgument::Weight)
            : (std::is_same_v<SecondArgumentType, Float64> ? QuantileSecondArgument::Float : QuantileSecondArgument::None);

    /// The name of the aggregate function, a string literal.
    const char * const name;

    /// If true, the function accepts multiple parameters with quantile levels
    ///  and returns an Array filled with many values of that quantiles.
    const bool returns_many;

    QuantileLevels<Float64> levels;

    /// Used when there are single level to get.
    Float64 level = 0.5;

    /// Used for the approximate version of the algorithm (Greenwald-Khanna)
    ssize_t accuracy = 10000;

    /// Used for the quantile sketch
    Float64 relative_accuracy = 0.01;

    DataTypePtr & argument_type;

    /// The weight is `UInt128`, `UInt256` or `UInt512`, see `getWeight`.
    bool weight_is_wide = false;

public:
    AggregateFunctionQuantile(const char * name_, bool returns_many_, const DataTypes & argument_types_, const Array & params)
        : Base(argument_types_, params, createResultType(argument_types_, returns_many_))
        , name(name_)
        , returns_many(returns_many_)
        , levels(has_accuracy_parameter && !params.empty() ? Array(params.begin() + 1, params.end()) : params, returns_many_)
        , level(levels.levels[0])
        , argument_type(this->argument_types[0])
    {
        weight_is_wide = checkQuantileFunctionArguments(name, returns_many, levels.size(), argument_types_, second_argument);

        if constexpr (is_quantile_ddsketch)
            relative_accuracy = getQuantileRelativeAccuracyParameter(name, params);
        else if constexpr (has_accuracy_parameter)
            accuracy = getQuantileAccuracyParameter(name, params);
    }

    /// Not inlined: the creators of the two functions that are this class, such as `quantileExact` and `quantilesExact`, share it.
    NO_INLINE static AggregateFunctionPtr create(const char * name_, bool returns_many_, const DataTypes & argument_types_, const Array & params)
    {
        return std::make_shared<AggregateFunctionQuantile>(name_, returns_many_, argument_types_, params);
    }

    [[nodiscard]] String getName() const override { return name; }

    void create(AggregateDataPtr __restrict place) const override /// NOLINT
    {
        if constexpr (is_quantile_ddsketch)
            new (place) Data(relative_accuracy);
        else if constexpr (has_accuracy_parameter)
            new (place) Data(accuracy);
        else
            new (place) Data;
    }

    static DataTypePtr createResultType(const DataTypes & argument_types_, bool returns_many_)
    {
        DataTypePtr res;

        if constexpr (returns_float)
            res = make_intrusive<DataTypeNumber<FloatReturnType>>();
        else
            res = argument_types_[0];

        if (returns_many_)
            return make_intrusive<DataTypeArray>(res);
        else
            return res;
    }

    [[nodiscard]] bool haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const override
    {
        return haveSameQuantileStateRepresentation(*this, rhs);
    }

    [[nodiscard]] DataTypePtr getNormalizedStateType() const override
    {
        /// Return normalized state type: quantiles*(1)(...)
        if constexpr (is_quantile_ddsketch)
            return getNormalizedQuantileDDStateType(name, this->argument_types, relative_accuracy);
        else if constexpr (has_accuracy_parameter)
            return getNormalizedQuantileGKStateType(name, this->argument_types, accuracy);
        else
            return getNormalizedQuantileStateType(name, this->argument_types);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        auto value = static_cast<const ColVecType &>(*columns[0]).getData()[row_num];

        if constexpr (std::is_same_v<Data, QuantileTiming<Value>>)
        {
            /// QuantileTiming only supports unsigned integers. Too large values are also meaningless.
#   pragma clang diagnostic push
#   pragma clang diagnostic ignored "-Wimplicit-const-int-float-conversion"
            if (isNaN(value) || value > std::numeric_limits<Int64>::max() || value < 0)
                return;
#   pragma clang diagnostic pop
        }

        if constexpr (std::is_same_v<SecondArgumentType, UInt64>)
            this->data(place).add(value, getWeight(*columns[1], row_num));
        else if constexpr (std::is_same_v<SecondArgumentType, Float64>)
            this->data(place).add(value, columns[1]->getFloat64(row_num));
        else
            this->data(place).add(value);
    }

    /// The weights are `UInt64`: `getUInt` would narrow a wider one silently, so it is checked in its own type.
    [[nodiscard]] UInt64 getWeight(const IColumn & column, size_t row_num) const
    {
        if (unlikely(weight_is_wide))
            checkQuantileWeightFitsInUInt64(column, row_num, name);
        return column.getUInt(row_num);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if constexpr (has_add_many)
        {
            const auto * values = assert_cast<const ColVecType &>(*columns[0]).getData().data() + row_begin;
            if (if_argument_pos >= 0)
            {
                const auto * if_flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() + row_begin;
                this->data(place).template addManyFiltered<true>(values, row_end - row_begin, if_flags);
            }
            else
                this->data(place).addMany(values, row_end - row_begin);
        }
        else
            Base::addBatchSinglePlace(row_begin, row_end, place, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if constexpr (has_add_many)
        {
            const auto * values = assert_cast<const ColVecType &>(*columns[0]).getData().data() + row_begin;
            const size_t count = row_end - row_begin;
            if (if_argument_pos >= 0)
            {
                const auto * if_flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() + row_begin;
                auto keep = std::make_unique_for_overwrite<UInt8[]>(count);
                for (size_t i = 0; i < count; ++i)
                    keep[i] = !null_map[row_begin + i] & !!if_flags[i];
                this->data(place).template addManyFiltered<true>(values, count, keep.get());
            }
            else
                this->data(place).template addManyFiltered<false>(values, count, null_map + row_begin);
        }
        else
            Base::addBatchSinglePlaceNotNull(row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t length, Arena * arena) const override
    {
        if constexpr (has_add_many_same)
            this->data(place).addManySame(assert_cast<const ColVecType &>(*columns[0]).getData()[0], length);
        else
            Base::addManyDefaults(place, columns, length, arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    [[nodiscard]] bool isVersioned() const override { return state_version > 0; }

    /// The default version - the one used when the type carries no explicit version - must stay 0.
    /// Unversioned `AggregateFunction(quantileDeterministic, ...)` types already exist in persisted
    /// data written before the version was introduced: in the `columns.txt` of old parts, in old
    /// `Native` files, and in the type lists and shared-variant values of old `Dynamic` columns.
    /// None of these media record a default version, so the writer and the reader of an unversioned
    /// type can only agree on the layout if it never changes: an unversioned type has to keep the
    /// byte layout that unversioned data always had. The new version applies only where it is
    /// spelled out explicitly - in the type name (`AggregateFunction(1, ...)`) and in the version
    /// field of the binary type encoding - or derived from the negotiated revision on the `Native`
    /// wire. To that end `getStateType` below returns the explicitly versioned type, so every fresh
    /// state (a `-State` query result, an inferred `CREATE TABLE ... AS SELECT` column, a value
    /// entering a `Dynamic` column) carries the version with it on every medium, while a fresh
    /// `CREATE TABLE` with a spelled-out unversioned column type gets the version pinned at DDL time.
    [[nodiscard]] size_t getDefaultVersion() const override { return 0; }

    /// The state type spells the version out, so that the type name and the payload stay consistent
    /// on every medium the state can travel through - including the generic formats, which serialize
    /// query results with the state type as-is (only the `Native` wire re-derives versions from the
    /// negotiated revision).
    [[nodiscard]] DataTypePtr getStateType() const override
    {
        if constexpr (state_version > 0)
            return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), this->argument_types, this->parameters, state_version);
        else
            return IAggregateFunction::getStateType();
    }

    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override
    {
        if constexpr (state_version >= 1)
        {
            if (revision >= DBMS_MIN_REVISION_WITH_QUANTILE_DETERMINISTIC_SKIP_DEGREE)
                return 1;
        }
        return 0;
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        if constexpr (state_version > 0)
            this->data(place).serialize(buf, version.value_or(getDefaultVersion()));
        else
            this->data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena *) const override
    {
        if constexpr (state_version > 0)
            this->data(place).deserialize(buf, version.value_or(getDefaultVersion()));
        else
            this->data(place).deserialize(buf);
    }

    /// Inlined into the loops over the groups, such as `insertResultIntoBatch`, as it was when the class was compiled
    /// for one value of `returns_many`: the array of results is filled in a separate function.
    void ALWAYS_INLINE insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & data = this->data(place);

        if (returns_many)
        {
            insertManyResultsInto(data, to);
            return;
        }

        if constexpr (returns_float)
            assert_cast<ColumnVector<FloatReturnType> &>(to).getData().push_back(data.getFloat(level));
        else
            static_cast<ColVecType &>(to).getData().push_back(data.get(level));
    }

private:
    NO_INLINE void insertManyResultsInto(Data & data, IColumn & to) const
    {
        ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = arr_to.getOffsets();

        size_t size = levels.size();
        offsets_to.push_back(offsets_to.back() + size);

        if (!size)
            return;

        if constexpr (returns_float)
        {
            auto & data_to = assert_cast<ColumnVector<FloatReturnType> &>(arr_to.getData()).getData();
            size_t old_size = data_to.size();
            data_to.resize(old_size + size);

            data.getManyFloat(levels.levels.data(), levels.permutation.data(), size, data_to.data() + old_size);
        }
        else
        {
            auto & data_to = static_cast<ColVecType &>(arr_to.getData()).getData();
            size_t old_size = data_to.size();
            data_to.resize(old_size + size);

            data.getMany(levels.levels.data(), levels.permutation.data(), size, data_to.data() + old_size);
        }
    }
};

/** Describes a function of the quantile family: the class that implements it, and the name and the kind of the result
  * that are passed to its constructor. The template arguments are the ones of `AggregateFunctionQuantile`, and also:
  * - `Name` - a structure with static member "name", containing the name of the aggregate function;
  * - `returns_many` - if true, the function accepts multiple parameters with quantile levels
  *   and returns an Array filled with many values of that quantiles.
  */
template <
    typename Value, typename Data, typename Name, typename SecondArgumentType, typename FloatReturnType, bool returns_many, bool has_accuracy_parameter>
struct AggregateFunctionQuantileCreator
{
    static AggregateFunctionPtr create(const DataTypes & argument_types, const Array & params)
    {
        return AggregateFunctionQuantile<Value, Data, SecondArgumentType, FloatReturnType, has_accuracy_parameter>::create(
            Name::name, returns_many, argument_types, params);
    }
};

struct NameQuantile { static constexpr auto name = "quantile"; };
struct NameQuantiles { static constexpr auto name = "quantiles"; };
struct NameQuantileDeterministic { static constexpr auto name = "quantileDeterministic"; };
struct NameQuantilesDeterministic { static constexpr auto name = "quantilesDeterministic"; };

struct NameQuantileExact { static constexpr auto name = "quantileExact"; };
struct NameQuantilesExact { static constexpr auto name = "quantilesExact"; };

struct NameQuantileExactLow { static constexpr auto name = "quantileExactLow"; };
struct NameQuantilesExactLow { static constexpr auto name = "quantilesExactLow"; };

struct NameQuantileExactHigh { static constexpr auto name = "quantileExactHigh"; };
struct NameQuantilesExactHigh { static constexpr auto name = "quantilesExactHigh"; };

struct NameQuantileExactExclusive { static constexpr auto name = "quantileExactExclusive"; };
struct NameQuantilesExactExclusive { static constexpr auto name = "quantilesExactExclusive"; };

struct NameQuantileExactInclusive { static constexpr auto name = "quantileExactInclusive"; };
struct NameQuantilesExactInclusive { static constexpr auto name = "quantilesExactInclusive"; };

struct NameQuantileExactWeighted { static constexpr auto name = "quantileExactWeighted"; };
struct NameQuantilesExactWeighted { static constexpr auto name = "quantilesExactWeighted"; };

struct NameQuantileExactWeightedInterpolated { static constexpr auto name = "quantileExactWeightedInterpolated"; };
struct NameQuantilesExactWeightedInterpolated { static constexpr auto name = "quantilesExactWeightedInterpolated"; };

struct NameQuantileInterpolatedWeighted { static constexpr auto name = "quantileInterpolatedWeighted"; };
struct NameQuantilesInterpolatedWeighted { static constexpr auto name = "quantilesInterpolatedWeighted"; };

struct NameQuantileTiming { static constexpr auto name = "quantileTiming"; };
struct NameQuantileTimingWeighted { static constexpr auto name = "quantileTimingWeighted"; };
struct NameQuantilesTiming { static constexpr auto name = "quantilesTiming"; };
struct NameQuantilesTimingWeighted { static constexpr auto name = "quantilesTimingWeighted"; };

struct NameQuantileTDigest { static constexpr auto name = "quantileTDigest"; };
struct NameQuantileTDigestWeighted { static constexpr auto name = "quantileTDigestWeighted"; };
struct NameQuantilesTDigest { static constexpr auto name = "quantilesTDigest"; };
struct NameQuantilesTDigestWeighted { static constexpr auto name = "quantilesTDigestWeighted"; };

struct NameQuantileBFloat16 { static constexpr auto name = "quantileBFloat16"; };
struct NameQuantilesBFloat16 { static constexpr auto name = "quantilesBFloat16"; };
struct NameQuantileBFloat16Weighted { static constexpr auto name = "quantileBFloat16Weighted"; };
struct NameQuantilesBFloat16Weighted { static constexpr auto name = "quantilesBFloat16Weighted"; };

struct NameQuantileGK { static constexpr auto name = "quantileGK"; };
struct NameQuantilesGK { static constexpr auto name = "quantilesGK"; };

struct NameQuantileDD { static constexpr auto name = "quantileDD"; };
struct NameQuantilesDD { static constexpr auto name = "quantilesDD"; };

struct NameQuantilePrometheusHistogram { static constexpr auto name = "quantilePrometheusHistogram"; };
struct NameQuantilesPrometheusHistogram { static constexpr auto name = "quantilesPrometheusHistogram"; };

}
