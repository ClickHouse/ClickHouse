#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionBinaryArithmetic.h>
#include <Core/Settings.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/IFunction.h>
#include <Functions/Kusto/KQLPlan.h>
#include <Interpreters/Context.h>
#include <Common/assert_cast.h>
#include <base/arithmeticOverflow.h>

#include <libdivide-config.h>
#include <libdivide.h>

#include <algorithm>
#include <optional>


namespace DB
{

namespace Setting
{
extern const SettingsBool decimal_check_overflow;
extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
extern const SettingsTimezone session_timezone;
}

namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{

/// Fixed-point datetime arithmetic is deliberately kept out of a `dateDiff` plan. A
/// `DateTime64` tick is an integer and can exceed the `Int64` nanosecond range; widening it
/// before subtracting also makes the calculation independent of the display time zone.
class FunctionKQLDateTimeBinAt final : public IFunction
{
public:
    static constexpr auto name = "kqlDateTimeBinAt";

    static constexpr FunctionResultSetting result_settings[] = {Setting::date_time_overflow_behavior};

    explicit FunctionKQLDateTimeBinAt(ContextPtr context_)
        : overflow_behavior(getDateTimeOverflowBehavior(context_))
    {
    }

    static FunctionPtr create(ContextPtr context_) { return std::make_shared<FunctionKQLDateTimeBinAt>(std::move(context_)); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const DataTypePtr value_type = removeNullable(arguments[0]);
        if ((!isDateTime64(value_type) && !isDateTime(value_type)) || !isInterval(removeNullable(arguments[1]))
            || !isDateTime64(removeNullable(arguments[2])))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} expects a datetime, a timespan and a datetime", getName());

        /// A `DateTime` is read as it is, as a datetime that counts whole seconds: the conversion of a
        /// column to `DateTime64` before the call would cost more than the rounding itself.
        if (const auto * datetime_type = typeid_cast<const DataTypeDateTime *>(value_type.get()))
            return makeNullable(make_intrusive<DataTypeDateTime64>(7, *datetime_type));

        /// KQL datetimes have 100 ns precision. Preserve a more precise physical input, but
        /// never truncate a valid bin merely because the source column uses a coarser carrier.
        const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*value_type);
        const UInt32 result_scale = std::max<UInt32>(datetime64_type.getScale(), 7);
        return makeNullable(make_intrusive<DataTypeDateTime64>(result_scale, datetime64_type));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t rows) const override
    {
        if (auto result = tryExecuteInTicks(arguments, result_type, rows))
            return result;

        struct Operand
        {
            ColumnPtr full;
            const IColumn * values = nullptr;
            std::optional<NullMapView> nulls;
        };
        std::array<Operand, 3> operands;
        for (size_t i = 0; i < operands.size(); ++i)
        {
            operands[i].full = arguments[i].column->convertToFullColumnIfConst();
            operands[i].values = operands[i].full.get();
            if (const auto * nullable = checkAndGetColumn<ColumnNullable>(operands[i].values))
            {
                operands[i].nulls = nullable->tryGetNullMapData();
                operands[i].values = &nullable->getNestedColumn();
            }
        }

        const auto & value_type = *removeNullable(arguments[0].type);
        const auto & fixed_type = *removeNullable(arguments[2].type);
        const auto kind = assert_cast<const DataTypeInterval &>(*removeNullable(arguments[1].type)).getKind();
        const auto & result_datetime_type = *removeNullable(result_type);
        auto nested = result_datetime_type.createColumn();
        auto nulls = ColumnUInt8::create();
        auto & null_map = nulls->getData();

        for (size_t row = 0; row < rows; ++row)
        {
            if ((operands[0].nulls && (*operands[0].nulls)[row]) || (operands[1].nulls && (*operands[1].nulls)[row])
                || (operands[2].nulls && (*operands[2].nulls)[row]))
            {
                nested->insertDefault();
                null_map.push_back(UInt8(1));
                continue;
            }

            const Int128 bin = Int128(assert_cast<const ColumnInt64 &>(*operands[1].values).getData()[row]) * kind.toAvgNanoseconds();
            if (bin <= 0)
            {
                nested->insertDefault();
                null_map.push_back(UInt8(1));
                continue;
            }

            const Int128 fixed = nanosecondsAt(*operands[2].values, fixed_type, row);
            insertNanoseconds(*nested, result_datetime_type, binAt(nanosecondsAt(*operands[0].values, value_type, row), bin, fixed));
            null_map.push_back(UInt8(0));
        }
        return ColumnNullable::create(std::move(nested), std::move(nulls));
    }

private:
    const FormatSettingsEnums::DateTimeOverflowBehavior overflow_behavior;

    /// The start of the bin of a value, all in nanoseconds: `fixed + floor((value - fixed) / bin) * bin`.
    static Int128 binAt(Int128 value, Int128 bin, Int128 fixed)
    {
        const Int128 span = value - fixed;
        Int128 quotient = span / bin;
        if (span % bin != 0 && span < 0)
            --quotient;
        return fixed + quotient * bin;
    }

    /// The least and the greatest number of ticks of a `DateTime64` with the scale.
    static std::pair<Int64, Int64> rangeOfTicks(UInt32 scale)
    {
        const Int64 scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(scale);
        const Int64 min = (MIN_DATETIME64_TIMESTAMP >= std::numeric_limits<Int64>::min() / scale_multiplier)
            ? MIN_DATETIME64_TIMESTAMP * scale_multiplier
            : std::numeric_limits<Int64>::min();
        const Int64 max = (MAX_DATETIME64_TIMESTAMP <= (std::numeric_limits<Int64>::max() - (scale_multiplier - 1)) / scale_multiplier)
            ? MAX_DATETIME64_TIMESTAMP * scale_multiplier + scale_multiplier - 1
            : std::numeric_limits<Int64>::max();
        return {min, max};
    }

    /** The usual case, `bin(Timestamp, 1m)`: the bin size and the fixed point are constants.
      * When both are whole numbers of ticks of the result, the bin of a value is calculated in 64-bit ticks
      * with one division by a loop invariant, instead of the division of 128-bit nanoseconds.
      * A row whose calculation does not fit into 64 bits or into the range of the result is calculated
      * in nanoseconds, like in the general case, so the result is the same.
      * Returns nullptr if the arguments are not of this form.
      */
    [[nodiscard]] ColumnPtr tryExecuteInTicks(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t rows) const
    {
        const auto * bin_const = checkAndGetColumnConst<ColumnInt64>(arguments[1].column.get());
        const auto * fixed_const = checkAndGetColumnConst<ColumnDecimal<DateTime64>>(arguments[2].column.get());
        if (!bin_const || !fixed_const)
            return nullptr;

        const IColumn * values = arguments[0].column.get();
        std::optional<NullMapView> value_nulls;
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(values))
        {
            value_nulls = nullable->tryGetNullMapData();
            values = &nullable->getNestedColumn();
        }
        /// The values are the ticks of a `DateTime64` or the seconds of a `DateTime`.
        const auto * datetime64_column = checkAndGetColumn<ColumnDecimal<DateTime64>>(values);
        const auto * datetime_column = checkAndGetColumn<ColumnUInt32>(values);
        if (!datetime64_column && !datetime_column)
            return nullptr;

        const auto & value_type = *removeNullable(arguments[0].type);
        const auto * value_datetime64_type = typeid_cast<const DataTypeDateTime64 *>(&value_type);
        const UInt32 value_scale = value_datetime64_type ? value_datetime64_type->getScale() : 0;
        const auto & fixed_type = *removeNullable(arguments[2].type);
        const auto & result_datetime_type = assert_cast<const DataTypeDateTime64 &>(*removeNullable(result_type));
        const auto kind = assert_cast<const DataTypeInterval &>(*removeNullable(arguments[1].type)).getKind();

        const UInt32 result_scale = result_datetime_type.getScale();
        if (result_scale > 9 || value_scale > result_scale)
            return nullptr;

        const Int128 nanoseconds_in_tick = DecimalUtils::scaleMultiplier<Int64>(9 - result_scale);
        const Int128 bin_nanoseconds = Int128(bin_const->getValue<Int64>()) * kind.toAvgNanoseconds();
        const Int128 fixed_nanoseconds = nanosecondsAt(fixed_const->getDataColumn(), fixed_type, 0);
        if (bin_nanoseconds <= 0 || bin_nanoseconds % nanoseconds_in_tick != 0 || fixed_nanoseconds % nanoseconds_in_tick != 0)
            return nullptr;

        const Int128 bin_ticks = bin_nanoseconds / nanoseconds_in_tick;
        const Int128 fixed_ticks = fixed_nanoseconds / nanoseconds_in_tick;
        if (bin_ticks > std::numeric_limits<Int64>::max() || fixed_ticks < std::numeric_limits<Int64>::min()
            || fixed_ticks > std::numeric_limits<Int64>::max())
            return nullptr;

        const TicksParams params{
            .bin = static_cast<Int64>(bin_ticks),
            .fixed = static_cast<Int64>(fixed_ticks),
            .value_multiplier = DecimalUtils::scaleMultiplier<Int64>(result_scale - value_scale),
            .range = rangeOfTicks(result_scale)};

        auto nested = result_datetime_type.createColumn();
        auto nulls = ColumnUInt8::create();

        const auto execute = [&](const auto & value_data)
        {
            auto & data = assert_cast<ColumnDecimal<DateTime64> &>(*nested).getData();
            auto & null_map = nulls->getData();

            if (binAllInTicks(value_data, params, data))
            {
                if (value_nulls)
                {
                    null_map.assign(value_nulls->begin(), value_nulls->end());
                    for (size_t row = 0; row < rows; ++row)
                        data[row] = null_map[row] ? DateTime64(0) : data[row];
                }
                else
                    null_map.resize_fill(rows, UInt8(0));
                return;
            }

            data.reserve(rows);
            null_map.reserve(rows);
            for (size_t row = 0; row < rows; ++row)
            {
                if (value_nulls && (*value_nulls)[row])
                {
                    data.push_back(DateTime64(0));
                    null_map.push_back(UInt8(1));
                    continue;
                }

                Int64 result = 0;
                if (tryBinInTicks(ticksOf(value_data[row]), params, result))
                    data.push_back(DateTime64(result));
                else
                    insertNanoseconds(*nested, result_datetime_type, binAt(nanosecondsAt(*values, value_type, row), bin_nanoseconds, fixed_nanoseconds));
                null_map.push_back(UInt8(0));
            }
        };

        if (datetime64_column)
            execute(datetime64_column->getData());
        else
            execute(datetime_column->getData());

        return ColumnNullable::create(std::move(nested), std::move(nulls));
    }

    /// The constants of the calculation in the ticks of the result.
    struct TicksParams
    {
        Int64 bin = 1;
        Int64 fixed = 0;
        /// The number of ticks of the result in a tick of the value.
        Int64 value_multiplier = 1;
        /// The least and the greatest number of ticks of the result.
        std::pair<Int64, Int64> range;
    };

    static Int64 ticksOf(DateTime64 value) { return value.value; }
    static Int64 ticksOf(UInt32 value) { return value; }

    /// The start of the bin of a value. Returns false if the calculation does not fit into 64 bits
    /// or into the range of the result.
    static bool tryBinInTicks(Int64 source, const TicksParams & params, Int64 & result)
    {
        Int64 value = 0;
        Int64 span = 0;
        if (common::mulOverflow(source, params.value_multiplier, value) || common::subOverflow(value, params.fixed, span))
            return false;

        /// The remainder has the sign of the span: the division is rounded down, not towards zero.
        const Int64 remainder = span % params.bin;
        Int64 floored = span - remainder;
        return (remainder >= 0 || !common::subOverflow(floored, params.bin, floored))
            && !common::addOverflow(params.fixed, floored, result)
            && result >= params.range.first && result <= params.range.second;
    }

    /** The bins of all the values of a block, when the calculation fits for every one of them.
      * Every step of the calculation is non-decreasing in the value, so it is enough that the least and the
      * greatest value of the block fit: then the loop has no checks, and the division is by an invariant.
      * Returns false, and leaves `data` as it is, if one of the two does not fit.
      */
    template <typename Values>
    static bool binAllInTicks(const Values & value_data, const TicksParams & params, PaddedPODArray<DateTime64> & data)
    {
        const size_t rows = value_data.size();
        if (rows == 0)
            return true;

        Int64 least = ticksOf(value_data[0]);
        Int64 greatest = least;
        for (size_t row = 1; row < rows; ++row)
        {
            const Int64 value = ticksOf(value_data[row]);
            least = std::min(least, value);
            greatest = std::max(greatest, value);
        }

        Int64 unused = 0;
        if (!tryBinInTicks(least, params, unused) || !tryBinInTicks(greatest, params, unused))
            return false;

        const Int64 bin = params.bin;
        const Int64 fixed = params.fixed;
        const Int64 value_multiplier = params.value_multiplier;
        const libdivide::divider<Int64> divider(bin);

        data.resize(rows);
        for (size_t row = 0; row < rows; ++row)
        {
            const Int64 span = ticksOf(value_data[row]) * value_multiplier - fixed;
            /// The division is rounded towards zero: a negative span with a remainder goes one bin down.
            Int64 floored = (span / divider) * bin;
            floored -= floored > span ? bin : 0;
            data[row] = DateTime64(fixed + floored);
        }
        return true;
    }

    static Int128 nanosecondsAt(const IColumn & column, const IDataType & type, size_t row)
    {
        if (const auto * datetime64 = typeid_cast<const DataTypeDateTime64 *>(&type))
        {
            Int128 value = assert_cast<const ColumnDecimal<DateTime64> &>(column).getData()[row].value;
            for (UInt32 scale = datetime64->getScale(); scale < 9; ++scale)
                value *= 10;
            for (UInt32 scale = 9; scale < datetime64->getScale(); ++scale)
                value /= 10;
            return value;
        }
        return Int128(assert_cast<const ColumnUInt32 &>(column).getData()[row]) * 1'000'000'000;
    }

    void insertNanoseconds(IColumn & column, const IDataType & type, Int128 value) const
    {
        if (const auto * datetime64 = typeid_cast<const DataTypeDateTime64 *>(&type))
        {
            for (UInt32 scale = datetime64->getScale(); scale < 9; ++scale)
                value /= 10;
            for (UInt32 scale = 9; scale < datetime64->getScale(); ++scale)
                value *= 10;
            const auto [min, max] = rangeOfTicks(datetime64->getScale());

            if (value < min || value > max)
            {
                if (overflow_behavior == FormatSettingsEnums::DateTimeOverflowBehavior::Throw)
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "The result of {} is out of bounds of type DateTime64({})",
                        getName(),
                        datetime64->getScale());
                if (overflow_behavior == FormatSettingsEnums::DateTimeOverflowBehavior::Saturate)
                    value = std::clamp<Int128>(value, min, max);
            }

            assert_cast<ColumnDecimal<DateTime64> &>(column).getData().push_back(DateTime64(static_cast<Int64>(value)));
            return;
        }
        assert_cast<ColumnUInt32 &>(column).getData().push_back(UInt32(value / 1'000'000'000));
    }
};

/** `kqlBinAt(value, binSize, fixedPoint)` - Kusto's `bin_at()`, rounding a value down to a
  * multiple of `binSize` counted from `fixedPoint` rather than from zero.
  *
  * Every form computes `fixedPoint + bin(value - fixedPoint, binSize)`: numbers directly,
  * timespans over their integer ticks, and datetimes over the nanosecond span between the
  * fixed point and the value - Kusto lets the bins align before *or after* the fixed point,
  * which rules out `toStartOfInterval`, whose origin must not be past the value. Only the
  * argument types say which applies, so the decision is made here, during analysis, like
  * `kqlBin` does.
  */
class FunctionKQLBinAtOverloadResolver final : public IFunctionOverloadResolver, WithContext
{
public:
    static constexpr auto name = "kqlBinAt";

    explicit FunctionKQLBinAtOverloadResolver(ContextPtr context_) : WithContext(context_) { }

    static FunctionOverloadResolverPtr create(ContextPtr context_)
    {
        return std::make_unique<FunctionKQLBinAtOverloadResolver>(std::move(context_));
    }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 3; }
    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &) const override
    {
        return delegate(arguments);
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return delegate(arguments)->getResultType();
    }

private:
    /// A function over the given arguments that never reads them and returns a constant NULL.
    /// The argument types the analyzer sees stay the real ones.
    FunctionBasePtr buildNullResult(const ColumnsWithTypeAndName & arguments) const
    {
        KQLPlanBuilder plan(getContext());
        for (const auto & argument : arguments)
            plan.argument(argument.type);
        const size_t null_literal = plan.constant(makeNullable(make_intrusive<DataTypeNothing>()), Field());
        plan.step("identity", {null_literal});
        return std::move(plan).finish(name, arguments);
    }

    /// `LowCardinality(Nullable(T))` reports itself as not nullable, so strip the wrapper first.
    static DataTypePtr retypedAsTicks(const DataTypePtr & original)
    {
        const DataTypePtr ticks = make_intrusive<DataTypeInt64>();
        return removeLowCardinality(original)->isNullable() ? makeNullable(ticks) : ticks;
    }

    FunctionBasePtr delegate(const ColumnsWithTypeAndName & arguments) const
    {
        if (arguments.size() != 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires exactly 3 arguments", getName());

        const DataTypePtr value_type = removeLowCardinalityAndNullable(arguments[0].type);
        const DataTypePtr bin_type = removeLowCardinalityAndNullable(arguments[1].type);
        const DataTypePtr fixed_type = removeLowCardinalityAndNullable(arguments[2].type);

        /// A NULL literal argument makes the whole result a NULL literal; the numeric chain
        /// below short-circuits it, so it must get the query regardless of the other types.
        const bool value_is_null_literal = isNothing(value_type) || isNothing(bin_type) || isNothing(fixed_type);

        /// KQL datetime values are `DateTime64`. The other ClickHouse date carriers cannot
        /// faithfully represent the full KQL result range: in particular, `DateTime` is an
        /// unsigned epoch-second type, while a valid `bin_at` result may precede 1970. A table
        /// column may still have such a type, so it is widened to `DateTime64` first.
        const auto is_datetime = [](const DataTypePtr & type) { return isDateTime64(type) || KQLPlanBuilder::isNarrowDateTime(type); };
        if (!value_is_null_literal && is_datetime(value_type))
        {
            if (!isInterval(bin_type))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} rounds a datetime by a timespan, but the second argument has type {}",
                    getName(),
                    arguments[1].type->getName());
            if (!is_datetime(fixed_type))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} rounds a datetime from a datetime fixed point, but the third argument has type {}",
                    getName(),
                    arguments[2].type->getName());

            const IntervalKind bin_kind = assert_cast<const DataTypeInterval &>(*bin_type).getKind();

            /// A calendar-length bin (a month has no fixed number of nanoseconds) cannot take
            /// the span formula; `toStartOfInterval` handles it, with its restriction that the
            /// fixed point not be past the value. The KQL dialect itself never produces such a
            /// bin - a timespan is always fixed-length. Kusto returns null for a negative bin
            /// size; `toStartOfInterval` would throw, and it only takes a constant interval,
            /// so the sign is known here.
            if (!bin_kind.isFixedLength())
            {
                if (arguments[1].column && isColumnConst(*arguments[1].column))
                {
                    const Field interval = assert_cast<const ColumnConst &>(*arguments[1].column).getField();
                    if (!interval.isNull() && interval.safeGet<Int64>() < 0)
                        return buildNullResult(arguments);
                }
                return FunctionFactory::instance().get("toStartOfInterval", getContext())->build(arguments);
            }

            if (!KQLPlanBuilder::isNarrowDateTime(value_type) && !KQLPlanBuilder::isNarrowDateTime(fixed_type))
                return FunctionFactory::instance().get(FunctionKQLDateTimeBinAt::name, getContext())->build(arguments);

            KQLPlanBuilder plan(getContext());
            size_t value_slot = plan.argument(arguments[0].type);
            const size_t bin_slot = plan.argument(arguments[1].type);
            size_t fixed_slot = plan.argument(arguments[2].type);
            if (KQLPlanBuilder::isNarrowDateTime(value_type))
                value_slot = plan.widenToDateTime64(value_slot);
            if (KQLPlanBuilder::isNarrowDateTime(fixed_type))
                fixed_slot = plan.widenToDateTime64(fixed_slot);
            plan.step(FunctionKQLDateTimeBinAt::name, {value_slot, bin_slot, fixed_slot});
            return std::move(plan).finish(name, arguments);
        }

        if (!value_is_null_literal && isInterval(value_type))
        {
            if (!isInterval(bin_type) || !isInterval(fixed_type))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Function {} rounds a timespan by a timespan from a timespan fixed point, got {}, {} and {}",
                    getName(),
                    arguments[0].type->getName(),
                    arguments[1].type->getName(),
                    arguments[2].type->getName());

            const IntervalKind value_kind = assert_cast<const DataTypeInterval &>(*value_type).getKind();
            const IntervalKind bin_kind = assert_cast<const DataTypeInterval &>(*bin_type).getKind();
            const IntervalKind fixed_kind = assert_cast<const DataTypeInterval &>(*fixed_type).getKind();

            /// Integer arithmetic over the intervals' ticks, like `kqlBin`: equal kinds count
            /// in their own unit; unequal fixed-length kinds are normalized to nanoseconds.
            KQLPlanBuilder plan(getContext());
            size_t value_slot = plan.argument(retypedAsTicks(arguments[0].type));
            size_t bin_slot = plan.argument(retypedAsTicks(arguments[1].type));
            size_t fixed_slot = plan.argument(retypedAsTicks(arguments[2].type));

            IntervalKind result_kind = value_kind;
            if (value_kind != bin_kind || value_kind != fixed_kind)
            {
                if (!value_kind.isFixedLength() || !bin_kind.isFixedLength() || !fixed_kind.isFixedLength())
                    throw Exception(
                        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function {} cannot round {} by {} from {}: the kinds differ and not all have a fixed length",
                        getName(),
                        arguments[0].type->getName(),
                        arguments[1].type->getName(),
                        arguments[2].type->getName());
                const auto in_nanoseconds = [&](size_t slot, const IntervalKind & kind)
                {
                    if (kind.toAvgNanoseconds() == 1)
                        return slot;
                    const size_t ticks = plan.constant(make_intrusive<DataTypeInt64>(), Field(kind.toAvgNanoseconds()));
                    return plan.step("multiply", {slot, ticks});
                };
                value_slot = in_nanoseconds(value_slot, value_kind);
                bin_slot = in_nanoseconds(bin_slot, bin_kind);
                fixed_slot = in_nanoseconds(fixed_slot, fixed_kind);
                result_kind = IntervalKind::Kind::Nanosecond;
            }

            const size_t difference = plan.step("minus", {value_slot, fixed_slot});
            const size_t rounded = plan.step("kqlBin", {difference, bin_slot});
            const size_t sum = plan.step("plus", {fixed_slot, rounded});
            plan.step(result_kind.toNameOfFunctionToIntervalDataType(), {sum});
            return std::move(plan).finish(name, arguments);
        }

        if (!value_is_null_literal && (!isNumber(value_type) || !isNumber(bin_type) || !isNumber(fixed_type)))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Function {} expects a number rounded by a number from a number, a timespan rounded by a timespan "
                "from a timespan, or a datetime rounded by a timespan from a datetime, got {}, {} and {}",
                getName(),
                arguments[0].type->getName(),
                arguments[1].type->getName(),
                arguments[2].type->getName());

        /// `fixedPoint + bin(value - fixedPoint, binSize)`. Each delegated function keeps its
        /// own null handling, and a NULL literal argument short-circuits through the chain.
        KQLPlanBuilder plan(getContext());
        const size_t value_slot = plan.argument(arguments[0].type);
        const size_t bin_slot = plan.argument(arguments[1].type);
        const size_t fixed_slot = plan.argument(arguments[2].type);

        const size_t difference = plan.step("minus", {value_slot, fixed_slot});
        const size_t rounded = plan.step("kqlBin", {difference, bin_slot});
        plan.step("plus", {fixed_slot, rounded});
        return std::move(plan).finish(name, arguments);
    }
};

}

REGISTER_FUNCTION(KQLBinAt)
{
    FunctionDocumentation bin_at_documentation{
        .description = R"(
Rounds a value down to a multiple of `binSize` counted from `fixedPoint`, as the Kusto Query
Language's `bin_at()` does. The bins may align before or after the fixed point.

The rule depends on the argument types: a number is rounded arithmetically, a timespan (which
is an `Interval`) is rounded by a timespan from a timespan, and a datetime is rounded by a
timespan counted from a datetime fixed point. A KQL datetime is a `DateTime64`; a value or a
fixed point of the narrower `DateTime`, `Date` or `Date32` types is converted to `DateTime64`
first, because they cannot represent every bin a KQL datetime can produce.

This function backs `bin_at()` when `dialect = 'kusto'`. It is not meant to be called directly
from SQL.
)",
        .syntax = "kqlBinAt(value, binSize, fixedPoint)",
        .arguments
        = {{"value", "A number, a timespan, or a datetime (a `DateTime64`, `DateTime`, `Date` or `Date32`)."},
           {"binSize", "The bin size."},
           {"fixedPoint", "The point the bins are counted from."}},
        .returned_value = {"`value` rounded down to the nearest multiple of `binSize` counted from `fixedPoint`."},
        .examples
        = {{"number", "SELECT kqlBinAt(6.5, 2.5, -0.5)", "4.5"},
           {"datetime",
            "SELECT kqlBinAt(toDateTime64('2026-08-01 12:34:56', 7, 'UTC'), toIntervalHour(1), toDateTime64('2026-08-01 00:30:00', 7, 'UTC'))",
            "2026-08-01 12:30:00.0000000"}},
        .introduced_in = {26, 8},
        .category = FunctionDocumentation::Category::Arithmetic,
    };

    factory.registerFunction<FunctionKQLDateTimeBinAt>(FunctionDocumentation{
        .description = "Rounds a datetime down to a timespan multiple counted from a datetime fixed point.",
        .syntax = "kqlDateTimeBinAt(value, binSize, fixedPoint)",
        .arguments = {{"value", "The datetime to round: a `DateTime64` or a `DateTime`."}, {"binSize", "The timespan bin size."}, {"fixedPoint", "The datetime fixed point."}},
        .returned_value = {"The rounded datetime."},
        .introduced_in = {26, 8},
        .category = FunctionDocumentation::Category::Arithmetic,
    });

    /// `session_timezone`: a `Date` becomes a `DateTime64` at the midnight of the session.
    constexpr FunctionResultSetting bin_at_result_settings[]
        = {Setting::date_time_overflow_behavior, Setting::decimal_check_overflow, Setting::session_timezone};

    factory.registerFunction(
        FunctionKQLBinAtOverloadResolver::name,
        [](ContextPtr context) { return FunctionKQLBinAtOverloadResolver::create(std::move(context)); },
        bin_at_documentation,
        FunctionFactory::Case::Sensitive,
        bin_at_result_settings);
}

}
