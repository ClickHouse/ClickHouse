#pragma once

#include <Columns/ColumnConst.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>
#include <Common/IntervalKind.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

namespace DB
{

/** Runs a KQL scalar function as a short, pre-built plan over already-resolved functions: each
  * step executes one function over earlier slots and appends its result as a new slot. Holding
  * the already-built functions keeps the per-block work down to executing them.
  *
  * An argument slot may carry a different type than the argument feeding it, as long as the
  * physical column matches: a KQL timespan is an `Interval` stored as a plain `Int64` column,
  * so retyping its slot as `Int64` turns interval arithmetic into the integer arithmetic the
  * delegated functions know.
  */
class FunctionKQLPlan final : public IFunctionBase
{
public:
    /// A slot is one intermediate value: an argument, a constant, or a step's result.
    struct Slot
    {
        DataTypePtr type;
        /// Set for constant slots only; the column materializes at execution time.
        std::optional<Field> constant;
    };

    struct Step
    {
        FunctionBasePtr function;
        VectorWithMemoryTracking<size_t> arguments;
        size_t result;
    };

    FunctionKQLPlan(String name_, VectorWithMemoryTracking<Slot> slots_, VectorWithMemoryTracking<Step> steps_, DataTypes argument_types_)
        : name(std::move(name_))
        , slots(std::move(slots_))
        , steps(std::move(steps_))
        , argument_types(std::move(argument_types_))
    {
    }

    String getName() const override { return name; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return slots[steps.back().result].type; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        return steps.front().function->isSuitableForShortCircuitArgumentsExecution(arguments);
    }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override { return std::make_unique<Executable>(name, slots, steps); }

private:
    class Executable final : public IExecutableFunction
    {
    public:
        Executable(String name_, VectorWithMemoryTracking<Slot> slots_, VectorWithMemoryTracking<Step> steps_)
            : name(std::move(name_))
            , slots(std::move(slots_))
            , steps(std::move(steps_))
        {
        }

        [[nodiscard]] String getName() const override { return name; }

    protected:
        /// The delegated functions were built over the original argument types, `Nullable` and
        /// all, and each handles its own nulls. Stripping `Nullable` here would hand them columns
        /// that no longer match what they were built for.
        [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

        [[nodiscard]] ColumnPtr
        executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
        {
            ColumnsWithTypeAndName columns(slots.size());
            for (size_t i = 0; i < slots.size(); ++i)
            {
                /// An argument column flows in under the slot's type, which may retype it.
                if (i < arguments.size())
                    columns[i] = ColumnWithTypeAndName{arguments[i].column, slots[i].type, arguments[i].name};
                else if (slots[i].constant)
                    columns[i]
                        = ColumnWithTypeAndName{slots[i].type->createColumnConst(input_rows_count, *slots[i].constant), slots[i].type, ""};
            }

            for (const auto & step : steps)
            {
                ColumnsWithTypeAndName step_arguments;
                for (size_t argument : step.arguments)
                    step_arguments.push_back(columns[argument]);
                const DataTypePtr & step_type = &step == &steps.back() ? result_type : slots[step.result].type;
                columns[step.result] = ColumnWithTypeAndName{
                    step.function->execute(step_arguments, step_type, input_rows_count, /*dry_run=*/false), step_type, ""};
            }

            return columns[steps.back().result].column;
        }

    private:
        String name;
        VectorWithMemoryTracking<Slot> slots;
        VectorWithMemoryTracking<Step> steps;
    };

    String name;
    VectorWithMemoryTracking<Slot> slots;
    VectorWithMemoryTracking<Step> steps;
    DataTypes argument_types;
};

/// Assembles a `FunctionKQLPlan`. The arguments become the first slots (retyped if asked),
/// `constant` and `step` append further ones, and the last step's result is the plan's result.
class KQLPlanBuilder
{
public:
    explicit KQLPlanBuilder(ContextPtr context_)
        : context(std::move(context_))
    {
    }

    /// An argument slot drops `LowCardinality`: the default implementation hands the plan an
    /// already-converted full column, with its null map intact.
    size_t argument(const DataTypePtr & type)
    {
        slots.push_back({recursiveRemoveLowCardinality(type), {}});
        return slots.size() - 1;
    }

    size_t constant(DataTypePtr type, Field value)
    {
        slots.push_back({std::move(type), std::move(value)});
        return slots.size() - 1;
    }

    size_t step(const String & function_name, VectorWithMemoryTracking<size_t> step_arguments)
    {
        ColumnsWithTypeAndName built_over;
        for (size_t argument : step_arguments)
        {
            const auto & slot = slots[argument];
            ColumnPtr column;
            /// A constant is visible at build time - some delegates require that (an interval
            /// unit, a `NULL` literal short-circuit) - and a synthetic `Nullable(Nothing)`
            /// intermediate needs a materialized column for the short circuit to fire.
            if (slot.constant)
                column = slot.type->createColumnConst(1, *slot.constant);
            else if (isNothing(removeNullable(slot.type)))
                column = slot.type->createColumnConstWithDefaultValue(1);
            built_over.push_back(ColumnWithTypeAndName{column, slot.type, ""});
        }
        auto function = FunctionFactory::instance().get(function_name, context)->build(built_over);
        slots.push_back({function->getResultType(), {}});
        steps.push_back({std::move(function), std::move(step_arguments), slots.size() - 1});
        return slots.size() - 1;
    }

    [[nodiscard]] const DataTypePtr & slotType(size_t slot) const { return slots[slot].type; }

    /// Whether a value of the given type is a datetime that `widenToDateTime64` accepts: a KQL
    /// datetime is a `DateTime64`, but a table queried with KQL may store its timestamps in the
    /// narrower `DateTime`, `Date` or `Date32` columns.
    static bool isNarrowDateTime(const DataTypePtr & type)
    {
        const DataTypePtr nested = removeNullable(type);
        return isDateOrDate32(nested) || isDateTime(nested);
    }

    /// Appends a step converting a `DateTime`, `Date` or `Date32` slot into `DateTime64(0)`,
    /// the type KQL datetimes are computed in. The conversion keeps the instant: a `DateTime`
    /// keeps its time zone, and a date becomes its midnight in the default time zone, as a
    /// `CAST` does. Widening the input, rather than the result, lets the computation produce
    /// datetimes the narrower types cannot hold, such as those before the Unix epoch.
    size_t widenToDateTime64(size_t slot)
    {
        const DataTypePtr & type = slots[slot].type;
        const DataTypePtr nested = removeNullable(type);
        DataTypePtr widened;
        if (isDateTime(nested))
            widened = std::make_shared<DataTypeDateTime64>(0, assert_cast<const DataTypeDateTime &>(*nested));
        else
            widened = std::make_shared<DataTypeDateTime64>(0);
        if (type->isNullable())
            widened = makeNullable(widened);
        const size_t target = constant(std::make_shared<DataTypeString>(), Field(widened->getName()));
        return step("CAST", {slot, target});
    }

    /// Appends a step converting an `Int64` slot counting ticks of a fixed-length interval kind
    /// into nanoseconds. The result is `Int128`: a timespan of a coarser kind can count more
    /// nanoseconds than `Int64` holds, and a wrapped product would flip the value's sign. Nanosecond
    /// ticks are widened too, so that arithmetic between them cannot wrap either.
    size_t toNanoseconds(size_t slot, const IntervalKind & kind)
    {
        if (kind.toAvgNanoseconds() == 1)
            return widenToInt128(slot);
        const size_t ticks = constant(std::make_shared<DataTypeInt128>(), Field(Int128(kind.toAvgNanoseconds())));
        return step("multiply", {slot, ticks});
    }

    /// Appends a step widening an `Int64` slot to `Int128`, so that arithmetic on timespan ticks of
    /// the same kind cannot wrap either.
    size_t widenToInt128(size_t slot)
    {
        if (WhichDataType(removeNullable(slots[slot].type)).isInt128())
            return slot;
        const String target = slots[slot].type->isNullable() ? "Nullable(Int128)" : "Int128";
        return step("CAST", {slot, constant(std::make_shared<DataTypeString>(), Field(target))});
    }

    /// Appends a step narrowing an integer slot back to the `Int64` an interval stores. A value
    /// that does not fit throws rather than wrapping around.
    size_t narrowToInt64(size_t slot)
    {
        if (WhichDataType(removeNullable(slots[slot].type)).isInt64())
            return slot;
        const String target = slots[slot].type->isNullable() ? "Nullable(Int64)" : "Int64";
        return step("accurateCast", {slot, constant(std::make_shared<DataTypeString>(), Field(target))});
    }

    FunctionBasePtr finish(String name, const ColumnsWithTypeAndName & arguments) &&
    {
        DataTypes argument_types;
        for (const auto & argument : arguments)
            argument_types.push_back(argument.type);
        return std::make_shared<FunctionKQLPlan>(std::move(name), std::move(slots), std::move(steps), std::move(argument_types));
    }

private:
    ContextPtr context;
    VectorWithMemoryTracking<FunctionKQLPlan::Slot> slots;
    VectorWithMemoryTracking<FunctionKQLPlan::Step> steps;
};

}
