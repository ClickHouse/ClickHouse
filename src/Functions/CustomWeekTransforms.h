#pragma once

#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/DateTimeTransforms.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/extractTimeZoneFromFunctionArguments.h>
#include <IO/ReadBufferFromString.h>
#include <IO/parseDateTimeBestEffort.h>
#include <base/types.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}


template <typename FromType, typename ToType, typename Transform, bool is_extended_result = false>
struct WeekTransformer
{
    explicit WeekTransformer(Transform transform_)
        : transform(std::move(transform_))
    {}

    template <typename FromVectorType, typename ToVectorType, typename ModeSpec>
    void vector(
        const FromVectorType & vec_from, ToVectorType & vec_to, ModeSpec spec, const DateLUTImpl & time_zone, size_t input_rows_count) const
    {
        vec_to.resize(input_rows_count);

        /// The loop is compiled separately for weeks that start on Monday, the first day of most modes, so that the
        /// arithmetic on the day of the week folds away for it (see `daysSinceStartOfWeek`). The other first days, of
        /// the Sunday modes and from `week_functions_starting_day`, share a loop that reads the days from a table.
        if (spec.first_weekday == 1)
            vectorWithFirstWeekday<1>(vec_from, vec_to, spec, time_zone, input_rows_count);
        else
            vectorWithFirstWeekday<0>(vec_from, vec_to, spec, time_zone, input_rows_count);
    }

private:
    /// `constant_first_weekday` is the first day of `spec`, or 0 if it is not known at compile time. `NO_INLINE` keeps the
    /// two loops apart: once inlined into one function, the compiler merges them back into one with a variable first day.
    template <UInt8 constant_first_weekday, typename FromVectorType, typename ToVectorType, typename ModeSpec>
    NO_INLINE void vectorWithFirstWeekday(
        const FromVectorType & vec_from, ToVectorType & vec_to, ModeSpec spec, const DateLUTImpl & time_zone, size_t input_rows_count) const
    {
        using ValueType = typename ToVectorType::value_type;

        if constexpr (constant_first_weekday != 0)
            spec.first_weekday = constant_first_weekday;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if constexpr (is_extended_result)
                vec_to[i] = static_cast<ValueType>(transform.executeExtendedResult(vec_from[i], spec, time_zone));
            else
                vec_to[i] = static_cast<ValueType>(transform.execute(vec_from[i], spec, time_zone));
        }
    }

    const Transform transform;
};


template <typename FromDataType, typename ToDataType, bool is_extended_result = false>
struct CustomWeekTransformImpl
{
    /// `default_spec` is used when the `mode` argument is absent. It comes from the `week_functions_*` settings,
    /// see `IFunctionCustomWeek`. An explicit `mode` ignores them.
    template <typename ModeSpec, typename Transform>
    static ColumnPtr execute(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr &,
        size_t input_rows_count,
        ModeSpec default_spec,
        Transform transform = {})
    {
        const auto op = WeekTransformer<typename FromDataType::FieldType, typename ToDataType::FieldType, Transform, is_extended_result>{transform};

        ModeSpec spec = default_spec;
        if (arguments.size() > 1)
        {
            if (const auto * week_mode_column = checkAndGetColumnConst<ColumnUInt8>(arguments[1].column.get()))
                spec = ModeSpec::fromMode(week_mode_column->getValue<UInt8>());
        }

        const DateLUTImpl & time_zone = extractTimeZoneFromFunctionArguments(arguments, 2, 0);
        const ColumnPtr source_col = arguments[0].column;

        if constexpr (std::is_same_v<FromDataType, DataTypeString>)
        {
            static const DateLUTImpl & utc_time_zone = DateLUT::instance("UTC");
            const auto * sources = checkAndGetColumn<DataTypeString::ColumnType>(source_col.get());

            auto col_to = ToDataType::ColumnType::create();
            col_to->getData().resize(input_rows_count);

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                DateTime64 dt64;
                ReadBufferFromString buf(sources->getDataAt(i));
                parseDateTime64BestEffort(dt64, 0, buf, time_zone, utc_time_zone);
                col_to->getData()[i] = static_cast<ToDataType::FieldType>(transform.execute(dt64, spec, time_zone));
            }

            return col_to;
        }
        else if (const auto * sources = checkAndGetColumn<typename FromDataType::ColumnType>(source_col.get()))
        {
            auto col_to = ToDataType::ColumnType::create();
            op.vector(sources->getData(), col_to->getData(), spec, time_zone, input_rows_count);
            return col_to;
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of first argument of function {}",
                arguments[0].column->getName(), Transform::name);
        }
    }
};

}
