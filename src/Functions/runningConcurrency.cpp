#include <Columns/ColumnVector.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Common/SetWithMemoryTracking.h>
#include <IO/WriteBufferFromString.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <base/defines.h>
#include <set>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int ILLEGAL_COLUMN;
        extern const int ILLEGAL_TYPE_OF_ARGUMENT;
        extern const int INCORRECT_DATA;
    }

    class ExecutableFunctionRunningConcurrency final : public IExecutableFunction
    {
    public:
        [[nodiscard]] String getName() const override
        {
            return "runningConcurrency";
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            return executeForType(arguments, input_rows_count);
        }

        [[nodiscard]] bool useDefaultImplementationForConstants() const override
        {
            return true;
        }

        [[nodiscard]] bool isDeterministicInScopeOfQuery() const override
        {
            return false;
        }

    private:
        template <typename ArgDataType>
        [[nodiscard]] ColumnPtr executeTyped(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
        {
            using ColVecArg = typename ArgDataType::ColumnType;
            const ColVecArg * col_begin = checkAndGetColumn<ColVecArg>(arguments[0].column.get());
            const ColVecArg * col_end   = checkAndGetColumn<ColVecArg>(arguments[1].column.get());
            if (!col_begin || !col_end)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Constant columns are not supported at the moment");
            const typename ColVecArg::Container & vec_begin = col_begin->getData();
            const typename ColVecArg::Container & vec_end   = col_end->getData();

            using ColVecConc = ColumnVector<UInt32>;
            typename ColVecConc::MutablePtr col_concurrency = ColVecConc::create(input_rows_count);
            typename ColVecConc::Container & vec_concurrency = col_concurrency->getData();

            MultiSetWithMemoryTracking<typename ArgDataType::FieldType> ongoing_until;
            auto begin_serializaion = arguments[0].type->getDefaultSerialization();
            auto end_serialization = arguments[1].type->getDefaultSerialization();
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const auto begin = vec_begin[i];
                const auto end   = vec_end[i];

                if (unlikely(begin > end))
                {
                    const FormatSettings default_format{};
                    WriteBufferFromOwnString buf_begin;
                    WriteBufferFromOwnString buf_end;
                    begin_serializaion->serializeTextQuoted(*(arguments[0].column), i, buf_begin, default_format);
                    end_serialization->serializeTextQuoted(*(arguments[1].column), i, buf_end, default_format);
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Incorrect order of events: {} > {}", buf_begin.str(), buf_end.str());
                }

                ongoing_until.insert(end);

                // Erase all the elements from "ongoing_until" which
                // are less than or equal to "begin", i.e. durations
                // that have already ended. We consider "begin" to be
                // inclusive, and "end" to be exclusive.
                ongoing_until.erase(
                    ongoing_until.begin(), ongoing_until.upper_bound(begin));

                vec_concurrency[i] = static_cast<UInt32>(ongoing_until.size());
            }

            return col_concurrency;
        }

        [[nodiscard]] ColumnPtr executeForType(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
        {
            WhichDataType which(arguments[0].type);
            if (which.isDate())
                return executeTyped<DataTypeDate>(arguments, input_rows_count);
            if (which.isDateTime())
                return executeTyped<DataTypeDateTime>(arguments, input_rows_count);
            if (which.isDateTime64())
                return executeTyped<DataTypeDateTime64>(arguments, input_rows_count);
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Arguments for function runningConcurrency must be Date, DateTime, or DateTime64.");
        }
    };

    class FunctionBaseRunningConcurrency final : public IFunctionBase
    {
    public:
        explicit FunctionBaseRunningConcurrency(DataTypes argument_types_, DataTypePtr return_type_)
            : argument_types(std::move(argument_types_))
            , return_type(std::move(return_type_)) {}

        String getName() const override
        {
            return "runningConcurrency";
        }

        const DataTypes & getArgumentTypes() const override
        {
            return argument_types;
        }

        const DataTypePtr & getResultType() const override
        {
            return return_type;
        }

        ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
        {
            return std::make_unique<ExecutableFunctionRunningConcurrency>();
        }

        bool isStateful() const override
        {
            return true;
        }

        /// The result for a row depends on the rows processed before it, so it is not
        /// predictable from a single evaluation, even within one query.
        bool isDeterministic() const override
        {
            return false;
        }

        bool isDeterministicInScopeOfQuery() const override
        {
            return false;
        }

        bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    private:
        DataTypes argument_types;
        DataTypePtr return_type;
    };

    class RunningConcurrencyOverloadResolver final : public IFunctionOverloadResolver
    {
    public:
        static constexpr auto name = "runningConcurrency";

        static FunctionOverloadResolverPtr create(ContextPtr)
        {
            return std::make_unique<RunningConcurrencyOverloadResolver>();
        }

        String getName() const override
        {
            return name;
        }

        FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
        {
            /// `getReturnTypeImpl` is called on `LowCardinality`-stripped types, so strip them here too:
            /// otherwise the checks below reject a `LowCardinality(DateTime)` pair the function handles.
            const auto begin_type = recursiveRemoveLowCardinality(arguments[0].type);
            const auto end_type = recursiveRemoveLowCardinality(arguments[1].type);

            // The type of the second argument must match with that of the first one.
            if (unlikely(!end_type->equals(*begin_type)))
            {
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} must be called with two arguments having the same type.", getName());
            }

            // Validate the argument type early so that unsupported types
            // (e.g. NULL literals) are rejected before execution.
            WhichDataType which(begin_type);
            if (!which.isDate() && !which.isDateTime() && !which.isDateTime64())
            {
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Arguments for function {} must be Date, DateTime, or DateTime64.", getName());
            }

            DataTypes argument_types = { arguments[0].type, arguments[1].type };
            return std::make_unique<FunctionBaseRunningConcurrency>(argument_types, return_type);
        }

        String getSignatureString() const override
        {
            return "(DateOrDateTime, DateOrDateTime) -> UInt32";
        }

        size_t getNumberOfArguments() const override
        {
            return 2;
        }

        bool isInjective(const ColumnsWithTypeAndName &) const override
        {
            return false;
        }

        bool isStateful() const override
        {
            return true;
        }

        bool isDeterministic() const override
        {
            return false;
        }

        bool isDeterministicInScopeOfQuery() const override
        {
            return false;
        }

        bool useDefaultImplementationForNulls() const override
        {
            return false;
        }
    };

    REGISTER_FUNCTION(RunningConcurrency)
    {
        FunctionDocumentation::Description description = R"(
Calculates the number of concurrent events.
Each event has a start time and an end time.
The start time is included in the event, while the end time is excluded.
Columns with a start time and an end time must be of the same data type.
The function calculates the total number of active (concurrent) events for each event start time.

<Tip title="Requirements">
Events must be ordered by the start time in ascending order.
If this requirement is violated the function raises an exception.
Every data block is processed separately.
If events from different data blocks overlap then they can not be processed correctly.
</Tip>

<Warning title="Deprecated">
It is advised to use [window functions](/reference/functions/window-functions/index) instead.
</Warning>
)";
        FunctionDocumentation::Syntax syntax = "runningConcurrency(start, end)";
        FunctionDocumentation::Arguments arguments = {
            {"start", "A column with the start time of events.", {"Date", "DateTime", "DateTime64"}},
            {"end", "A column with the end time of events.", {"Date", "DateTime", "DateTime64"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the number of concurrent events at each event start time.", {"UInt32"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
CREATE TABLE example_table (start Date, end Date) ENGINE = Memory;
INSERT INTO example_table VALUES ('2025-03-03', '2025-03-11'), ('2025-03-06', '2025-03-08'), ('2025-03-07', '2025-03-09'), ('2025-03-11', '2025-03-12');

SELECT start, runningConcurrency(start, end) FROM example_table;
            )",
            R"(
┌──────start─┬─runningConcurrency(start, end)─┐
│ 2025-03-03 │                              1 │
│ 2025-03-06 │                              2 │
│ 2025-03-07 │                              3 │
│ 2025-03-11 │                              1 │
└────────────┴────────────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {21, 3};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<RunningConcurrencyOverloadResolver>(documentation);
    }
}
