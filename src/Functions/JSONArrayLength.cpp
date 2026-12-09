#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include "config.h"

#if USE_SIMDJSON
#    include <Common/JSONParsers/SimdJSONParser.h>
#elif USE_RAPIDJSON
#    include <Common/JSONParsers/RapidJSONParser.h>
#else
#    include <Common/JSONParsers/DummyJSONParser.h>
#endif


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{
    /// Only a `String` (JSON text) and an `Array` have a length; for `Dynamic` and `Variant` the type of each value decides.
    bool hasNoLength(const DataTypePtr & type)
    {
        auto nested = removeNullable(removeLowCardinality(type));
        return !isString(nested) && !isArray(nested) && !isDynamic(nested) && !isVariant(nested);
    }

    /// JSONArrayLength(json)
    class FunctionJSONArrayLength final : public IFunction
    {
    public:
        static constexpr auto name = "JSONArrayLength";
        static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionJSONArrayLength>(); }

        [[nodiscard]] String getName() const override { return name; }

        [[nodiscard]] bool isVariadic() const override { return false; }
        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

        [[nodiscard]] String getSignatureString() const override
        {
            return "(Any) -> Nullable(UInt64)";
        }

        [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
        {
            return std::make_shared<DataTypeUInt64>();
        }

        [[nodiscard]] ColumnPtr getConstantResultForNonConstArguments(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const override
        {
            if (isNothing(removeNullable(result_type)) || !hasNoLength(arguments[0].type))
                return nullptr;
            return result_type->createColumnConst(1, Null());
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            const ColumnPtr column = arguments[0].column;
            if (isArray(arguments[0].type))
            {
                const auto & offsets = assert_cast<const ColumnArray &>(*column).getOffsets();
                auto lengths = ColumnUInt64::create(input_rows_count);
                auto & lengths_data = lengths->getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                    lengths_data[i] = offsets[i] - offsets[static_cast<ssize_t>(i) - 1];
                return ColumnNullable::create(std::move(lengths), ColumnUInt8::create(input_rows_count, UInt8(0)));
            }

            if (!isString(arguments[0].type))
                return ColumnNullable::create(ColumnUInt64::create(input_rows_count, UInt64(0)), ColumnUInt8::create(input_rows_count, UInt8(1)));

            const ColumnString * col = typeid_cast<const ColumnString *>(column.get());
            if (!col)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "First argument of function {} must be string", getName());

            auto null_map = ColumnUInt8::create();
            auto data = ColumnUInt64::create();
            null_map->reserve(input_rows_count);
            data->reserve(input_rows_count);

#if USE_SIMDJSON
            SimdJSONParser parser;
            SimdJSONParser::Element element;
#elif USE_RAPIDJSON
            RapidJSONParser parser;
            RapidJSONParser::Element element;
#else
            DummyJSONParser parser;
            DummyJSONParser::Element element;
#endif

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto str_view = col->getDataAt(i);
                bool ok = parser.parse(std::move(str_view), element);
                if (!ok || !element.isArray())
                {
                    null_map->insertValue(1);
                    data->insertDefault();
                }
                else
                {
                    auto array = element.getArray();
                    null_map->insertValue(0);
                    data->insertValue(array.size());
                }
            }
            return ColumnNullable::create(std::move(data), std::move(null_map));
        }
    };

}

REGISTER_FUNCTION(JSONArrayLength)
{
    /// JSONArrayLength documentation
    FunctionDocumentation::Description description = R"(
Returns the number of elements in the outermost JSON array.
The function returns `NULL` if input JSON string is invalid.
Since version 26.12, an argument of another type is not parsed: an `Array` returns its number of elements, any other type, such as `JSON`, returns `NULL`, and in a `Dynamic` argument the type of each value decides.
    )";
    FunctionDocumentation::Syntax syntax = "JSONArrayLength(json)";
    FunctionDocumentation::Arguments arguments = {
        {"json", "JSON text as a `String`, or a value of any other type.", {"String", "Array", "JSON", "Dynamic", "Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the number of array elements if `json` is a valid JSON array string or an `Array`, otherwise returns `NULL`.", {"Nullable(UInt64)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT
    JSONArrayLength(''),
    JSONArrayLength('[1,2,3]');
        )",
        R"(
┌─JSONArrayLength('')─┬─JSONArrayLength('[1,2,3]')─┐
│                ᴺᵁᴸᴸ │                          3 │
└─────────────────────┴────────────────────────────┘
        )"
    },
    {
        "JSON value and its array subcolumn",
        R"(
WITH '{"a":{"b":"x"},"d":[1,2]}'::JSON AS j
SELECT
    JSONArrayLength(j),
    JSONArrayLength(j.d);
        )",
        R"(
┌─JSONArrayLength(j)─┬─JSONArrayLength(j.d)─┐
│               ᴺᵁᴸᴸ │                    2 │
└────────────────────┴──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {23, 2};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionJSONArrayLength>(documentation);

    /// For Spark compatibility.
    factory.registerAlias("JSON_ARRAY_LENGTH", "JSONArrayLength", FunctionFactory::Case::Insensitive);
}

}
