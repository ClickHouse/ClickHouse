#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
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
    ColumnPtr arrayLengths(const IColumn::Offsets & offsets, size_t input_rows_count)
    {
        auto lengths = ColumnUInt64::create(input_rows_count);
        auto & lengths_data = lengths->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
            lengths_data[i] = offsets[i] - offsets[static_cast<ssize_t>(i) - 1];
        return ColumnNullable::create(std::move(lengths), ColumnUInt8::create(input_rows_count, UInt8(0)));
    }

    /// JSONArrayLength(json)
    class FunctionJSONArrayLength final : public IFunction
    {
    public:
        static constexpr auto name = "JSONArrayLength";
        static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionJSONArrayLength>(context); }

        explicit FunctionJSONArrayLength(ContextPtr context)
            : format_settings(getFormatSettings(context))
            , format_settings_hash(getFormatSettingsHash(context->getSettingsRef()))
        {
        }

        [[nodiscard]] String getName() const override { return name; }
        void updateHash(SipHash & hash) const override { hash.update(format_settings_hash); }

        [[nodiscard]] bool isVariadic() const override { return false; }
        [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

        [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
        [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

        [[nodiscard]] String getSignatureString() const override
        {
            return "(Any) -> Nullable(UInt64)";
        }

        [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
        {
            /// Only a `String` is JSON text. For another type, the type and the format settings decide whether the JSON form is an array.
            const auto & type = arguments[0].type;
            const auto & column = *arguments[0].column;
            if (isArray(type))
                return arrayLengths(assert_cast<const ColumnArray &>(column).getOffsets(), input_rows_count);

            if (isMap(type) && format_settings.json.write_map_as_array_of_tuples)
                return arrayLengths(assert_cast<const ColumnMap &>(column).getNestedColumn().getOffsets(), input_rows_count);

            std::optional<size_t> fixed_length;
            if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get());
                tuple && !(format_settings.json.write_named_tuples_as_objects && tuple->hasExplicitNames()))
                fixed_length = tuple->getElements().size();
            else if (const auto * qbit = typeid_cast<const DataTypeQBit *>(type.get()))
                fixed_length = qbit->getDimension();

            if (fixed_length)
                return ColumnNullable::create(ColumnUInt64::create(input_rows_count, *fixed_length), ColumnUInt8::create(input_rows_count, UInt8(0)));

            if (!isString(type))
                return ColumnNullable::create(ColumnUInt64::create(input_rows_count, UInt64(0)), ColumnUInt8::create(input_rows_count, UInt8(1)));

            const ColumnString * col = typeid_cast<const ColumnString *>(&column);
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

    private:
        const FormatSettings format_settings;
        const UInt64 format_settings_hash;
    };

}

REGISTER_FUNCTION(JSONArrayLength)
{
    /// JSONArrayLength documentation
    FunctionDocumentation::Description description = R"(
Returns the number of elements in the outermost JSON array.
The function returns `NULL` if input JSON string is invalid.
For an argument of another type, the result follows from the type and the format settings: the number of elements if its JSON form is an array, otherwise `NULL`.
So an `Array` returns its length, and a `JSON` value returns `NULL`.
    )";
    FunctionDocumentation::Syntax syntax = "JSONArrayLength(json)";
    FunctionDocumentation::Arguments arguments = {
        {"json", "JSON text as a `String`, or a value of any other type.", {"String", "Array", "JSON", "Dynamic", "Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the number of array elements if `json` is a valid JSON array, otherwise returns `NULL`. For a `Dynamic` argument, the result is a `Dynamic` holding this value.", {"Nullable(UInt64)", "Dynamic"}};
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
│               ᴺᵁᴸᴸ │ 2                    │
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
