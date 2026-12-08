#include <Functions/FunctionBase58Conversion.h>
#include <Functions/FunctionBaseXXConversion.h>

#include <Functions/FunctionFactory.h>

namespace DB
{
namespace
{
struct NameTryBase58Decode
{
    static constexpr auto name = "tryBase58Decode";
};

using TryBase58DecodeImpl = BaseXXDecode<Base58DecodeTraits, NameTryBase58Decode, BaseXXDecodeErrorHandling::ReturnEmptyString>;
using FunctionTryBase58Decode = FunctionBaseXXConversion<TryBase58DecodeImpl>;
}

REGISTER_FUNCTION(TryBase58Decode)
{
    FunctionDocumentation::Description description = R"(
Like [`base58Decode`](#base58Decode), but returns an empty string in case of error.
)";
    FunctionDocumentation::Syntax syntax = "tryBase58Decode(encoded[, expected_size])";
    FunctionDocumentation::Arguments arguments = {
        {"encoded", "String column or constant. If the string is not valid Base58-encoded, returns an empty string in case of error.", {"String"}},
        {"expected_size", "Optional. Required decoded size in bytes: an input that decodes to any other size is rejected. `0` places no requirement.", {"UInt8, UInt16, UInt32, or UInt64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a string containing the decoded value of the argument.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        "SELECT tryBase58Decode('3dc8KtHrwM') AS res, tryBase58Decode('invalid') AS res_invalid;",
        R"(
┌─res─────┬─res_invalid─┐
│ Encoded │             │
└─────────┴─────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {22, 10};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTryBase58Decode>(documentation);
}

}
