#include "config.h"

#if USE_NLP

#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>

#include <libstemmer.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_nlp_functions;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/// Snowball keeps the length, the capacity and all offsets of a word as `int`, without overflow checks:
/// it takes the input length as `int`, adds a small constant to it when it allocates its buffer,
/// and a stemmer can make the word longer than the input (for example, the Serbian one transliterates
/// Cyrillic to Latin, which turns some two-byte letters into three bytes).
/// So a word has to be much shorter than `INT_MAX` bytes. This limit leaves a lot of headroom for the growth
/// and is far above the length of any real word.
constexpr size_t max_word_size = 64 * 1024 * 1024;

struct StemImpl
{
    static void vector(
        const ColumnString::Chars & data,
        const ColumnString::Offsets & offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        const String & language,
        size_t input_rows_count)
    {
        std::unique_ptr<sb_stemmer, void(*)(sb_stemmer*)> stemmer(
            sb_stemmer_new(language.c_str(), "UTF_8"),
            [](sb_stemmer * ptr){ sb_stemmer_delete(ptr); });

        if (!stemmer)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Language {} is not supported for function stem", language);

        /// The input size is only an initial estimate: a stemmer can lengthen a word (e.g. the Turkish one
        /// turns the 3-byte `uag` into a 5-byte word), so the loop grows `res_data` when the output overflows it.
        res_data.resize(data.size());
        res_offsets.assign(offsets);

        UInt64 data_size = 0;
        for (UInt64 i = 0; i < input_rows_count; ++i)
        {
            /// Note that accessing -1th element is valid for PaddedPODArray.
            size_t original_size = offsets[i] - offsets[i - 1];
            /// This also makes the conversion of the length to `int` below lossless.
            if (original_size > max_word_size)
                throw Exception(
                    ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "Too long word for function stem: {} bytes, the maximum is {} bytes",
                    original_size,
                    max_word_size);

            const sb_symbol * result = sb_stemmer_stem(stemmer.get(),
                reinterpret_cast<const uint8_t *>(data.data() + offsets[i - 1]),
                static_cast<int>(original_size));
            size_t new_size = sb_stemmer_length(stemmer.get());

            /// Stemming can lengthen the word, grow the output buffer.
            if (data_size + new_size > res_data.size())
                res_data.resize(data_size + new_size);

            memcpy(res_data.data() + data_size, result, new_size);

            data_size += new_size;
            res_offsets[i] = data_size;
        }
        res_data.resize(data_size);
    }
};


class FunctionStem : public IFunction
{
public:
    static constexpr auto name = "stem";

    static FunctionPtr create(ContextPtr context)
    {
        if (!context->getSettingsRef()[Setting::allow_experimental_nlp_functions])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "Natural language processing function '{}' is experimental. "
                            "Set `allow_experimental_nlp_functions` setting to enable it", name);

        return std::make_shared<FunctionStem>();
    }

    String getName() const override { return name; }

    size_t getNumberOfArguments() const override { return 2; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (!isString(arguments[0]))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}",
                arguments[0]->getName(), getName());
        if (!isString(arguments[1]))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}",
                arguments[1]->getName(), getName());
        return arguments[1];
    }

    bool useDefaultImplementationForConstants() const override { return true; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & langcolumn = arguments[0].column;
        const auto & strcolumn = arguments[1].column;

        const ColumnConst * lang_col = checkAndGetColumn<ColumnConst>(langcolumn.get());
        const ColumnString * words_col = checkAndGetColumn<ColumnString>(strcolumn.get());

        if (!lang_col)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}",
                arguments[0].column->getName(), getName());
        if (!words_col)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}",
                arguments[1].column->getName(), getName());

        String language = lang_col->getValue<String>();

        auto col_res = ColumnString::create();
        StemImpl::vector(words_col->getChars(), words_col->getOffsets(), col_res->getChars(), col_res->getOffsets(), language, input_rows_count);
        return col_res;
    }
};

}

REGISTER_FUNCTION(Stem)
{
    FunctionDocumentation::Description description = R"(
Performs stemming on a given word.
Words longer than 64 MiB cause an exception.
)";
    FunctionDocumentation::Syntax syntax = "stem(lang, word)";
    FunctionDocumentation::Arguments arguments = {
        {"lang", "Language which rules will be applied. Use the two letter ISO 639-1 code.", {"String"}},
        {"word", "Lowercase word that needs to be stemmed.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the stemmed form of the word", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "English stemming",
        R"(
SELECT arrayMap(x -> stem('en', x),
['I', 'think', 'it', 'is', 'a', 'blessing', 'in', 'disguise']) AS res
        )",
        R"(
['I','think','it','is','a','bless','in','disguis']
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 9};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::NLP;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionStem>(documentation);
}

}

#endif
