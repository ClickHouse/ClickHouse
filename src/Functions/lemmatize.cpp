#include "config.h"

#if USE_NLP

#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/Lemmatizers.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_nlp_functions;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

struct LemmatizeImpl
{
    static void vector(
        const ColumnString::Chars & data,
        const ColumnString::Offsets & offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        const Lemmatizer & lemmatizer)
    {
        res_data.reserve(data.size());
        res_offsets.resize(offsets.size());

        size_t prev_offset = 0;
        for (size_t i = 0; i < offsets.size(); ++i)
        {
            std::string_view word(reinterpret_cast<const char *>(data.data() + prev_offset), offsets[i] - prev_offset);
            prev_offset = offsets[i];
            auto lemma = lemmatizer.lemmatize(word);

            res_data.insert(lemma.stem.begin(), lemma.stem.end());
            res_data.insert(lemma.suffix.begin(), lemma.suffix.end());
            res_offsets[i] = res_data.size();
        }
    }
};


class FunctionLemmatize final : public IFunction
{
public:
    static constexpr auto name = "lemmatize";
    static FunctionPtr create(ContextPtr context)
    {
        if (!context->getSettingsRef()[Setting::allow_experimental_nlp_functions])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "Natural language processing function '{}' is experimental. "
                            "Set `allow_experimental_nlp_functions` setting to enable it", name);

        return std::make_shared<FunctionLemmatize>(context->getLemmatizers());
    }

private:
    Lemmatizers & lemmatizers;

public:
    explicit FunctionLemmatize(Lemmatizers & lemmatizers_)
        : lemmatizers(lemmatizers_) {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    /// The lemmatizers are loaded from the files listed in the server configuration.
    [[nodiscard]] FunctionStability getStability(const ColumnsWithTypeAndName &) const override { return FunctionStability::DependsOnConfiguration; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(const String, String) -> String";
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t) const override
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
        auto lemmatizer = lemmatizers.getLemmatizer(language);

        auto col_res = ColumnString::create();
        LemmatizeImpl::vector(words_col->getChars(), words_col->getOffsets(), col_res->getChars(), col_res->getOffsets(), *lemmatizer);
        return col_res;
    }
};

}

REGISTER_FUNCTION(Lemmatize)
{
    FunctionDocumentation::Description description = R"(
<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Warning>
This function is experimental and may change in unpredictable backwards-incompatible ways in future releases.
Set `allow_experimental_nlp_functions = 1` to enable it.
</Warning>

Performs lemmatization on a given word.
The English model (`en`) is built in. It is the English LemmaGen model of [lemmagen3](https://github.com/vpodpecan/lemmagen3) by Vid Podpečan,
induced from the English lexicon of [MULTEXT-East free lexicons 4.0](http://hdl.handle.net/11356/1041) by Tomaž Erjavec et al. (Jožef Stefan Institute).
LemmaGen is described in: Matjaž Juršič, Igor Mozetič, Tomaž Erjavec, Nada Lavrač, "LemmaGen: Multilingual Lemmatisation with Induced Ripple-Down Rules", 2010.
The model and the lexicons are licensed under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).
Models for other languages can be obtained from [github](https://github.com/vpodpecan/lemmagen3/tree/master/src/lemmagen3/models)
and specified in the server configuration, which also overrides the built-in model:

```xml
<lemmatizers>
    <lemmatizer>
        <lang>fr</lang>
        <path>/etc/clickhouse-server/lem-fr.bin</path>
    </lemmatizer>
</lemmatizers>
```
)";
    FunctionDocumentation::Syntax syntax = "lemmatize(lang, word)";
    FunctionDocumentation::Arguments arguments = {
        {"lang", "Language which rules will be applied.", {"String"}},
        {"word", "Lowercase word that needs to be lemmatized.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the lemmatized form of the word", {"String"}};
    FunctionDocumentation::Examples examples = {
        {"English lemmatization", "SET allow_experimental_nlp_functions = 1;\nSELECT lemmatize('en', 'wolves')", "wolf"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 9};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::NLP;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionLemmatize>(documentation);
}

}

#endif
