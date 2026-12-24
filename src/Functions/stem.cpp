#include "config.h"

#if USE_LIBSTEMMER

#include <algorithm>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>
#include <type_traits>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Common/BitHelpers.h>
#include <Common/PODArray.h>
#include <Common/StringUtils.h>
#include <Interpreters/Context.h>

#include <base/StringViewHash.h>
#include <base/memcmpSmall.h>

#include <libstemmer.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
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

/// Bounds the table of repeated words in `Stemmer::stemColumn` to 256 KiB, so that it stays in the L2 cache.
constexpr size_t max_word_slots = 32768;

/// The last row with a given hash of the word. The full hash avoids reading the previous word on most of the collisions.
struct WordSlot
{
    UInt32 row_plus_one = 0; /// Zero means empty.
    UInt32 hash = 0;
};

/// RAII wrapper around sb_stemmer. Constructed from a language code; throws
/// ILLEGAL_TYPE_OF_ARGUMENT in the constructor if the language is unsupported.
class Stemmer
{
public:
    explicit Stemmer(const String & language)
        : handle(sb_stemmer_new(language.c_str(), "UTF_8"))
    {
        if (!handle)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Language '{}' is not supported for function stem",
                language);
    }

    ~Stemmer() { sb_stemmer_delete(handle); }

    Stemmer(const Stemmer &) = delete;
    Stemmer & operator=(const Stemmer &) = delete;

    /// Stem a single word given as a byte range. Returns a string_view over the
    /// stemmer's internal buffer (valid until the next call to stem).
    /// Throws TOO_LARGE_STRING_SIZE if the input is longer than max_word_size,
    /// BAD_ARGUMENTS if the input contains whitespace, or
    /// CANNOT_ALLOCATE_MEMORY if the stemmer runs out of memory.
    /// Note: the input must be lowercase; passing uppercase characters produces undefined results.
    std::string_view stem(std::string_view word)
    {
        /// This also makes the conversion of the length to `int` below lossless.
        if (word.size() > max_word_size)
            throw Exception(
                ErrorCodes::TOO_LARGE_STRING_SIZE,
                "Too long word for function stem: {} bytes, the maximum is {} bytes",
                word.size(),
                max_word_size);

        if (std::any_of(word.begin(), word.end(), isWhitespaceASCII))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Function stem requires each input to be a single word without whitespace, "
                "but got: '{}'",
                String(word));

        const sb_symbol * result = sb_stemmer_stem(
            handle,
            reinterpret_cast<const sb_symbol *>(word.data()),
            static_cast<int>(word.size()));

        if (unlikely(!result))
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Function stem failed to allocate memory");

        return {reinterpret_cast<const char *>(result), static_cast<size_t>(sb_stemmer_length(handle))};
    }

    /// Stem all rows of a String or FixedString column into a new ColumnString.
    /// Rows where null_map[i] != 0 are skipped and emitted as empty strings.
    /// For FixedString, getDataAt returns the value with null-byte padding; trimRight removes it.
    /// For String, trailing zero bytes are valid data and must not be trimmed.
    MutableColumnPtr stemColumn(const IColumn & col, size_t input_rows_count, std::optional<NullMapView> null_map = std::nullopt)
    {
        if (const auto * col_str = checkAndGetColumn<ColumnString>(&col))
            return stemStringColumn(*col_str, input_rows_count, null_map);
        if (const auto * col_fixed_str = checkAndGetColumn<ColumnFixedString>(&col))
            return stemStringColumn(*col_fixed_str, input_rows_count, null_map);
        UNREACHABLE();
    }

private:
    /// The type of the column is a template argument, because virtual calls of `getDataAt` are slow compared to copying a stem.
    template <typename StringColumn>
    MutableColumnPtr stemStringColumn(const StringColumn & col, size_t input_rows_count, std::optional<NullMapView> null_map)
    {
        /// upper_bound is only an initial estimate: some stemmers lengthen a word (e.g. Turkish maps
        /// the ASCII 'i' to the 2-byte 'ı'), so the loop grows res_data when the output overflows it.
        const size_t upper_bound = col.getChars().size();

        auto col_res = ColumnString::create();
        ColumnString::Chars & res_data = col_res->getChars();
        ColumnString::Offsets & res_offsets = col_res->getOffsets();

        res_data.resize(upper_bound);
        res_offsets.resize(input_rows_count);

        size_t data_size = 0;
        auto allocate_result = [&](size_t size)
        {
            /// Stemming can lengthen the word, grow the output buffer.
            if (data_size + size > res_data.size())
                res_data.resize(data_size + size);

            auto * result = res_data.data() + data_size;
            data_size += size;
            return result;
        };

        /// Words repeat a lot in natural text, and copying the stem of a previous row is much cheaper than stemming again.
        /// Collisions just replace the slot.
        const size_t num_slots = std::min(roundUpToPowerOfTwoOrZero(input_rows_count), max_word_slots);
        PaddedPODArray<WordSlot> slots(num_slots, WordSlot{});

        /// The characters of the columns are padded, so the words can be compared and copied by 16 bytes.
        auto is_same_word = [&](size_t row, std::string_view word)
        {
            const std::string_view other = col.getDataAt(row);
            return memequalSmallAllowOverflow15(other.data(), other.size(), word.data(), word.size());
        };

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if (null_map && (*null_map)[i])
            {
                res_offsets[i] = data_size;
                continue;
            }

            std::string_view word = col.getDataAt(i);
            const auto hash = static_cast<UInt32>(StringViewHash{}(word));
            auto & slot = slots[hash & (num_slots - 1)];
            const size_t last_row = slot.row_plus_one;

            if (last_row != 0 && slot.hash == hash && is_same_word(last_row - 1, word))
            {
                const size_t stem_begin = res_offsets[static_cast<ssize_t>(last_row) - 2];
                const size_t stem_size = res_offsets[last_row - 1] - stem_begin;

                /// Allocate first, it can move `res_data`.
                auto * result = allocate_result(stem_size);
                const auto * last_stem = res_data.data() + stem_begin;

                /// The last stem can be right before the result, then the blocks of 16 bytes overlap. That is why it is `memmove`.
                /// The stem itself is not overwritten, because it ends before the result.
                for (size_t offset = 0; offset < stem_size; offset += 16)
                    memmove(result + offset, last_stem + offset, 16);
            }
            else
            {
                if constexpr (std::is_same_v<StringColumn, ColumnFixedString>)
                    trimRight(word, '\0');

                std::string_view stemmed = stem(word);
                memcpy(allocate_result(stemmed.size()), stemmed.data(), stemmed.size());
            }

            if (i < std::numeric_limits<UInt32>::max())
                slot = {static_cast<UInt32>(i + 1), hash};

            res_offsets[i] = data_size;
        }
        res_data.resize(data_size);
        return col_res;
    }

    sb_stemmer * handle;
};


class FunctionStem final : public IFunction
{
public:
    static constexpr auto name = "stem";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionStem>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        return
            "(StringOrFixedString, const String) -> String"
            " OR (Array(StringOrFixedString), const String) -> Array(String)"
            " OR (Array(Nullable(StringOrFixedString)), const String) -> Array(Nullable(String))";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const ColumnConst * language_col = checkAndGetColumn<ColumnConst>(arguments[1].column.get());
        chassert(language_col);

        Stemmer stemmer(language_col->getValue<String>());

        const ColumnPtr & input_col = arguments[0].column;

        /// Case 1: String or FixedString → String
        if (checkAndGetColumn<ColumnString>(input_col.get()) || checkAndGetColumn<ColumnFixedString>(input_col.get()))
            return stemmer.stemColumn(*input_col, input_rows_count);

        /// Case 2: Array(String/FixedString/Nullable(String/FixedString)) → Array(...)
        const auto & array_col = assert_cast<const ColumnArray &>(*input_col);
        const IColumn & array_data = array_col.getData();
        const size_t nested_rows = array_col.getOffsets().empty() ? 0 : array_col.getOffsets().back();

        MutableColumnPtr stemmed;
        if (const auto * nullable_nested = checkAndGetColumn<ColumnNullable>(&array_data))
        {
            auto stemmed_inner = stemmer.stemColumn(
                nullable_nested->getNestedColumn(), nested_rows, nullable_nested->tryGetNullMapData());
            const auto * null_map_column = nullable_nested->tryGetNullMapColumn();
            stemmed = ColumnNullable::create(std::move(stemmed_inner), null_map_column ? null_map_column->clone() : MutableColumnPtr{});
        }
        else
        {
            stemmed = stemmer.stemColumn(array_data, nested_rows);
        }

        return ColumnArray::create(std::move(stemmed), array_col.getOffsetsPtr());
    }
};

}

REGISTER_FUNCTION(Stem)
{
    FunctionDocumentation::Description description = R"(
Performs stemming on a word or an array of words using the Snowball algorithms.
Each input string must be a single, lowercase word — strings containing whitespace cause an exception.
Passing uppercase characters produces undefined results.
Words longer than 64 MiB cause an exception.
Returns String for scalar inputs (including FixedString) and Array(String) for array inputs.
Nullable and LowCardinality variants of String and FixedString are supported.
The list of supported language identifiers is available in [system.stemmers](/reference/system-tables/stemmers).
)";
    FunctionDocumentation::Syntax syntax = "stem(word, language)";
    FunctionDocumentation::Arguments arguments = {
        {"word",
         "A single lowercase word (or array of words) to stem. "
         "Must be lowercase — uppercase characters produce undefined results. "
         "Accepts String, FixedString, Array(String), Array(FixedString), "
         "Array(Nullable(String)), or Array(Nullable(FixedString)).",
         {"String", "FixedString", "Array(String)", "Array(FixedString)"}},
        {"language",
         "Language whose stemming rules will be applied. The canonical identifiers are listed in [system.stemmers](/reference/system-tables/stemmers) (e.g. 'english', 'german', 'porter'). "
         "Snowball also accepts 2- or 3-letter ISO 639 codes (e.g. 'en', 'eng') as aliases where defined, but coverage varies by language — prefer the names from `system.stemmers` for portability.",
         {"String"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "The stemmed form of the word (String), or an array of stemmed words (Array(String)).",
        {"String", "Array(String)"}};
    FunctionDocumentation::Examples examples = {
        {
            "Stemming a single word",
            "SELECT stem('blessing', 'en') AS res",
            "bless",
        },
        {
            "Stemming an array of words",
            "SELECT stem(['blessing', 'disguise'], 'en') AS res",
            "['bless','disguis']",
        },
        {
            "Stemming a FixedString",
            "SELECT stem(toFixedString('blessing', 10), 'en') AS res",
            "bless",
        },
        {
            "Stemming a Nullable word",
            "SELECT stem(toNullable('blessing'), 'en') AS res",
            "bless",
        },
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 9};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::NLP;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionStem>(documentation);
}

}

#endif /// USE_LIBSTEMMER
