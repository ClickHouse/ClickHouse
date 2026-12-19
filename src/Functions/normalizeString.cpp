#include "config.h"

#if USE_SIMDUTF || USE_ICU
#include <Columns/ColumnString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <Common/ByteVectors.h>
#include <Common/isValidUTF8.h>

#include <bit>
#include <cstring>

#if USE_SIMDUTF
#include <simdutf.h>
#endif

#if USE_ICU
#include <unicode/unorm2.h>
#include <unicode/ustring.h>
#include <unicode/utypes.h>
#endif

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int CANNOT_NORMALIZE_STRING;
    extern const int LOGICAL_ERROR;
}

namespace
{

#if USE_SIMDUTF

/// Walks the zero bytes of a buffer in order.
class ZeroByteCursor
{
public:
    ZeroByteCursor(const UInt8 * data_, size_t size_) : data(data_), size(size_) { }

    /// The position of the next zero byte, or `size` when none is left.
    size_t next()
    {
        while (zeros == 0)
        {
            if (pos + vector_bytes > size)
            {
                for (; pos < size; ++pos)
                    if (data[pos] == 0)
                        return pos++;
                return size;
            }

            base = pos;
            UInt8VectorType<vector_bytes> v;
            SIMD::load(v, data + pos);
            zeros = SIMD::bitMask<vector_bytes>(SIMD::isZero(v));
            pos += vector_bytes;
        }

        const size_t result = base + static_cast<size_t>(std::countr_zero(zeros));
        zeros &= zeros - 1;
        return result;
    }

private:
    static constexpr size_t vector_bytes = ByteVectors::default_vector_bytes;

    const UInt8 * data;
    size_t size;
    size_t pos = 0;
    size_t base = 0;
    UInt64 zeros = 0;
};

/// Writes the end of every row of a normalized column to `res_offsets`.
///
/// Normalization preserves zero bytes one for one and in order, for the same reason that it cannot cross
/// them, so the n-th zero byte of the output is the image of the n-th zero byte of the input. Row i ends
/// just after the output zero which matches the input zero at `offsets[i] - 1`, the terminator of row i.
/// A zero byte inside a value is matched and passed over by the same rule, so it needs no separate path.
void offsetsFromZeroBytes(
    const UInt8 * data,
    ColumnString::OffsetsView offsets,
    size_t rows,
    const UInt8 * res_data,
    size_t res_size,
    ColumnString::Offset * res_offsets)
{
    const size_t total_size = offsets[rows - 1];
    ZeroByteCursor input(data, total_size);
    ZeroByteCursor output(res_data, res_size);

    size_t row = 0;
    for (size_t in_zero = input.next(); in_zero < total_size; in_zero = input.next())
    {
        const size_t out_zero = output.next();
        if (out_zero >= res_size)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Normalizing a column produced fewer zero bytes than the column holds");

        if (in_zero == offsets[row] - 1)
        {
            res_offsets[row] = out_zero + 1;
            if (++row == rows)
                return;
        }
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Normalizing a column lost the end of one of its rows");
}

struct NormalizeNFCImpl
{
    static constexpr auto name = "normalizeUTF8NFC";

    static bool check(const char * from, size_t from_size, size_t * to_size_bound)
    {
        return simdutf::normalize_utf8_to_nfc_check(from, from_size, to_size_bound);
    }

    static size_t normalize(const char * from, size_t from_size, char * to)
    {
        return simdutf::normalize_utf8_to_nfc(from, from_size, to);
    }
};

struct NormalizeNFDImpl
{
    static constexpr auto name = "normalizeUTF8NFD";

    static bool check(const char * from, size_t from_size, size_t * to_size_bound)
    {
        return simdutf::normalize_utf8_to_nfd_check(from, from_size, to_size_bound);
    }

    static size_t normalize(const char * from, size_t from_size, char * to)
    {
        return simdutf::normalize_utf8_to_nfd(from, from_size, to);
    }
};

struct NormalizeNFKCImpl
{
    static constexpr auto name = "normalizeUTF8NFKC";

    static bool check(const char * from, size_t from_size, size_t * to_size_bound)
    {
        return simdutf::normalize_utf8_to_nfkc_check(from, from_size, to_size_bound);
    }

    static size_t normalize(const char * from, size_t from_size, char * to)
    {
        return simdutf::normalize_utf8_to_nfkc(from, from_size, to);
    }
};

struct NormalizeNFKDImpl
{
    static constexpr auto name = "normalizeUTF8NFKD";

    static bool check(const char * from, size_t from_size, size_t * to_size_bound)
    {
        return simdutf::normalize_utf8_to_nfkd_check(from, from_size, to_size_bound);
    }

    static size_t normalize(const char * from, size_t from_size, char * to)
    {
        return simdutf::normalize_utf8_to_nfkd(from, from_size, to);
    }
};

template <typename Form>
struct NormalizeUTF8Impl
{
    static void vector(
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        res_offsets.resize(input_rows_count);

        if (input_rows_count == 0)
            return;

        const size_t total_size = offsets[input_rows_count - 1];

        if (!UTF8::isValidUTF8(data.data(), total_size))
            throw Exception(ErrorCodes::CANNOT_NORMALIZE_STRING, "Cannot normalize a string which is not valid UTF-8");

        /// Copy if there is no work to do.
        /// Form::check also gives an upper bound for the size of the output buffer in case our quick check
        /// fails.
        size_t whole_column_size_bound = 0;
        if (Form::check(reinterpret_cast<const char *>(data.data()), total_size, &whole_column_size_bound))
        {
            res_data.resize(total_size);
            memcpy(res_data.data(), data.data(), total_size);
            memcpy(res_offsets.data(), offsets.data(), input_rows_count * sizeof(ColumnString::Offset));
            return;
        }

        /// Normalize the entire column's data. Note that each row is separated by a NUL byte. It is
        /// important to note that the correctness of this depends on two facts:
        /// 1. Normalization is closed under concatenation when concatenating around a stable code point
        ///    (NUL is stable).
        /// 2. We can recover new row offsets from old offsets (i.e. the set of row-terminating NUL
        ///    bytes input maps 1:1 to the set in the output without changing order). The positions of
        ///    the row-terminating NUL bytes are certainly subject to change, but we can recover the new
        ///    positions later. Normalization preserves both of these properties.
        res_data.resize(whole_column_size_bound);
        const size_t written = Form::normalize(
            reinterpret_cast<const char *>(data.data()), total_size, reinterpret_cast<char *>(res_data.data()));
        res_data.resize(written);

        /// Here is where we recover the positions of the output row-terminating NUL bytes.
        offsetsFromZeroBytes(data.data(), offsets, input_rows_count, res_data.data(), written, res_offsets.data());
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot apply function {} to fixed string.", Form::name);
    }
};

using FunctionNormalizeUTF8NFC = FunctionStringToString<NormalizeUTF8Impl<NormalizeNFCImpl>, NormalizeNFCImpl>;
using FunctionNormalizeUTF8NFD = FunctionStringToString<NormalizeUTF8Impl<NormalizeNFDImpl>, NormalizeNFDImpl>;
using FunctionNormalizeUTF8NFKC = FunctionStringToString<NormalizeUTF8Impl<NormalizeNFKCImpl>, NormalizeNFKCImpl>;
using FunctionNormalizeUTF8NFKD = FunctionStringToString<NormalizeUTF8Impl<NormalizeNFKDImpl>, NormalizeNFKDImpl>;

#endif

#if USE_ICU

struct NormalizeNFKCCasefoldImpl
{
    static constexpr auto name = "normalizeUTF8NFKCCasefold";
};

struct NormalizeUTF8NFKCCasefoldImpl
{
    /// The maximum expansion factor of `NFKC_Casefold`, in UTF-32 code points, as ICU normalizes UTF-16.
    /// https://unicode.org/faq/normalization.html#12
    static constexpr auto expansion_factor = 18;

    static void vector(
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        UErrorCode err = U_ZERO_ERROR;

        const UNormalizer2 * normalizer = unorm2_getNFKCCasefoldInstance(&err);
        if (U_FAILURE(err))
            throw Exception(ErrorCodes::CANNOT_NORMALIZE_STRING, "Normalization failed (getNormalizer): {}", u_errorName(err));

        res_offsets.resize(input_rows_count);
        res_data.reserve(data.size() * 2);

        ColumnString::Offset current_from_offset = 0;
        ColumnString::Offset current_to_offset = 0;

        PODArray<UChar> from_uchars;
        PODArray<UChar> to_uchars;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            size_t from_size = offsets[i] - current_from_offset;

            if (from_size > 0)
            {
                from_uchars.resize(from_size);
                int32_t from_code_points = 0;
                u_strFromUTF8(
                    from_uchars.data(),
                    static_cast<int32_t>(from_uchars.size()),
                    &from_code_points,
                    reinterpret_cast<const char*>(&data[current_from_offset]),
                    static_cast<int32_t>(from_size),
                    &err);
                if (U_FAILURE(err))
                    throw Exception(ErrorCodes::CANNOT_NORMALIZE_STRING, "Normalization failed (strFromUTF8): {}", u_errorName(err));

                to_uchars.resize(from_code_points * expansion_factor);

                int32_t to_code_points = unorm2_normalize(
                    normalizer,
                    from_uchars.data(),
                    from_code_points,
                    to_uchars.data(),
                    static_cast<int32_t>(to_uchars.size()),
                    &err);
                if (U_FAILURE(err))
                    throw Exception(ErrorCodes::CANNOT_NORMALIZE_STRING, "Normalization failed (normalize): {}", u_errorName(err));

                /// Each UTF-16 code unit produces at most 3 UTF-8 bytes.
                /// Chars which require 4 UTF-8 bytes also require 2 UTF-16 code units, so the max expansion factor is 3.
                size_t max_to_size = current_to_offset + 3 * to_code_points;
                if (res_data.size() < max_to_size)
                    res_data.resize(max_to_size);

                int32_t to_size = 0;
                u_strToUTF8(
                    reinterpret_cast<char*>(&res_data[current_to_offset]),
                    static_cast<int32_t>(res_data.size() - current_to_offset),
                    &to_size,
                    to_uchars.data(),
                    to_code_points,
                    &err);
                if (U_FAILURE(err))
                    throw Exception(ErrorCodes::CANNOT_NORMALIZE_STRING, "Normalization failed (strToUTF8): {}", u_errorName(err));

                current_to_offset += to_size;
            }

            res_offsets[i] = current_to_offset;
            current_from_offset = offsets[i];
        }

        res_data.resize(current_to_offset);
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Cannot apply function {} to fixed string.", NormalizeNFKCCasefoldImpl::name);
    }
};

using FunctionNormalizeUTF8NFKCCasefold = FunctionStringToString<NormalizeUTF8NFKCCasefoldImpl, NormalizeNFKCCasefoldImpl>;

#endif

}

REGISTER_FUNCTION(NormalizeUTF8)
{
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;

#if USE_SIMDUTF
    FunctionDocumentation::Description description_nfc = R"(
Normalizes a UTF-8 string according to the [NFC normalization form](https://en.wikipedia.org/wiki/Unicode_equivalence#Normal_forms).
)";
    FunctionDocumentation::Syntax syntax_nfc = "normalizeUTF8NFC(str)";
    FunctionDocumentation::Arguments arguments_nfc = {
        {"str", "UTF-8 encoded input string.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_nfc = {"Returns the NFC normalized form of the UTF-8 string.", {"String"}};
    FunctionDocumentation::Examples examples_nfc = {
    {
        "Usage example",
        R"(
SELECT
'é' AS original, -- e + combining acute accent (U+0065 + U+0301)
length(original),
normalizeUTF8NFC('é') AS nfc_normalized, -- é (U+00E9)
length(nfc_normalized);
        )",
        R"(
┌─original─┬─length(original)─┬─nfc_normalized─┬─length(nfc_normalized)─┐
│ é        │                2 │ é              │                      2 │
└──────────┴──────────────────┴────────────────┴────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {21, 11};
    FunctionDocumentation documentation_nfc = {description_nfc, syntax_nfc, arguments_nfc, {}, returned_value_nfc, examples_nfc, introduced_in, category};

    FunctionDocumentation::Description description_nfd = R"(
Normalizes a UTF-8 string according to the [NFD normalization form](https://en.wikipedia.org/wiki/Unicode_equivalence#Normal_forms).
)";
    FunctionDocumentation::Syntax syntax_nfd = "normalizeUTF8NFD(str)";
    FunctionDocumentation::Arguments arguments_nfd = {
        {"str", "UTF-8 encoded input string.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_nfd = {"Returns the NFD normalized form of the UTF-8 string.", {"String"}};
    FunctionDocumentation::Examples examples_nfd = {
    {
        "Usage example",
        R"(
SELECT
    'é' AS original, -- é (U+00E9)
    length(original),
    normalizeUTF8NFD('é') AS nfd_normalized, -- e + combining acute (U+0065 + U+0301)
    length(nfd_normalized);
        )",
        R"(
┌─original─┬─length(original)─┬─nfd_normalized─┬─length(nfd_normalized)─┐
│ é        │                2 │ é              │                      3 │
└──────────┴──────────────────┴────────────────┴────────────────────────┘
        )"
    }
    };
    FunctionDocumentation documentation_nfd = {description_nfd, syntax_nfd, arguments_nfd, {}, returned_value_nfd, examples_nfd, introduced_in, category};

    FunctionDocumentation::Description description_nfkc = R"(
Normalizes a UTF-8 string according to the [NFKC normalization form](https://en.wikipedia.org/wiki/Unicode_equivalence#Normal_forms).
)";
    FunctionDocumentation::Syntax syntax_nfkc = "normalizeUTF8NFKC(str)";
    FunctionDocumentation::Arguments arguments_nfkc = {
        {"str", "UTF-8 encoded input string.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_nfkc = {"Returns the NFKC normalized form of the UTF-8 string.", {"String"}};
    FunctionDocumentation::Examples examples_nfkc = {
    {
        "Usage example",
        R"(
SELECT
    '① ② ③' AS original,                           -- Circled number characters
    normalizeUTF8NFKC('① ② ③') AS nfkc_normalized  -- Converts to 1 2 3
    )",
        R"(
┌─original─┬─nfkc_normalized─┐
│ ① ② ③    │ 1 2 3           │
└──────────┴─────────────────┘
    )"
    }
    };
    FunctionDocumentation documentation_nfkc = {description_nfkc, syntax_nfkc, arguments_nfkc, {}, returned_value_nfkc, examples_nfkc, introduced_in, category};

    FunctionDocumentation::Description description_nfkd = R"(
Normalizes a UTF-8 string according to the [NFKD normalization form](https://en.wikipedia.org/wiki/Unicode_equivalence#Normal_forms).
)";
    FunctionDocumentation::Syntax syntax_nfkd = "normalizeUTF8NFKD(str)";
    FunctionDocumentation::Arguments arguments_nfkd = {
        {"str", "UTF-8 encoded input string.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_nfkd = {"Returns the NFKD normalized form of the UTF-8 string.", {"String"}};
    FunctionDocumentation::Examples examples_nfkd = {
    {
        "Usage example",
        R"(
SELECT
    'H₂O²' AS original,                           -- H + subscript 2 + O + superscript 2
    normalizeUTF8NFKD('H₂O²') AS nfkd_normalized  -- Converts to H 2 O 2
        )",
        R"(
┌─original─┬─nfkd_normalized─┐
│ H₂O²     │ H2O2            │
└──────────┴─────────────────┘
        )"
    }
    };
    FunctionDocumentation documentation_nfkd = {description_nfkd, syntax_nfkd, arguments_nfkd, {}, returned_value_nfkd, examples_nfkd, introduced_in, category};

#endif

#if USE_ICU
    FunctionDocumentation::Description description_nfkc_cf = R"(
Normalizes a UTF-8 string according to the [NFKC_Casefold normalization form](https://unicode.org/reports/tr44/#NFKC_Casefold), which applies NFKC normalization and then case folding.
This is useful for case-insensitive matching of identifiers.
)";
    FunctionDocumentation::Syntax syntax_nfkc_cf = "normalizeUTF8NFKCCasefold(str)";
    FunctionDocumentation::Arguments arguments_nfkc_cf = {
        {"str", "UTF-8 encoded input string.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_nfkc_cf = {"Returns the NFKC_Casefold normalized form of the UTF-8 string.", {"String"}};
    FunctionDocumentation::Examples examples_nfkc_cf = {
    {
        "Usage example",
        R"(
SELECT
    'Ä ① Hello' AS original,
    normalizeUTF8NFKCCasefold('Ä ① Hello') AS nfkc_cf_normalized;
        )",
        R"(
┌─original──┬─nfkc_cf_normalized─┐
│ Ä ① Hello │ ä 1 hello          │
└───────────┴────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_nfkc_cf = {26, 3};
    FunctionDocumentation documentation_nfkc_cf = {description_nfkc_cf, syntax_nfkc_cf, arguments_nfkc_cf, {}, returned_value_nfkc_cf, examples_nfkc_cf, introduced_in_nfkc_cf, category};

#endif

#if USE_SIMDUTF
    factory.registerFunction<FunctionNormalizeUTF8NFC>(documentation_nfc);
    factory.registerFunction<FunctionNormalizeUTF8NFD>(documentation_nfd);
    factory.registerFunction<FunctionNormalizeUTF8NFKC>(documentation_nfkc);
    factory.registerFunction<FunctionNormalizeUTF8NFKD>(documentation_nfkd);
#endif
#if USE_ICU
    factory.registerFunction<FunctionNormalizeUTF8NFKCCasefold>(documentation_nfkc_cf);
#endif
}

}

#pragma clang diagnostic pop

#endif
