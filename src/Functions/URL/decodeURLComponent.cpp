#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <base/find_symbols.h>
#include <Common/Hex.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

static size_t encodeURL(const char * __restrict src, size_t src_size, char * __restrict dst, bool space_as_plus)
{
    char * dst_pos = dst;
    for (size_t i = 0; i < src_size; ++i)
    {
        if ((src[i] >= '0' && src[i] <= '9') || (src[i] >= 'a' && src[i] <= 'z') || (src[i] >= 'A' && src[i] <= 'Z')
            || src[i] == '-' || src[i] == '_' || src[i] == '.' || src[i] == '~')
        {
            *dst_pos = src[i];
            ++dst_pos;
        }
        else if (src[i] == ' ' && space_as_plus)
        {
            *dst_pos = '+';
            ++dst_pos;
        }
        else
        {
            dst_pos[0] = '%';
            ++dst_pos;
            writeHexByteUppercase(src[i], dst_pos);
            dst_pos += 2;
        }
    }
    return dst_pos - dst;
}


/// We assume that size of the dst buf isn't less than src_size.
static size_t decodeURL(const char * __restrict src, size_t src_size, char * __restrict dst, bool plus_as_space)
{
    const char * src_prev_pos = src;
    const char * src_curr_pos = src;
    const char * src_end = src + src_size;
    char * dst_pos = dst;

    while (true)
    {
        src_curr_pos = find_first_symbols<'%', '+'>(src_curr_pos, src_end);

        if (src_curr_pos == src_end)
        {
            break;
        }
        if (*src_curr_pos == '+')
        {
            if (!plus_as_space)
            {
                ++src_curr_pos;
                continue;
            }
            size_t bytes_to_copy = src_curr_pos - src_prev_pos;
            memcpySmallAllowReadWriteOverflow15(dst_pos, src_prev_pos, bytes_to_copy);
            dst_pos += bytes_to_copy;

            ++src_curr_pos;
            src_prev_pos = src_curr_pos;
            *dst_pos = ' ';
            ++dst_pos;
        }
        else if (src_end - src_curr_pos < 3)
        {
            ++src_curr_pos;
        }
        else
        {
            unsigned char high = unhex(src_curr_pos[1]);
            unsigned char low = unhex(src_curr_pos[2]);

            if (high != 0xFF && low != 0xFF)
            {
                auto octet = static_cast<unsigned char>((high << 4) + low);

                size_t bytes_to_copy = src_curr_pos - src_prev_pos;
                memcpySmallAllowReadWriteOverflow15(dst_pos, src_prev_pos, bytes_to_copy);
                dst_pos += bytes_to_copy;

                *dst_pos = octet;
                ++dst_pos;

                src_curr_pos += 3;
                src_prev_pos = src_curr_pos;
            }
            else
            {
                /// Not a valid escape: the '%' is copied as is, and the next byte may start one.
                ++src_curr_pos;
            }
        }
    }

    if (src_prev_pos < src_curr_pos)
    {
        size_t bytes_to_copy = src_curr_pos - src_prev_pos;
        memcpySmallAllowReadWriteOverflow15(dst_pos, src_prev_pos, bytes_to_copy);
        dst_pos += bytes_to_copy;
    }

    return dst_pos - dst;
}

enum URLCodeStrategy
{
    encode,
    decode
};

/// Percent decode of URL data.
template <URLCodeStrategy code_strategy, bool space_as_plus>
struct CodeURLComponentImpl
{
    static void vector(
        ColumnString::CharsView data, ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data, ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        if (code_strategy == encode)
        {
            /// the destination(res_data) string is at most three times the length of the source string
            res_data.resize(data.size() * 3);
        }
        else
        {
            res_data.resize(data.size());
        }

        res_offsets.resize(input_rows_count);

        size_t prev_offset = 0;
        size_t res_offset = 0;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const char * src_data = reinterpret_cast<const char *>(&data[prev_offset]);
            size_t src_size = offsets[i] - prev_offset;
            size_t dst_size = 0;

            if constexpr (code_strategy == encode)
            {
                dst_size = encodeURL(src_data, src_size, reinterpret_cast<char *>(res_data.data() + res_offset), space_as_plus);
            }
            else
            {
                dst_size = decodeURL(src_data, src_size, reinterpret_cast<char *>(res_data.data() + res_offset), space_as_plus);
            }

            res_offset += dst_size;
            res_offsets[i] = res_offset;
            prev_offset = offsets[i];
        }

        res_data.resize(res_offset);
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column of type FixedString is not supported by URL functions");
    }
};


struct NameDecodeURLComponent { static constexpr auto name = "decodeURLComponent"; };
struct NameEncodeURLComponent { static constexpr auto name = "encodeURLComponent"; };
struct NameDecodeURLFormComponent { static constexpr auto name = "decodeURLFormComponent"; };
struct NameEncodeURLFormComponent { static constexpr auto name = "encodeURLFormComponent"; };
using FunctionDecodeURLComponent = FunctionStringToString<CodeURLComponentImpl<decode, false>, NameDecodeURLComponent>;
using FunctionEncodeURLComponent = FunctionStringToString<CodeURLComponentImpl<encode, false>, NameEncodeURLComponent>;
using FunctionDecodeURLFormComponent = FunctionStringToString<CodeURLComponentImpl<decode, true>, NameDecodeURLFormComponent>;
using FunctionEncodeURLFormComponent = FunctionStringToString<CodeURLComponentImpl<encode, true>, NameEncodeURLFormComponent>;

REGISTER_FUNCTION(EncodeAndDecodeURLComponent)
{
    /// decodeURLComponent documentation
    FunctionDocumentation::Description description_decodeURLComponent = R"(
Takes a URL-encoded string as input and decodes it back to its original, readable form.
    )";
    FunctionDocumentation::Syntax syntax_decodeURLComponent = "decodeURLComponent(url)";
    FunctionDocumentation::Arguments arguments_decodeURLComponent = {
        {"url", "URL.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_decodeURLComponent = {"Returns the decoded URL.", {"String"}};
    FunctionDocumentation::Examples examples_decodeURLComponent = {
    {
        "Usage example",
        R"(
SELECT decodeURLComponent('http://127.0.0.1:8123/?query=SELECT%201%3B') AS DecodedURL;
        )",
        R"(
┌─DecodedURL─────────────────────────────┐
│ http://127.0.0.1:8123/?query=SELECT 1; │
└────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_decodeURLComponent = {1, 1};
    FunctionDocumentation::Category category_decodeURLComponent = FunctionDocumentation::Category::URL;
    FunctionDocumentation documentation_decodeURLComponent = {description_decodeURLComponent, syntax_decodeURLComponent, arguments_decodeURLComponent, {}, returned_value_decodeURLComponent, examples_decodeURLComponent, introduced_in_decodeURLComponent, category_decodeURLComponent};

    factory.registerFunction<FunctionDecodeURLComponent>(documentation_decodeURLComponent);

    /// encodeURLComponent documentation
    FunctionDocumentation::Description description_encodeURLComponent = R"(
Takes a regular string and converts it into a URL-encoded (percent-encoded) format where special characters are replaced with their percent-encoded equivalents.
    )";
    FunctionDocumentation::Syntax syntax_encodeURLComponent = "encodeURLComponent(url)";
    FunctionDocumentation::Arguments arguments_encodeURLComponent = {
        {"url", "URL.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_encodeURLComponent = {"Returns the encoded URL.", {"String"}};
    FunctionDocumentation::Examples examples_encodeURLComponent = {
    {
        "Usage example",
        R"(
SELECT encodeURLComponent('http://127.0.0.1:8123/?query=SELECT 1;') AS EncodedURL;
        )",
        R"(
┌─EncodedURL───────────────────────────────────────────────┐
│ http%3A%2F%2F127.0.0.1%3A8123%2F%3Fquery%3DSELECT%201%3B │
└──────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_encodeURLComponent = {22, 3};
    FunctionDocumentation::Category category_encodeURLComponent = FunctionDocumentation::Category::URL;
    FunctionDocumentation documentation_encodeURLComponent = {description_encodeURLComponent, syntax_encodeURLComponent, arguments_encodeURLComponent, {}, returned_value_encodeURLComponent, examples_encodeURLComponent, introduced_in_encodeURLComponent, category_encodeURLComponent};

    factory.registerFunction<FunctionEncodeURLComponent>(documentation_encodeURLComponent);

    /// decodeURLFormComponent documentation
    FunctionDocumentation::Description description_decodeURLFormComponent = R"(
Decodes URL-encoded strings using form encoding rules ([RFC-1866](https://www.rfc-editor.org/rfc/rfc1866.html)), where `+` signs are converted to spaces and percent-encoded characters are decoded.
    )";
    FunctionDocumentation::Syntax syntax_decodeURLFormComponent = "decodeURLFormComponent(url)";
    FunctionDocumentation::Arguments arguments_decodeURLFormComponent = {
        {"url", "URL.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_decodeURLFormComponent = {"Returns the decoded URL.", {"String"}};
    FunctionDocumentation::Examples examples_decodeURLFormComponent = {
    {
        "Usage example",
        R"(
SELECT decodeURLFormComponent('http://127.0.0.1:8123/?query=SELECT%201+2%2B3') AS DecodedURL;
        )",
        R"(
┌─DecodedURL────────────────────────────────┐
│ http://127.0.0.1:8123/?query=SELECT 1 2+3 │
└───────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_decodeURLFormComponent = {1, 1};
    FunctionDocumentation::Category category_decodeURLFormComponent = FunctionDocumentation::Category::URL;
    FunctionDocumentation documentation_decodeURLFormComponent = {description_decodeURLFormComponent, syntax_decodeURLFormComponent, arguments_decodeURLFormComponent, {}, returned_value_decodeURLFormComponent, examples_decodeURLFormComponent, introduced_in_decodeURLFormComponent, category_decodeURLFormComponent};

    factory.registerFunction<FunctionDecodeURLFormComponent>(documentation_decodeURLFormComponent);
    factory.registerAlias("url_decode", "decodeURLFormComponent", FunctionFactory::Case::Insensitive);

    /// encodeURLFormComponent documentation
    FunctionDocumentation::Description description_encodeURLFormComponent = R"(
Encodes strings using form encoding rules ([RFC-1866](https://www.rfc-editor.org/rfc/rfc1866.html)), where spaces are converted to + signs and special characters are percent-encoded.
    )";
    FunctionDocumentation::Syntax syntax_encodeURLFormComponent = "encodeURLFormComponent(url)";
    FunctionDocumentation::Arguments arguments_encodeURLFormComponent = {
        {"url", "URL.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_encodeURLFormComponent = {"Returns the encoded URL.", {"String"}};
    FunctionDocumentation::Examples examples_encodeURLFormComponent = {
    {
        "Usage example",
        R"(
SELECT encodeURLFormComponent('http://127.0.0.1:8123/?query=SELECT 1 2+3') AS EncodedURL;
        )",
        R"(
┌─EncodedURL────────────────────────────────────────────────┐
│ http%3A%2F%2F127.0.0.1%3A8123%2F%3Fquery%3DSELECT+1+2%2B3 │
└───────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_encodeURLFormComponent = {22, 3};
    FunctionDocumentation::Category category_encodeURLFormComponent = FunctionDocumentation::Category::URL;
    FunctionDocumentation documentation_encodeURLFormComponent = {description_encodeURLFormComponent, syntax_encodeURLFormComponent, arguments_encodeURLFormComponent, {}, returned_value_encodeURLFormComponent, examples_encodeURLFormComponent, introduced_in_encodeURLFormComponent, category_encodeURLFormComponent};

    factory.registerFunction<FunctionEncodeURLFormComponent>(documentation_encodeURLFormComponent);
    factory.registerAlias("url_encode", "encodeURLFormComponent", FunctionFactory::Case::Insensitive);
}

}
