//
// Base64.cpp
//
// Library: Foundation
// Package: Streams
// Module:  Base64
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Base64.h"
#include "Poco/Exception.h"
#include <array>
#include <utility>


namespace Poco
{


namespace
{

constexpr unsigned char INVALID = 0xFF;

constexpr char OUT_ENCODING[65] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
constexpr char OUT_ENCODING_URL[65] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

constexpr std::array<unsigned char, 256> makeInEncoding(const char * out_encoding)
{
    std::array<unsigned char, 256> res{};
    for (auto & value : res)
        value = INVALID;
    for (unsigned char i = 0; i < 64; ++i)
        res[static_cast<unsigned char>(out_encoding[i])] = i;
    /// The padding character decodes to zero bits wherever it stands.
    res[static_cast<unsigned char>('=')] = 0;
    return res;
}

constexpr std::array<unsigned char, 256> IN_ENCODING = makeInEncoding(OUT_ENCODING);
constexpr std::array<unsigned char, 256> IN_ENCODING_URL = makeInEncoding(OUT_ENCODING_URL);

}


std::string base64Encode(std::string_view decoded, int options)
{
    const char * out_encoding = (options & BASE64_URL_ENCODING) ? OUT_ENCODING_URL : OUT_ENCODING;
    const bool padding = !(options & BASE64_NO_PADDING);

    std::string encoded;
    encoded.reserve((decoded.size() + 2) / 3 * 4);

    const auto * data = reinterpret_cast<const unsigned char *>(decoded.data());
    size_t size = decoded.size();
    size_t pos = 0;

    for (; pos + 3 <= size; pos += 3)
    {
        encoded += out_encoding[data[pos] >> 2];
        encoded += out_encoding[((data[pos] & 0x03) << 4) | (data[pos + 1] >> 4)];
        encoded += out_encoding[((data[pos + 1] & 0x0F) << 2) | (data[pos + 2] >> 6)];
        encoded += out_encoding[data[pos + 2] & 0x3F];
    }

    if (size - pos == 1)
    {
        encoded += out_encoding[data[pos] >> 2];
        encoded += out_encoding[(data[pos] & 0x03) << 4];
        if (padding)
            encoded.append("==", 2);
    }
    else if (size - pos == 2)
    {
        encoded += out_encoding[data[pos] >> 2];
        encoded += out_encoding[((data[pos] & 0x03) << 4) | (data[pos + 1] >> 4)];
        encoded += out_encoding[(data[pos + 1] & 0x0F) << 2];
        if (padding)
            encoded += '=';
    }

    return encoded;
}


std::string base64Decode(std::string_view encoded, int options)
{
    auto decoded = tryBase64Decode(encoded, options);
    if (!decoded)
        throw DataFormatException();
    return std::move(*decoded);
}


std::optional<std::string> tryBase64Decode(std::string_view encoded, int options)
{
    static constexpr int END = -1;

    const auto & in_encoding = (options & BASE64_URL_ENCODING) ? IN_ENCODING_URL : IN_ENCODING;
    const bool strict = (options & BASE64_STRICT) != 0;
    const bool skip_whitespace = !(options & BASE64_URL_ENCODING) && !strict;
    const bool no_padding = (options & BASE64_NO_PADDING) != 0;

    size_t size = encoded.size();
    if (strict && size % 4 != 0 && (!no_padding || size % 4 == 1 || encoded.back() == '='))
        return std::nullopt;
    size_t pos = 0;

    /// Returns the next character that is not skipped, or END.
    auto read_one = [&]() -> int
    {
        if (skip_whitespace)
        {
            while (pos < size && (encoded[pos] == ' ' || encoded[pos] == '\r' || encoded[pos] == '\t' || encoded[pos] == '\n'))
                ++pos;
        }
        if (pos == size)
            return END;
        return static_cast<unsigned char>(encoded[pos++]);
    };

    std::string decoded;
    decoded.reserve(size / 4 * 3 + 3);

    while (true)
    {
        unsigned char group[4];
        int c;

        if ((c = read_one()) == END)
            break;
        group[0] = static_cast<unsigned char>(c);
        if (in_encoding[group[0]] == INVALID)
            return std::nullopt;

        if ((c = read_one()) == END)
            break;
        group[1] = static_cast<unsigned char>(c);
        if (in_encoding[group[1]] == INVALID)
            return std::nullopt;

        for (size_t i = 2; i < 4; ++i)
        {
            c = read_one();
            if (c == END)
            {
                if (!no_padding)
                    return std::nullopt;
                c = '=';
            }
            group[i] = static_cast<unsigned char>(c);
            if (in_encoding[group[i]] == INVALID)
                return std::nullopt;
        }

        if (strict)
        {
            if (group[0] == '=' || group[1] == '=')
                return std::nullopt;
            if (group[2] == '=')
            {
                if (group[3] != '=' || (in_encoding[group[1]] & 0x0F) || pos != size)
                    return std::nullopt;
            }
            else if (group[3] == '=' && ((in_encoding[group[2]] & 0x03) || pos != size))
                return std::nullopt;
        }

        decoded += static_cast<char>((in_encoding[group[0]] << 2) | (in_encoding[group[1]] >> 4));
        if (group[2] != '=')
        {
            decoded += static_cast<char>(((in_encoding[group[1]] & 0x0F) << 4) | (in_encoding[group[2]] >> 2));
            if (group[3] != '=')
                decoded += static_cast<char>((in_encoding[group[2]] << 6) | in_encoding[group[3]]);
        }
    }

    return decoded;
}


} // namespace Poco
