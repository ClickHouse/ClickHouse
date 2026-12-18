#include <Core/MongoDB/SASLPrep.h>

#include <Core/MongoDB/SASLPrepTables.h>

#include <Common/Exception.h>
#include <Common/UTF8Helpers.h>
#include <Common/isValidUTF8.h>

#include "config.h"

#if USE_ICU
#    include <unicode/unorm2.h>
#    include <unicode/ustring.h>
#    include <unicode/utypes.h>

/// ICU renames its entry points with macros that use the original name in their expansion
/// (`unorm2_getNFKCInstance` expands to `U_ICU_ENTRY_POINT_RENAME(unorm2_getNFKCInstance)`),
/// which trips `-Wdisabled-macro-expansion` on the platforms where the names are not changed.
#    pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
#endif

#include <algorithm>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

}

namespace DB::MongoDB
{

namespace
{

template <size_t size>
bool isInTable(UInt32 code_point, const UInt32 (&table)[size][2])
{
    /// The first range that ends at or after the code point.
    const auto * range = std::lower_bound(
        std::begin(table), std::end(table), code_point, [](const UInt32 (&element)[2], UInt32 value) { return element[1] < value; });
    return range != std::end(table) && (*range)[0] <= code_point;
}

bool isPrintableASCII(const String & text)
{
    return std::all_of(text.begin(), text.end(), [](char c) { return static_cast<UInt8>(c) >= 32 && static_cast<UInt8>(c) < 127; });
}

#if USE_ICU
String normalizeNFKC(const String & text)
{
    UErrorCode error = U_ZERO_ERROR;
    const UNormalizer2 * normalizer = unorm2_getNFKCInstance(&error);
    if (U_FAILURE(error))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot normalize the MongoDB password: {}", u_errorName(error));

    /// A UTF-16 string is never longer in code units than the UTF-8 string in bytes.
    std::vector<UChar> source(text.size() + 1);
    int32_t source_size = 0;
    u_strFromUTF8(source.data(), static_cast<int32_t>(source.size()), &source_size, text.data(), static_cast<int32_t>(text.size()), &error);
    if (U_FAILURE(error))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot normalize the MongoDB password: {}", u_errorName(error));

    /// The compatibility decomposition of one code unit is at most 18 code units long.
    std::vector<UChar> normalized(static_cast<size_t>(source_size) * 18 + 1);
    const int32_t normalized_size
        = unorm2_normalize(normalizer, source.data(), source_size, normalized.data(), static_cast<int32_t>(normalized.size()), &error);
    if (U_FAILURE(error))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot normalize the MongoDB password: {}", u_errorName(error));

    /// A UTF-16 code unit takes at most three bytes in UTF-8.
    String res(static_cast<size_t>(normalized_size) * 3 + 1, '\0');
    int32_t res_size = 0;
    u_strToUTF8(res.data(), static_cast<int32_t>(res.size()), &res_size, normalized.data(), normalized_size, &error);
    if (U_FAILURE(error))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot normalize the MongoDB password: {}", u_errorName(error));

    res.resize(res_size);
    return res;
}
#endif

}

String saslPrep(const String & password)
{
    /// The preparation leaves printable ASCII as is.
    if (isPrintableASCII(password))
        return password;

    if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(password.data()), password.size()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The MongoDB password is not valid UTF-8");

    /// Map.
    std::vector<UInt32> code_points;
    for (size_t pos = 0; pos < password.size();)
    {
        const size_t length = UTF8::seqLength(static_cast<UInt8>(password[pos]));
        const auto code_point = UTF8::convertUTF8ToCodePoint(password.data() + pos, std::min(length, password.size() - pos));
        if (!code_point)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The MongoDB password is not valid UTF-8");
        pos += length;

        if (isInTable(*code_point, SASLPrepTables::non_ascii_spaces))
            code_points.push_back(0x0020);
        else if (!isInTable(*code_point, SASLPrepTables::mapped_to_nothing))
            code_points.push_back(*code_point);
    }

    /// Prohibit. Normalization cannot produce a prohibited character, so the check is done before it.
    for (UInt32 code_point : code_points)
        if (isInTable(code_point, SASLPrepTables::prohibited_output) || isInTable(code_point, SASLPrepTables::unassigned_code_points))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The MongoDB password contains a character that is prohibited by SASLprep (RFC 4013)");

    /// Check the text directions: a string with right-to-left characters must begin and end with them,
    /// and must not have left-to-right characters.
    bool has_left_to_right = false;
    bool has_right_to_left = false;
    for (UInt32 code_point : code_points)
    {
        has_left_to_right |= isInTable(code_point, SASLPrepTables::left_to_right);
        has_right_to_left |= isInTable(code_point, SASLPrepTables::right_to_left);
    }
    if (has_right_to_left
        && (has_left_to_right || !isInTable(code_points.front(), SASLPrepTables::right_to_left)
            || !isInTable(code_points.back(), SASLPrepTables::right_to_left)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The MongoDB password does not meet the bidirectional requirements of SASLprep (RFC 4013)");

    String mapped;
    for (UInt32 code_point : code_points)
    {
        char buffer[4];
        const size_t length = UTF8::convertCodePointToUTF8(static_cast<int>(code_point), buffer, sizeof(buffer));
        mapped.append(buffer, length);
    }

    /// Mapping can leave nothing but printable ASCII, which is already normalized.
    if (isPrintableASCII(mapped))
        return mapped;

#if USE_ICU
    return normalizeNFKC(mapped);
#else
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "A MongoDB password with characters other than printable ASCII needs Unicode normalization for the SCRAM-SHA-256 "
        "authentication, which is disabled because ClickHouse was built without ICU");
#endif
}

}
