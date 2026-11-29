#include <Columns/Collator.h>

#include "config.h"

#if USE_ICU
#    include <unicode/locid.h>
#    include <unicode/ucnv.h>
#    include <unicode/ucol.h>
#    include <unicode/unistr.h>
#    include <unicode/uset.h>
#else
#    pragma clang diagnostic ignored "-Wunused-private-field"
#    pragma clang diagnostic ignored "-Wmissing-noreturn"
#endif

#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/quoteString.h>
#include <Poco/String.h>
#include <base/sort.h>
#include <base/unaligned.h>
#include <base/defines.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <memory>
#include <mutex>
#include <tuple>
#include <utility>

/// ICU wraps every entry point in a `U_ICU_ENTRY_POINT_RENAME(name)` macro that
/// re-uses the original name during expansion (`#define ucol_open
/// U_ICU_ENTRY_POINT_RENAME(ucol_open)`), so every ICU call below triggers
/// `-Wdisabled-macro-expansion`. Keep the suppression at file scope.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace DB
{
namespace ErrorCodes
{
    extern const int UNSUPPORTED_COLLATION_LOCALE;
    extern const int COLLATION_COMPARISON_FAILED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
}
}


AvailableCollationLocales::AvailableCollationLocales()
{
#if USE_ICU
    static const size_t MAX_LANG_LENGTH = 128;
    int32_t available_locales_count = ucol_countAvailable();
    for (int32_t i = 0; i < available_locales_count; ++i)
    {
        std::string locale_name = ucol_getAvailable(i);
        UChar lang_buffer[MAX_LANG_LENGTH];
        char normal_buf[MAX_LANG_LENGTH];
        UErrorCode status = U_ZERO_ERROR;

        /// All names will be in English language
        int32_t lang_length = uloc_getDisplayLanguage(
            locale_name.c_str(), "en", lang_buffer, MAX_LANG_LENGTH, &status);
        std::optional<std::string> lang;

        if (!U_FAILURE(status))
        {
            /// Convert language name from UChar array to normal char array.
            /// We use English language for name, so all UChar's length is equal to sizeof(char)
            u_UCharsToChars(lang_buffer, normal_buf, lang_length);
            lang.emplace(std::string(normal_buf, lang_length));
        }

        locales_map.emplace(Poco::toLower(locale_name), LocaleAndLanguage{locale_name, lang});
    }

#endif
}

const AvailableCollationLocales & AvailableCollationLocales::instance()
{
    static AvailableCollationLocales instance;
    return instance;
}

AvailableCollationLocales::LocalesVector AvailableCollationLocales::getAvailableCollations() const
{
    LocalesVector result;
    for (const auto & name_and_locale : locales_map)
        result.push_back(name_and_locale.second);

    auto comparator = [] (const LocaleAndLanguage & f, const LocaleAndLanguage & s)
    {
        return f.locale_name < s.locale_name;
    };
    ::sort(result.begin(), result.end(), comparator);

    return result;
}

bool AvailableCollationLocales::isCollationSupported(const std::string & locale_name) const
{
    /// We support locale names in any case, so we have to convert all to lower case
    return locales_map.contains(Poco::toLower(locale_name));
}

#if USE_ICU
/// The ranks of the ASCII bytes in one collation, see `compareByRanks`.
struct CollationRanks
{
    /// How `Collator::compare` orders strings whose bytes have ranks and the same primary ranks up to the first pair of
    /// different bytes (these differ only in case).
    enum class TieOrder : unsigned char
    {
        /// ICU decides from that pair on.
        Icu,
        /// Strings of the same length are ordered by the first pair of bytes with different tie ranks, or are equal.
        Ranks,
        /// Strings of the same length are equal.
        Equal,
    };

    /// For each byte, the order of its primary weight among the ASCII bytes, or 0 if a comparison reaching it needs ICU.
    std::array<unsigned char, 256> primary{};
    /// The rank of a contraction starter whose contractions all continue with a non-ASCII character. It is valid where
    /// the starter is followed by an ASCII byte or ends the string, because no contraction can start there.
    std::array<unsigned char, 256> conditional{};
    /// Ranked bytes with the same primary weight, ordered by the level that orders them: the case level if the collation
    /// has one, otherwise the tertiary level (case). Used if `ties` is `Ranks`.
    std::array<unsigned char, 256> tie{};
    TieOrder ties = TieOrder::Icu;
    /// Whether ICU can start comparing two strings at this byte if they are equal up to it: the byte is in no contraction
    /// or prefix rule, and is not a digit with numeric collation.
    std::array<bool, 256> cut_safe{};
};

namespace
{

using TieOrder = CollationRanks::TieOrder;

struct USetDeleter
{
    void operator()(USet * set) const { uset_close(set); }
};
using USetPtr = std::unique_ptr<USet, USetDeleter>;

struct UCollatorDeleter
{
    void operator()(UCollator * collator) const { ucol_close(collator); }
};

void checkStatus(const std::string & locale, UErrorCode status)
{
    if (U_FAILURE(status))
        throw DB::Exception(DB::ErrorCodes::COLLATION_COMPARISON_FAILED, "Cannot prepare collation '{}': {}", locale, u_errorName(status));
}

USetPtr openEmptySet(const std::string & locale)
{
    USetPtr set(uset_openEmpty());
    if (!set)
        throw DB::Exception(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot prepare collation '{}': cannot allocate a set", locale);
    return set;
}

/// The parts of the sort key of one character: the primary weight, then the secondary, case and tertiary ones as far as
/// the collation compares them.
struct SortKeyLevels
{
    std::string primary;
    std::string secondary;
    std::string case_level;
    std::string tertiary;
};

/// Returns false if the sort key does not fit the buffer.
bool getSortKeyLevels(
    const std::string & locale, const UCollator * collator, unsigned char c, bool secondary, bool case_level, bool tertiary, SortKeyLevels & levels)
{
    const UChar uchar = c;
    uint8_t sort_key[64];
    const int32_t key_length = ucol_getSortKey(collator, &uchar, 1, sort_key, static_cast<int32_t>(sizeof(sort_key)));
    if (key_length <= 0)
        throw DB::Exception(DB::ErrorCodes::COLLATION_COMPARISON_FAILED, "Cannot prepare collation '{}': cannot get a sort key", locale);
    if (key_length > static_cast<int32_t>(sizeof(sort_key)))
        return false;
    /// The levels are separated by 01 and the key ends with 00. The case level comes after the secondary one.
    std::string * parts[4] = {&levels.primary};
    size_t num_parts = 1;
    if (secondary)
        parts[num_parts++] = &levels.secondary;
    if (case_level)
        parts[num_parts++] = &levels.case_level;
    if (tertiary)
        parts[num_parts++] = &levels.tertiary;
    size_t level = 0;
    for (int32_t i = 0; i < key_length && sort_key[i] != 0 && level < num_parts; ++i)
    {
        if (sort_key[i] == 1)
            ++level;
        else
            parts[level]->push_back(static_cast<char>(sort_key[i]));
    }
    return true;
}

int collateSingleBytes(const std::string & locale, const UCollator * collator, unsigned char c1, unsigned char c2)
{
    const char str1 = static_cast<char>(c1);
    const char str2 = static_cast<char>(c2);
    UErrorCode status = U_ZERO_ERROR;
    const UCollationResult result = ucol_strcollUTF8(collator, &str1, 1, &str2, 1, &status);
    checkStatus(locale, status);
    return result;
}

/// Ranks the ASCII bytes by their primary collation weights. A byte gets no rank (0) if its collation elements can
/// depend on its neighbours or if it has no single primary weight: the first character of a contraction that can
/// continue with an ASCII character (e.g. 'c' of the Czech "ch"), the character a prefix rule applies to, an expansion,
/// a byte without a primary weight (a control character, or a space or punctuation with "alternate = shifted"), and a
/// digit with numeric collation. Non-ASCII bytes never get a rank.
CollationRanks computeRanks(const std::string & locale, const UCollator * collator)
{
    CollationRanks ranks;

    USetPtr contractions = openEmptySet(locale);
    USetPtr contractions_and_prefixes = openEmptySet(locale);
    USetPtr expansions = openEmptySet(locale);
    UErrorCode status = U_ZERO_ERROR;
    ucol_getContractionsAndExpansions(collator, contractions.get(), expansions.get(), /* addPrefixes = */ false, &status);
    checkStatus(locale, status);
    ucol_getContractionsAndExpansions(collator, contractions_and_prefixes.get(), nullptr, /* addPrefixes = */ true, &status);
    checkStatus(locale, status);
    const bool numeric = ucol_getAttribute(collator, UCOL_NUMERIC_COLLATION, &status) == UCOL_ON;
    checkStatus(locale, status);
    const UColAttributeValue strength = ucol_getAttribute(collator, UCOL_STRENGTH, &status);
    checkStatus(locale, status);
    const bool case_level = ucol_getAttribute(collator, UCOL_CASE_LEVEL, &status) == UCOL_ON;
    checkStatus(locale, status);
    const bool secondary_level = strength != UCOL_PRIMARY;
    const bool tertiary_level = secondary_level && strength != UCOL_SECONDARY;

    std::array<bool, 128> excluded{};
    std::array<bool, 128> starter{};
    std::array<bool, 128> continued_by_ascii{};
    std::array<bool, 128> in_context{};
    auto exclude = [&](const USet * set, bool prefix_rules)
    {
        for (UChar32 c = 0; c < 128; ++c)
            if (uset_contains(set, c))
                excluded[static_cast<size_t>(c)] = in_context[static_cast<size_t>(c)] = true;
        const int32_t string_count = uset_getStringCount(set);
        for (int32_t i = 0; i < string_count; ++i)
        {
            int32_t length = 0;
            const UChar * str = uset_getString(set, i, &length);
            if (!str)
                throw DB::Exception(DB::ErrorCodes::COLLATION_COMPARISON_FAILED, "Cannot prepare collation '{}': cannot get a contraction", locale);
            if (length == 0)
                continue;
            for (int32_t j = 0; j < length; ++j)
                if (str[j] < 128)
                    in_context[static_cast<size_t>(str[j])] = true;
            if (prefix_rules)
            {
                /// A string that is only in the set with prefixes is a prefix rule: the mapping of its last character
                /// depends on the preceding ones (e.g. the middle dot after 'l' in the root collation).
                if (!uset_containsString(contractions.get(), str, length) && str[length - 1] < 128)
                    excluded[static_cast<size_t>(str[length - 1])] = true;
            }
            else if (str[0] < 128)
            {
                starter[static_cast<size_t>(str[0])] = true;
                if (length > 1 && str[1] < 128)
                    continued_by_ascii[static_cast<size_t>(str[0])] = true;
            }
        }
    };
    exclude(contractions.get(), false);
    exclude(contractions_and_prefixes.get(), true);
    for (UChar32 c = 0; c < 128; ++c)
        if (uset_contains(expansions.get(), c))
            excluded[static_cast<size_t>(c)] = true;
    for (size_t c = 0; c < 128; ++c)
        if (starter[c] && continued_by_ascii[c])
            excluded[c] = true;

    DB::VectorWithMemoryTracking<std::pair<SortKeyLevels, unsigned char>> levels;
    for (unsigned char c = 0; c < 128; ++c)
    {
        SortKeyLevels byte_levels;
        if (excluded[c] || (numeric && c >= '0' && c <= '9')
            || !getSortKeyLevels(locale, collator, c, secondary_level, case_level, tertiary_level, byte_levels))
            continue;
        if (!byte_levels.primary.empty())
            levels.emplace_back(std::move(byte_levels), c);
    }

    std::array<unsigned char, 128> rank{};
    ::sort(levels.begin(), levels.end(), [](const auto & a, const auto & b) { return a.first.primary < b.first.primary; });
    for (size_t i = 0; i < levels.size(); ++i)
    {
        const bool new_weight = i == 0 || levels[i].first.primary != levels[i - 1].first.primary;
        rank[levels[i].second] = static_cast<unsigned char>((i == 0 ? 0 : rank[levels[i - 1].second]) + (new_weight ? 1 : 0));
    }

    /// ICU's Latin fast path can disagree with the sort keys, e.g. for digit reorderings. So `ucol_strcollUTF8` must
    /// order every two ranked bytes as their ranks do, otherwise the locale gets no ranks.
    for (size_t c1 = 0; c1 < 128; ++c1)
    {
        for (size_t c2 = 0; c2 < 128; ++c2)
        {
            if (rank[c1] == 0 || rank[c2] == 0 || rank[c1] == rank[c2])
                continue;
            const int result = collateSingleBytes(locale, collator, static_cast<unsigned char>(c1), static_cast<unsigned char>(c2));
            if (result == UCOL_EQUAL || (result == UCOL_LESS) != (rank[c1] < rank[c2]))
                return ranks;
        }
    }

    for (size_t c = 0; c < 128; ++c)
    {
        (starter[c] ? ranks.conditional : ranks.primary)[c] = rank[c];
        ranks.cut_safe[c] = !in_context[c] && !(numeric && c >= '0' && c <= '9');
    }

    /// Two strings of ranked bytes with the same primary weight at every position (a tie) differ only in the lower levels
    /// of those bytes. If all ranked bytes have the same secondary weight (ASCII has no accents), the secondary level of
    /// a tie is equal in either direction (French accent order reverses it), and a tie is decided by the case level if
    /// the collation has one, else by the tertiary level, else it is equal. ICU decides ties at quaternary or identical
    /// strength, if the secondary weights differ, and if a case level cannot tell apart bytes with different tertiary
    /// weights.
    if (levels.empty() || (strength != UCOL_PRIMARY && strength != UCOL_SECONDARY && strength != UCOL_TERTIARY))
        return ranks;
    for (const auto & [byte_levels, c] : levels)
        if (byte_levels.secondary != levels.front().first.secondary)
            return ranks;
    const bool order_ties = case_level || tertiary_level;
    if (order_ties)
    {
        auto tie_level = [&](const SortKeyLevels & byte_levels) -> const std::string &
        {
            return case_level ? byte_levels.case_level : byte_levels.tertiary;
        };
        if (case_level && tertiary_level)
            for (size_t i = 1; i < levels.size(); ++i)
                for (size_t j = 0; j < i; ++j)
                    if (rank[levels[i].second] == rank[levels[j].second] && levels[i].first.case_level == levels[j].first.case_level
                        && levels[i].first.tertiary != levels[j].first.tertiary)
                        return ranks;
        ::sort(levels.begin(), levels.end(), [&](const auto & a, const auto & b) { return tie_level(a.first) < tie_level(b.first); });
        for (size_t i = 0; i < levels.size(); ++i)
        {
            const bool new_weight = i == 0 || tie_level(levels[i].first) != tie_level(levels[i - 1].first);
            ranks.tie[levels[i].second] = static_cast<unsigned char>((i == 0 ? 0 : ranks.tie[levels[i - 1].second]) + (new_weight ? 1 : 0));
        }
    }
    /// Without a case or tertiary level all tie ranks are 0, so ICU must compare every two bytes of one primary rank as equal.
    for (size_t c1 = 0; c1 < 128; ++c1)
    {
        for (size_t c2 = 0; c2 < 128; ++c2)
        {
            if (c1 == c2 || rank[c1] == 0 || rank[c1] != rank[c2])
                continue;
            const int result = collateSingleBytes(locale, collator, static_cast<unsigned char>(c1), static_cast<unsigned char>(c2));
            const int expected = ranks.tie[c1] < ranks.tie[c2] ? -1 : (ranks.tie[c1] > ranks.tie[c2] ? 1 : 0);
            if (result != expected)
                return ranks;
        }
    }
    ranks.ties = order_ties ? TieOrder::Ranks : TieOrder::Equal;
    return ranks;
}

/// Computed once per locale name. Bounded, because a query can name any keyword variant.
const CollationRanks & getRanks(const std::string & locale, const UCollator * collator)
{
    static constexpr size_t max_locales = 1024;
    static const CollationRanks no_ranks;
    static std::mutex mutex;
    static DB::UnorderedMapWithMemoryTracking<std::string, std::unique_ptr<const CollationRanks>> ranks_by_locale;

    /// ICU ignores unknown keywords, so a longer name only makes a longer key.
    if (locale.size() > ULOC_FULLNAME_CAPACITY)
        return no_ranks;

    std::lock_guard lock(mutex);
    if (auto it = ranks_by_locale.find(locale); it != ranks_by_locale.end())
        return *it->second;
    if (ranks_by_locale.size() >= max_locales)
        return no_ranks;
    const CollationRanks computed = computeRanks(locale, collator);
    /// Lives as long as the process, not the query that first named this locale.
    ServerOwnedMemoryScope not_charged_to_the_query;
    return *ranks_by_locale.emplace(locale, std::make_unique<const CollationRanks>(computed)).first->second;
}

/// The rank of `str[pos]`, or 0 if the comparison needs ICU there.
ALWAYS_INLINE unsigned char rankAt(const CollationRanks & ranks, const char * str, size_t length, size_t pos)
{
    const auto byte = static_cast<unsigned char>(str[pos]);
    if (const unsigned char rank = ranks.primary[byte])
        return rank;
    if (pos + 1 == length || static_cast<unsigned char>(str[pos + 1]) < 0x80)
        return ranks.conditional[byte];
    return 0;
}

/// Returned by `compareByRanks` if ICU must compare the strings.
constexpr int undecided = 2;

/// The last byte at most 8 bytes before `length` where ICU can start comparing two strings whose first `length` bytes are
/// equal ASCII, or 0.
size_t resumePosition(const CollationRanks & ranks, const char * str, size_t length)
{
    for (size_t pos = length; pos > 0 && length - pos < 8; --pos)
        if (ranks.cut_safe[static_cast<unsigned char>(str[pos - 1])])
            return pos - 1;
    return 0;
}

/// The collation compares all primary weights before any secondary or tertiary one, and a ranked byte has one primary
/// weight that does not depend on its neighbours. So while both strings have ranked bytes, the first pair of bytes with
/// different ranks decides the comparison at every strength. ICU is needed only for a byte without a rank, or for a pair
/// of different bytes with the same primary weight when `ties` cannot order them. Then ICU compares the strings from
/// `resume`, so that it does not compare their equal beginning again.
NO_INLINE int compareByRanks(const CollationRanks & ranks, const char * str1, size_t length1, const char * str2, size_t length2, size_t & resume)
{
    const size_t min_length = std::min(length1, length2);
    size_t pos = 0;
    bool same_bytes = true;
    size_t first_difference = 0;
    auto give_up = [&](size_t equal_ascii_length)
    {
        resume = resumePosition(ranks, str1, equal_ascii_length);
        return undecided;
    };
    if (min_length >= 8 && unalignedLoad<UInt64>(str1) == unalignedLoad<UInt64>(str2))
    {
        /// A long equal prefix, e.g. equal strings: skip it a word at a time. ICU decides if the prefix or the first
        /// different bytes are not ASCII. Otherwise no contraction can start in the prefix, so each of its bytes needs a
        /// primary or conditional rank.
        UInt64 ascii_bits = unalignedLoad<UInt64>(str1);
        pos = 8;
        bool found_difference = false;
        while (pos + 8 <= min_length)
        {
            const UInt64 word1 = unalignedLoad<UInt64>(str1 + pos);
            const UInt64 word2 = unalignedLoad<UInt64>(str2 + pos);
            if (word1 != word2)
            {
                /// The bytes up to and including the first different one.
                const UInt64 different = word1 ^ word2;
                size_t equal_bytes = 0;
                UInt64 mask = 0;
                if constexpr (std::endian::native == std::endian::little)
                {
                    equal_bytes = static_cast<size_t>(std::countr_zero(different)) / 8;
                    mask = ~0ULL >> (56 - 8 * equal_bytes);
                }
                else
                {
                    equal_bytes = static_cast<size_t>(std::countl_zero(different)) / 8;
                    mask = ~0ULL << (56 - 8 * equal_bytes);
                }
                ascii_bits |= (word1 | word2) & mask;
                pos += equal_bytes;
                found_difference = true;
                break;
            }
            ascii_bits |= word1;
            pos += 8;
        }
        if (!found_difference)
        {
            while (pos < min_length && str1[pos] == str2[pos])
            {
                ascii_bits |= static_cast<UInt8>(str1[pos]);
                ++pos;
            }
            if (pos == min_length && length1 == length2)
                return 0; /// ICU also compares equal bytes as equal at every strength
            if (pos < length1)
                ascii_bits |= static_cast<UInt8>(str1[pos]);
            if (pos < length2)
                ascii_bits |= static_cast<UInt8>(str2[pos]);
        }
        if (ascii_bits & 0x8080808080808080ULL)
        {
            size_t equal_ascii_length = 0;
            while (equal_ascii_length + 8 <= pos && !(unalignedLoad<UInt64>(str1 + equal_ascii_length) & 0x8080808080808080ULL))
                equal_ascii_length += 8;
            while (equal_ascii_length < pos && static_cast<unsigned char>(str1[equal_ascii_length]) < 0x80)
                ++equal_ascii_length;
            return give_up(equal_ascii_length);
        }
        for (size_t i = 0; i < pos; ++i)
        {
            const auto byte = static_cast<unsigned char>(str1[i]);
            if (ranks.primary[byte] == 0 && ranks.conditional[byte] == 0)
                return give_up(pos);
        }
    }
    for (; pos < min_length; ++pos)
    {
        const unsigned char byte1 = static_cast<unsigned char>(str1[pos]);
        const unsigned char byte2 = static_cast<unsigned char>(str2[pos]);
        unsigned char rank1 = ranks.primary[byte1];
        if (byte1 == byte2)
        {
            if (rank1 == 0 && (!rankAt(ranks, str1, length1, pos) || !rankAt(ranks, str2, length2, pos)))
                return give_up(same_bytes ? pos : first_difference);
            continue;
        }
        if (rank1 == 0 && (rank1 = rankAt(ranks, str1, length1, pos)) == 0)
            return give_up(same_bytes ? pos : first_difference);
        unsigned char rank2 = ranks.primary[byte2];
        if (rank2 == 0 && (rank2 = rankAt(ranks, str2, length2, pos)) == 0)
            return give_up(same_bytes ? pos : first_difference);
        if (rank1 != rank2)
            return rank1 < rank2 ? -1 : 1;
        if (ranks.ties == TieOrder::Icu)
            return give_up(same_bytes ? pos : first_difference);
        if (same_bytes)
            first_difference = pos;
        same_bytes = false;
    }
    if (length1 == length2)
    {
        if (same_bytes || ranks.ties == TieOrder::Equal)
            return 0;
        for (size_t i = 0; i < min_length; ++i)
        {
            const unsigned char tie1 = ranks.tie[static_cast<unsigned char>(str1[i])];
            const unsigned char tie2 = ranks.tie[static_cast<unsigned char>(str2[i])];
            if (tie1 != tie2)
                return tie1 < tie2 ? -1 : 1;
        }
        return 0;
    }
    /// The primary weights of the shorter string are a prefix of those of the longer one, whose next byte has one more.
    if (length1 < length2 ? rankAt(ranks, str2, length2, min_length) : rankAt(ranks, str1, length1, min_length))
        return length1 < length2 ? -1 : 1;
    return give_up(same_bytes ? min_length : first_difference);
}

ALWAYS_INLINE int collate(const UCollator * collator, const char * str1, size_t length1, const char * str2, size_t length2)
{
    UErrorCode status = U_ZERO_ERROR;
    const UCollationResult result = ucol_strcollUTF8(
        collator, str1, static_cast<int32_t>(length1), str2, static_cast<int32_t>(length2), &status);
    if (U_FAILURE(status))
        throw DB::Exception(DB::ErrorCodes::COLLATION_COMPARISON_FAILED, "ICU collation comparison failed with error code: {}",
                            std::string(u_errorName(status)));
    /// UCOL_LESS = -1, UCOL_EQUAL = 0, UCOL_GREATER = 1.
    return result;
}

}
#endif

Collator::Collator(const std::string & locale_)
    : locale(Poco::toLower(locale_))
{
#if USE_ICU
    /// ICU locales can have settings and keywords, e.g. 'tr-u-kn-true-ka-shifted' is 'Turkish' with keywords.
    /// See https://peter.eisentraut.org/blog/2023/05/16/overview-of-icu-collation-settings for details.
    /// Remove these as AvailableCollationLocales only knows the base names.
    static const size_t MAX_BASE_NAME_LENGTH = 128;
    char base_name_buf[MAX_BASE_NAME_LENGTH];
    UErrorCode status = U_ZERO_ERROR;
    size_t base_name_length = uloc_getBaseName(locale.c_str(), base_name_buf, MAX_BASE_NAME_LENGTH, &status);
    if (U_FAILURE(status))
        throw DB::Exception(DB::ErrorCodes::UNSUPPORTED_COLLATION_LOCALE, "Failed to get base name for locale: {}. Error: {}", locale, u_errorName(status));
    std::string base_locale = {base_name_buf, base_name_length};

    /// We check it here, because ucol_open will fallback to default locale for
    /// almost all random names.
    if (!AvailableCollationLocales::instance().isCollationSupported(base_locale))
        throw DB::Exception(DB::ErrorCodes::UNSUPPORTED_COLLATION_LOCALE, "Unsupported collation locale: {}", locale);

    collator = ucol_open(locale.c_str(), &status);
    if (U_FAILURE(status))
    {
        ucol_close(collator);
        throw DB::Exception(DB::ErrorCodes::UNSUPPORTED_COLLATION_LOCALE, "Failed to open locale: {} with error: {}", locale, u_errorName(status));
    }

    std::unique_ptr<UCollator, UCollatorDeleter> collator_guard(collator);
    ranks = &getRanks(locale, collator);
    std::ignore = collator_guard.release();
#else
    throw DB::Exception(DB::ErrorCodes::SUPPORT_IS_DISABLED,
                        "Collations support is disabled, because ClickHouse was built without ICU library");
#endif
}


Collator::~Collator() // NOLINT
{
#if USE_ICU
    ucol_close(collator);
#endif
}

int Collator::compare(const char * str1, size_t length1, const char * str2, size_t length2) const
{
#if USE_ICU
    /// ICU takes `int32_t` lengths and reads a negative one as a NUL-terminated string.
    static constexpr size_t max_length = std::numeric_limits<int32_t>::max();
    if (length1 > max_length || length2 > max_length)
        throw DB::Exception(DB::ErrorCodes::TOO_LARGE_STRING_SIZE,
                            "Cannot compare a string of {} bytes with collation '{}', the maximum is {} bytes",
                            std::max(length1, length2), locale, max_length);

    /// The ranks decide most comparisons of ASCII text, see `compareByRanks`. ICU decides the rest.
    size_t resume = 0;
    int result = undecided;
    if (length1 == 0 || length2 == 0 || ((static_cast<unsigned char>(str1[0]) | static_cast<unsigned char>(str2[0])) & 0x80) == 0)
        result = compareByRanks(*ranks, str1, length1, str2, length2, resume);
    if (result == undecided)
        result = collate(collator, str1 + resume, length1 - resume, str2 + resume, length2 - resume);

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// The ranks and the resume point must not change ICU's result on the whole strings.
    if (const int expected = collate(collator, str1, length1, str2, length2); result != expected)
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Collation '{}' compares {} and {} as {}, but ICU compares them as {}",
            locale,
            DB::quoteString(std::string_view(str1, length1)),
            DB::quoteString(std::string_view(str2, length2)),
            result,
            expected);
#endif
    return result;
#else
    (void)str1;
    (void)length1;
    (void)str2;
    (void)length2;
    return 0;
#endif
}

const std::string & Collator::getLocale() const
{
    return locale;
}

#pragma clang diagnostic pop
