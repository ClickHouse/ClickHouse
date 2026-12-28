#include <Common/ICUBreakIterator.h>

#if USE_ICU

#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <unicode/utext.h>

#include <limits>
#include <memory>

/// ICU renames its entry points via self-referential macros (e.g. `u_errorName` expands to
/// `U_ICU_ENTRY_POINT_RENAME(u_errorName)`), which trips `-Wdisabled-macro-expansion`.
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_STRING_SIZE;
}

ICUBreakIterator & ICUBreakIterator::get(UBreakIteratorType type, const String & locale)
{
    static constexpr size_t max_cached_iterators = 32;
    thread_local UnorderedMapWithMemoryTracking<String, std::unique_ptr<ICUBreakIterator>> iterators[UBRK_SENTENCE + 1];

    auto & cache = iterators[type];
    auto it = cache.find(locale);
    if (it == cache.end())
    {
        /// Coarse bound: the locale comes from user SQL, so cap per-thread state. Cleared entries are
        /// lazily re-created on their next use.
        if (cache.size() >= max_cached_iterators)
            cache.clear();

        UErrorCode status = U_ZERO_ERROR;
        std::unique_ptr<ICUBreakIterator> break_iterator(new ICUBreakIterator);
        break_iterator->iterator = ubrk_open(type, locale.c_str(), nullptr, 0, &status);
        if (U_FAILURE(status))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot create ICU break iterator for locale '{}': {}", locale, u_errorName(status));
        it = cache.emplace(locale, std::move(break_iterator)).first;
    }
    return *it->second;
}

ICUBreakIterator::~ICUBreakIterator()
{
    ubrk_close(iterator);
    if (text)
        utext_close(text);
}

void ICUBreakIterator::setText(const char * data, size_t size)
{
    if (size > static_cast<size_t>(std::numeric_limits<Int32>::max()))
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "ICU cannot break a text larger than {} bytes", std::numeric_limits<Int32>::max());

    text_data = nullptr;
    UErrorCode status = U_ZERO_ERROR;
    text = utext_openUTF8(text, data, static_cast<int64_t>(size), &status);
    ubrk_setUText(iterator, text, &status);
    if (U_FAILURE(status))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set the text of an ICU break iterator: {}", u_errorName(status));
    text_data = data;
}

Int32 ICUBreakIterator::following(size_t pos)
{
    return ubrk_following(iterator, static_cast<Int32>(pos));
}

Int32 ICUBreakIterator::ruleStatus() const
{
    return ubrk_getRuleStatus(iterator);
}

}

#endif
