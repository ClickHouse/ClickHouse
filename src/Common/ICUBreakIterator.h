#pragma once

#include "config.h"

#if USE_ICU

#include <base/types.h>
#include <unicode/ubrk.h>

namespace DB
{

/// An ICU break iterator over UTF-8 text, with the positions in bytes. One per thread, type and locale: an iterator is
/// stateful and not thread-safe, and creating one for every text is slow.
class ICUBreakIterator
{
public:
    /// Throws `BAD_ARGUMENTS` if there is no iterator for the locale.
    static ICUBreakIterator & get(UBreakIteratorType type, const String & locale);

    ~ICUBreakIterator();

    /// Throws `TOO_LARGE_STRING_SIZE` above 2 GiB: the positions of ICU are 32-bit.
    void setText(const char * data, size_t size);
    bool hasText(const char * data) const { return text_data == data; }

    /// The first boundary after `pos`, or `UBRK_DONE` at the end of the text.
    Int32 following(size_t pos) { return ubrk_following(iterator, static_cast<Int32>(pos)); }

    /// The status of the rule of the last boundary, e.g. whether a word is a number or letters.
    [[nodiscard]] Int32 ruleStatus() const { return ubrk_getRuleStatus(iterator); }

private:
    explicit ICUBreakIterator(UBreakIterator * iterator_) : iterator(iterator_) {}

    UBreakIterator * iterator;
    UText * text = nullptr;
    const char * text_data = nullptr;
};

}

#endif
