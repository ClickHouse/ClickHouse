#pragma once

#include <Interpreters/AdaptiveSet/Prefilter/StringTagFilter.h>

#include <memory>
#include <span>


namespace DB
{

/// The keys of a set of strings (see `FingerprintEncoding::Kind::Strings`): their fingerprints in `Table`, a
/// `HashSet` or a `RegionHashSet`, and the filter of the tags of the long strings among them. The table
/// alone answers every probe; the filter settles most absent long strings before their SipHash (see
/// `FingerprintEncoding::containsStrings`).
template <typename Table>
struct TaggedStrings
{
    using key_type = typename Table::key_type;

    std::unique_ptr<Table> table;
    std::unique_ptr<StringTagFilter> tag_filter;

    void containsBatch(std::span<const key_type> fingerprints, std::span<UInt8> found) const { table->containsBatch(fingerprints, found); }

    [[nodiscard]] size_t size() const { return table->size(); }

    /// Returns the bytes of the table and of the filter.
    [[nodiscard]] size_t getBufferSizeInBytes() const { return table->getBufferSizeInBytes() + tag_filter->allocatedBytes(); }

    template <typename Function>
    void forEachValue(Function && function) const
    {
        table->forEachValue(function);
    }
};

template <typename T>
inline constexpr bool is_tagged_strings = false;

template <typename Table>
inline constexpr bool is_tagged_strings<TaggedStrings<Table>> = true;

}
