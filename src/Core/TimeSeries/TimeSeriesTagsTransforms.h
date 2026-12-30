#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/re2.h>
#include <Core/TimeSeries/TimeSeriesTagNamesAndValues.h>

#include <span>


/// Transformations of a set of tags to another set of tags.
/// The sets of tags are sorted by tag name and contain no tags with empty values.
/// The transformations don't use the query context.
/// The strings passed to a constructor must be kept alive while the transformation is used.
namespace DB::TimeSeriesTagsTransforms
{

using TagNamesAndValues = TimeSeriesTagNamesAndValues;
using TagNamesAndValuesPtr = TimeSeriesTagNamesAndValuesPtr;

/// Removes a specified tag.
class RemoveTag
{
public:
    explicit RemoveTag(const String & tag_to_remove_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & old_tags) const;

private:
    std::string_view tag_to_remove;
};

/// Removes specified tags.
class RemoveTags
{
public:
    explicit RemoveTags(const Strings & tags_to_remove_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & old_tags) const;

private:
    UnorderedSetWithMemoryTracking<std::string_view> tags_to_remove;
};

/// Removes all tags except specified ones.
class RemoveAllTagsExcept
{
public:
    explicit RemoveAllTagsExcept(const Strings & tags_to_keep_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & old_tags) const;

private:
    UnorderedSetWithMemoryTracking<std::string_view> tags_to_keep;
};

/// Copies a specified tag from `src_tags` to `dest_tags`, replacing its previous value in `dest_tags`.
/// If there is no such tag in `src_tags` then it's removed from `dest_tags` as well.
class CopyTag
{
public:
    explicit CopyTag(const String & tag_to_copy_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & dest_tags, const TagNamesAndValuesPtr & src_tags) const;

private:
    std::string_view tag_to_copy;
};

/// Copies specified tags from `src_tags` to `dest_tags`, replacing their previous values in `dest_tags`.
/// The tags which aren't present in `src_tags` are removed from `dest_tags` as well.
class CopyTags
{
public:
    explicit CopyTags(const Strings & tags_to_copy_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & dest_tags, const TagNamesAndValuesPtr & src_tags);

private:
    VectorWithMemoryTracking<std::pair<std::string_view, std::string_view>> tags_to_copy;
    UnorderedMapWithMemoryTracking<std::string_view, size_t> positions_in_tags_to_copy;
    size_t num_tags_to_copy;
};

/// Joins the values of all the `src_tags` using `separator` and sets the tag `dest_tag` to the joined value.
/// Implements the logic of the PromQL function `label_join`.
class JoinTags
{
public:
    JoinTags(const String & dest_tag_, const String & separator_, const Strings & src_tags_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & old_tags);

private:
    std::string_view dest_tag;
    std::string_view separator;
    UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<size_t>> positions_in_src_tags;
    VectorWithMemoryTracking<std::string_view> src_values;
    size_t separators_total_length;
};

/// Matches the regular expression `regex` against the value of the tag `src_tag`.
/// If it matches, the tag `dest_tag` is set to the expansion of `replacement`,
/// otherwise the tags are returned unchanged.
/// Implements the logic of the PromQL function `label_replace`.
class ReplaceTag
{
public:
    ReplaceTag(const String & dest_tag_, const String & replacement_, const String & src_tag_, const String & regex_);
    TagNamesAndValuesPtr operator()(const TagNamesAndValuesPtr & old_tags);

private:
    /// Parses a replacement pattern using the same rules as Prometheus label_replace() function:
    /// - `$$` is a literal `$`.
    /// - `$name` and `${name}` reference a capture group, where `name` is the longest
    ///   run of letters, digits, and underscores after `$` (or until `}` for the braced form).
    /// - If `name` is purely decimal digits AND not a multi-digit string with a leading zero
    ///   (so "0", "1", "11" qualify but "01" does not), it's a numeric group reference;
    ///   otherwise it's a named-group reference.
    /// - `$` followed by invalid name characters or an unmatched `${...` is treated as literal text.
    void parseReplacementPattern(std::string_view replacement_);

    void addTextFragment(std::string_view text);
    void addTextFragment(char c);

    /// Adds a fragment for a `$name` / `${name}` reference.
    /// A name made entirely of decimal digits with no leading zero (single "0" is fine) is treated
    /// as a numeric group, otherwise it's a named-group.
    void addCapturingGroupFragment(std::string_view name);
    void addCapturingGroupFragment(int capturing_group);

    std::string_view dest_tag;
    std::string_view src_tag;
    re2::RE2 regex;

    struct ReplacementFragment
    {
        String text;
        int capturing_group = -1;
        std::span<const int> named_groups = {};
    };

    UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<int>> groups_by_name;
    VectorWithMemoryTracking<ReplacementFragment> replacement_fragments;
    VectorWithMemoryTracking<std::string_view> submatches;
};

}
