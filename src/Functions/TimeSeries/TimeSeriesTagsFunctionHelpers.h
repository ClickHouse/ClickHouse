#pragma once

#include <Columns/IColumn_fwd.h>
#include <Interpreters/ContextTimeSeriesTagsCollector.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <span>
#include <string_view>


namespace DB
{
    struct ColumnWithTypeAndName;
    using ColumnsWithTypeAndName = VectorWithMemoryTracking<ColumnWithTypeAndName>;
}


namespace DB::TimeSeriesTagsFunctionHelpers
{
using TagNamesAndValues = ContextTimeSeriesTagsCollector::TagNamesAndValues;
using TagNamesAndValuesPtr = ContextTimeSeriesTagsCollector::TagNamesAndValuesPtr;
using Group = ContextTimeSeriesTagsCollector::Group;

/// Returns the tags collector of the query and records its use in the record of `context` (see `DistributedPlanLocalObject`).
std::shared_ptr<ContextTimeSeriesTagsCollector> getQueryTagsCollector(const ContextPtr & context);

/// Checks the types of specified function arguments containing names and values of tags.
/// The first of these arguments is an argument containing an array of tuples Array(Tuple(String, String)),
/// and zero or even number of other arguments contain separate pairs name & value.
/// It looks like this: [('tag_name1', 'tag_value1'), ...], 'tag_name2', 'tag_value2', ...
void checkArgumentTypesForTagNamesAndValues(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index);

/// Extracts names and values of tags from specified function arguments.
/// The first of these arguments is an argument containing an array of tuples Array(Tuple(String, String)),
/// and zero or even number of other arguments contain separate pairs name & value.
/// It looks like this: [('tag_name1', 'tag_value1'), ...], 'tag_name2', 'tag_value2', ...
VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index);

/// The same tags as extractTagNamesAndValuesFromArguments() returns, kept as references to the argument columns.
/// getTags() copies the tags of a row. If `with_separate_tags` is false, only the tags array argument is used.
class TagNamesAndValuesRefs : public ContextTimeSeriesTagsCollector::ITagsSource
{
public:
    TagNamesAndValuesRefs(
        std::string_view function_name,
        const ColumnsWithTypeAndName & arguments,
        size_t start_argument_index,
        bool with_separate_tags = true);
    ~TagNamesAndValuesRefs() override;

    [[nodiscard]] size_t size() const { return offsets.size(); }

    [[nodiscard]] TagNamesAndValuesPtr getTags(size_t row) const override;
    [[nodiscard]] bool hasTags(size_t row, const TagNamesAndValues & other_tags) const override;

private:
    using TagRef = std::pair<std::string_view, std::string_view>;
    [[nodiscard]] std::span<const TagRef> getRow(size_t row) const;

    /// Keeps alive the converted columns which `tags` refer to.
    Columns columns_holder;

    /// The tags of row `i` are tags[offsets[i - 1] .. offsets[i]), sorted by name, without duplicates and empty values.
    VectorWithMemoryTracking<TagRef> tags;
    VectorWithMemoryTracking<size_t> offsets;
};

/// Checks the type of a function argument containing a group.
/// Group is an integer (UInt64) which is used to identify a set of tags.
void checkArgumentTypeForGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Extracts a group from a function argument.
/// Group is an integer (UInt64) which is used to identify a set of tags.
VectorWithMemoryTracking<Group> extractGroupFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool return_single_element_if_const_column = false);

/// Checks the type of a function argument containing either a tags array or a group.
/// A tags array is a set of tags specified as Map(String, String) or Array(Tuple(String, String)).
void checkArgumentTypeForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the types of two function arguments, each containing either a tags array or a group.
/// The arguments must be of the same kind: either both tags arrays or both groups.
void checkArgumentTypesForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t first_argument_index, size_t second_argument_index);

/// Extracts sets of tags from a function argument containing a tags array.
/// Each returned set of tags is sorted by tag name, and tags with empty values are removed.
VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing a constant tag name.
void checkArgumentTypeForConstTagName(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
void checkArgumentTypeForConstString(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Extracts a constant tag name from a function argument.
String extractConstTagNameFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
String extractConstStringFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing a constant array of tag names.
void checkArgumentTypeForConstTagNames(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
void checkArgumentTypeForConstStrings(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing a constant array of tag names.
Strings extractConstTagNamesFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);
Strings extractConstStringsFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index);

/// Checks the type of a function argument containing an identifier of time series.
/// Identifiers can be of any comparable non-Nullable type.
/// If `allow_nullable` is set, the argument can also be wrapped in Nullable:
/// NULL means a row without an identifier (`timeSeriesStoreTags` skips such rows), not a nullable identifier.
void checkArgumentTypeForID(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool allow_nullable = false);

/// Converts a vector of groups to a column.
ColumnPtr makeColumnForGroup(const VectorWithMemoryTracking<Group> & groups);

/// Converts a vector of tags to a column of type Map(String, String).
ColumnPtr makeColumnForTagNamesAndValues(const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector);

/// Applies a transformation to each set of tags extracted from a function argument containing a tags array,
/// returns the transformed sets of tags as a column of type Map(String, String).
template <typename Transform>
ColumnPtr transformTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, Transform && transform)
{
    auto tags_vector = extractTagsArrayFromArgument(function_name, arguments, argument_index);
    for (auto & tags : tags_vector)
        tags = transform(tags);
    return makeColumnForTagNamesAndValues(tags_vector);
}

}
