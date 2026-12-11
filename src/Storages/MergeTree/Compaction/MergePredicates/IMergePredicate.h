#pragma once

#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Common/LoggingFormatStringHelpers.h>

#include <expected>
#include <memory>

namespace DB
{

class IMergePredicate
{
public:
    virtual ~IMergePredicate() = default;

    [[nodiscard]] virtual std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const = 0;

    /// Returns maximal version of patch part required to be applied to the part during merge.
    /// Returns 0 if there are no patch parts to apply.
    [[nodiscard]] virtual PartsRange getPatchesToApplyOnMerge(const PartsRange & range) const = 0;
};

using MergePredicatePtr = std::shared_ptr<const IMergePredicate>;

/// Parts that store different sets of the `_block_number` and `_block_offset` columns cannot be merged.
/// Only merges and mutations store these columns, so a part that stores neither of them
/// can be merged with the parts that store both.
[[nodiscard]] inline std::expected<void, PreformattedMessage> checkBlockColumnsOfPartsForMerge(const PartProperties & left, const PartProperties & right)
{
    auto stores_neither = [](const PartProperties & part) { return !part.has_block_number_column && !part.has_block_offset_column; };

    bool left_has_block_number = left.has_block_number_column || stores_neither(left);
    bool left_has_block_offset = left.has_block_offset_column || stores_neither(left);
    bool right_has_block_number = right.has_block_number_column || stores_neither(right);
    bool right_has_block_offset = right.has_block_offset_column || stores_neither(right);

    if (left_has_block_number == right_has_block_number && left_has_block_offset == right_has_block_offset)
        return {};

    return std::unexpected(
        PreformattedMessage::create(
            "Parts store different sets of block columns: `_block_number` is {} and `_block_offset` is {} in '{}', "
            "`_block_number` is {} and `_block_offset` is {} in '{}'",
            left.has_block_number_column ? "present" : "absent",
            left.has_block_offset_column ? "present" : "absent",
            left.name,
            right.has_block_number_column ? "present" : "absent",
            right.has_block_offset_column ? "present" : "absent",
            right.name));
}

}
