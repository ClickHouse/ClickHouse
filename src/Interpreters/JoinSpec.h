#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Core/Joins.h>
#include <Core/Names.h>
#include <Core/Types.h>
#include <Interpreters/AsofTolerance.h>
#include <Interpreters/BoundJoinPredicate.h>

#include <memory>
#include <optional>

namespace DB
{

struct ExplainFormatSettings;

/// One disjunct of `ON`. A key and a condition are positions in the header of their side.
struct JoinClauseSpec
{
    struct Key
    {
        size_t left = 0;
        size_t right = 0;
        /// `NULL` is equal to `NULL` in this pair.
        bool null_safe = false;
    };

    VectorWithMemoryTracking<Key> keys;
    /// A row whose condition is zero or `NULL` has no match in this clause.
    std::optional<size_t> left_condition;
    std::optional<size_t> right_condition;
};

/// The columns that a join algorithm reads and returns. The lowering of a logical join builds it once.
struct JoinSpec
{
    SharedHeader left_header;
    SharedHeader right_header;
    SharedHeader result_header;

    JoinKind kind = JoinKind::Inner;
    JoinStrictness strictness = JoinStrictness::Unspecified;
    JoinSetOperation set_operation = JoinSetOperation::None;

    /// A pair of rows matches when one clause matches. Empty for a join without keys.
    VectorWithMemoryTracking<JoinClauseSpec> clauses;
    /// The comparison of the last key of an `ASOF` join.
    ASOFJoinInequality asof = ASOFJoinInequality::None;
    std::optional<AsofToleranceLimit> asof_tolerance;
    /// A condition on a pair of rows that a clause matches.
    std::optional<BoundJoinPredicate> mixed;
    /// The source of each column of `result_header`.
    VectorWithMemoryTracking<JoinColumnSource> outputs;

    void validate() const;

    [[nodiscard]] const Block & getHeader(JoinTableSide side) const { return side == JoinTableSide::Left ? *left_header : *right_header; }
    [[nodiscard]] bool hasOneClause() const { return clauses.size() == 1; }
    /// The clause of a join that has exactly one.
    [[nodiscard]] const JoinClauseSpec & getOnlyClause() const;
    /// The names that the header of `side` gives to the keys of `clause`.
    [[nodiscard]] Names getKeyNames(const JoinClauseSpec & clause, JoinTableSide side) const;

    /// The clauses for `EXPLAIN` and for the log.
    [[nodiscard]] String formatClauses() const;
    [[nodiscard]] String formatClausesPretty(const ExplainFormatSettings & settings) const;
};

using JoinSpecPtr = std::shared_ptr<const JoinSpec>;

}
