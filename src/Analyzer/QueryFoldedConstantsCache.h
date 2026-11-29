#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Columns/IColumn_fwd.h>
#include <base/extended_types.h>

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <unordered_map>

namespace DB
{

/// What one execution of a query folded its non-deterministic constants to, such as `now() - INTERVAL 1 DAY`.
/// It serves automatic parallel replicas (`automatic_parallel_replicas_mode`): the interpreter of a query they
/// consider creates it, and every context copied from the interpreter's shares it.
///
/// Only values of a fixed size are kept: the keys of the statistics leave out the others.
class QueryFoldedConstantsCache
{
public:
    /// The plan with parallel replicas comes from a second analysis of the query, and it takes over the index
    /// analysis of the single-node plan when the two match, which they do only if they filter on the same values.
    /// So a call that is non-deterministic but constant within a query (`now`, `now64`, `randConstant`, ...) is folded
    /// by every analysis to what the first one folded it to: `value`, unless another analysis got here before.
    /// `call` is the tree hash the analyzer deduplicates such calls by within one analysis (see `resolveFunction`).
    ColumnConstPtr shareValue(const IQueryTreeNode::Hash & call, ColumnConstPtr value);

    /// Which expression a non-deterministic constant of the query was folded from, by its value, for the statistics
    /// of automatic parallel replicas: their key is to be the same in the next execution of the query, which folds
    /// `now() - INTERVAL 1 DAY` to another value. The plan refers to a constant through headers and the names of
    /// subquery columns, which keep the value but not the expression, so it is looked up by the value.
    ///
    /// `source` is the expression as it is written, whose hash is the same in every execution.
    void recordSource(const IColumn & value, const IAST & source);
    /// A constant computed from one with a source has a source too, which is not an expression the query spells when
    /// `ActionsDAG` folds it, so it is given as a hash of what it was computed from.
    void recordSource(const IColumn & value, UInt64 source_hash);

    /// The `source` recorded for a constant equal to `value`, or zero. Two expressions folded to the same value share
    /// the source recorded first, which costs only an estimate.
    UInt64 tryGetSource(const IColumn & value) const;

private:
    mutable std::mutex mutex;
    std::map<IQueryTreeNode::Hash, ColumnConstPtr> values;
    std::unordered_map<UInt128, UInt64> sources;
    /// Most queries fold nothing non-deterministic, and every constant `ActionsDAG` folds asks for its arguments.
    std::atomic<bool> has_sources = false;
};

using QueryFoldedConstantsCachePtr = std::shared_ptr<QueryFoldedConstantsCache>;

}
