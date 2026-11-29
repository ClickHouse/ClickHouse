#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Columns/ColumnConst.h>
#include <Common/SipHash.h>
#include <Common/typeid_cast.h>
#include <Parsers/IAST.h>

#include <map>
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
    ColumnConstPtr shareValue(const IQueryTreeNode::Hash & call, ColumnConstPtr value)
    {
        if (!value->getDataColumn().valuesHaveFixedSize())
            return value;
        std::lock_guard lock(mutex);
        return values.try_emplace(call, std::move(value)).first->second;
    }

    /// Which expression a non-deterministic constant of the query was folded from, by its value, for the statistics
    /// of automatic parallel replicas: their key is to be the same in the next execution of the query, which folds
    /// `now() - INTERVAL 1 DAY` to another value. The plan refers to a constant through headers and the names of
    /// subquery columns, which keep the value but not the expression, so it is looked up by the value.
    ///
    /// `source` is the expression as it is written, whose hash is the same in every execution.
    void recordSource(const ColumnConst & value, const IAST & source)
    {
        if (!value.getDataColumn().valuesHaveFixedSize())
            return;
        std::lock_guard lock(mutex);
        sources.try_emplace(hashValue(value), source.getTreeHash(/*ignore_aliases=*/true).low64);
    }

    /// The hash of the `source` recorded for a constant equal to `value`, or zero. Two expressions folded to the same
    /// value share the source recorded first, which costs only an estimate.
    UInt64 tryGetSource(const IColumn & value) const
    {
        const auto * constant = typeid_cast<const ColumnConst *>(&value);
        std::lock_guard lock(mutex);
        /// Most queries fold nothing non-deterministic.
        if (sources.empty() || !constant || !constant->getDataColumn().valuesHaveFixedSize())
            return 0;
        auto it = sources.find(hashValue(*constant));
        return it == sources.end() ? 0 : it->second;
    }

private:
    static UInt128 hashValue(const ColumnConst & value)
    {
        SipHash hash;
        hash.update(value.getDataColumn().getName());
        value.getDataColumn().updateHashWithValue(0, hash);
        return hash.get128();
    }

    mutable std::mutex mutex;
    std::map<IQueryTreeNode::Hash, ColumnConstPtr> values;
    std::unordered_map<UInt128, UInt64> sources;
};

}
