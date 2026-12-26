#pragma once

#include <Analyzer/ConstantNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Columns/ColumnConst.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Parsers/IAST.h>

#include <mutex>
#include <utility>

namespace DB
{

/// What one execution of a query folded its non-deterministic constants to, such as `now() - INTERVAL 1 DAY`.
/// It serves automatic parallel replicas (`automatic_parallel_replicas_mode`) and the labels of the Cascades choices
/// (`EXPLAIN cascades_choices` and the pins parameter): the interpreter of such a query creates it, and every context
/// copied from the interpreter's shares it.
///
/// Only values of a fixed size are kept: the keys of the statistics leave out the others.
class QueryFoldedConstantsCache
{
public:
    /// The plan with parallel replicas comes from a second analysis of the query, and it takes over the index
    /// analysis of the single-node plan when the two match, which they do only if they filter on the same values.
    /// So a call that is non-deterministic but constant within a query (`now`, `now64`, `randConstant`, ...) is folded
    /// by every analysis to what the first one folded it to: `value`, unless another analysis got here before.
    /// `expression_key` is the key the analyzer deduplicates such calls by within one analysis (see `functions_cache`).
    ColumnConstPtr shareValue(const std::pair<IQueryTreeNode::Hash, bool> & expression_key, ColumnConstPtr value)
    {
        if (!value->getDataColumn().valuesHaveFixedSize())
            return value;
        std::lock_guard lock(mutex);
        return values.try_emplace(expression_key, std::move(value)).first->second;
    }

    /// Which expression a non-deterministic constant of the query was folded from, by its value, for the statistics
    /// of automatic parallel replicas: their key is to be the same in the next execution of the query, which folds
    /// `now() - INTERVAL 1 DAY` to another value. The plan refers to a constant through headers and the names of
    /// subquery columns, which keep the value but not the expression, so it is looked up by the value.
    ///
    /// `source` is the expression as it is written, whose hash is the same in every execution, and `resolved` is what
    /// the analyzer resolved it to. The constants `resolved` reads count as well: `now() - toIntervalHour(hours)` is
    /// another expression with `WITH 24 AS hours` than with `WITH 1 AS hours`. Each of them counts by its own source
    /// if it has one, otherwise by its value.
    void recordSource(const ColumnConst & value, const IAST & source, const IQueryTreeNode & resolved)
    {
        if (!value.getDataColumn().valuesHaveFixedSize())
            return;

        SipHash hash;
        const auto source_hash = source.getTreeHash(/*ignore_aliases=*/true);
        hash.update(source_hash.low64);
        hash.update(source_hash.high64);
        VectorWithMemoryTracking<const IQueryTreeNode *> stack{&resolved};
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            if (const auto * constant = node->as<ConstantNode>())
            {
                /// A long tuple of literals keeps its values until its column is needed, and is never folded.
                const UInt64 constant_source = constant->tryGetDeferredValues() ? 0 : tryGetSource(*constant->getColumn());
                hash.update(constant_source ? constant_source : constant->getTreeHash().low64);
                continue;
            }
            for (const auto & child : node->getChildren())
                if (child)
                    stack.push_back(child.get());
        }

        std::lock_guard lock(mutex);
        sources.try_emplace(hashValue(value), hash.get64());
    }

    /// The hash of the `source` recorded for a constant equal to `value`, or zero. Two expressions folded to the same
    /// value share the source recorded first, which costs only an estimate.
    UInt64 tryGetSource(const IColumn & value) const
    {
        const auto * constant = typeid_cast<const ColumnConst *>(&value);
        if (!constant || !constant->getDataColumn().valuesHaveFixedSize())
            return 0;
        std::lock_guard lock(mutex);
        /// Most queries fold nothing non-deterministic.
        if (sources.empty())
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
    MapWithMemoryTracking<std::pair<IQueryTreeNode::Hash, bool>, ColumnConstPtr> values;
    UnorderedMapWithMemoryTracking<UInt128, UInt64> sources;
};

}
