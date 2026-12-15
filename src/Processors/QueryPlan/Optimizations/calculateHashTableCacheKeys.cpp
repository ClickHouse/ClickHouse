#include <algorithm>
#include <unordered_map>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Analyzer/TableFunctionNode.h>
#include <Client/ConnectionPool.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Core/Block.h>
#include <Core/Joins.h>
#include <Core/ProtocolDefines.h>
#include <Functions/indexHint.h>
#include <IO/SipHashingWriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Parsers/IAST.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/SetSerialization.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Common/typeid_cast.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/IStorage.h>
#include <Storages/StorageMerge.h>
#include <Storages/StorageValues.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>

using namespace DB;

namespace
{

/// `StorageValues` holds data that exists only for the query reading it, e.g. the block inserted into
/// the source table of a materialized view: the same plan reads other rows on every execution.
bool readsQueryLocalData(const IQueryPlanStep & step)
{
    const auto * read = typeid_cast<const ReadFromStorageStep *>(&step);
    return read && typeid_cast<const StorageValues *>(read->getStorage().get());
}

UInt64 calculateHashFromStep(const ReadFromParallelRemoteReplicasStep & source)
{
    SipHash hash;
    hash.update(source.getSerializationName());
    hash.update(source.getStorageID().getFullTableName());
    return hash.get64();
}

/// The servers a remote read queries with their default databases, and the queries it sends them: its tables, filters and columns.
UInt64 calculateHashFromStep(const ReadFromRemote & source)
{
    SipHash hash;
    hash.update(source.getSerializationName());
    for (const auto & shard : source.getShards())
    {
        hash.update(shard.shard_info.per_replica_pools.size());
        for (const auto & pool : shard.shard_info.per_replica_pools)
        {
            hash.update(pool->getHost().size());
            hash.update(pool->getHost());
            hash.update(pool->getPort());
            hash.update(pool->getDefaultDatabase().size());
            hash.update(pool->getDefaultDatabase());
        }
        if (shard.query)
            shard.query->updateTreeHash(hash, /*ignore_aliases=*/true);
    }
    return hash.get64();
}

UInt64 calculateHashFromStep(
    const SourceStepWithFilter & read, bool for_autopr_plan_matching, const QueryFoldedConstantsCache * folded_constants)
{
    SipHash hash;
    /// `SipHash::update` of a string mixes in its bytes and nothing else, so a sequence of strings
    /// hashed one after another is not self-delimiting: a header of `a UInt8` and one of `aU Int8`
    /// both produce the bytes `aUInt8`. Mix in each length so that only the same split matches.
    const auto update_with_size = [&hash](std::string_view s)
    {
        hash.update(s.size());
        hash.update(s);
    };

    update_with_size(read.getSerializationName());
    if (const auto & snapshot = read.getStorageSnapshot())
    {
        StorageID storage_id = snapshot->storage.getStorageID();
        if (storage_id.hasUUID())
            hash.update(storage_id.uuid.toUnderType());
        else
            update_with_size(storage_id.getFullTableName());
    }
    /// A storage created by a table function has no UUID, and its StorageID does not depend on
    /// the arguments: any numbers(N) reads from `_table_function.numbers`. Mix in the table
    /// function subtree (its name and resolved arguments), otherwise e.g. numbers(1) and
    /// numbers(1e6) would share a stats entry.
    ///
    /// Unlike the actions DAGs below, the arguments are hashed with their values whatever their size:
    /// they are the identity of what is read (a path, a URL, a format, a structure), so leaving out a
    /// string would merge reads of different files. Their size is that of the query text the server
    /// already parsed, since a folded expression argument such as `numbers(length(...))` is stored as
    /// its result. The exception is a scalar subquery passed directly as an argument, whose whole
    /// result is hashed here.
    if (const auto & table_expression = read.getQueryInfo().table_expression)
    {
        if (table_expression->as<TableFunctionNode>())
            hash.update(table_expression->getTreeHash({.compare_aliases = false}));
    }
    /// The columns the read produces. Two reads of the same table that produce different columns move
    /// different volumes of data, so they must not share a statistics entry: the cache stores
    /// `input_bytes` and `output_bytes`, and nothing downstream catches the difference - the drift
    /// check compares `total_rows_to_read`, which is the same for both. A projection above the read is
    /// no help either, since one that hands its inputs onward unchanged is transparent for the key.
    ///
    /// Types are hashed alongside the names because a subcolumn is a column of its own here: `n.a` and
    /// `n.a.size0` are both read from the same `Nested` column under names that differ only in a
    /// suffix, and they differ by the whole array payload.
    ///
    /// This is the read's own header, before any renaming step, so the names are the table's columns
    /// rather than the branch-local `__tableN.x` form, and the single-replica and parallel-replicas
    /// plan builds agree on them.
    for (const auto & column : *read.getOutputHeader())
    {
        update_with_size(column.name);
        update_with_size(column.type->getName());
    }
    /// `SAMPLE`, `FINAL` and `OFFSET` change how much of the table the read touches while leaving the
    /// storage, the header and the PREWHERE identical, so without this `SAMPLE 1` and `SAMPLE 0.1`
    /// share an entry and the sampled query is priced at ten times what it reads. `SAMPLE` is the one
    /// case the drift check would eventually catch, since it changes the row count too, but only
    /// after a decision has already been made on the wrong estimate.
    if (const auto & modifiers = read.getQueryInfo().table_expression_modifiers)
        modifiers->updateTreeHash(hash);
    /// A row policy is pushed into the read itself rather than becoming a step above it, so there is
    /// nothing else in the plan to tell two policies apart: the header is the same, and a policy over
    /// a column outside the primary key leaves index analysis - and so the drift check - unmoved. Two
    /// policies that pass very different numbers of rows to the boundary would otherwise share an
    /// entry.
    if (const auto & row_level_filter = read.getRowLevelFilter())
        row_level_filter->actions.updateHash(hash, /*build_independent=*/false, /*input_header=*/nullptr, /*with_variable_size_constant_values=*/false, for_autopr_plan_matching);
    if (const auto & dag = read.getPrewhereInfo())
        dag->prewhere_actions.updateHash(
            hash,
            /*build_independent=*/true,
            /*input_header=*/nullptr,
            /*with_variable_size_constant_values=*/false,
            for_autopr_plan_matching,
            folded_constants);
    return hash.get64();
}

/// Two headers have the same byte layout when they carry the same column types in the same order.
/// Names are intentionally ignored: a pure rename (e.g. `__table1.a` -> `a`) does not change the
/// number of output bytes, so a rename-only step stays transparent and the single-replica and
/// parallel-replicas plan builds still match. Only a change in the set/types of output columns
/// changes `output_bytes`.
bool sameByteLayout(const Block & lhs, const Block & rhs)
{
    if (lhs.columns() != rhs.columns())
        return false;
    for (size_t i = 0; i < lhs.columns(); ++i)
        if (lhs.getByPosition(i).type->getName() != rhs.getByPosition(i).type->getName())
            return false;
    return true;
}

/// A step that changes neither the row count nor the byte layout adds to the key at most what an `ExpressionStep`
/// computes or permutes, never its serialized form. This is the loose, header-only test, and it stays that way:
/// being wrong costs a slightly-off estimate. Deciding that a step can be *skipped over* is a stricter question,
/// answered by `isPassthroughExpressionWithRenames` below.
bool isByteTransparentTransform(const ITransformingStep & transform)
{
    return transform.getTransformTraits().preserves_number_of_rows
        && !transform.getInputHeaders().empty()
        && sameByteLayout(*transform.getOutputHeader(), *transform.getInputHeaders().front());
}


/// If `dag` only forwards its inputs (possibly renaming and reordering them), return the input index
/// each output comes from. Returns nothing when an output is computed rather than forwarded.
///
/// `outputsAreRenamedInputs` below asks a neighbouring yes/no question - may this wrapper be skipped
/// over entirely - and is stricter: it also rejects forwarding one input twice. This one answers what
/// the permutation IS, which is what a key needs to tell two orderings of the same columns apart.
std::optional<VectorWithMemoryTracking<size_t>> pureColumnPermutation(const ActionsDAG & dag)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> input_index;
    const auto & inputs = dag.getInputs();
    for (size_t i = 0; i < inputs.size(); ++i)
        input_index.emplace(inputs[i], i);

    VectorWithMemoryTracking<size_t> result;
    result.reserve(dag.getOutputs().size());
    for (const auto * output : dag.getOutputs())
    {
        const auto * node = output;
        while (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
            node = node->children.front();

        auto it = input_index.find(node);
        if (it == input_index.end())
            return {};

        result.push_back(it->second);
    }
    return result;
}

UInt64 calculateHashFromStep(
    const ITransformingStep & transform, bool for_autopr_plan_matching, const QueryFoldedConstantsCache * folded_constants)
{
    /// A row-preserving step is transparent for the cache key (contributes nothing) ONLY if it also
    /// leaves the output byte layout unchanged - see `isByteTransparentTransform`. The cache stores
    /// `output_bytes`, not just cardinality, so a row-preserving `ExpressionStep` that adds, removes,
    /// or widens columns DOES change the output bytes - a plain read and a wide projection must not
    /// share a key and reuse the wrong output-byte estimate. Such a step gets a distinct key from its
    /// serialized form below; a rename-only step keeps the same byte layout and stays transparent.
    if (isByteTransparentTransform(transform))
    {
        /// A rename-only step is transparent, but a step that REORDERS same-typed columns is not: it
        /// changes which column each position holds, and a position is how the payloads above identify
        /// their columns (`writeCacheKeyColumnName`). `sameByteLayout` cannot see the difference - a
        /// permutation of same-typed columns has the same layout - so two mirror queries whose only
        /// difference is which join input a column comes from would otherwise share a key. Hash the
        /// permutation, which is structural and so equal in both plan builds.
        if (const auto * expression = typeid_cast<const ExpressionStep *>(&transform))
        {
            if (auto permutation = pureColumnPermutation(expression->getExpression()))
            {
                bool is_identity = true;
                for (size_t i = 0; i < permutation->size(); ++i)
                    is_identity &= (*permutation)[i] == i;

                if (!is_identity)
                {
                    SipHash permutation_hash;
                    permutation_hash.update("column permutation");
                    for (auto index : *permutation)
                        permutation_hash.update(index);
                    return permutation_hash.get64();
                }
            }
            else
            {
                /// A computing step: hash what it computes, which is the same whether or not a rename was merged into it.
                SipHash computed_hash;
                computed_hash.update("computed columns");
                computed_hash.update(expression->getExpression().getComputedOutputsHash(
                    *transform.getInputHeaders().front(), for_autopr_plan_matching, folded_constants));
                return computed_hash.get64();
            }
        }
        return 0;
    }

    /// This serialized form is only ever hash input - nothing reads the bytes back - so it is
    /// hashed as it is produced rather than accumulated. With `for_cache_key` the actions DAGs are
    /// written without the values of constants that can be arbitrarily large (a folded scalar
    /// subquery); see `ActionsDAG::updateHash` for what that lets collide. The DAGs of a read
    /// step and of a join are hashed with `updateHash` under the same contract.
    SipHash hash;
    SipHashingWriteBuffer wbuf(hash);
    SerializedSetsRegistry registry;
    registry.for_cache_key = true;
    registry.folded_constants = folded_constants;
    registry.for_autopr_plan_matching = for_autopr_plan_matching;
    /// The bytes are hashed in-process by the same binary that wrote them and never reach another
    /// node, so the version to write with is simply the one this binary speaks. Leaving it at the
    /// default 0 would make every step that gates on a minimum version (e.g. `WindowStep`) either
    /// throw or silently write an older encoding. The key then varies across server versions, which
    /// only invalidates in-memory cache entries.
    /// Give the step its own input header: a column name in its payload is then identified by where it
    /// sits in that header as well as by its (normalized) text, which is what keeps the same name taken
    /// from two different join inputs apart. See `writeCacheKeyColumnName`.
    /// `step_version` is set below, inside the `isSerializable` guard: `versionToWrite` throws for a step
    /// the registry does not know, and this runs for every transforming step in the plan, serializable or
    /// not - a `FilledJoin` (a direct join) reached it and the query failed with `Unknown query plan step`.
    IQueryPlanStep::Serialization ctx{
        .out = wbuf,
        .registry = registry,
        .for_cache_key = true,
        .version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION,
        .input_header = transform.getInputHeaders().empty() ? nullptr : transform.getInputHeaders().front().get()};

    const auto step_name = transform.getSerializationName();
    writeStringBinary(step_name, wbuf);
    if (transform.isSerializable())
    {
        ctx.step_version = QueryPlanStepRegistry::instance().versionToWrite(step_name, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
        transform.serialize(ctx);
    }

    wbuf.finalize();
    return hash.get64();
}

}

namespace DB
{

namespace QueryPlanOptimizations
{

/// Does this expression hand every one of its inputs onward, renamed or reordered but otherwise
/// untouched? Each output must trace back to an `INPUT` through `ALIAS` links alone, no two outputs may
/// land on the same one, and there must be as many outputs as inputs. That makes the mapping a
/// bijection: nothing is dropped, added, duplicated or computed, so the columns that leave are the
/// columns that came in and the bytes are the same however they are ordered.
///
/// The mapping is what decides this, not a comparison of the two headers position by position. An
/// `ALIAS` carries its child's type, so following each output to its input compares like with like, and
/// a reorder of unlike types - `SELECT b, a` over `(a UInt64, b String)`, which the planner really does
/// emit as a `Project names` or `Projection` of its own - is recognised for what it is. Reading the
/// headers off by position would call that a change of layout and refuse to look through the step.
///
/// Both halves matter. A `FUNCTION` or a constant `COLUMN` means the step puts something in the column
/// that was never read: `SELECT concat(s, s) AS s` keeps the arity, the position and the type name, and
/// preserves the row count, yet doubles the bytes, and so does any first-stage `Projection` - the
/// arbitrary DAG built from the query's projection list (`Planner.cpp`,
/// `PlannerExpressionAnalysis::analyzeProjection`). And forwarding one input twice is no better:
/// `SELECT a AS x, a AS y` over `(a, b)` keeps two `String` columns in the header while what leaves the
/// step is `a + a`, not `a + b`.
///
/// A forwarded column is an `INPUT` whether or not it happens to be constant - `ActionsDAG::addInput`
/// never sets `node.column` - so a `COLUMN` output is always a constant this step materialized itself,
/// which is the case to reject.
static bool outputsAreRenamedInputs(const ActionsDAG & actions)
{
    const auto & inputs = actions.getInputs();
    const auto & outputs = actions.getOutputs();
    if (outputs.size() != inputs.size())
        return false;

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> forwarded;
    for (const auto * output : outputs)
    {
        const auto * node = output;
        while (node->type == ActionsDAG::ActionType::ALIAS)
        {
            chassert(node->children.size() == 1);
            node = node->children.front();
        }
        if (node->type != ActionsDAG::ActionType::INPUT)
            return false;
        if (!forwarded.insert(node).second)
            return false;
    }
    return true;
}

/// Is this a wrapper that can be skipped over - looked through when locating the boundary the replicas
/// ship from, and collapsed onto its child when keying it? Only an expression that permutes its inputs
/// qualifies. Deliberately not every step that contributes nothing to a key: a full `SortingStep` does
/// (it preserves rows and layout) and must still be a boundary of its own, which is what
/// `Do not look through `Limit` and `Sorting` when picking the node to instrument` settled.
bool isPassthroughExpressionWithRenames(const IQueryPlanStep & step)
{
    const auto * expression = typeid_cast<const ExpressionStep *>(&step);
    return expression && expression->getTransformTraits().preserves_number_of_rows
        && !expression->getInputHeaders().empty()
        && outputsAreRenamedInputs(expression->getExpression());
}

/// Does this wrapper forward its inputs in the SAME order? `outputsAreRenamedInputs` accepts a
/// reordering too, and a reordering is not a rename: it changes which column each position holds, and a
/// position is how the payloads above identify their columns (`writeCacheKeyColumnName`).
static bool forwardsInputsInOrder(const IQueryPlanStep & step)
{
    const auto * expression = typeid_cast<const ExpressionStep *>(&step);
    if (!expression)
        return false;

    auto permutation = pureColumnPermutation(expression->getExpression());
    if (!permutation)
        return false;

    for (size_t i = 0; i < permutation->size(); ++i)
        if ((*permutation)[i] != i)
            return false;

    return true;
}

UInt64 calculateJoinStepCacheKeyContribution(const JoinStepLogical & join_step, JoinTableSide side, bool for_autopr_plan_matching)
{
    SipHash hash;

    hash.update(join_step.getSerializationName());
    for (const auto & condition : join_step.getJoinOperator().expression)
    {
        auto [op, lhs, rhs] = condition.asBinaryPredicate();
        if (op == JoinConditionOperator::Equals || op == JoinConditionOperator::NullSafeEquals)
        {
            /// A join-condition node is named by `calculateActionNodeName`, so its name is branch-local
            /// (`__table1.k` in one plan build, `__table2.k` in the other) and this contribution is not
            /// equal across builds. It is hashed exactly all the same, because it also keys the
            /// hash-table-size statistics that `optimizeJoin` reads back when it chooses a build side -
            /// it recomputes this very value after reordering. Dropping the names there makes two
            /// structurally identical joins over different tables share one entry:
            /// `03279_join_choose_build_table` catches it, sizing the swapped-operand query from the
            /// other one's sample and picking the wrong build table. Making this build-independent for
            /// Auto-PR needs the two consumers separated first.
            if (side == JoinTableSide::Left && lhs.fromLeft())
                lhs.getNode()->updateHash(hash, /*build_independent=*/false, /*input_header=*/nullptr, /*with_variable_size_constant_values=*/false, for_autopr_plan_matching);
            if (side == JoinTableSide::Left && rhs.fromLeft())
                rhs.getNode()->updateHash(hash, /*build_independent=*/false, /*input_header=*/nullptr, /*with_variable_size_constant_values=*/false, for_autopr_plan_matching);
            if (side == JoinTableSide::Right && lhs.fromRight())
                lhs.getNode()->updateHash(hash, /*build_independent=*/false, /*input_header=*/nullptr, /*with_variable_size_constant_values=*/false, for_autopr_plan_matching);
            if (side == JoinTableSide::Right && rhs.fromRight())
                rhs.getNode()->updateHash(hash, /*build_independent=*/false, /*input_header=*/nullptr, /*with_variable_size_constant_values=*/false, for_autopr_plan_matching);
        }
    }

    return hash.get64();
}

/// These keys identify cached runtime dataflow statistics that feed the Auto-PR cost model, which is
/// itself approximate. Capturing every input that can affect the collected input/output bytes is a
/// best-effort goal, not a guarantee: a few result-affecting inputs are deliberately not mixed in
/// (e.g. the column-blind read hash on the input side, the join output column names - see the
/// `JoinStep` case below for why hashing them would be strictly worse - or the values of
/// large constants, see `ActionsDAG::updateHash`). A resulting key
/// collision can only make Auto-PR reuse a slightly-off estimate and so enable/disable parallel
/// replicas sub-optimally - it never changes query results. We trade that small estimation
/// imprecision for a simpler, cheaper key. Auto-PR also pairs two plans of one query on these keys and
/// hands one the index analysis of the other, and a constant it leaves out can differ between them, so
/// that key identifies such a constant by the column holding it (`for_autopr_plan_matching`).
void calculateHashTableCacheKeys(
    const QueryPlan::Node & root,
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> & cache_keys,
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> & raw_hashes,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants)
{
    struct Frame
    {
        const QueryPlan::Node * node = nullptr;
        size_t next_child = 0;
        // Hash state which steps should update with their own hashes
        SipHash hash{};
    };

    /// A zero raw hash marks a sub-plan over query-local data: no `HashTablesStatistics` entry (sizes measured
    /// by earlier joins, not table or column statistics) is kept for it. `cache_keys` are not affected.
    const auto raw_hash_or_none = [&raw_hashes](const QueryPlan::Node & plan_node, UInt64 raw) -> UInt64
    {
        const bool query_local = readsQueryLocalData(*plan_node.step)
            || std::ranges::any_of(plan_node.children, [&raw_hashes](const auto * child) { return raw_hashes.at(child) == 0; });
        return query_local ? 0 : raw;
    };

    // We use addresses of `left` and `right`, so they should be stable
    ListWithMemoryTracking<Frame> stack;
    stack.push_back({.node = &root});

    while (!stack.empty())
    {
        auto & frame = stack.back();
        const auto & node = *frame.node;

        if (auto * join_step = dynamic_cast<JoinStepLogical *>(node.step.get()))
        {
            /// `HashTablesStatistics` only feeds the hash join family, so the key is not worth computing elsewhere.
            const auto & join_expression = join_step->getJoinOperator().expression;
            bool single_disjunct = join_expression.size() > 1 || (join_expression.size() == 1 && !join_expression.front().isFunction(JoinConditionOperator::Or));
            const bool calculate = allowHashJoinCacheKeys(
                join_step->getJoinSettings().join_algorithms,
                join_step->getJoinOperator().kind,
                typeid_cast<JoinStepLogicalLookup *>(node.children.back()->step.get()),
                single_disjunct);

            chassert(node.children.size() == 2);

            if (calculate)
            {
                if (frame.next_child == 0)
                {
                    frame.next_child = node.children.size();
                    stack.push_back({.node = node.children.at(0)});
                    stack.push_back({.node = node.children.at(1)});
                }
                else
                {
                    /// At this point cache_keys[child_i] holds the child's raw bottom-up hash
                    /// (set when the child's frame was popped). Apply this join's per-side
                    /// contribution to produce the child's final cache key, then SipHash-combine
                    /// the two final-keyed children to derive this join's own raw hash.
                    cache_keys[node.children.at(0)] ^= calculateJoinStepCacheKeyContribution(*join_step, JoinTableSide::Left, for_autopr_plan_matching);
                    cache_keys[node.children.at(1)] ^= calculateJoinStepCacheKeyContribution(*join_step, JoinTableSide::Right, for_autopr_plan_matching);
                    frame.hash.update(cache_keys[node.children.at(0)]);
                    frame.hash.update(cache_keys[node.children.at(1)]);
                    const auto raw = frame.hash.get64();
                    raw_hashes[&node] = raw_hash_or_none(node, raw);
                    cache_keys[&node] = raw;

                    stack.pop_back();
                }

                continue;
            }
        }

        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child], .hash = frame.hash};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }

        /// Hash a `JoinStep`'s children in their physical order. `considerEnablingParallelReplicas`
        /// picks the parallelized side by physical slot (child 0, or child 1 for `RIGHT`) — see
        /// `ParallelReplicasLocalPlan::findReadingStep` — and later transplants the single-replica
        /// reading-step analysis onto the parallel-replicas reading step found the same way. So a
        /// hash match must imply both plans put the *same table* in the same physical slot. We must
        /// therefore NOT canonicalize commutative kinds by sorting children: if the two plan builds
        /// pick opposite child orders the parallelized side genuinely differs, and the right outcome
        /// is to NOT match (skip the optimization) rather than transplant cross-table parts/ranges.
        ///
        /// `RIGHT` is the one safe remap: by the equivalence `A RIGHT JOIN B ≡ B LEFT JOIN A` we
        /// swap the children and remap the kind to `LEFT`. This is consistent with the physical
        /// selector, which is also kind-aware (`RIGHT`→child 1, `LEFT`→child 0), so both equivalent
        /// representations resolve to the same table. The (remapped) kind is mixed into the hash so
        /// that otherwise identical subtrees with different kinds (`INNER` vs `LEFT`) do not collide.
        if (const auto * join_step = typeid_cast<const JoinStep *>(node.step.get()); join_step && node.children.size() == 2)
        {
            const auto & table_join = join_step->getJoin()->getTableJoin();
            auto kind = table_join.kind();
            /// Remember the original orientation: the RIGHT->LEFT remap below swaps the children, and the
            /// per-output-column side bits mixed in further down must be expressed in the remapped
            /// orientation to stay orientation-invariant.
            const bool children_swapped = isRight(kind);

            /// Fold each physical side's equi-keys (with null-safety) and its on-clause residual
            /// condition into that side's child hash, so they travel with the child under the
            /// RIGHT->LEFT remap below (keeping `A RIGHT JOIN B ≡ B LEFT JOIN A`). Two joins over the
            /// same inputs but with different keys/conditions then yield different child
            /// contributions, hence different cache keys, instead of colliding.
            /// Identify a key by where it sits in that side's header and what type it has, never by its
            /// name: names are branch-local (see `ActionsDAG::Node::updateHash`), so hashing them makes
            /// the single-replica plan and the parallel-replicas plan disagree on a join they both
            /// perform identically. This is the same choice already made for the join's output columns
            /// below, applied to its keys.
            const auto & left_header = *node.children.at(0)->step->getOutputHeader();
            const auto & right_header = *node.children.at(1)->step->getOutputHeader();
            auto update_with_column = [](SipHash & key_hash, const Block & header, const String & name)
            {
                if (const auto * column = header.findByName(name))
                {
                    key_hash.update(header.getPositionByName(name));
                    key_hash.update(column->type->getName());
                }
                /// A key that is not a column of this side's header is produced by the join itself;
                /// there is nothing build-independent to say about it, so it contributes nothing.
            };

            SipHash keys_left;
            SipHash keys_right;
            for (const auto & clause : table_join.getClauses())
            {
                for (size_t i = 0; i < clause.keysCount(); ++i)
                {
                    const bool nullsafe = clause.nullsafe_compare_key_indexes.contains(i);
                    update_with_column(keys_left, left_header, clause.key_names_left[i]);
                    keys_left.update(nullsafe);
                    update_with_column(keys_right, right_header, clause.key_names_right[i]);
                    keys_right.update(nullsafe);
                }
                const auto [left_cond, right_cond] = clause.condColumnNames();
                update_with_column(keys_left, left_header, left_cond);
                update_with_column(keys_right, right_header, right_cond);
            }
            auto a = cache_keys[node.children.at(0)] ^ keys_left.get64();
            auto b = cache_keys[node.children.at(1)] ^ keys_right.get64();
            if (isRight(kind))
            {
                std::swap(a, b);
                kind = JoinKind::Left;
            }
            /// Orientation-invariant semantics that still change the join's output and therefore the
            /// collected statistics: the (remapped) kind, strictness (ALL/ANY/SEMI/ANTI/ASOF),
            /// `join_use_nulls`, and any residual cross-side predicate in the mixed join expression.
            /// (Locality is not mixed in: it is a distributed-execution strategy and does not change
            /// the join result's cardinality, so it doesn't affect the collected output bytes.)
            frame.hash.update(static_cast<uint8_t>(kind));
            frame.hash.update(static_cast<uint8_t>(table_join.strictness()));
            /// For ASOF the inequality (`<`, `<=`, `>`, `>=`) is part of the join semantics: it
            /// changes which rows match and thus the output, so the same inputs under different
            /// inequalities must not share collected statistics.
            if (table_join.strictness() == JoinStrictness::Asof)
                frame.hash.update(static_cast<uint8_t>(table_join.getAsofInequality()));
            frame.hash.update(table_join.joinUseNulls());
            /// The residual on-clause predicate is a DAG whose node names come from
            /// `calculateActionNodeName` and are therefore branch-local; hash what it computes instead.
            /// It reads from both sides, so give it the header it actually sees - the left columns
            /// followed by the right ones. Without it `lhs.ts < rhs.ts` and `rhs.ts < lhs.ts` collapse
            /// onto one hash once the qualifier index is erased, and two joins with quite different
            /// residual selectivity would share a statistics entry.
            if (const auto & mixed = table_join.getMixedJoinExpression())
            {
                Block joined_header = *node.children.at(0)->step->getOutputHeader();
                for (const auto & column : *node.children.at(1)->step->getOutputHeader())
                    joined_header.insert(column);
                mixed->getActionsDAG().updateHash(
                    frame.hash,
                    /*build_independent=*/true,
                    &joined_header,
                    /*with_variable_size_constant_values=*/false,
                    for_autopr_plan_matching,
                    folded_constants);
            }
            /// Mix in the join's output column TYPES. The join produces its `required_output` columns
            /// directly, so two joins over the same inputs/keys that project a different number/types of
            /// columns have different output headers and different `output_bytes` when the join result
            /// reaches the matched node - they must not share a statistics cache entry. This is
            /// orientation-invariant, so it stays outside the RIGHT->LEFT remap above.
            ///
            /// We hash types only, NOT the column names. Names would distinguish two same-type columns
            /// of different byte size (a short vs a long `String`) - but the JoinStep output names are
            /// branch-local and need not be identical in the single-replica plan and the generated
            /// parallel-replicas LOCAL plan: the latter is built from the shard-rewritten query tree and
            /// only normalized by a `Convert distributed names` step that `findTopNodeOfReplicasPlan`
            /// skips before hashing. Hashing names would risk the JoinStep failing to match and Auto-PR
            /// silently never running for an otherwise-supported shape - strictly worse than the
            /// same-type collision, which only yields a slightly-off estimate. So per the best-effort
            /// policy above we keep matching robust and accept that residual collision.
            ///
            /// What we do mix in per output column, instead of its name, is WHICH SIDE produced it. That
            /// is a structural property - membership in one child's header - so it is the same in both
            /// plan builds, while the name it is derived from never enters the key. It restores the only
            /// discrimination the names were carrying: in a self-join `t AS l JOIN t AS r`, the plans for
            /// `WHERE l.id > 0` and `WHERE r.id > 0` are otherwise isomorphic (same tables, same keys,
            /// same output types, and the filter above the join sees a single `id` input either way), so
            /// without this bit they share a statistics entry and one predicate's selectivity is served
            /// to the other. A name present in both headers says nothing about a side, so it contributes
            /// the `unknown` marker rather than an arbitrary choice.
            ///
            /// Like everything else in this key, the side bit is best-effort, and the cases it does not
            /// separate cost nothing in correctness. A false-positive match only makes Auto-PR read a
            /// statistics entry collected for a different-but-isomorphic plan, i.e. estimate `input_bytes`
            /// / `output_bytes` from the wrong sample and enable or skip parallel replicas
            /// sub-optimally. The query result is unaffected either way: these statistics feed the
            /// decision, never the execution. So where a side cannot be determined we accept the
            /// collision rather than reach for a discriminator that would have to be branch-local.
            for (const auto & column : *join_step->getOutputHeader())
            {
                frame.hash.update(column.type->getName());

                const bool in_left = left_header.has(column.name);
                const bool in_right = right_header.has(column.name);
                UInt8 side = 2; /// produced by the join itself, or ambiguous (in both headers)
                if (in_left != in_right)
                {
                    side = in_left ? 0 : 1;
                    if (children_swapped)
                        side = 1 - side;
                }
                frame.hash.update(side);
            }
            /// `join_any_take_last_row` selects the last instead of the first matching right-side row for
            /// `ANY` joins, so the two modes can produce very different outputs (and thus very different
            /// collected `output_bytes`) for the same query shape. The physical `JoinStep` no longer
            /// carries `JoinSettings`, but the concrete algorithm does, so read the bit off `IJoin`.
            ///
            /// It is mixed in only when set, so that the default keeps hashing exactly as before. That
            /// also keeps the single-replica and parallel-replicas plan builds matching if only one of
            /// them happens to pick an algorithm that does not honor the setting: in the worst case
            /// Auto-PR just does not run for a `join_any_take_last_row = 1` query, which is the
            /// fail-closed direction.
            if (join_step->getJoin()->anyTakeLastRow())
                frame.hash.update("any_take_last_row");
            frame.hash.update(a);
            frame.hash.update(b);
        }
        else
        {
            for (const auto * child : node.children)
                frame.hash.update(cache_keys[child]);
        }

        if (const auto * source = dynamic_cast<const ReadFromParallelRemoteReplicasStep *>(node.step.get()))
            frame.hash.update(calculateHashFromStep(*source));
        else if (const auto * remote = typeid_cast<const ReadFromRemote *>(node.step.get()))
        {
            /// Plan matching pairs the steps of two plans of one query, so it does not need to tell remote reads apart.
            if (!for_autopr_plan_matching)
                frame.hash.update(calculateHashFromStep(*remote));
        }
        else if (const auto * read = dynamic_cast<const SourceStepWithFilter *>(node.step.get()))
            frame.hash.update(calculateHashFromStep(*read, for_autopr_plan_matching, folded_constants));
        else if (const auto * transform = dynamic_cast<const ITransformingStep *>(node.step.get()))
        {
            // Completely ignore the ignored steps (i.e. the ones for which we return 0)
            if (auto hash = calculateHashFromStep(*transform, for_autopr_plan_matching, folded_constants))
                frame.hash.update(hash);
        }

        /// A step that contributes nothing must not contribute a hashing round either. Hashing its
        /// child through it gives `SipHash(key(child))`, which is not `key(child)`, so the mere
        /// presence of such a step shifts every key above it - the step is free of content but not
        /// free of position. Adopt the child's key instead, which makes it genuinely invisible: a
        /// plan that carries one and a plan that does not then agree on every key above it.
        ///
        /// This is what keeps `optimizePrewhere` from moving the keys. A filter fully moved into
        /// PREWHERE leaves an `Expression` in the `Filter`'s place, and expression merging has
        /// already run by then, so the plan is left with two neighbouring `Expression` steps that no
        /// plan built any other way carries. That step is a rename, hence row- and layout-preserving,
        /// hence transparent here - and with the adoption below the automatic parallel replicas
        /// decision can still find its counterpart in the other plan.
        ///
        /// A transforming step always has exactly one child, so the join branches above never reach
        /// this; the guard is for safety, not for a shape that occurs.
        /// Only a wrapper that forwards its inputs in order is adopted. One that also reorders them keeps
        /// a key of its own, from the permutation `calculateHashFromStep` hashed: adopting it would put a
        /// plan that permutes same-typed columns and a plan that does not on one key, which is how two
        /// mirror queries over different join inputs came to share a statistics entry.
        if (isPassthroughExpressionWithRenames(*node.step) && node.children.size() == 1
            && forwardsInputsInOrder(*node.step))
        {
            raw_hashes[&node] = raw_hashes[node.children.front()];
            cache_keys[&node] = cache_keys[node.children.front()];
        }
        else
        {
            const auto raw = frame.hash.get64();
            raw_hashes[&node] = raw_hash_or_none(node, raw);
            cache_keys[&node] = raw;
        }

        stack.pop_back();
    }
}

static void calculateHashTableCacheKeys(
    const QueryPlan::Node & root,
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> & cache_keys,
    bool for_autopr_plan_matching,
    const QueryFoldedConstantsCache * folded_constants)
{
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> raw_hashes;
    calculateHashTableCacheKeys(root, cache_keys, raw_hashes, for_autopr_plan_matching, folded_constants);
}

UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64>
calculateHashTableCacheKeys(
    const QueryPlan::Node & root, bool for_autopr_plan_matching, const QueryFoldedConstantsCache * folded_constants)
{
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> cache_keys;
    calculateHashTableCacheKeys(root, cache_keys, for_autopr_plan_matching, folded_constants);
    return cache_keys;
}

/// A constant whose value is left out of `hashNodeWithoutConstantValues`: any but a lambda or a set, except a set of literals.
static bool isConstantValue(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::COLUMN || !node.result_type || WhichDataType(node.result_type).isFunction())
        return false;
    if (!WhichDataType(node.result_type).isSet())
        return true;
    const IColumn * column = node.column.get();
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
        column = &column_const->getDataColumn();
    const auto * column_set = typeid_cast<const ColumnSet *>(column);
    return column_set && typeid_cast<const FutureSetFromTuple *>(column_set->getData().get());
}

static void updateHashWithoutConstantValues(SipHash & hash, const ActionsDAG & dag);

/// A node as `ActionsDAG::Node::updateHash` hashes it in build-independent mode, but without the value of a constant:
/// `v < 499` and `v < 500` hash alike, and so do `v IN (1, 2)` and `v IN (3, 4)`.
static UInt64 hashNodeWithoutConstantValues(
    const ActionsDAG::Node * root, UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, UInt64> & hashes)
{
    VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, bool>> stack{{root, false}};
    while (!stack.empty())
    {
        const auto [node, children_done] = stack.back();
        stack.pop_back();
        if (hashes.contains(node))
            continue;
        if (!children_done)
        {
            stack.emplace_back(node, true);
            for (const auto * child : node->children)
                if (!hashes.contains(child))
                    stack.emplace_back(child, false);
            continue;
        }
        SipHash hash;
        if (isConstantValue(*node))
        {
            hash.update(node->type);
            const auto type_name = node->result_type->getName();
            hash.update(type_name.size());
            hash.update(type_name);
        }
        else
        {
            node->updateOwnHash(hash, /*build_independent=*/true, /*input_header=*/nullptr, /*with_variable_size_constant_values=*/false);
            /// The build-independent hash leaves out the predicate of an `indexHint`.
            if (const auto * index_hint = node->function_base ? FunctionIndexHint::tryGet(node->function_base) : nullptr)
                updateHashWithoutConstantValues(hash, index_hint->getActions());
        }
        hash.update(node->children.size());
        for (const auto * child : node->children)
            hash.update(hashes.at(child));
        hashes[node] = hash.get64();
    }
    return hashes.at(root);
}

static void updateHashWithoutConstantValues(SipHash & hash, const ActionsDAG & dag)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, UInt64> hashes;
    hash.update(dag.getOutputs().size());
    for (const auto * output : dag.getOutputs())
        hash.update(hashNodeWithoutConstantValues(output, hashes));
}

/// The join tree without the values of the constants of its expressions: the tables it reads and their modifiers, each
/// join's kind and conditions, each filter and expression, each sort's order, each set operator, and each other step as
/// its own key hashes it. Runs that differ only in such a constant share it; the constants of a build input's own filters
/// are in its own key.
static UInt64 calculateJoinTreeQueryKeyImpl(const QueryPlan::Node & root)
{
    SipHash hash;
    hash.update("join tree shape");
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        const auto & step = *node->step;
        if (readsQueryLocalData(step))
            return 0;

        const auto step_name = step.getName();
        hash.update(step_name.size());
        hash.update(step_name);
        hash.update(node->children.size());
        if (const auto & header = step.getOutputHeader())
        {
            hash.update(header->columns());
            for (const auto & column : *header)
            {
                const auto type_name = column.type->getName();
                hash.update(type_name.size());
                hash.update(type_name);
            }
        }

        if (const auto * source = dynamic_cast<const ReadFromParallelRemoteReplicasStep *>(&step))
            hash.update(calculateHashFromStep(*source));
        else if (const auto * read = dynamic_cast<const SourceStepWithFilter *>(&step))
        {
            if (const auto & snapshot = read->getStorageSnapshot())
            {
                const StorageID storage_id = snapshot->storage.getStorageID();
                if (storage_id.hasUUID())
                    hash.update(storage_id.uuid.toUnderType());
                else
                {
                    const auto table_name = storage_id.getFullTableName();
                    hash.update(table_name.size());
                    hash.update(table_name);
                }
            }
            const auto & table_expression = read->getQueryInfo().table_expression;
            if (table_expression && table_expression->as<TableFunctionNode>())
                hash.update(table_expression->getTreeHash({.compare_aliases = false}));
            else if (!read->getStorageSnapshot())
                return 0;
            if (const auto & modifiers = read->getQueryInfo().table_expression_modifiers)
                modifiers->updateTreeHash(hash);
            if (const auto & row_level_filter = read->getRowLevelFilter())
                updateHashWithoutConstantValues(hash, row_level_filter->actions);
            if (const auto & prewhere = read->getPrewhereInfo())
                updateHashWithoutConstantValues(hash, prewhere->prewhere_actions);
        }
        /// A source that names no table, or a remote one: the key could not tell it from another one.
        /// `system.one` is matched by name because `ReadFromSystemOneStep` is defined outside `dbms`.
        else if (dynamic_cast<const ISourceStep *>(&step) && !typeid_cast<const ReadNothingStep *>(&step)
            && step_name != "ReadFromSystemOne" && !typeid_cast<const ReadFromLocalParallelReplicaStep *>(&step))
            return 0;

        if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
        {
            const auto & join_operator = join->getJoinOperator();
            hash.update(static_cast<UInt8>(join_operator.kind));
            hash.update(static_cast<UInt8>(join_operator.strictness));
            hash.update(static_cast<UInt8>(join_operator.locality));
            hash.update(static_cast<UInt8>(join_operator.set_operation));
            UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, UInt64> hashes;
            hash.update(join_operator.expression.size());
            for (const auto & condition : join_operator.expression)
                hash.update(hashNodeWithoutConstantValues(condition.getNode(), hashes));
            hash.update(join_operator.residual_filter.size());
            for (const auto & condition : join_operator.residual_filter)
                hash.update(hashNodeWithoutConstantValues(condition.getNode(), hashes));
        }
        else if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        {
            const auto & dag = filter->getExpression();
            updateHashWithoutConstantValues(hash, dag);
            UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, UInt64> hashes;
            if (const auto * filter_node = dag.tryFindInOutputs(filter->getFilterColumnName()))
                hash.update(hashNodeWithoutConstantValues(filter_node, hashes));
            hash.update(filter->removesFilterColumn());
        }
        else if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
            updateHashWithoutConstantValues(hash, expression->getExpression());
        /// Not `calculateHashFromStep`, which skips a sort that keeps every row: a LIMIT BY above it keeps rows by its order.
        else if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
        {
            SipHashingWriteBuffer wbuf(hash);
            const auto * input_header = sorting->getInputHeaders().front().get();
            for (const auto * description : {&sorting->getSortDescription(), &sorting->getPartitionByDescription()})
                serializeSortDescription(*description, wbuf, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, /*for_cache_key=*/true, input_header);
            writeVarUInt(sorting->getLimit(), wbuf);
            wbuf.finalize();
        }
        else if (const auto * set_operation = typeid_cast<const IntersectOrExceptStep *>(&step))
            hash.update(static_cast<UInt8>(set_operation->getOperator()));
        else if (const auto * transform = dynamic_cast<const ITransformingStep *>(&step))
            hash.update(calculateHashFromStep(*transform, /*for_autopr_plan_matching=*/false));
        else if (const auto * merge = typeid_cast<const ReadFromMerge *>(&step))
        {
            for (const auto & pushed_down_filter : merge->getPushedDownFilters())
                updateHashWithoutConstantValues(hash, pushed_down_filter.actions);
        }
        else if (const auto * local_replica = typeid_cast<const ReadFromLocalParallelReplicaStep *>(&step))
        {
            if (const auto * plan = local_replica->getQueryPlan(); plan && plan->isInitialized())
                hash.update(calculateJoinTreeQueryKeyImpl(*plan->getRootNode()));
        }

        for (auto child = node->children.rbegin(); child != node->children.rend(); ++child)
            stack.push_back(*child);
    }
    return hash.get64();
}

UInt64 calculateJoinTreeQueryKey(const QueryPlan::Node & join_tree)
{
    try
    {
        return calculateJoinTreeQueryKeyImpl(join_tree);
    }
    catch (...)
    {
        LOG_TRACE(
            getLogger("QueryPlanOptimizations"),
            "Skipping the join tree key of hash table sizes: {}",
            getCurrentExceptionMessage(/*with_stacktrace=*/false));
        return 0;
    }
}

UInt64 calculatePushedDownFiltersKey(const QueryPlan::Node & subtree)
{
    try
    {
        SipHash hash;
        hash.update("pushed down filters");
        VectorWithMemoryTracking<const QueryPlan::Node *> stack{&subtree};
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            if (const auto * merge = typeid_cast<const ReadFromMerge *>(node->step.get()))
            {
                for (const auto & pushed_down_filter : merge->getPushedDownFilters())
                {
                    hash.update(pushed_down_filter.column_name);
                    pushed_down_filter.actions.updateHash(hash);
                }
            }
            else if (const auto * local_replica = typeid_cast<const ReadFromLocalParallelReplicaStep *>(node->step.get()))
            {
                if (const auto * plan = local_replica->getQueryPlan(); plan && plan->isInitialized())
                    stack.push_back(plan->getRootNode());
            }
            for (const auto * child : node->children)
                stack.push_back(child);
        }
        return hash.get64();
    }
    catch (...)
    {
        LOG_TRACE(
            getLogger("QueryPlanOptimizations"),
            "Skipping the key of filters pushed down into Merge reads: {}",
            getCurrentExceptionMessage(/*with_stacktrace=*/false));
        return 0;
    }
}

/// A capped step keeps fewer groups, and so does every aggregation above it: all caps in the subtree are part of the key.
/// So is the cutoff of each cap: the kept-keys one trims the tables to the cap, the per-stream one keeps whole blocks.
static UInt64 mixGroupByCapsIntoKey(const QueryPlan::Node & aggregating_node, UInt64 key)
{
    VectorWithMemoryTracking<std::tuple<UInt64, UInt8, bool>> caps;
    bool has_cap = false;
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&aggregating_node};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(node->step.get()))
        {
            const auto & params = aggregating->getParams();
            if (params.max_rows_to_group_by != 0 && params.group_by_overflow_mode != OverflowMode::THROW)
            {
                caps.emplace_back(
                    params.max_rows_to_group_by,
                    static_cast<UInt8>(params.group_by_overflow_mode),
                    params.shared_kept_keys_for_overflow_any);
                has_cap = true;
            }
            else
                caps.emplace_back(0, 0, false);
        }
        for (auto child = node->children.rbegin(); child != node->children.rend(); ++child)
            stack.push_back(*child);
    }

    if (!has_cap)
        return key;

    SipHash hash;
    hash.update(key);
    for (const auto & [max_rows, mode, kept_keys_cutoff] : caps)
    {
        hash.update(max_rows);
        hash.update(mode);
        hash.update(kept_keys_cutoff);
    }
    return hash.get64();
}

/// Mixes the limit of the top-K pruning into the key of a step whose adaptive aggregation prunes its merge by
/// it. The pruning changes when the frozen tables thaw (see `Aggregator::adaptiveTopKPruningFreesStaging`),
/// and with it the verdict that a run stores in the statistics (see `Aggregator::adaptiveStagingVerdict`).
/// The limit sets the count that the pruning compares with, so both depend on it. Such a step then keeps
/// statistics of its own: the same aggregation without the pruning, or with another limit, neither follows
/// its verdict nor overwrites it.
static UInt64 mixAdaptiveTopKPruningIntoKey(const AggregatingStep & aggregating, UInt64 key)
{
    const auto & params = aggregating.getParams();
    if (!params.adaptiveTopKPrunes())
        return key;

    SipHash hash;
    hash.update(key);
    hash.update(params.bucket_top_k);
    return hash.get64();
}

void setAggregationHashTableCacheKeys(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan::Node & root)
{
    if (!optimization_settings.collect_hash_table_stats_during_aggregation)
        return;

    /// Collect the AggregatingStep nodes first. If there are none, do nothing — and in particular do
    /// NOT hash the plan: hashing serializes plan steps, and some steps that may appear in arbitrary
    /// queries are not serializable (e.g. `ORDER BY ... WITH FILL`, or `INSERT ... FROM INFILE`
    /// plans) and would throw. Only aggregating queries need a key.
    VectorWithMemoryTracking<QueryPlan::Node *> aggregating_nodes;
    {
        VectorWithMemoryTracking<QueryPlan::Node *> stack;
        stack.push_back(&root);
        while (!stack.empty())
        {
            auto * node = stack.back();
            stack.pop_back();
            /// Without GROUP BY keys the method is `without_key`, whose `init` discards the size
            /// hint, so such a key can never be consumed, except by the radix partitioned `uniqExact`
            /// (see `AggregatingStep::canUseRadixUniqExact`).
            /// A step whose `stats_collecting_params` were left default-constructed (zero
            /// `max_entries_for_hash_table_stats`) keeps no entries, so a key cannot be consumed
            /// there either — stamping one would only make the query collect statistics that are
            /// thrown away (`HashTablesStatistics::getHashTableStatsCache` refuses to keep them).
            /// Skipping such a step also makes a server-level
            /// `max_entries_for_hash_table_stats = 0` a clean disable for aggregation.
            if (const auto * aggregating = typeid_cast<const AggregatingStep *>(node->step.get());
                aggregating
                && (!aggregating->getParams().keys.empty()
                    || (optimization_settings.optimize_uniq_exact_radix_partitioning
                        && aggregating->canUseRadixUniqExact()))
                && aggregating->getParams().stats_collecting_params.max_entries_for_hash_table_stats != 0)
                aggregating_nodes.push_back(node);
            for (auto * child : node->children)
                stack.push_back(child);
        }
    }

    /// Compute every key before stamping any of them, so a key never depends on whether another
    /// (e.g. a nested) aggregation has already been stamped.
    VectorWithMemoryTracking<std::pair<AggregatingStep *, UInt64>> keys_to_set;
    for (auto * aggregating_node : aggregating_nodes)
    {
        /// Hash only the aggregation's own input subtree (this node as the root). This excludes the
        /// steps ABOVE the aggregation (LIMIT, `ORDER BY ... WITH FILL`, ...): they may not be
        /// serializable, and a LIMIT affects the statistics only through what it sets in the step: the
        /// step's own cap, and the top-K pruning of the adaptive aggregation.
        try
        {
            const auto cache_keys = calculateHashTableCacheKeys(*aggregating_node);
            if (auto it = cache_keys.find(aggregating_node); it != cache_keys.end())
            {
                auto * aggregating = typeid_cast<AggregatingStep *>(aggregating_node->step.get());
                const UInt64 key = mixGroupByCapsIntoKey(*aggregating_node, it->second);
                keys_to_set.emplace_back(aggregating, mixAdaptiveTopKPruningIntoKey(*aggregating, key));
            }
        }
        catch (...)
        {
            /// The key is a best-effort preallocation hint. If a step inside the input subtree is not
            /// serializable, skip preallocation for this aggregation rather than fail the query.
            LOG_TRACE(
                getLogger("QueryPlanOptimizations"),
                "Skipping aggregation hash-table preallocation key: {}",
                getCurrentExceptionMessage(/*with_stacktrace=*/false));
        }
    }

    for (auto & [aggregating_step, key] : keys_to_set)
        aggregating_step->setStatsCacheKey(key);
}

}
}
