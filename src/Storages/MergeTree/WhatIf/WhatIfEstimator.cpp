#include <Storages/MergeTree/WhatIf/WhatIfEstimator.h>

#include <Access/Common/AccessFlags.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Interpreters/WhatIf/InterpreterHypotheticalObjectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromRecursiveCTEStep.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Storages/MergeTree/WhatIf/WhatIfEmpiricalEstimator.h>
#include <Storages/MergeTree/WhatIf/WhatIfFilterAnalysis.h>
#include <Storages/MergeTree/WhatIf/HypotheticalProjection.h>
#include <Storages/MergeTree/WhatIf/WhatIfProjectionEstimator.h>
#include <Storages/MergeTree/WhatIf/WhatIfSampling.h>
#include <Storages/MergeTree/WhatIf/WhatIfSettings.h>
#include <Storages/MergeTree/WhatIf/WhatIfStatisticalEstimator.h>

#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <base/scope_guard.h>

#include <fmt/ranges.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_skip_indexes;
    extern const SettingsBool use_skip_indexes_if_final;
    extern const SettingsBool use_skip_indexes_for_disjunctions;
    extern const SettingsString ignore_data_skipping_indexes;
    extern const SettingsString force_data_skipping_indexes;
    extern const SettingsBool rewrite_in_to_join;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int INDEX_NOT_USED;
    extern const int INFINITE_LOOP;
    extern const int NOT_IMPLEMENTED;
    extern const int QUOTA_EXCEEDED;
    extern const int TOO_MANY_BYTES;
    extern const int TOO_MANY_ROWS;
    extern const int TOO_MANY_ROWS_OR_BYTES;
}

namespace
{

template <typename Step>
void collectReadSteps(const QueryPlan::Node * node, std::vector<Step *> & steps, bool skip_sets)
{
    if (!node || (skip_sets && typeid_cast<const CreatingSetStep *>(node->step.get())))
        return;

    if (auto * read_step = dynamic_cast<Step *>(node->step.get()))
        steps.push_back(read_step);

    /// before optimization, the plans of the sets are inside `DelayedCreatingSetsStep`
    if (const auto * delayed = typeid_cast<const DelayedCreatingSetsStep *>(node->step.get()); delayed && !skip_sets)
        for (const auto & set : delayed->getSets())
            if (const auto * set_plan = set->getQueryPlan())
                collectReadSteps(set_plan->getRootNode(), steps, skip_sets);

    for (const auto & child : node->children)
        collectReadSteps(child, steps, skip_sets);
}

/// a subquery that only builds a set for `IN` holds the read to estimate only when the query reads no other table
std::vector<ReadFromMergeTree *> collectReadSteps(const QueryPlan::Node * root)
{
    std::vector<ReadFromMergeTree *> steps;
    collectReadSteps(root, steps, /* skip_sets */ true);
    if (steps.empty())
        collectReadSteps(root, steps, /* skip_sets */ false);
    return steps;
}

/// the projection half of a read that the optimizer split, as only some parts have the projection it chose
ReadFromMergeTree * findProjectionHalfOfSplitRead(const std::vector<ReadFromMergeTree *> & read_steps)
{
    if (read_steps.size() != 2)
        return nullptr;
    if (read_steps[0]->getSplitFrom() == read_steps[1])
        return read_steps[0];
    if (read_steps[1]->getSplitFrom() == read_steps[0])
        return read_steps[1];
    return nullptr;
}

/// optimizes `plan` with the `IN` sets that earlier plans of the statement built, then keeps the sets that it builds
void optimizeSharingSets(QueryPlan & plan, const ContextPtr & context, const BuiltSetsByHashPtr & built_sets)
{
    reuseBuiltSets(plan, built_sets);
    std::vector<std::pair<FutureSet::Hash, SetAndKeyPtr>> sets;
    forEachSubquerySet(&plan, [&](FutureSetFromSubquery & set) { sets.emplace_back(set.getHash(), set.getSetAndKey()); return true; });
    plan.optimize(QueryPlanOptimizationSettings(context));
    for (const auto & [hash, set_and_key] : sets)
        /// also a set without explicit elements: a new build hits the same limit and gives the same set
        if (set_and_key && set_and_key->set && set_and_key->set->isCreated())
            built_sets->sets.emplace(hash, set_and_key);
}

/// runs the IN subqueries of the plan that no earlier plan of the statement ran, except one that holds the read to estimate
void buildSubquerySets(
    QueryPlan & plan, const ContextPtr & context, const BuiltSetsByHashPtr & built_sets, const MergeTreeData * estimated_in_set)
{
    reuseBuiltSets(plan, built_sets);
    forEachSubquerySet(&plan, [&](FutureSetFromSubquery & set)
    {
        if (estimated_in_set && set.getQueryPlan())
        {
            std::vector<ReadFromMergeTree *> reads;
            collectReadSteps(set.getQueryPlan()->getRootNode(), reads, /* skip_sets */ false);
            /// only the sets inside it come before the estimates
            const auto estimated_id = estimated_in_set->getStorageID();
            if (std::ranges::any_of(reads, [&](const auto * read) { return read->getMergeTreeData().getStorageID() == estimated_id; }))
                return true;
        }
        /// the scope of each read decides later if its index analysis uses the set
        set.buildSetInplace(context, SizeLimits{});
        if (const auto set_and_key = set.getSetAndKey(); set_and_key && set_and_key->set && set_and_key->set->isCreated())
            built_sets->sets.emplace(set.getHash(), set_and_key);
        return false;
    });
}

/// the one `MergeTree` table in the `FROM` clauses of the query, as the plan has one read step, and the context of its SELECT
std::pair<std::shared_ptr<MergeTreeData>, ContextPtr> tryResolveSingleMergeTree(const QueryTreeNodePtr & query_tree)
{
    std::pair<std::shared_ptr<MergeTreeData>, ContextPtr> result;
    const auto root = std::static_pointer_cast<ITableExpressionNode>(query_tree);
    for (const auto & query : extractTableExpressions(root, /* add_array_join = */ false, /* recursive = */ true))
    {
        auto * query_node = query->as<QueryNode>();
        if (!query_node)
            continue;
        for (const auto & node : extractTableExpressions(query_node->getJoinTreeNodeTyped()))
        {
            StoragePtr storage;
            if (const auto * table = node->as<TableNode>())
                storage = table->getStorage();
            else if (const auto * table_function = node->as<TableFunctionNode>())
                storage = table_function->getStorage();

            auto data = castStorage<MergeTreeData>(storage, DeferredTable::Load);
            if (!data)
                continue;
            if (result.first)
                return {};
            result = {std::move(data), query_node->getContext()};
        }
    }
    return result;
}

StorageMetadataPtr getCurrentMetadata(const MergeTreeData & data, const ContextPtr & context)
{
    const auto metadata = data.getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
    return StorageMetadataPtr(metadata);
}

/// the baseline counts the marks after the skip indexes of the table, so its reads do not defer them to the data read
ContextMutablePtr withSkipIndexesInIndexAnalysis(const ContextPtr & context)
{
    auto result = Context::createCopy(context);
    result->setSetting("use_skip_indexes_on_data_read", false);
    return result;
}

/// a projection does not have the skip indexes of its table, so the plan that weighs one must not check the forced indexes
ContextMutablePtr withoutForcedIndexes(const ContextPtr & context)
{
    auto result = Context::createCopy(context);
    result->resetSettingsToDefaultValue({"force_data_skipping_indices"});
    return result;
}

/// the planner takes the settings of a read from the context of its query node
QueryTreeNodePtr withContexts(const QueryTreeNodePtr & query_tree, ContextMutablePtr (*change)(const ContextPtr &))
{
    auto result = query_tree->clone();
    traverseQueryTree(result, [](const auto &, const auto &) { return true; }, [&](const QueryTreeNodePtr & node)
    {
        if (auto * query_node = node->as<QueryNode>())
            query_node->getMutableContext() = change(query_node->getContext());
        else if (auto * union_node = node->as<UnionNode>())
            union_node->getMutableContext() = change(union_node->getContext());
    });
    return result;
}

/// only when the store held nothing for this table
void appendNoCandidatesRow(WhatIfResult & result)
{
    WhatIfCandidateResult none;
    none.name = "(none)";
    none.status = WhatIfCandidateResult::NotApplicable;
    none.not_applicable_reason = "No hypothetical indexes or projections defined for this table. "
        "Use CREATE HYPOTHETICAL INDEX or CREATE HYPOTHETICAL PROJECTION to define one.";
    result.candidates.push_back(std::move(none));
}

/// the row of a hypothetical projection that the statement does not estimate
WhatIfCandidateResult notApplicableProjection(const HypotheticalObjectStore::ProjectionEntry & hypothetical, const String & reason)
{
    WhatIfCandidateResult result;
    result.kind = WhatIfCandidateResult::Projection;
    result.name = hypothetical.projection.name;
    result.type = hypothetical.projection.type == ProjectionDescription::Type::Aggregate ? "aggregate projection" : "normal projection";
    result.status = WhatIfCandidateResult::NotApplicable;
    result.not_applicable_reason = reason;
    return result;
}

/// the stored hypothetical objects of the table, each validated against the table as it is now, as `CREATE` validates it
struct HypotheticalObjects
{
    std::vector<HypotheticalObjectStore::Entry> indexes;
    std::vector<HypotheticalObjectStore::ProjectionEntry> projections;
};

/// A query cannot name `_temporary_and_external_tables`, so a temporary table is named as its session knows it.
String getTableNameForUser(const StorageID & table_id, const ContextPtr & context)
{
    if (table_id.getDatabaseName() == DatabaseCatalog::TEMPORARY_DATABASE && context->hasSessionContext())
    {
        for (const auto & [name, table] : context->getSessionContext()->getExternalTables())
            if (table->getStorageID().uuid == table_id.uuid)
                return backQuoteIfNeed(name);
    }
    return table_id.getFullTableName();
}

/// The rights, the read limits, the quotas and the outer guards of the statement do not depend on the declaration,
/// for example in its scalar subqueries, so dropping the object does not help.
bool isDefinitionError(int code)
{
    return !isQueryOuterGuardError(code) && code != ErrorCodes::ACCESS_DENIED && code != ErrorCodes::QUOTA_EXCEEDED
        && code != ErrorCodes::TOO_MANY_ROWS && code != ErrorCodes::TOO_MANY_BYTES && code != ErrorCodes::TOO_MANY_ROWS_OR_BYTES;
}

HypotheticalObjects validateHypotheticalObjects(
    const HypotheticalObjectStore & store, const MergeTreeData & data, const StorageMetadataPtr & metadata, const ContextPtr & context)
{
    const auto table_id = data.getStorageID();
    const String table_name = getTableNameForUser(table_id, context);
    HypotheticalObjects objects{store.getForTable(table_id), store.getProjectionsForTable(table_id)};
    if (!objects.indexes.empty())
        checkHypotheticalObjectTableAccess(/* is_projection = */ false, table_id.getDatabaseName(), table_id.getTableName(), context);
    if (!objects.projections.empty())
        checkHypotheticalObjectTableAccess(/* is_projection = */ true, table_id.getDatabaseName(), table_id.getTableName(), context);

    const auto query_context = context->hasQueryContext() ? context->getQueryContext() : nullptr;
    auto validate = [&](bool is_projection, const String name, auto && step)
    {
        const String object
            = fmt::format("hypothetical {} {} of table {}", is_projection ? "projection" : "index", backQuote(name), table_name);
        if (query_context && !query_context->tryAddHypotheticalObjectInValidation(object))
        {
            const auto in_validation = query_context->getHypotheticalObjectsInValidation();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Circular dependency between hypothetical objects through EXPLAIN WHATIF: {} -> {}",
                fmt::join(std::ranges::find(in_validation, object), in_validation.end(), " -> "),
                object);
        }
        SCOPE_EXIT({
            if (query_context)
                query_context->removeHypotheticalObjectInValidation(object);
        });
        try
        {
            step();
        }
        catch (Exception & e)
        {
            String advice;
            if (isDefinitionError(e.code()))
                advice = fmt::format(
                    ". Drop it with DROP HYPOTHETICAL {} {} ON {}", is_projection ? "PROJECTION" : "INDEX", backQuote(name), table_name);
            e.addMessage("While validating {} against the table as it is now{}", object, advice);
            throw;
        }
    };

    for (auto & entry : objects.indexes)
    {
        const ASTPtr declaration = entry.index.definition_ast;
        validate(false, entry.name(), [&] { entry.index = describeHypotheticalIndex(declaration, metadata, context); });
        /// a missing grant does not make the definition wrong
        checkHypotheticalIndexColumnsAccess(entry.index, declaration, table_id, metadata, context);
        validate(false, entry.name(), [&] { validateHypotheticalIndex(entry.index, declaration, data, metadata, context); });
    }
    for (auto & entry : objects.projections)
    {
        validate(true, entry.name(), [&]
        {
            entry.projection = buildHypotheticalProjection(entry.projection.definition_ast, data, metadata, context);
        });
        /// the estimate reads the projection's columns
        if (!entry.projection.required_columns.empty())
            context->checkAccess(
                AccessType::SELECT,
                table_id,
                metadata->getColumns().getColumnNamesForSelectAccessCheck(entry.projection.required_columns, context, table_id));
    }
    return objects;
}

/// nothing was scanned, so every candidate gets the same reason
WhatIfResult buildResultWithoutScan(const MergeTreeData & data, const HypotheticalObjects & objects, const String & reason)
{
    WhatIfResult result;
    result.database = data.getStorageID().getDatabaseName();
    result.table = data.getStorageID().getTableName();
    for (const auto & hypothetical : objects.indexes)
    {
        WhatIfCandidateResult r;
        r.name = hypothetical.index.name;
        r.type = hypothetical.index.type;
        r.status = WhatIfCandidateResult::NotApplicable;
        r.not_applicable_reason = reason;
        result.candidates.push_back(std::move(r));
    }
    for (const auto & hypothetical : objects.projections)
    {
        auto r = notApplicableProjection(hypothetical, reason);
        result.candidates.push_back(std::move(r));
    }
    if (result.candidates.empty())
        appendNoCandidatesRow(result);
    return result;
}

/// Drop the inner-SELECT settings we pin for a deterministic local baseline
void stripWhatIfControlledSettings(IAST * node)
{
    if (!node)
        return;

    if (auto * select = node->as<ASTSelectQuery>())
    {
        if (auto settings_ast = select->settings())
        {
            if (auto * set_query = settings_ast->as<ASTSetQuery>())
                std::erase_if(set_query->changes, [](const auto & change)
                {
                    /// keep the estimate local
                    return change.name == "force_optimize_projection_name"
                        || change.name == "preferred_optimize_projection_name"
                        || change.name == "enable_parallel_replicas"
                        || change.name == "allow_experimental_parallel_reading_from_replicas";
                });
        }
    }

    for (const auto & child : node->children)
        stripWhatIfControlledSettings(child.get());
}

/// Check applicability, then try empirical → statistical → applicability_only
WhatIfCandidateResult evaluateIndex(
    const HypotheticalObjectStore::Entry & hypothetical,
    ReadFromMergeTree * read_step,
    const ReadFromMergeTree::AnalysisResult & analysis,
    const RangesInDataParts & saved_parts,
    const WhatIfSettings & settings,
    std::vector<UInt8> * surviving_marks,
    WhatIfScanBudget & budget,
    ContextPtr context)
{
    const auto & data = read_step->getMergeTreeData();

    WhatIfCandidateResult result;
    result.name = hypothetical.index.name;
    result.type = hypothetical.index.type;
    result.total_parts = data.getActivePartsCount();
    result.total_marks = data.getTotalMarksCount();

    /// the SELECT of the read can have other settings than the query around it
    const auto & read_settings = read_step->getContext()->getSettingsRef();
    if (!read_settings[Setting::use_skip_indexes])
    {
        result.status = WhatIfCandidateResult::NotApplicable;
        result.not_applicable_reason = "Skip indexes are disabled by `use_skip_indexes = 0`";
        return result;
    }

    /// parse ignore_data_skipping_indices when changed (an empty value throws
    /// CANNOT_PARSE_TEXT) and skip the candidate if it's named
    {
        if (read_settings[Setting::ignore_data_skipping_indexes].changed)
        {
            auto ignored_names = parseIdentifiersOrStringLiteralsToSet(
                read_settings[Setting::ignore_data_skipping_indexes].toString(), read_settings);
            if (ignored_names.contains(hypothetical.index.name))
            {
                result.status = WhatIfCandidateResult::NotApplicable;
                result.not_applicable_reason = "Index '" + hypothetical.index.name + "' is listed in `ignore_data_skipping_indices`";
                return result;
            }
        }
    }

    const auto & metadata = read_step->getStorageMetadata();
    /// keeps a reference to `hypothetical.index`
    auto index_helper = MergeTreeIndexFactory::instance().get(metadata, hypothetical.index, *data.getSettings());

    /// CREATE checked these columns, but the scan reads them now, so re-check SELECT against
    /// current grants, a grant revoked since CREATE should deny the estimate.
    /// Resolve subcolumns against the table's schema so a grant on a parent column covers them.
    auto storage_id = data.getStorageID();
    context->checkAccess(
        AccessType::SELECT,
        storage_id,
        metadata->getColumns().getColumnNamesForSelectAccessCheck(
            index_helper->getColumnsRequiredForIndexCalc(), context, storage_id));

    /// The estimate (skip ratio) is derived from every row, including the rows a row policy hides
    if (getEffectiveRowPolicyFilter(data, context))
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot use `EXPLAIN WHATIF` because a row policy is applied on table {}. "
            "The index estimate is derived from all rows, so it could violate the row policy",
            storage_id.getNameForLogs());

    const auto & filter_dag = read_step->getFilterActionsDAG();
    if (!filter_dag)
    {
        result.status = WhatIfCandidateResult::NotApplicable;
        result.not_applicable_reason = "Query has no filter predicate";
        return result;
    }

    /// Canonicalize the predicate (push NOT down, drop aliases) the way the read path does,
    /// so the condition can pick up a standalone conjunct out of a mixed AND/OR
    ActionsDAGWithInversionPushDown predicate_dag(filter_dag->getOutputs().front(), context, /* boolean_context */ true);
    const ActionsDAG::Node * predicate = predicate_dag.predicate;

    auto condition = index_helper->createIndexCondition(predicate, context);

    /// Let the condition decide first, a standalone conjunct can still be usable inside a mixed
    /// OR. Only fall through to the disjunction case when it can't prune on its own
    if (!condition || condition->alwaysUnknownOrTrue())
    {
        result.status = WhatIfCandidateResult::NotApplicable;
        if (predicate && read_settings[Setting::use_skip_indexes_for_disjunctions])
        {
            NameSet index_columns_set;
            for (const auto & col : index_helper->getColumnsRequiredForIndexCalc())
                index_columns_set.insert(col);
            if (disjunctionMixesIndexAndOtherColumns(predicate, index_columns_set))
            {
                result.not_applicable_reason = "EXPLAIN WHATIF does not model combining the candidate with an existing "
                                               "skip index under a disjunction (use_skip_indexes_for_disjunctions)";
                return result;
            }
        }
        result.not_applicable_reason = "Index cannot filter this predicate (always unknown or true)";
        return result;
    }

    result.status = WhatIfCandidateResult::Applicable;

    if (settings.empirical)
    {
        if (tryEstimateEmpirical(
                result,
                index_helper,
                condition,
                read_step,
                analysis,
                saved_parts,
                surviving_marks,
                settings.index_scan_budget_rows,
                budget)
            || budget.count_only)
            return result;
        result.empirical_status = WhatIfCandidateResult::Unsupported;
    }
    else
    {
        result.empirical_status = WhatIfCandidateResult::Disabled;
    }

    if (tryEstimateWithStatistics(result, index_helper, read_step, saved_parts, predicate, context))
        return result;

    result.estimate_source = WhatIfCandidateResult::ApplicabilityOnly;

    return result;
}

}


WhatIfResult estimateHypotheticalObjects(
    const ASTPtr & select_query, ContextPtr context, const ASTPtr & explain_settings)
{
    auto settings = WhatIfSettings::fromAST(explain_settings);

    /// a statement in a subquery shares the progress of the outer query
    const auto process_list_elem = context->getProcessListElement();
    const ProgressValues read_at_start = process_list_elem ? process_list_elem->getProgressIn() : ProgressValues{};

    /// Lock down inner `SETTINGS` so baseline stays deterministic
    auto local_context = Context::createCopy(context);
    local_context->setSetting("enable_parallel_replicas", Field{UInt64{0}});
    local_context->resetSettingsToDefaultValue({"force_optimize_projection_name", "preferred_optimize_projection_name"});

    auto select_query_copy = select_query->clone();
    stripWhatIfControlledSettings(select_query_copy.get());

    /// the validation runs the scalar subqueries of the objects as `ADD PROJECTION` does: a read limit fails them,
    /// a forced projection or a forced index of the statement does not
    auto validation_context = Context::createCopy(local_context);
    validation_context->resetSettingsToDefaultValue({"force_optimize_projection", "force_data_skipping_indices"});

    /// the plans of the statement cannot see hypothetical projections, so a forced projection must not fail them,
    /// and the row limit bounds what the estimates read, so it must not fail the analysis of their reads
    local_context->setExplainWhatIf();

    /// each read of the query checks its own forced indexes, except the hypothetical ones, which are checked at the end
    auto analysis_context = Context::createCopy(local_context);
    analysis_context->setSkipForcedHypotheticalIndexCheck();
    local_context->resetSettingsToDefaultValue({"force_data_skipping_indices"});

    SelectQueryOptions query_options;
    query_options.setExplain();
    QueryPlan plan;
    ContextPtr plan_context = local_context;

    /// every plan of the statement starts from this analysis, so all see the same constants, `randConstant` too
    const auto analyzed_query = InterpreterSelectQueryAnalyzer(select_query_copy, analysis_context, query_options).getQueryTree();
    {
        InterpreterSelectQueryAnalyzer interpreter(
            withContexts(analyzed_query, withSkipIndexesInIndexAnalysis), withSkipIndexesInIndexAnalysis(local_context), query_options);
        interpreter.applyDistributedPlanFallbackIfNeeded();
        plan_context = interpreter.getContext();
        plan = std::move(interpreter).extractQueryPlan();
    }

    /// each plan of the statement runs an `IN` subquery only if no earlier plan built its set
    const auto built_sets = std::make_shared<BuiltSetsByHash>();
    optimizeSharingSets(plan, plan_context, built_sets);

    const auto read_steps = collectReadSteps(plan.getRootNode());

    if (read_steps.empty())
    {
        /// a recursive CTE plans its reads at execution, so a plan with no read step does not show that the query reads no parts
        std::vector<ReadFromRecursiveCTEStep *> recursive_cte_steps;
        collectReadSteps(plan.getRootNode(), recursive_cte_steps, /* skip_sets */ false);
        if (!recursive_cte_steps.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "EXPLAIN WHATIF does not support a recursive CTE in a query whose plan reads no MergeTree family table");

        if (const auto [mt, select_context] = tryResolveSingleMergeTree(analyzed_query); mt)
        {
            const auto objects = validateHypotheticalObjects(
                context->getHypotheticalObjectStore(), *mt, getCurrentMetadata(*mt, context), validation_context);

            /// Empty table -> ReadNothing, report a zero baseline
            if (mt->getActivePartsCount() == 0)
                return buildResultWithoutScan(*mt, objects, "Table is empty, so there is no data to estimate a benefit");

            /// The plan answers the query without reading the table's parts at all: a trivial
            /// count, a minmax_count or exact-count projection, or a projection that selected no
            /// ranges. No index on those parts would be read
            /// a forced name can never be satisfied here, so throw like a real read would, but
            /// only when skip indexes are on, matching the scanning path below. FINAL always keeps
            /// its read step, so use_skip_indexes_if_final cannot apply on this path
            const auto & select_settings = select_context->getSettingsRef();
            if (select_settings[Setting::use_skip_indexes] && select_settings[Setting::force_data_skipping_indexes].changed)
            {
                auto forced = parseIdentifiersOrStringLiteralsToSet(
                    select_settings[Setting::force_data_skipping_indexes].toString(), select_settings);
                if (!forced.empty())
                    throw Exception(
                        ErrorCodes::INDEX_NOT_USED,
                        "Index {} is not used and setting 'force_data_skipping_indices' contains it",
                        backQuoteIfNeed(*forced.begin()));
            }

            return buildResultWithoutScan(
                *mt, objects, "The query is answered without reading the table's parts, so an index on them would not be read");
        }

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "EXPLAIN WHATIF requires a query reading from a MergeTree family table");
    }

    auto * projection_read = findProjectionHalfOfSplitRead(read_steps);

    if (read_steps.size() > 1 && !projection_read)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "EXPLAIN WHATIF currently supports only single-table queries (found {} read steps){}",
            read_steps.size(),
            plan_context->getSettingsRef()[Setting::rewrite_in_to_join]
                ? ". With `rewrite_in_to_join`, an `IN (subquery)` reads its subquery under a join; "
                  "set `rewrite_in_to_join = 0` to estimate the query with sets"
                : "");

    auto * read_step = read_steps[0] == projection_read ? read_steps[1] : read_steps[0];
    const auto & data = read_step->getMergeTreeData();

    /// TODO(yariks5s): FINAL prevents skip indexes from pruning granules (the merge needs every
    /// granule), so a hypothetical index can't help. Report not_applicable
    const bool query_with_final = read_step->isQueryWithFinal();

    /// Mirror a real read's skip-index state, use_skip_indexes, off under FINAL unless use_skip_indexes_if_final
    const auto & effective_settings = read_step->getContext()->getSettingsRef();
    const bool effective_use_skip_indexes = effective_settings[Setting::use_skip_indexes]
        && !(query_with_final && !effective_settings[Setting::use_skip_indexes_if_final]);

    /// force_data_skipping_indices only matters when skip indexes are actually on
    NameSet forced_indices;
    if (effective_use_skip_indexes && effective_settings[Setting::force_data_skipping_indexes].changed)
        forced_indices = parseIdentifiersOrStringLiteralsToSet(
            effective_settings[Setting::force_data_skipping_indexes].toString(), effective_settings);

    auto analysis_ptr = read_step->getAnalyzedResult();
    if (!analysis_ptr)
        analysis_ptr = read_step->selectRangesToRead();
    if (!analysis_ptr)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXPLAIN WHATIF: query analysis result is not available");
    const auto & analysis = *analysis_ptr;
    /// the scans of the estimates are the reads of the statement, so the statement accounts them
    WhatIfScanBudget scan_budget(*read_step, plan_context);
    scan_budget.query_id_holder = analysis.checkLimits(*read_step->getContext(), data, *read_step->getDataSettings());
    if (projection_read)
    {
        /// each half of a split read checks the limits by its own marks
        auto projection_holder = projection_read->getAnalyzedResult()->checkLimits(
            *projection_read->getContext(), data, *projection_read->getDataSettings());
        if (!scan_budget.query_id_holder)
            scan_budget.query_id_holder = std::move(projection_holder);
    }

    /// the candidates scan with the read step's metadata; a read served from a projection carries the projection's and scans nothing
    const auto objects = validateHypotheticalObjects(
        context->getHypotheticalObjectStore(),
        data,
        analysis.readFromProjection() ? getCurrentMetadata(data, context) : read_step->getStorageMetadata(),
        validation_context);

    const RangesInDataParts & baseline_parts = analysis.parts_with_ranges;

    WhatIfResult result;
    result.database = data.getStorageID().getDatabaseName();
    result.table = data.getStorageID().getTableName();
    result.baseline_parts = analysis.selected_parts;
    result.baseline_marks = analysis.selected_marks;
    result.baseline_rows = analysis.selected_rows;
    if (projection_read)
    {
        const auto projection_analysis = projection_read->getAnalyzedResult();
        result.baseline_parts += projection_analysis->selected_parts;
        result.baseline_marks += projection_analysis->selected_marks;
        result.baseline_rows += projection_analysis->selected_rows;
    }

    /// The average row size is the parent table's, so it says nothing about rows selected from a
    /// projection. Leave it at 0 and the formatter omits the line rather than printing a wrong one
    if (analysis.selected_rows > 0 && !analysis.readFromProjection() && !projection_read)
    {
        auto total_bytes = data.getTotalActiveSizeInBytes();
        auto total_rows = data.getTotalActiveSizeInRows();
        if (total_rows > 0)
            result.baseline_est_bytes = static_cast<UInt64>(
                static_cast<double>(total_bytes) / static_cast<double>(total_rows) * static_cast<double>(analysis.selected_rows));
    }

    /// Every forced name must be a useful real skip index or an applicable candidate,
    /// otherwise throw INDEX_NOT_USED like a real read
    auto validate_forced_indices = [&]
    {
        if (forced_indices.empty())
            return;
        NameSet satisfied;
        for (const auto & stat : analysis.index_stats)
            if (stat.type == ReadFromMergeTree::IndexType::Skip)
                satisfied.insert(stat.name);
        /// a real read checks the forced indexes in the read of the projection parts too
        if (projection_read)
        {
            NameSet used_by_projection;
            for (const auto & stat : projection_read->getAnalyzedResult()->index_stats)
                if (stat.type == ReadFromMergeTree::IndexType::Skip)
                    used_by_projection.insert(stat.name);
            std::erase_if(satisfied, [&](const auto & name) { return !used_by_projection.contains(name); });
        }
        for (const auto & idx : result.candidates)
            if (idx.status == WhatIfCandidateResult::Applicable)
                satisfied.insert(idx.name);
        for (const auto & name : forced_indices)
            if (!satisfied.contains(name))
                throw Exception(
                    ErrorCodes::INDEX_NOT_USED,
                    "Index {} is not used and setting 'force_data_skipping_indices' contains it",
                    backQuoteIfNeed(name));
    };

    const auto & hypo_indexes = objects.indexes;
    const auto & hypo_projections = objects.projections;
    /// the read limits of a query count all its reads, also the ones that build the sets of `IN` subqueries
    auto count_reads_since = [&](const ProgressValues & before)
    {
        if (!process_list_elem)
            return;
        const auto read_now = process_list_elem->getProgressIn();
        scan_budget.rows_read += read_now.read_rows - before.read_rows;
        scan_budget.bytes_read += read_now.read_bytes - before.read_bytes;
    };
    /// a query runs its IN subqueries first, so a read limit must not meet them after the scans of the estimates
    if (settings.empirical && !scan_budget.read_limits.empty() && !(hypo_indexes.empty() && hypo_projections.empty()))
    {
        InterpreterSelectQueryAnalyzer interpreter(analyzed_query->clone(), local_context, query_options);
        interpreter.applyDistributedPlanFallbackIfNeeded();
        const auto sets_context = interpreter.getContext();
        auto sets_plan = std::move(interpreter).extractQueryPlan();
        std::vector<ReadFromMergeTree *> reads_out_of_sets;
        collectReadSteps(plan.getRootNode(), reads_out_of_sets, /* skip_sets */ true);
        buildSubquerySets(sets_plan, sets_context, built_sets, reads_out_of_sets.empty() ? &data : nullptr);
    }
    count_reads_since(read_at_start);
    scan_budget.rows_before = scan_budget.rows_read;

    String blanket_not_applicable_reason;
    if (query_with_final)
        blanket_not_applicable_reason = "EXPLAIN WHATIF cannot accurately model skip-index pruning under FINAL "
                                        "(PrimaryKeyExpand may re-include granules selected by skip indexes)";
    else if (analysis.readFromProjection())
        blanket_not_applicable_reason = "The query is served from projection '"
            + baseline_parts.front().data_part->name + "', so an index on the base table's parts would not be read";
    else if (projection_read)
        blanket_not_applicable_reason = "The query reads some parts of the table from projection '"
            + projection_read->getAnalyzedResult()->parts_with_ranges.front().data_part->name
            + "' and the other parts from the base table. EXPLAIN WHATIF does not estimate a split read";

    auto weigh = [&](const HypotheticalProjectionPtr & hypothetical)
    {
        const ProgressValues read_before = process_list_elem ? process_list_elem->getProgressIn() : ProgressValues{};
        /// the optimizer weighs the projection with the settings of the query, not with the ones of the baseline
        InterpreterSelectQueryAnalyzer interpreter(withContexts(analyzed_query, withoutForcedIndexes), local_context, query_options);
        interpreter.applyDistributedPlanFallbackIfNeeded();
        auto weigh_context = interpreter.getContext();
        auto weigh_plan = std::move(interpreter).extractQueryPlan();
        for (auto * weigh_read : collectReadSteps(weigh_plan.getRootNode()))
            if (weigh_read->getMergeTreeData().getStorageID() == data.getStorageID())
                weigh_read->setHypotheticalProjection(hypothetical);
        /// the key of the projection can need a set that the baseline did not build
        optimizeSharingSets(weigh_plan, weigh_context, built_sets);
        count_reads_since(read_before);
    };

    /// only the candidates whose estimates would scan as the only candidate share the row limit, so count them before the first scan
    if (settings.empirical && scan_budget.rowsShare() != 0 && hypo_indexes.size() + hypo_projections.size() > 1)
    {
        WhatIfScanBudget counting = scan_budget;
        counting.count_only = true;
        if (blanket_not_applicable_reason.empty())
            for (const auto & hypothetical : hypo_indexes)
                evaluateIndex(hypothetical, read_step, analysis, baseline_parts, settings, nullptr, counting, plan_context);
        if (!projection_read)
            for (const auto & hypothetical : hypo_projections)
                evaluateProjection(hypothetical, read_step, analysis, baseline_parts, settings, weigh, counting, plan_context);
        scan_budget.candidates = std::max<size_t>(1, counting.scans);
    }

    /// Only track per-candidate surviving marks when a combined row could actually be produced
    const bool want_combined = settings.empirical && blanket_not_applicable_reason.empty()
        && hypo_indexes.size() >= 2 && result.baseline_marks > 0;

    std::vector<UInt8> combined_surviving_marks;
    bool combined_started = false;
    std::vector<String> combined_names;
    /// a sampled candidate knows only its sampled windows, so the bitmaps can't be intersected
    bool combined_sampled = false;
    UInt64 combined_total_parts = 0;
    UInt64 combined_total_marks = 0;

    for (const auto & hypothetical : hypo_indexes)
    {
        if (!blanket_not_applicable_reason.empty())
        {
            WhatIfCandidateResult r;
            r.name = hypothetical.index.name;
            r.type = hypothetical.index.type;
            r.status = WhatIfCandidateResult::NotApplicable;
            r.not_applicable_reason = blanket_not_applicable_reason;
            result.candidates.push_back(std::move(r));
            continue;
        }

        std::vector<UInt8> surviving_marks;
        if (want_combined)
            surviving_marks.assign(result.baseline_marks, 0);
        auto index_result = evaluateIndex(
            hypothetical, read_step, analysis, baseline_parts, settings, want_combined ? &surviving_marks : nullptr, scan_budget,
            plan_context);

        /// push empirically-evaluated candidates in a per-mark survival set we can intersect
        if (want_combined && index_result.status == WhatIfCandidateResult::Applicable && index_result.estimate_source == WhatIfCandidateResult::Empirical)
        {
            if (!combined_started)
            {
                combined_surviving_marks = std::move(surviving_marks);
                combined_started = true;
            }
            else
                for (size_t m = 0; m < combined_surviving_marks.size(); ++m)
                    combined_surviving_marks[m] &= surviving_marks[m];
            combined_names.push_back(index_result.name);
            combined_sampled |= index_result.sampled_marks < result.baseline_marks;
            combined_total_parts = index_result.total_parts;
            combined_total_marks = index_result.total_marks;
        }

        result.candidates.push_back(std::move(index_result));
    }

    validate_forced_indices();

    /// what pruning ALL the empirically-modelled candidates together would achieve
    if (combined_names.size() >= 2 && result.baseline_marks > 0)
    {
        UInt64 survivors = 0;
        for (UInt8 m : combined_surviving_marks)
            survivors += m;
        survivors = std::min<UInt64>(survivors, result.baseline_marks);

        WhatIfCandidateResult combined;
        String joined;
        for (size_t i = 0; i < combined_names.size(); ++i)
            joined += (i ? ", " : "") + combined_names[i];
        combined.name = "(combined: " + joined + ")";
        combined.status = WhatIfCandidateResult::Applicable;
        if (combined_sampled)
        {
            combined.empirical_status = WhatIfCandidateResult::Unsupported;
            combined.empirical_unsupported_reason = "The estimate of at least one candidate used a sample of index windows, and the "
                "windows out of the sample are unknown, so EXPLAIN WHATIF cannot combine the candidates (see `index_scan_budget_rows`)";
        }
        else
        {
            combined.empirical_status = WhatIfCandidateResult::Ok;
            combined.estimate_source = WhatIfCandidateResult::Empirical;
            combined.estimated_marks = survivors;
            combined.skip_ratio = static_cast<double>(result.baseline_marks - survivors) / static_cast<double>(result.baseline_marks);
            combined.sampled_parts = analysis.selected_parts;
            combined.sampled_marks = analysis.selected_marks;
            combined.total_parts = combined_total_parts;
            combined.total_marks = combined_total_marks;
        }
        result.candidates.push_back(std::move(combined));
    }

    for (const auto & hypothetical : hypo_projections)
        result.candidates.push_back(projection_read
            ? notApplicableProjection(hypothetical, blanket_not_applicable_reason)
            : evaluateProjection(hypothetical, read_step, analysis, baseline_parts, settings, weigh, scan_budget, plan_context));

    if (result.candidates.empty())
        appendNoCandidatesRow(result);

    return result;
}

}
