#pragma once

#include <Core/QueryProcessingStage.h>
#include <Formats/FormatSettingsEnums.h>
#include <memory>
#include <optional>

namespace DB
{

/**
 * to_stage
 * - the stage to which the query is to be executed. By default - till to the end.
 *   You can perform till the intermediate aggregation state, which are combined from different servers for distributed query processing.
 *
 * subquery_depth
 * - to control the limit on the depth of nesting of subqueries. For subqueries, a value that is incremented by one is passed;
 *   for INSERT SELECT, a value 1 is passed instead of 0.
 *
 * only_analyze
 * - the object was created only for query analysis.
 *
 * is_subquery
 * - there could be some specific for subqueries. Ex. there's no need to pass duplicated columns in results, cause of indirect results.
 *
 * is_internal
 * - the object was created only for internal queries.
 */
struct SelectQueryOptions
{
    QueryProcessingStage::Enum to_stage;
    size_t subquery_depth;
    bool only_analyze = false;
    bool modify_inplace = false;
    bool remove_duplicates = false;
    bool ignore_quota = false;
    bool ignore_limits = false;
    /// This flag is needed for projection description.
    /// Otherwise, keys for GROUP BY may be removed as constants.
    bool ignore_ast_optimizations = false;
    bool ignore_alias = false;
    bool is_internal = false;
    bool is_subquery = false; // non-subquery can also have subquery_depth > 0, e.g. insert select
    bool with_all_cols = false; /// asterisk include materialized and aliased columns
    bool settings_limit_offset_done = false;
    bool is_explain = false; /// The value is true if it's explain statement.
    bool is_create_parameterized_view = false;
    /// Bypass setting constraints for some internal queries such as projection ASTs.
    bool ignore_setting_constraints = false;
    bool is_create_view = false; /// this select is a part of CREATE [MATERIALIZED] VIEW query

    /// Bypass access check for select query.
    /// This allows to skip double access check in some specific cases (e.g. insert into table with materialized view)
    bool ignore_access_check = false;

    /// Check access rights for tables inside subqueries even in only_analyze mode.
    /// This is needed for CREATE MATERIALIZED VIEW validation to ensure user has access to all referenced tables.
    bool check_subquery_table_access = false;

    /// These two fields are used to evaluate shardNum() and shardCount() function when
    /// prefer_localhost_replica == 1 and local instance is selected. They are needed because local
    /// instance might have multiple shards and scalars can only hold one value.
    std::optional<UInt32> shard_num;
    std::optional<UInt32> shard_count;

    bool build_logical_plan = false;
    /// The `date_time_input_format` the receiving shard applies when resolving steps of a serialized
    /// logical plan (`QueryPlan::resolveStorages`). Propagates through `subquery` so nested table
    /// functions serialize typed `DateTime64` `JSON` leaves in the format the shard parses them with.
    std::optional<FormatSettingsEnums::DateTimeInputFormat> logical_plan_date_time_input_format;
    /// Set to `true` when serializing a step of a logical plan emitted a format-dependent `DateTime64`
    /// `JSON` leaf, so the dispatcher must forward `date_time_input_format` even when it is an unchanged
    /// initiator default. Shared across `subquery` copies.
    std::shared_ptr<bool> logical_plan_used_date_time_input_format;
    bool is_local_shard_plan = false;
    bool ignore_rename_columns = false;

    /// The plan is built for a local shard/replica of a distributed query, so its blocks are
    /// consumed in this process and must not be marshalled: `UnmarshallBlocksTransform` exists
    /// only on remote pipes, so a `ColumnBLOB` would reach the parent pipeline as is.
    bool is_local_plan_for_distributed_query = false;

    /// This plan (or an enclosing plan it is part of) is built while `make_distributed_plan`
    /// is in effect, i.e. the resulting top-level plan may be split into fragments by
    /// `QueryPlan::convertToDistributed`. Unlike the setting, this flag is sticky: the Planner
    /// raises it from the query context and it propagates through `subquery()`, so a subquery
    /// cannot escape it by locally clearing the setting in its own SETTINGS clause.
    bool building_distributed_plan = false;

    /// IN and scalar subqueries read the view source instead of the source table. Set by `InterpreterSelectQueryAnalyzer`
    /// when it is given the view source as storage, and passed on to the replan of the query for a `Merge` child or for
    /// the blocks of a `Buffer`.
    bool view_source_in_subqueries = false;

    size_t max_step_description_length = 0;

    bool force_materialize_cte = false;

    /// The query is printed from a resolved query tree, so its integer constants are not positions.
    bool positional_arguments_already_resolved = false;

    /// The query as received from the initiator of a distributed read, not a subquery of it.
    bool is_secondary_query_root = false;

    /// Overrides `Context::isCompoundTableIdentifierQualificationAllowed` for a query analyzed from an AST; unset keeps the context's value.
    std::optional<bool> allow_compound_table_identifier_qualification;

    SelectQueryOptions( /// NOLINT(google-explicit-constructor)
        QueryProcessingStage::Enum stage = QueryProcessingStage::Complete,
        size_t subquery_depth_ = 0,
        bool is_subquery_ = false,
        bool settings_limit_offset_done_ = false)
        : to_stage(stage)
        , subquery_depth(subquery_depth_)
        , is_subquery(is_subquery_)
        , settings_limit_offset_done(settings_limit_offset_done_)
    {
    }

    [[nodiscard]] SelectQueryOptions copy() const { return *this; }

    [[nodiscard]] SelectQueryOptions subquery() const
    {
        SelectQueryOptions out = *this;
        out.to_stage = QueryProcessingStage::Complete;
        out.is_local_shard_plan = false;
        out.is_local_plan_for_distributed_query = false;
        out.is_secondary_query_root = false;
        ++out.subquery_depth;
        out.is_subquery = true;
        return out;
    }

    SelectQueryOptions & createView(bool value = true)
    {
        is_create_view = value;
        return *this;
    }

    [[nodiscard]] SelectQueryOptions createParameterizedView() const
    {
        SelectQueryOptions out = *this;
        out.is_create_parameterized_view = true;
        return out;
    }

    SelectQueryOptions & analyze(bool dry_run = true)
    {
        only_analyze = dry_run;
        return *this;
    }

    SelectQueryOptions & modify(bool value = true)
    {
        modify_inplace = value;
        return *this;
    }

    SelectQueryOptions & noModify() { return modify(false); }

    SelectQueryOptions & removeDuplicates(bool value = true)
    {
        remove_duplicates = value;
        return *this;
    }

    SelectQueryOptions & noSubquery()
    {
        subquery_depth = 0;
        return *this;
    }

    SelectQueryOptions & ignoreLimits(bool value = true)
    {
        ignore_limits = value;
        return *this;
    }

    SelectQueryOptions & ignoreAlias(bool value = true)
    {
        ignore_alias = value;
        return *this;
    }

    SelectQueryOptions & ignoreASTOptimizations(bool value = true)
    {
        ignore_ast_optimizations = value;
        return *this;
    }

    SelectQueryOptions & ignoreSettingConstraints(bool value = true)
    {
        ignore_setting_constraints = value;
        return *this;
    }

    SelectQueryOptions & ignoreAccessCheck(bool value = true)
    {
        ignore_access_check = value;
        return *this;
    }

    SelectQueryOptions & checkSubqueryTableAccess(bool value = true)
    {
        check_subquery_table_access = value;
        return *this;
    }

    SelectQueryOptions & setInternal(bool value = false)
    {
        is_internal = value;
        return *this;
    }

    SelectQueryOptions & setWithAllColumns(bool value = true)
    {
        with_all_cols = value;
        return *this;
    }

    SelectQueryOptions & setShardInfo(UInt32 shard_num_, UInt32 shard_count_)
    {
        shard_num = shard_num_;
        shard_count = shard_count_;
        return *this;
    }

    SelectQueryOptions & setExplain(bool value = true)
    {
        is_explain = value;
        return *this;
    }

    SelectQueryOptions & forceMaterializeCTE(bool value = true)
    {
        force_materialize_cte = value;
        return *this;
    }

    SelectQueryOptions & positionalArgumentsAlreadyResolved(bool value = true)
    {
        positional_arguments_already_resolved = value;
        return *this;
    }

    SelectQueryOptions & secondaryQueryRoot(bool value = true)
    {
        is_secondary_query_root = value;
        return *this;
    }

    SelectQueryOptions & allowCompoundTableIdentifierQualification(bool value = true)
    {
        allow_compound_table_identifier_qualification = value;
        return *this;
    }
};

}
