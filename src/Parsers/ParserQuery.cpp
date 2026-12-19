#include <Parsers/ParserAlterQuery.h>
#include <Parsers/ParserCreateFunctionQuery.h>
#include <Parsers/ParserCreateWorkloadQuery.h>
#include <Parsers/ParserCreateResourceQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserCreateIndexQuery.h>
#include <Parsers/ParserDropFunctionQuery.h>
#include <Parsers/ParserDropWorkloadQuery.h>
#include <Parsers/ParserDropResourceQuery.h>
#include <Parsers/ParserDropIndexQuery.h>
#include <Parsers/ParserDropNamedCollectionQuery.h>
#include <Parsers/ParserIcebergWarehouseQueries.h>
#include <Parsers/ParserAlterNamedCollectionQuery.h>
#include <Parsers/ParserCreateHandlerQuery.h>
#include <Parsers/ParserDropHandlerQuery.h>
#include <Parsers/ParserDropQuery.h>
#include <Parsers/ParserParallelWithQuery.h>
#include <Parsers/WhatIf/ParserHypotheticalObjectQuery.h>
#include <Parsers/ParserInsertQuery.h>
#include <Parsers/ParserOptimizeQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseWithMemo.h>
#include <Parsers/ParserQueryWithOutput.h>
#include <Parsers/ParserRenameQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ParserSystemQuery.h>
#include <Parsers/ParserUseQuery.h>
#include <Parsers/ParserTransactionControl.h>
#include <Parsers/ParserDeleteQuery.h>
#include <Parsers/ParserUpdateQuery.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/ParserCopyQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>

#include <Parsers/Access/ParserCreateQuotaQuery.h>
#include <Parsers/Access/ParserCreateRoleQuery.h>
#include <Parsers/Access/ParserCreateRowPolicyQuery.h>
#include <Parsers/Access/ParserCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ParserCreateSettingsProfileQuery.h>
#include <Parsers/Access/ParserCreateUserQuery.h>
#include <Parsers/Access/ParserDropAccessEntityQuery.h>
#include <Parsers/Access/ParserGrantQuery.h>
#include <Parsers/Access/ParserCheckGrantQuery.h>
#include <Parsers/Access/ParserMoveAccessEntityQuery.h>
#include <Parsers/Access/ParserSetRoleQuery.h>
#include <Parsers/Access/ParserExecuteAsQuery.h>


namespace DB
{

/** The DCL statements: access management, in three groups because each has to keep its place among
  * the other alternatives. `SET ROLE` has to be tried before `SET`, which would otherwise read it
  * as the shorthand for a `Bool` setting named `ROLE`.
  *
  * A `CLICKHOUSE_PARSER_NO_DCL` build has none of them, and the linker then drops
  * `src/Parsers/Access` and `src/Access/Common` along with them. See `utils/wasm-parser`.
  */
#if defined(CLICKHOUSE_PARSER_NO_DCL)

static bool parseSetRoleQuery(IParser::Pos &, ASTPtr &, Expected &) { return false; }
static bool parseCreateAccessEntityQuery(IParser::Pos &, ASTPtr &, Expected &) { return false; }
static bool parseGrantOrDropAccessEntityQuery(IParser::Pos &, ASTPtr &, Expected &) { return false; }

#else

static bool parseSetRoleQuery(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserSetRoleQuery set_role_p;
    return set_role_p.parse(pos, node, expected);
}

static bool parseCreateAccessEntityQuery(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserCreateUserQuery create_user_p;
    ParserCreateRoleQuery create_role_p;
    ParserCreateQuotaQuery create_quota_p;
    ParserCreateRowPolicyQuery create_row_policy_p;
    ParserCreateMaskingPolicy create_masking_policy_p;
    ParserCreateSettingsProfileQuery create_settings_profile_p;

    return create_user_p.parse(pos, node, expected)
        || create_role_p.parse(pos, node, expected)
        || create_quota_p.parse(pos, node, expected)
        || create_row_policy_p.parse(pos, node, expected)
        || create_masking_policy_p.parse(pos, node, expected)
        || create_settings_profile_p.parse(pos, node, expected);
}

static bool parseGrantOrDropAccessEntityQuery(IParser::Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserDropAccessEntityQuery drop_access_entity_p;
    ParserMoveAccessEntityQuery move_access_entity_p;
    ParserGrantQuery grant_p;
    ParserCheckGrantQuery check_grant_p;

    return drop_access_entity_p.parse(pos, node, expected)
        || move_access_entity_p.parse(pos, node, expected)
        || grant_p.parse(pos, node, expected)
        || check_grant_p.parse(pos, node, expected);
}

#endif

bool ParserQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    /// QueryWithOutput includes SELECT, SELECT with UNION ALL, SHOW, and similar:
    ParserQueryWithOutput query_with_output_p(end, allow_settings_after_format_in_insert);

    ParserInsertQuery insert_p(end, allow_settings_after_format_in_insert);
    ParserUseQuery use_p;
    ParserSetQuery set_p;
    ParserSystemQuery system_p;
    ParserCreateFunctionQuery create_function_p;
    ParserDropFunctionQuery drop_function_p;
    ParserCreateWorkloadQuery create_workload_p;
    ParserDropWorkloadQuery drop_workload_p;
    ParserCreateResourceQuery create_resource_p;
    ParserDropResourceQuery drop_resource_p;
    ParserCreateNamedCollectionQuery create_named_collection_p;
    ParserDropNamedCollectionQuery drop_named_collection_p;
    ParserAlterNamedCollectionQuery alter_named_collection_p;
    ParserCreateIcebergWarehouseQuery create_iceberg_warehouse_p;
    ParserDropIcebergWarehouseQuery drop_iceberg_warehouse_p;
    ParserCreateHandlerQuery create_handler_p(end);
    ParserDropHandlerQuery drop_handler_p;
    ParserCreateIndexQuery create_index_p;
    ParserDropIndexQuery drop_index_p;
    ParserHypotheticalObjectQuery hypothetical_object_p;
    ParserTransactionControl transaction_control_p;
    ParserDeleteQuery delete_p;
    ParserUpdateQuery update_p;
    ParserCopyQuery copy_p;

    /// An experiment with an incremental parser: what an alternative gives at a position is remembered.
    /// The key is the place in this code and the parameters of this parser.
    const UInt64 alternatives_key = 0x30000 + (static_cast<UInt64>(allow_settings_after_format_in_insert) << 9) + (static_cast<UInt64>(implicit_select) << 8);

    bool res =
           parseWithMemo(alternatives_key + 0, pos, node, [&] { return query_with_output_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 1, pos, node, [&] { return insert_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 2, pos, node, [&] { return use_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 3, pos, node, [&] { return parseSetRoleQuery(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 4, pos, node, [&] { return set_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 5, pos, node, [&] { return system_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 6, pos, node, [&] { return parseCreateAccessEntityQuery(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 7, pos, node, [&] { return create_function_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 8, pos, node, [&] { return drop_function_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 9, pos, node, [&] { return create_workload_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 10, pos, node, [&] { return drop_workload_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 11, pos, node, [&] { return create_resource_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 12, pos, node, [&] { return drop_resource_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 13, pos, node, [&] { return create_named_collection_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 14, pos, node, [&] { return drop_named_collection_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 15, pos, node, [&] { return alter_named_collection_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 16, pos, node, [&] { return create_iceberg_warehouse_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 17, pos, node, [&] { return drop_iceberg_warehouse_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 18, pos, node, [&] { return create_handler_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 19, pos, node, [&] { return drop_handler_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 20, pos, node, [&] { return create_index_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 21, pos, node, [&] { return drop_index_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 22, pos, node, [&] { return hypothetical_object_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 23, pos, node, [&] { return parseGrantOrDropAccessEntityQuery(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 24, pos, node, [&] { return transaction_control_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 25, pos, node, [&] { return delete_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 26, pos, node, [&] { return update_p.parse(pos, node, expected); }, /*only_failures=*/ true)
        || parseWithMemo(alternatives_key + 27, pos, node, [&] { return copy_p.parse(pos, node, expected); }, /*only_failures=*/ true);

#if !defined(CLICKHOUSE_PARSER_NO_DCL)
    if (!res && allow_execute_as)
    {
        ParserQuery subquery_p{end, allow_settings_after_format_in_insert, implicit_select};
        subquery_p.allow_execute_as = false;
        ParserExecuteAsQuery execute_as_p{subquery_p};
        res = execute_as_p.parse(pos, node, expected);
    }
#endif

    if (res && allow_in_parallel_with)
    {
        ParserQuery subquery_p{end, allow_settings_after_format_in_insert, implicit_select};
        subquery_p.allow_in_parallel_with = false;
        ParserParallelWithQuery in_parallel_with_query_p(subquery_p, node);
        in_parallel_with_query_p.parse(pos, node, expected);
    }

    if (!res && implicit_select)
    {
        /// SELECT queries are already attempted to parse by ParserQueryWithOutput,
        /// but here we also try "implicit SELECT" after all other options.
        /// It allows to use ClickHouse as a calculator, to process queries like `1 + 2` without the SELECT keyword.
        ParserSelectQuery implicit_select_p(true);
        res = implicit_select_p.parse(pos, node, expected);

        /// Wrap the bare SelectQuery in SelectWithUnionQuery to match the normal
        /// parsing path. This ensures formatting roundtrip consistency: when formatted
        /// as "SELECT ..." and reparsed, the SQL parser produces SelectWithUnionQuery.
        if (res && node->as<ASTSelectQuery>())
        {
            auto list_node = make_intrusive<ASTExpressionList>();
            list_node->children.push_back(node);

            auto select_with_union = make_intrusive<ASTSelectWithUnionQuery>();
            select_with_union->list_of_selects = list_node;
            select_with_union->children.push_back(select_with_union->list_of_selects);

            node = std::move(select_with_union);
        }
    }

    return res;
}

}
