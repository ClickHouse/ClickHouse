#include <Columns/ColumnString.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemMutations.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Access/ContextAccess.h>
#include <Common/HiddenSecret.h>
#include <Core/Settings.h>
#include <Databases/IDatabase.h>
#include <Storages/System/extractTablesFilter.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ParserAlterQuery.h>
#include <Parsers/parseQuery.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_SLOW_PARSING;
}

/// The mutation entry keeps the real text of the command, because the mutation is executed from it
/// (on every replica, for replicated tables). Hide the secrets on the way out instead, the way
/// `system.distributed_ddl_queue` does. The command is formatted the same way as the stored text,
/// so only the secrets differ from it.
static String hideSecretsInCommand(const ContextPtr & context, const String & command)
{
    /// Nothing to parse, see `MutationCommand::ast`.
    if (command.empty())
        return command;

    const auto & settings = context->getSettingsRef();
    ParserAlterCommandList parser;
    ASTPtr ast;
    try
    {
        ast = parseQuery(parser, command, 0, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    }
    catch (const Exception & e)
    {
        /// The text may be unparseable on another server version, so hide the whole command instead of failing the table.
        if (e.code() != ErrorCodes::SYNTAX_ERROR
            && e.code() != ErrorCodes::TOO_DEEP_RECURSION
            && e.code() != ErrorCodes::TOO_SLOW_PARSING)
            throw;
        return String(HIDDEN_SECRET);
    }

    return ast->formatWithPossiblyHidingSensitiveData(
        /*max_length=*/0,
        /*one_line=*/true,
        /*show_secrets=*/false,
        /*print_pretty_type_names=*/false,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::WhenNecessary,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks);
}


ColumnsDescription StorageSystemMutations::getColumnsDescription()
{
    return ColumnsDescription
    {
        { "database",                      make_intrusive<DataTypeString>(), "The name of the database to which the mutation was applied."},
        { "table",                         make_intrusive<DataTypeString>(), "The name of the table to which the mutation was applied."},
        { "mutation_id",                   make_intrusive<DataTypeString>(), "The ID of the mutation. For replicated tables these IDs correspond to znode names in the `<table_path_in_clickhouse_keeper>/mutations/` directory in ClickHouse Keeper. For non-replicated tables the IDs correspond to file names in the data directory of the table."},
        { "command",                       make_intrusive<DataTypeString>(), "The mutation command string (the part of the query after ALTER TABLE [db.]table)."},
        { "create_time",                   make_intrusive<DataTypeDateTime>(), "Date and time when the mutation command was submitted for execution."},
        { "finish_time",                   make_intrusive<DataTypeDateTime>(),
            "Date and time when the mutation was completed. Zero if the mutation is not completed yet or if its completion time is unknown. "
            "For non-replicated tables the value is tracked in memory and is reset when the table is reloaded (e.g. on server restart). "
            "For replicated tables the value is per-replica; after a restart, the completion time of the most recently completed mutation "
            "is restored from Keeper, while older completed mutations report zero."
        },
        { "block_numbers.partition_id",    make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "For mutations of replicated tables, the array contains the partitions' IDs (one record for each partition). For mutations of non-replicated tables the array is empty."},
        { "block_numbers.number",          make_intrusive<DataTypeArray>(make_intrusive<DataTypeInt64>()),
            "For mutations of replicated tables, the array contains one record for each partition, with the block number that was acquired by the mutation. "
            "Only parts that contain blocks with numbers less than this number will be mutated in the partition. "
            "In non-replicated tables, block numbers in all partitions form a single sequence. "
            "This means that for mutations of non-replicated tables, the column will contain one record with a single block number acquired by the mutation."
        },
        { "parts_in_progress_names",        make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "An array of names of data parts that are currently being mutated."},
        { "parts_to_do_names",             make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "An array of names of data parts that need to be mutated for the mutation to complete."},
        { "parts_to_do",                   make_intrusive<DataTypeInt64>(), "The number of data parts that need to be mutated for the mutation to complete. Note: even if `parts_to_do` = 0, a mutation of a replicated table may not be completed yet due to a long-running INSERT that is creating a new data part that will need to be mutated."},
        { "parts_postpone_reasons",        make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>()), "A map of part names to reasons why they are postponed."},
        { "is_done",                       make_intrusive<DataTypeUInt8>(),
            "The flag whether the mutation is done or not. Possible values: "
            "1 if the mutation is completed, "
            "0 if the mutation is still in process. "
        },
        { "is_killed", make_intrusive<DataTypeUInt8>(),
            "Indicates whether a mutation has been killed. Only available in ClickHouse Cloud. "
            "Note: is_killed=1 does not necessarily mean the mutation is completely finalized. "
            "It is possible for a mutation to remain in a state where is_killed=1 and is_done=0 for an extended period. "
            "This can occur if another long-running mutation is blocking the killed mutation. This is a normal situation."
        },
        { "latest_failed_part",           make_intrusive<DataTypeString>(), "The name of the most recent part that could not be mutated."},
        { "latest_fail_time",             make_intrusive<DataTypeDateTime>(), "The date and time of the most recent part mutation failure."},
        { "latest_fail_reason",           make_intrusive<DataTypeString>(),
            "The exception message that caused the most recent part mutation failure. "
            "Empty without the `SELECT` privilege on the table, or when a row policy or masking policy restricts the table for the user, "
            "because the message can contain the table's values."
        },
        { "latest_fail_error_code_name",  make_intrusive<DataTypeString>(), "The error code of the exception that caused the most recent part mutation failure."},
        { "affected_rows",                make_intrusive<DataTypeUInt64>(),
            "The number of rows of `MergeTree` and `ReplicatedMergeTree` tables affected by the command in the parts mutated so far: deleted by a `DELETE` command or updated by an `UPDATE` command. "
            "A row is counted for the first command that deletes it, and for each command that updates it, even if its values do not change. "
            "The value is best effort and tracked in memory: `0` can also mean that the rows were not counted."
        },
    };
}

Block StorageSystemMutations::getFilterSampleBlock() const
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "table" },
    };
}

void StorageSystemMutations::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8> columns_mask) const
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
    const bool show_secrets = canDisplaySecrets(context);

    /// Collect a set of *MergeTree tables.
    std::map<String, std::map<String, StoragePtr>> merge_tree_tables;
    /// Conditions on `database` and `table` act like an index: they keep the enumeration below
    /// from resolving every table of every database just to throw the rows away afterwards.
    const auto database_name_filter = extractNameFilter(predicate, "database", context);
    const auto table_name_filter = extractNameFilter(predicate, "table", context);

    for (const auto & db : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database_name_filter && !database_name_filter(db.first))
            continue;

        /// Check if database can contain MergeTree tables
        if (db.second->isExternal())
            continue;

        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, db.first);

        auto iterator = db.second->getTablesIterator(context, table_name_filter, /* skip_not_loaded */ false);
        for (; iterator->isValid(); iterator->next())
        {
            auto table = castStorage<MergeTreeData>(iterator->table(), DeferredTable::Skip);
            if (!table)
                continue;

            if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, db.first, iterator->name()))
                continue;

            merge_tree_tables[db.first][iterator->name()] = table;
        }
    }

    MutableColumnPtr col_database_mut = ColumnString::create();
    MutableColumnPtr col_table_mut = ColumnString::create();

    for (auto & db : merge_tree_tables)
    {
        for (auto & table : db.second)
        {
            col_database_mut->insert(db.first);
            col_table_mut->insert(table.first);
        }
    }

    ColumnPtr col_database = std::move(col_database_mut);
    ColumnPtr col_table = std::move(col_table_mut);

    /// Determine what tables are needed by the conditions in the query.
    {
        Block filtered_block
        {
            { col_database, make_intrusive<DataTypeString>(), "database" },
            { col_table, make_intrusive<DataTypeString>(), "table" },
        };

        VirtualColumnUtils::filterBlockWithPredicate(predicate, filtered_block, context);

        if (!filtered_block.rows())
            return;

        col_database = filtered_block.getByName("database").column;
        col_table = filtered_block.getByName("table").column;
    }

    for (size_t i_storage = 0; i_storage < col_database->size(); ++i_storage)
    {
        auto database = (*col_database)[i_storage].safeGet<String>();
        auto table = (*col_table)[i_storage].safeGet<String>();

        std::vector<MergeTreeMutationStatus> statuses;
        bool can_read_exception = false;
        {
            const IStorage * storage = merge_tree_tables[database][table].get();
            /// NOLINT(storage-cast): `merge_tree_tables` is filled with already resolved storages.
            if (const auto * merge_tree = dynamic_cast<const MergeTreeData *>(storage))
            {
                statuses = merge_tree->getMutationsStatus();
                /// The message of an exception can quote values of the table's rows.
                /// Reads apply masking policies by the table's current name, so both names are checked.
                can_read_exception = !statuses.empty() && access->isGranted(AccessType::SELECT, database, table)
                    && !isReadRestrictedByRowPolicies(*merge_tree, StorageID(database, table), context)
                    && !MergeTreeData::hasEnabledMaskingPolicies(StorageID(database, table), context)
                    && !merge_tree->hasEnabledMaskingPolicies(context);
            }
        }

        for (const MergeTreeMutationStatus & status : statuses)
        {
            Array block_partition_ids;
            block_partition_ids.reserve(status.block_numbers.size());
            Array block_numbers;
            block_numbers.reserve(status.block_numbers.size());
            for (const auto & pair : status.block_numbers)
            {
                block_partition_ids.emplace_back(pair.first);
                block_numbers.emplace_back(pair.second);
            }
            Array parts_to_do_names;
            parts_to_do_names.reserve(status.parts_to_do_names.size());
            for (const String & part_name : status.parts_to_do_names)
                parts_to_do_names.emplace_back(part_name);

            Array parts_in_progress_names;
            parts_to_do_names.reserve(status.parts_in_progress_names.size());
            for (const String & part_name : status.parts_in_progress_names)
                parts_in_progress_names.emplace_back(part_name);

            Map parts_postpone_reasons_map;
            parts_postpone_reasons_map.reserve(status.parts_postpone_reasons.size());
            for (const auto & [part_name, reason] : status.parts_postpone_reasons)
            {
                Tuple key_value;
                key_value.emplace_back(part_name);
                key_value.emplace_back(reason);
                parts_postpone_reasons_map.emplace_back(std::move(key_value));
            }

            size_t src_index = 0;
            size_t res_index = 0;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(database);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(table);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(status.id);
                ++res_index;
            }
            ++src_index;
            /// Parsing the command costs much more than everything else here, so it is done only when the column is queried.
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(show_secrets ? status.command : hideSecretsInCommand(context, status.command));
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(UInt64(status.create_time));
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(UInt64(status.finish_time));
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(block_partition_ids);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(block_numbers);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(parts_in_progress_names);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(parts_to_do_names);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(parts_to_do_names.size());
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(parts_postpone_reasons_map);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(status.is_done);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(status.is_killed);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(status.latest_failed_part);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(UInt64(status.latest_fail_time));
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(can_read_exception ? status.latest_fail_reason : String{});
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(status.latest_fail_error_code_name);
                ++res_index;
            }
            ++src_index;
            if (columns_mask[src_index])
            {
                res_columns[res_index]->insert(status.affected_rows);
                ++res_index;
            }
            ++src_index;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMutations) }
