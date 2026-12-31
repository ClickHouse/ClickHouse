#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTFromJSON.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Poco/String.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Parsers/InstrumentationTypes.h>
#include <IO/WriteBuffer.h>
#include <IO/Operators.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace
{
    VectorWithMemoryTracking<std::string> getTypeIndexToTypeName()
    {
        constexpr std::size_t types_size = magic_enum::enum_count<ASTSystemQuery::Type>();

        VectorWithMemoryTracking<std::string> type_index_to_type_name;
        type_index_to_type_name.resize(types_size);

        auto entries = magic_enum::enum_entries<ASTSystemQuery::Type>();
        for (const auto & [entry, str] : entries)
        {
            auto str_copy = String(str);
            std::replace(str_copy.begin(), str_copy.end(), '_', ' ');
            type_index_to_type_name[static_cast<UInt64>(entry)] = std::move(str_copy);
        }

        return type_index_to_type_name;
    }
}

void ASTSystemQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
    /// Fold every semantic field kept outside `children` into the hash. The `ASTPtr` members
    /// (`database`, `table`, `index`, `query_settings`, `backup_source`, `scheduled_merge_parts`) are part of
    /// `children` and are hashed through the child recursion, so they are not repeated here. See the
    /// header comment for why the rewrite-rule matcher needs this.
    /// `SipHash::update` appends only the bytes of a string, so strings are prefixed with their
    /// length: otherwise adjacent fields could exchange characters and still hash the same
    /// (e.g. `replica = 'ab', shard = 'c'` vs `replica = 'a', shard = 'bc'`).
    auto fold = [&](const auto & value)
    {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_convertible_v<const T &, std::string_view>)
        {
            const std::string_view str = value;
            hash_state.update(str.size());
            hash_state.update(str);
        }
        else
            hash_state.update(value);
    };

    fold(type);
    /// `children` omits absent identifiers. Record their roles to distinguish `FROM DATABASE a`
    /// from `FROM TABLE a`, and `FOR TABLE a INDEX b` from `FOR TABLE a.b`.
    fold(static_cast<bool>(database));
    fold(static_cast<bool>(table));
    fold(static_cast<bool>(index));
    fold(if_exists);
    fold(target_function);
    fold(replica);
    fold(shard);
    fold(zk_name);
    fold(full_replica_zk_path);
    fold(replica_zk_path);
    fold(is_drop_whole_replica);
    fold(with_tables);
    fold(storage_policy);
    fold(volume);
    fold(disk);
    fold(seconds);
    fold(untracked_memory_size);

    fold(query_result_cache_tag.has_value());
    if (query_result_cache_tag)
        fold(*query_result_cache_tag);

    fold(filesystem_cache_name);
    fold(distributed_cache_server_id);
    fold(distributed_cache_drop_connections);
    fold(key_to_drop);

    fold(offset_to_drop.has_value());
    if (offset_to_drop)
        fold(*offset_to_drop);

    fold(backup_name);
    fold(schema_cache_storage);
    fold(schema_cache_format);
    fold(queue_path);
    fold(fail_point_name);
    fold(fail_point_action);
    fold(delta_kernel_tracing_level);
    fold(coverage_test_name);
    fold(sync_replica_mode);

    fold(src_replicas.size());
    for (const auto & src_replica : src_replicas)
        fold(src_replica);

    fold(tables.size());
    for (const auto & [table_database, table_name] : tables)
    {
        fold(table_database);
        fold(table_name);
    }

    /// `ServerType` (SYSTEM START/STOP LISTEN): fold its type, custom name and exclusion sets.
    fold(server_type.type);
    fold(server_type.custom_name);
    fold(server_type.exclude_types.size());
    for (auto excluded_type : server_type.exclude_types)
        fold(excluded_type);
    fold(server_type.exclude_custom_names.size());
    for (const auto & excluded_name : server_type.exclude_custom_names)
        fold(excluded_name);

#if USE_XRAY
    /// Fields set only for SYSTEM INSTRUMENT ADD / REMOVE.
    fold(instrumentation_function_name);
    /// The formatter emits the handler name upper-cased (`Poco::toUpper`), so fold the same
    /// normalized form: otherwise `... ADD 'f' log ...` and its formatted `... ADD 'f' LOG ...`
    /// re-parse to different handler-name cases and break the tree-hash consistency check.
    fold(Poco::toUpper(instrumentation_handler_name));
    fold(instrumentation_entry_type);
    fold(instrumentation_point.has_value());
    if (instrumentation_point)
    {
        fold(instrumentation_point->index());
        std::visit(
            [&](const auto & value)
            {
                using T = std::decay_t<decltype(value)>;
                if constexpr (!std::is_same_v<T, Instrumentation::All>)
                    fold(value);
            },
            *instrumentation_point);
    }
    fold(instrumentation_arguments.size());
    for (const auto & argument : instrumentation_arguments)
    {
        fold(argument.index());
        std::visit([&](const auto & value) { fold(value); }, argument);
    }
    fold(instrumentation_subquery);
#endif

    fold(filelog_to_end);
    fold(filelog_file.has_value());
    if (filelog_file)
        fold(*filelog_file);
    fold(filelog_offset.has_value());
    if (filelog_offset)
        fold(*filelog_offset);

    fold(fake_time_for_view.has_value());
    if (fake_time_for_view)
        fold(*fake_time_for_view);

    /// Targets of the Amber node and volume commands (SYSTEM DROP AMBER NODE, ... AMBER VOLUME).
    fold(static_cast<bool>(amber_params));
    if (amber_params)
    {
        fold(amber_params->node_name);
        fold(amber_params->cluster_id);
        fold(amber_params->volume_id);
        fold(amber_params->shard_count);
        fold(amber_params->segment_count);
    }

    /// The `ON CLUSTER` name (inherited from `ASTQueryWithOnCluster`) is a plain member too.
    fold(cluster);
}

const char * ASTSystemQuery::typeToString(Type type)
{
    /** During parsing if SystemQuery is not parsed properly it is added to Expected variants as description check IParser.h.
      * Description string must be statically allocated.
      */
    static VectorWithMemoryTracking<std::string> type_index_to_type_name = getTypeIndexToTypeName();
    const auto & type_name = type_index_to_type_name[static_cast<UInt64>(type)];
    return type_name.data();
}

String ASTSystemQuery::getDatabase() const
{
    String name;
    tryGetIdentifierNameInto(database, name);
    return name;
}

String ASTSystemQuery::getTable() const
{
    String name;
    tryGetIdentifierNameInto(table, name);
    return name;
}

String ASTSystemQuery::getIndex() const
{
    String name;
    tryGetIdentifierNameInto(index, name);
    return name;
}

void ASTSystemQuery::setDatabase(const String & name)
{
    reset(database);
    if (!name.empty())
        set(database, make_intrusive<ASTIdentifier>(name));
}

void ASTSystemQuery::setTable(const String & name)
{
    reset(table);
    if (!name.empty())
        set(table, make_intrusive<ASTIdentifier>(name));
}

ASTPtr ASTSystemQuery::getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams & params) const
{
    /// Without `FROM DATABASE` or `FROM ZKPATH`, the command applies to all `Replicated` databases.
    /// Adding the worker's default database would turn it into a single-database drop.
    if (type == Type::DROP_DATABASE_REPLICA)
        return removeOnCluster<ASTSystemQuery>(clone());

    auto query_ptr = removeOnCluster<ASTSystemQuery>(clone(), params.default_database);
    if (type == Type::FLUSH_ASYNC_INSERT_QUEUE && !params.default_database.empty())
        for (auto & entry : query_ptr->as<ASTSystemQuery &>().tables)
            if (entry.first.empty())
                entry.first = params.default_database;
    return query_ptr;
}

void ASTSystemQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    auto print_identifier = [&](const String & identifier) -> WriteBuffer &
    {
        ostr << backQuoteIfNeed(identifier)
                     ;
        return ostr;
    };

    auto print_keyword = [&](const auto & keyword) -> WriteBuffer &
    {
        ostr << keyword;
        return ostr;
    };

    auto print_database_table = [&](bool force_quote = false) -> WriteBuffer &
    {
        FormatSettings quoted_settings = settings;
        quoted_settings.identifier_quoting_rule = IdentifierQuotingRule::Always;
        const FormatSettings & id_settings = force_quote ? quoted_settings : settings;

        if (database)
        {
            database->format(ostr, id_settings, state, frame);
            ostr << '.';
        }

        chassert(table);
        table->format(ostr, id_settings, state, frame);

        if (if_exists)
            print_keyword(" IF EXISTS");

        return ostr;
    };

    auto print_restore_database_replica = [&]() -> WriteBuffer &
    {
        chassert(database);

        ostr << " ";
        print_identifier(getDatabase());

        return ostr;
    };

    auto print_drop_replica = [&]
    {
        ostr << " " << quoteString(replica);
        if (!shard.empty())
            print_keyword(" FROM SHARD ") << quoteString(shard);

        if (table)
        {
            print_keyword(" FROM TABLE ");
            print_database_table();
        }
        else if (database)
        {
            print_keyword(" FROM DATABASE ");
            print_identifier(getDatabase());
        }
        else if ((type == Type::DROP_REPLICA || type == Type::DROP_DATABASE_REPLICA) && !is_drop_whole_replica)
        {
            /// A `FROM ZKPATH` clause was parsed, so `is_drop_whole_replica` stayed false. Its path
            /// may be empty — e.g. the invalid `SYSTEM DROP REPLICA 'r1' FROM ZKPATH ''`, which parses
            /// successfully and is only rejected later by the interpreter with `BAD_ARGUMENTS`. Emit
            /// the clause unconditionally: without it the formatted query loses `FROM`, re-parses with
            /// `is_drop_whole_replica = true`, and — now that the flag is folded into the tree hash —
            /// the original and re-parsed AST hashes differ, breaking the debug-build tree-hash
            /// consistency check. `DROP CATALOG REPLICA` never has a `FROM` clause, so it is excluded
            /// (its `is_drop_whole_replica` is always the default false).
            print_keyword(" FROM ZKPATH ") << quoteString(full_replica_zk_path);
        }

        /// This function also formats `SYSTEM DROP REPLICA` and `SYSTEM DROP CATALOG REPLICA`, but the parser
        /// accepts `WITH TABLES` only for `SYSTEM DROP DATABASE REPLICA` (in each of its forms), and only
        /// `DropReplicaCommands::dropDatabaseReplica` reads the flag. Printing it for the other two queries
        /// would produce a text that cannot be parsed back and that promises more than the query does.
        /// It must be emitted for every form of `SYSTEM DROP DATABASE REPLICA` (including `FROM ZKPATH`),
        /// otherwise the folded `with_tables` flag is lost on a format -> parse round-trip and breaks the
        /// tree-hash consistency check.
        if (with_tables && type == Type::DROP_DATABASE_REPLICA)
            print_keyword(" WITH TABLES");
    };

    auto print_on_volume = [&]
    {
        print_keyword(" ON VOLUME ");
        print_identifier(storage_policy) << ".";
        print_identifier(volume);
    };

    print_keyword("SYSTEM") << " ";
    print_keyword(typeToString(type));

    UnorderedSetWithMemoryTracking<Type> queries_with_on_cluster_at_end = {
        Type::CLEAR_FILESYSTEM_CACHE,
        Type::CLEAR_DISTRIBUTED_CACHE,
        Type::SYNC_FILESYSTEM_CACHE,
        Type::CLEAR_QUERY_CACHE,
    };

    if (!queries_with_on_cluster_at_end.contains(type) && !cluster.empty())
        formatOnCluster(ostr, settings);

    switch (type)
    {
        case Type::STOP_MERGES:
        case Type::START_MERGES:
        case Type::STOP_TTL_MERGES:
        case Type::START_TTL_MERGES:
        case Type::STOP_MOVES:
        case Type::START_MOVES:
        case Type::STOP_FETCHES:
        case Type::START_FETCHES:
        case Type::STOP_REPLICATED_SENDS:
        case Type::START_REPLICATED_SENDS:
        case Type::STOP_REPLICATION_QUEUES:
        case Type::START_REPLICATION_QUEUES:
        case Type::STOP_DISTRIBUTED_SENDS:
        case Type::START_DISTRIBUTED_SENDS:
        case Type::STOP_PULLING_REPLICATION_LOG:
        case Type::START_PULLING_REPLICATION_LOG:
        case Type::STOP_CLEANUP:
        case Type::START_CLEANUP:
        case Type::LOAD_PRIMARY_KEY:
        case Type::UNLOAD_PRIMARY_KEY:
        case Type::STOP_VIRTUAL_PARTS_UPDATE:
        case Type::START_VIRTUAL_PARTS_UPDATE:
        case Type::STOP_REDUCE_BLOCKING_PARTS:
        case Type::START_REDUCE_BLOCKING_PARTS:
        case Type::SYNC_MERGES:
        {
            if (table)
            {
                ostr << ' ';
                print_database_table();
            }
            else if (!volume.empty())
            {
                print_on_volume();
            }
            break;
        }
        case Type::SCHEDULE_MERGE:
        {
            chassert(table);
            ostr << ' ';
            print_database_table();
            print_keyword(" PARTS ");
            chassert(scheduled_merge_parts);
            scheduled_merge_parts->format(ostr, settings, state, frame);
            break;
        }
        case Type::FLUSH_OBJECT_STORAGE_QUEUE:
        {
            ostr << ' ';
            print_database_table();
            ostr << " PATH " << quoteString(queue_path);
            break;
        }
        case Type::RESET_FILELOG:
        {
            ostr << ' ';
            print_database_table();
            if (filelog_file)
            {
                ostr << " FILE " << quoteString(*filelog_file);
                if (filelog_offset)
                    ostr << " OFFSET " << *filelog_offset;
                else if (filelog_to_end)
                    ostr << " TO END";
            }
            break;
        }
        case Type::RESTART_REPLICA:
        case Type::RESTORE_REPLICA:
        case Type::SYNC_REPLICA:
        case Type::WAIT_LOADING_PARTS:
        case Type::WAIT_QUERY_RUNNER:
        case Type::FLUSH_DISTRIBUTED:
        case Type::PREWARM_MARK_CACHE:
        case Type::PREWARM_PRIMARY_INDEX_CACHE:
        case Type::CLEAR_TIME_SERIES_CACHES:
        {
            if (table)
            {
                ostr << ' ';
                print_database_table();
            }

            if (sync_replica_mode != SyncReplicaMode::DEFAULT)
            {
                ostr << ' ';
                print_keyword(magic_enum::enum_name(sync_replica_mode));

                // If the mode is LIGHTWEIGHT and specific source replicas are specified
                if (sync_replica_mode == SyncReplicaMode::LIGHTWEIGHT && !src_replicas.empty())
                {
                    ostr << ' ';
                    print_keyword("FROM");
                    ostr << ' ';

                    bool first = true;
                    for (const auto & src : src_replicas)
                    {
                        if (!first)
                            ostr << ", ";
                        first = false;
                        ostr << quoteString(src);
                    }
                }
            }

            if (query_settings)
            {
                ostr << settings.nl_or_ws << "SETTINGS ";
                query_settings->format(ostr, settings, state, frame);
            }

            break;
        }
        case Type::RELOAD_DICTIONARY:
        case Type::UNLOAD_DICTIONARY:
        case Type::RELOAD_FUNCTION:
        case Type::RESTART_DISK:
        case Type::WAIT_BLOBS_CLEANUP:
        case Type::CLEAR_DISK_METADATA_CACHE:
        {
            if (table)
            {
                ostr << ' ';
                print_database_table();
            }
            else if (!target_function.empty())
            {
                ostr << ' ';
                print_identifier(target_function);
            }
            else if (!disk.empty())
            {
                ostr << ' ';
                print_identifier(disk);
            }

            break;
        }
        case Type::SYNC_DATABASE_REPLICA:
        {
            ostr << ' ';
            database->format(ostr, settings, state, frame);
            if (sync_replica_mode != SyncReplicaMode::DEFAULT)
            {
                ostr << ' ';
                print_keyword(magic_enum::enum_name(sync_replica_mode));
            }
            break;
        }
        case Type::DROP_REPLICA:
        case Type::DROP_DATABASE_REPLICA:
        case Type::DROP_CATALOG_REPLICA:
        {
            print_drop_replica();
            break;
        }
        case Type::RESTORE_DATABASE_REPLICA:
        {
            if (database)
            {
                print_restore_database_replica();
            }
            break;
        }
        case Type::SUSPEND:
        {
            print_keyword(" FOR ") << seconds;
            print_keyword(" SECOND");
            break;
        }
        case Type::CLEAR_FORMAT_SCHEMA_CACHE:
        {
            if (!schema_cache_format.empty())
            {
                print_keyword(" FOR ");
                print_identifier(schema_cache_format);
            }
            break;
        }
        case Type::CLEAR_FILESYSTEM_CACHE:
        {
            if (!filesystem_cache_name.empty())
            {
                ostr << ' ' << quoteString(filesystem_cache_name);
                if (!key_to_drop.empty())
                {
                    print_keyword(" KEY ");
                    print_identifier(key_to_drop);
                    if (offset_to_drop.has_value())
                    {
                        print_keyword(" OFFSET ");
                        ostr << offset_to_drop.value();
                    }
                }
            }
            break;
        }
        case Type::CLEAR_SCHEMA_CACHE:
        {
            if (!schema_cache_storage.empty())
            {
                print_keyword(" FOR ");
                print_identifier(schema_cache_storage);
            }
            break;
        }
        case Type::CLEAR_DISTRIBUTED_CACHE:
        {
            if (distributed_cache_drop_connections)
                print_keyword(" CONNECTIONS");
            else if (!distributed_cache_server_id.empty())
                ostr << " " << quoteString(distributed_cache_server_id);
            break;
        }
        case Type::CLEAR_QUERY_CACHE:
        {
            if (query_result_cache_tag.has_value())
            {
                print_keyword(" TAG ");
                ostr << quoteString(*query_result_cache_tag);
            }
            break;
        }
        case Type::PREWARM_VECTOR_SIMILARITY_INDEX_CACHE:
        case Type::CLEAR_VECTOR_SIMILARITY_INDEX_CACHE:
        {
            if (table)
            {
                print_keyword(" FOR TABLE ");
                print_database_table();
                if (type == Type::PREWARM_VECTOR_SIMILARITY_INDEX_CACHE && index)
                {
                    print_keyword(" INDEX ");
                    index->format(ostr, settings, state, frame);
                }
            }
            break;
        }
        case Type::UNFREEZE:
        {
            print_keyword(" WITH NAME ");
            ostr << quoteString(backup_name);
            break;
        }
        case Type::UNLOCK_SNAPSHOT:
        {
            ostr << " " << quoteString(backup_name);
            if (backup_source)
            {
                print_keyword(" FROM ");
                backup_source->format(ostr, settings);
            }
            break;
        }
        case Type::START_LISTEN:
        case Type::STOP_LISTEN:
        {
            ostr << ' ';
            print_keyword(ServerType::serverTypeToString(server_type.type));

            if (server_type.type == ServerType::Type::CUSTOM)
                ostr << ' ' << quoteString(server_type.custom_name);

            bool comma = false;

            if (!server_type.exclude_types.empty())
            {
                print_keyword(" EXCEPT");

                for (auto cur_type : server_type.exclude_types)
                {
                    if (cur_type == ServerType::Type::CUSTOM)
                        continue;

                    if (comma)
                        ostr << ',';
                    else
                        comma = true;

                    ostr << ' ';
                    print_keyword(ServerType::serverTypeToString(cur_type));
                }

                if (server_type.exclude_types.contains(ServerType::Type::CUSTOM))
                {
                    for (const auto & cur_name : server_type.exclude_custom_names)
                    {
                        if (comma)
                            ostr << ',';
                        else
                            comma = true;

                        ostr << ' ';
                        print_keyword(ServerType::serverTypeToString(ServerType::Type::CUSTOM));
                        ostr << " " << quoteString(cur_name);
                    }
                }
            }
            break;
        }
        case Type::SET_COVERAGE_TEST:
        {
            ostr << ' ';
            ostr << quoteString(coverage_test_name);
            break;
        }
        case Type::ENABLE_FAILPOINT:
        case Type::DISABLE_FAILPOINT:
        case Type::NOTIFY_FAILPOINT:
        {
            ostr << ' ';
            print_identifier(fail_point_name);
            break;
        }
        case Type::WAIT_FAILPOINT:
        {
            ostr << ' ';
            print_identifier(fail_point_name);
            if (fail_point_action == FailPointAction::PAUSE)
            {
                ostr << ' ';
                print_keyword("PAUSE");
            }
            else if (fail_point_action == FailPointAction::RESUME)
            {
                ostr << ' ';
                print_keyword("RESUME");
            }
            break;
        }
        case Type::REFRESH_VIEW:
        case Type::START_VIEW:
        case Type::START_REPLICATED_VIEW:
        case Type::STOP_VIEW:
        case Type::STOP_REPLICATED_VIEW:
        case Type::PAUSE_VIEW:
        case Type::CANCEL_VIEW:
        case Type::WAIT_VIEW:
        {
            ostr << ' ';
            print_database_table();
            break;
        }
        case Type::STOP:
        case Type::START:
        case Type::PAUSE:
        case Type::CANCEL:
        case Type::REFRESH:
        {
            ostr << ' ';
            print_database_table(/*force_quote=*/true);
            break;
        }
        case Type::TEST_VIEW:
        {
            ostr << ' ';
            print_database_table();

            if (!fake_time_for_view)
            {
                ostr << ' ';
                print_keyword("UNSET FAKE TIME");
            }
            else
            {
                ostr << ' ';
                print_keyword("SET FAKE TIME");
                ostr << " " << quoteString(*fake_time_for_view);
            }
            break;
        }
        case Type::RELOAD_DELTA_KERNEL_TRACING:
        {
            ostr << ' ';
            print_identifier(delta_kernel_tracing_level);
            break;
        }
        case Type::FLUSH_ASYNC_INSERT_QUEUE:
        case Type::FLUSH_LOGS:
        {
            bool comma = false;
            for (const auto & cur_log : tables)
            {
                if (comma)
                    ostr << ',';
                else
                    comma = true;
                ostr << ' ';

                if (!cur_log.first.empty())
                    print_identifier(cur_log.first) << ".";
                print_identifier(cur_log.second);
            }
            break;
        }

        case Type::ALLOCATE_MEMORY:
        {
            ostr << ' ' << untracked_memory_size;
            break;
        }

        case Type::DROP_AMBER_NODE:
        {
            if (if_exists)
                print_keyword(" IF EXISTS");
            ostr << ' ' << quoteString(amber_params->node_name);
            break;
        }

        case Type::ALLOCATE_AMBER_VOLUME:
        {
            ostr << ' ';
            print_keyword("IN CLUSTER");
            ostr << ' ' << amber_params->cluster_id;
            break;
        }

        case Type::CREATE_AMBER_VOLUME:
        {
            ostr << ' ' << amber_params->volume_id << ' ';
            print_keyword("IN CLUSTER");
            ostr << ' ' << amber_params->cluster_id << ' ';
            print_keyword("SHARDS");
            ostr << ' ' << amber_params->shard_count << ' ';
            print_keyword("SEGMENTS");
            ostr << ' ' << amber_params->segment_count;
            break;
        }

        case Type::DROP_AMBER_VOLUME:
        {
            ostr << ' ' << amber_params->volume_id << ' ';
            print_keyword("FROM CLUSTER");
            ostr << ' ' << amber_params->cluster_id;
            break;
        }

#if USE_XRAY
        case Type::INSTRUMENT_ADD:
        {
            if (!instrumentation_function_name.empty())
                ostr << ' ' << quoteString(instrumentation_function_name);

            if (!instrumentation_handler_name.empty())
            {
                ostr << ' ';
                print_identifier(Poco::toUpper(instrumentation_handler_name));
            }

            switch (instrumentation_entry_type)
            {
                case Instrumentation::EntryType::ENTRY:
                    ostr << " ENTRY"; break;
                case Instrumentation::EntryType::EXIT:
                    ostr << " EXIT"; break;
                case Instrumentation::EntryType::ENTRY_AND_EXIT:
                    break;
            }

            for (const auto & arg : instrumentation_arguments)
            {
                std::visit([&](const auto & value)
                {
                    using T = std::decay_t<decltype(value)>;
                    if constexpr (std::is_same_v<T, String>)
                        ostr << ' ' << quoteString(value);
                    else
                        ostr << ' ' << value;
                }, arg);
            }
            break;
        }
        case Type::INSTRUMENT_REMOVE:
        {
            if (!instrumentation_subquery.empty())
                ostr << " (" << instrumentation_subquery << ')';
            else if (instrumentation_point)
            {
                if (std::holds_alternative<Instrumentation::All>(instrumentation_point.value()))
                    ostr << " ALL";
                else if (std::holds_alternative<String>(instrumentation_point.value()))
                    ostr << ' ' << quoteString(std::get<String>(instrumentation_point.value()));
                else
                    ostr << ' ' << std::get<UInt64>(instrumentation_point.value());
            }
            break;
        }
#else
        case Type::INSTRUMENT_ADD:
        case Type::INSTRUMENT_REMOVE:
#endif

        case Type::KILL:
        case Type::SHUTDOWN:
        case Type::CLEAR_DNS_CACHE:
        case Type::CLEAR_CONNECTIONS_CACHE:
        case Type::CLEAR_MMAP_CACHE:
        case Type::CLEAR_QUERY_CONDITION_CACHE:
        case Type::CLEAR_AUTOMATIC_PARALLEL_REPLICAS_CACHES:
        case Type::CLEAR_AI_CALL_RESULT_CACHE:
        case Type::CLEAR_ENCRYPTION_HEADERS_CACHE:
        case Type::CLEAR_MARK_CACHE:
        case Type::CLEAR_PRIMARY_INDEX_CACHE:
        case Type::CLEAR_STATISTICS_CACHE:
        case Type::CLEAR_INDEX_MARK_CACHE:
        case Type::CLEAR_COLUMNS_CACHE:
        case Type::CLEAR_UNCOMPRESSED_CACHE:
        case Type::CLEAR_INDEX_UNCOMPRESSED_CACHE:
        case Type::CLEAR_TEXT_INDEX_TOKENS_CACHE:
        case Type::CLEAR_TEXT_INDEX_HEADER_CACHE:
        case Type::CLEAR_TEXT_INDEX_POSTINGS_CACHE:
        case Type::CLEAR_TEXT_INDEX_CACHES:
        case Type::CLEAR_COMPILED_EXPRESSION_CACHE:
        case Type::CLEAR_S3_CLIENT_CACHE:
        case Type::CLEAR_ICEBERG_METADATA_CACHE:
        case Type::CLEAR_PAIMON_METADATA_CACHE:
        case Type::CLEAR_PARQUET_METADATA_CACHE:
        case Type::CLEAR_VORTEX_METADATA_CACHE:
        case Type::CLEAR_POINT_IN_POLYGON_CACHE:
        case Type::CLEAR_AVRO_SCHEMA_CACHE:
        case Type::RESET_COVERAGE:
        case Type::RESTART_REPLICAS:
        case Type::JEMALLOC_PURGE:
        case Type::JEMALLOC_FLUSH_PROFILE:
        case Type::JEMALLOC_ENABLE_PROFILE:
        case Type::JEMALLOC_DISABLE_PROFILE:
        case Type::SYNC_TRANSACTION_LOG:
        case Type::SYNC_FILE_CACHE:
        case Type::REPLICA_READY:   /// Obsolete
        case Type::REPLICA_UNREADY: /// Obsolete
        case Type::RELOAD_DICTIONARIES:
        case Type::UNLOAD_DICTIONARIES:
        case Type::RELOAD_EMBEDDED_DICTIONARIES:
        case Type::RELOAD_FUNCTIONS:
        case Type::RELOAD_CONFIG:
        case Type::RELOAD_USERS:
        case Type::RELOAD_ASYNCHRONOUS_METRICS:
        case Type::START_THREAD_FUZZER:
        case Type::STOP_THREAD_FUZZER:
        case Type::START_VIEWS:
        case Type::STOP_VIEWS:
        case Type::PAUSE_VIEWS:
        case Type::STOP_ALL_BACKGROUND:
        case Type::START_ALL_BACKGROUND:
        case Type::PAUSE_ALL_BACKGROUND:
        case Type::CANCEL_ALL_BACKGROUND:
        case Type::REFRESH_ALL_BACKGROUND:
        case Type::CLEAR_PAGE_CACHE:
        case Type::STOP_REPLICATED_DDL_QUERIES:
        case Type::START_REPLICATED_DDL_QUERIES:
        case Type::RECONNECT_ZOOKEEPER:
        case Type::FREE_MEMORY:
        case Type::RESET_DDL_WORKER:
        case Type::DISABLE_ALL_FAILPOINTS:
            break;
        case Type::SYNC_FILESYSTEM_CACHE:
        {
            if (!filesystem_cache_name.empty())
                ostr << ' ' << quoteString(filesystem_cache_name);
            break;
        }
        case Type::UNKNOWN:
        case Type::END:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown SYSTEM command");
    }

    if (queries_with_on_cluster_at_end.contains(type) && !cluster.empty())
        formatOnCluster(ostr, settings);
}

void ASTSystemQuery::writeJSON(WriteBuffer & out) const
{
#if USE_XRAY
    if (type == Type::INSTRUMENT_ADD || type == Type::INSTRUMENT_REMOVE)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "JSON serialization is not supported for SYSTEM INSTRUMENT queries");
#endif
    JSONObjectWriter w(out, "SystemQuery");
    w.writeString("query_type", magic_enum::enum_name(type));
    w.writeChild("database", database);
    w.writeChild("table", table);
    w.writeChild("index", index);
    if (if_exists)
        w.writeBool("if_exists", true);
    w.writeChild("query_settings", query_settings);
    if (!target_function.empty())
        w.writeString("target_function", target_function);
    if (!replica.empty())
        w.writeString("replica", replica);
    if (!shard.empty())
        w.writeString("shard", shard);
    if (!zk_name.empty())
        w.writeString("zk_name", zk_name);
    if (!full_replica_zk_path.empty())
        w.writeString("full_replica_zk_path", full_replica_zk_path);
    if (!replica_zk_path.empty())
        w.writeString("replica_zk_path", replica_zk_path);
    if (is_drop_whole_replica)
        w.writeBool("is_drop_whole_replica", true);
    if (with_tables)
        w.writeBool("with_tables", true);
    if (!storage_policy.empty())
        w.writeString("storage_policy", storage_policy);
    if (!volume.empty())
        w.writeString("volume", volume);
    if (!disk.empty())
        w.writeString("disk", disk);
    if (seconds != 0)
        w.writeUInt("seconds", seconds);
    if (untracked_memory_size != 0)
        w.writeUInt("untracked_memory_size", untracked_memory_size);
    if (amber_params)
    {
        if (!amber_params->node_name.empty())
            w.writeString("amber_node_name", amber_params->node_name);
        if (amber_params->cluster_id != 0)
            w.writeUInt("amber_cluster_id", amber_params->cluster_id);
        if (amber_params->volume_id != 0)
            w.writeUInt("amber_volume_id", amber_params->volume_id);
        if (amber_params->shard_count != 0)
            w.writeUInt("amber_shard_count", amber_params->shard_count);
        if (amber_params->segment_count != 0)
            w.writeUInt("amber_segment_count", amber_params->segment_count);
    }
    if (query_result_cache_tag.has_value())
        w.writeString("query_result_cache_tag", *query_result_cache_tag);
    if (!filesystem_cache_name.empty())
        w.writeString("filesystem_cache_name", filesystem_cache_name);
    if (!distributed_cache_server_id.empty())
        w.writeString("distributed_cache_server_id", distributed_cache_server_id);
    if (distributed_cache_drop_connections)
        w.writeBool("distributed_cache_drop_connections", true);
    if (!key_to_drop.empty())
        w.writeString("key_to_drop", key_to_drop);
    if (offset_to_drop.has_value())
        w.writeUInt("offset_to_drop", *offset_to_drop);
    if (!backup_name.empty())
        w.writeString("backup_name", backup_name);
    w.writeChild("backup_source", backup_source);
    w.writeChild("scheduled_merge_parts", scheduled_merge_parts);
    if (!schema_cache_storage.empty())
        w.writeString("schema_cache_storage", schema_cache_storage);
    if (!schema_cache_format.empty())
        w.writeString("schema_cache_format", schema_cache_format);
    if (!queue_path.empty())
        w.writeString("queue_path", queue_path);
    if (filelog_file)
        w.writeString("filelog_file", *filelog_file);
    if (filelog_offset)
        w.writeUInt("filelog_offset", *filelog_offset);
    if (filelog_to_end)
        w.writeBool("filelog_to_end", true);
    if (!fail_point_name.empty())
        w.writeString("fail_point_name", fail_point_name);
    if (fail_point_action != FailPointAction::UNSPECIFIED)
        w.writeString("fail_point_action", magic_enum::enum_name(fail_point_action));
    if (!delta_kernel_tracing_level.empty())
        w.writeString("delta_kernel_tracing_level", delta_kernel_tracing_level);
    if (!coverage_test_name.empty())
        w.writeString("coverage_test_name", coverage_test_name);
    if (sync_replica_mode != SyncReplicaMode::DEFAULT)
        w.writeString("sync_replica_mode", magic_enum::enum_name(sync_replica_mode));
    if (!src_replicas.empty())
    {
        w.writeKey("src_replicas");
        auto & buf = w.getOut();
        buf << '[';
        for (size_t i = 0; i < src_replicas.size(); ++i)
        {
            if (i > 0) buf << ',';
            writeJSONString(src_replicas[i], buf, w.getFormatSettings());
        }
        buf << ']';
    }
    if (fake_time_for_view.has_value())
        w.writeString("fake_time_for_view", *fake_time_for_view);
    if (!tables.empty())
    {
        w.writeKey("tables");
        auto & buf = w.getOut();
        buf << '[';
        for (size_t i = 0; i < tables.size(); ++i)
        {
            if (i > 0) buf << ',';
            buf << "{\"database\":";
            writeJSONString(tables[i].first, buf, w.getFormatSettings());
            buf << ",\"table\":";
            writeJSONString(tables[i].second, buf, w.getFormatSettings());
            buf << '}';
        }
        buf << ']';
    }
    if (type == Type::STOP_LISTEN || type == Type::START_LISTEN)
    {
        w.writeKey("server_type");
        auto & buf = w.getOut();
        buf << "{\"type\":";
        writeJSONString(magic_enum::enum_name(server_type.type), buf, w.getFormatSettings());
        if (!server_type.custom_name.empty())
        {
            buf << ",\"custom_name\":";
            writeJSONString(server_type.custom_name, buf, w.getFormatSettings());
        }
        if (!server_type.exclude_types.empty())
        {
            buf << ",\"exclude_types\":[";
            bool first_excl = true;
            for (auto t : server_type.exclude_types)
            {
                if (!first_excl) buf << ',';
                first_excl = false;
                writeJSONString(magic_enum::enum_name(t), buf, w.getFormatSettings());
            }
            buf << ']';
        }
        if (!server_type.exclude_custom_names.empty())
        {
            buf << ",\"exclude_custom_names\":[";
            bool first_excl = true;
            for (const auto & n : server_type.exclude_custom_names)
            {
                if (!first_excl) buf << ',';
                first_excl = false;
                writeJSONString(n, buf, w.getFormatSettings());
            }
            buf << ']';
        }
        buf << '}';
    }
    if (!cluster.empty())
        w.writeString("cluster", cluster);
    w.writeChildren(children);
}

void ASTSystemQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    if (!r.has("query_type"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'query_type' field in `SystemQuery` during AST JSON deserialization");
    String query_type_str = r.getString("query_type");
    auto query_type_opt = magic_enum::enum_cast<Type>(query_type_str);
    /// `UNKNOWN` and `END` bound the enumeration instead of naming a SYSTEM command; no parse produces them.
    if (!query_type_opt || *query_type_opt == Type::UNKNOWN || *query_type_opt == Type::END)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown SYSTEM query_type: '{}'", query_type_str);
    type = *query_type_opt;
#if USE_XRAY
    if (type == Type::INSTRUMENT_ADD || type == Type::INSTRUMENT_REMOVE)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "JSON serialization is not supported for SYSTEM INSTRUMENT queries");
#endif
    /// `database`/`table` are parser-produced identifiers; `getDatabase`/`getTable` read them via
    /// `tryGetIdentifierNameInto`, so reject other node types here.
    database = r.readIdentifierChild("database");
    if (database)
        children.push_back(database);
    table = r.readIdentifierChild("table");
    if (table)
        children.push_back(table);
    index = r.readIdentifierChild("index");
    if (index)
        children.push_back(index);
    if_exists = r.getBool("if_exists");
    /// `query_settings` is parser-produced as an `ASTSetQuery`; `SYSTEM FLUSH DISTRIBUTED` reads it as
    /// `query.query_settings->as<ASTSetQuery>()->changes`, so reject any other node type here.
    query_settings = r.readChildOfType<ASTSetQuery>("query_settings");
    if (query_settings)
        children.push_back(query_settings);
    target_function = r.getString("target_function");
    replica = r.getString("replica");
    shard = r.getString("shard");
    zk_name = r.getString("zk_name");
    full_replica_zk_path = r.getString("full_replica_zk_path");
    replica_zk_path = r.getString("replica_zk_path");
    /// For `SYSTEM DROP REPLICA ... FROM ZKPATH` the parser derives `zk_name` and `replica_zk_path`
    /// from `full_replica_zk_path`; they are a single invariant, not three independent inputs.
    /// `formatImpl` prints `full_replica_zk_path`, while `DropReplicaCommands::dropReplica` /
    /// `dropDatabaseReplica` operate on `replica_zk_path`/`zk_name`. Restoring them independently
    /// would let `clickhouse_json` display one ZooKeeper path and execute against another, so
    /// reject payloads where the derived fields disagree with (or appear without)
    /// `full_replica_zk_path`.
    if (!full_replica_zk_path.empty())
    {
        if (zk_name != zkutil::extractZooKeeperName(full_replica_zk_path)
            || replica_zk_path != zkutil::extractZooKeeperPath(full_replica_zk_path, /*check_starts_with_slash*/ false))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Inconsistent ZooKeeper path fields in `SystemQuery` during AST JSON deserialization: "
                "'zk_name' and 'replica_zk_path' must be derived from 'full_replica_zk_path'");
    }
    else if (!zk_name.empty() || !replica_zk_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SystemQuery` carries 'zk_name'/'replica_zk_path' without 'full_replica_zk_path' during AST JSON deserialization");
    is_drop_whole_replica = r.getBool("is_drop_whole_replica");
    /// The parser sets `is_drop_whole_replica` only for `SYSTEM DROP [DATABASE] REPLICA 'r'` with no
    /// `FROM DATABASE`/`FROM TABLE`/`FROM ZKPATH` target (the replica name itself and `FROM SHARD`
    /// are still allowed). `DropReplicaCommands::dropReplica`/`dropDatabaseReplica` check
    /// `is_drop_whole_replica` before the scoped ZooKeeper-path branch, so a `clickhouse_json`
    /// payload combining it with a target would execute the whole-replica drop while `formatImpl`
    /// prints the scoped form. Reject the parser-impossible combination.
    if (is_drop_whole_replica
        && (database || table || !full_replica_zk_path.empty() || !replica_zk_path.empty() || !zk_name.empty()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'is_drop_whole_replica' cannot be combined with a database, table, or ZooKeeper-path target "
            "during AST JSON deserialization");
    /// The parser accepts `FROM TABLE` only for `SYSTEM DROP REPLICA`; `dropDatabaseReplica` ignores `table`,
    /// so a payload with it would print `FROM TABLE` while dropping the database replica.
    if (type == Type::DROP_DATABASE_REPLICA && table)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SYSTEM DROP DATABASE REPLICA` cannot have a 'table' target during AST JSON deserialization");
    with_tables = r.getBool("with_tables");
    /// The parser sets `with_tables` only for `SYSTEM DROP DATABASE REPLICA`, and only
    /// `DropReplicaCommands::dropDatabaseReplica` reads it. For any other query type `formatImpl`
    /// does not print it and nothing executes it, so a `clickhouse_json` payload carrying it there
    /// asks for something that will not happen. Reject the parser-impossible combination.
    if (with_tables && type != Type::DROP_DATABASE_REPLICA)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'with_tables' is only allowed for `SYSTEM DROP DATABASE REPLICA` during AST JSON deserialization");
    storage_policy = r.getString("storage_policy");
    volume = r.getString("volume");
    disk = r.getString("disk");
    seconds = r.getUInt("seconds");
    untracked_memory_size = r.getUInt("untracked_memory_size");
    if (type == Type::DROP_AMBER_NODE || type == Type::ALLOCATE_AMBER_VOLUME || type == Type::CREATE_AMBER_VOLUME
        || type == Type::DROP_AMBER_VOLUME)
    {
        AmberParams params;
        params.node_name = r.getString("amber_node_name");
        params.cluster_id = r.getUInt("amber_cluster_id");
        params.volume_id = r.getUInt("amber_volume_id");
        params.shard_count = r.getUInt("amber_shard_count");
        params.segment_count = r.getUInt("amber_segment_count");
        amber_params = std::make_shared<const AmberParams>(std::move(params));
    }
    if (r.has("query_result_cache_tag"))
        query_result_cache_tag = r.getString("query_result_cache_tag");
    filesystem_cache_name = r.getString("filesystem_cache_name");
    distributed_cache_server_id = r.getString("distributed_cache_server_id");
    distributed_cache_drop_connections = r.getBool("distributed_cache_drop_connections");
    key_to_drop = r.getString("key_to_drop");
    if (r.has("offset_to_drop"))
        offset_to_drop = r.getUInt("offset_to_drop");
    backup_name = r.getString("backup_name");
    backup_source = r.readChild("backup_source");
    if (backup_source)
        children.push_back(backup_source);
    /// `scheduled_merge_parts` is a non-empty `ASTExpressionList` of string `ASTLiteral`s
    /// (`SYSTEM SCHEDULE MERGE ... PARTS 'p1', ...`); `scheduleMerge` iterates its children and does
    /// `child->as<ASTLiteral &>().value.safeGet<String>()`, so validate the node type, every child's
    /// value category, and (for `SCHEDULE_MERGE`) that the list is present and non-empty.
    scheduled_merge_parts = r.readChildOfType<ASTExpressionList>("scheduled_merge_parts");
    if (scheduled_merge_parts)
    {
        for (const auto & part : scheduled_merge_parts->children)
        {
            const auto * literal = part ? part->as<ASTLiteral>() : nullptr;
            if (!literal || literal->value.getType() != Field::Types::String)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`SystemQuery` 'scheduled_merge_parts' must contain only string literals during AST JSON deserialization");
        }
        children.push_back(scheduled_merge_parts);
    }
    if (type == Type::SCHEDULE_MERGE && (!scheduled_merge_parts || scheduled_merge_parts->children.empty()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`SYSTEM SCHEDULE MERGE` requires a non-empty 'scheduled_merge_parts' list during AST JSON deserialization");
    schema_cache_storage = r.getString("schema_cache_storage");
    schema_cache_format = r.getString("schema_cache_format");
    queue_path = r.getString("queue_path");
    if (r.has("filelog_file"))
        filelog_file = r.getString("filelog_file");
    if (r.has("filelog_offset"))
        filelog_offset = r.getUInt("filelog_offset");
    filelog_to_end = r.getBool("filelog_to_end");
    fail_point_name = r.getString("fail_point_name");
    if (r.has("fail_point_action"))
    {
        String action_str = r.getString("fail_point_action");
        auto action_opt = magic_enum::enum_cast<FailPointAction>(action_str);
        if (!action_opt)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown SYSTEM fail_point_action: '{}'", action_str);
        fail_point_action = *action_opt;
    }
    delta_kernel_tracing_level = r.getString("delta_kernel_tracing_level");
    coverage_test_name = r.getString("coverage_test_name");
    if (r.has("sync_replica_mode"))
    {
        String mode_str = r.getString("sync_replica_mode");
        auto mode_opt = magic_enum::enum_cast<SyncReplicaMode>(mode_str);
        if (!mode_opt)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown SYSTEM sync_replica_mode: '{}'", mode_str);
        sync_replica_mode = *mode_opt;
    }
    src_replicas = r.readStringArray("src_replicas");
    if (r.has("fake_time_for_view"))
        fake_time_for_view = r.getString("fake_time_for_view");
    if (r.has("tables"))
    {
        auto arr = r.getArray("tables");
        if (!arr)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'tables' is not a JSON array");
        for (unsigned int i = 0; i < arr->size(); ++i)
        {
            /// `tables` is a non-AST array; count each entry against `max_ast_elements`.
            countJSONDeserializationElement();
            auto t_obj = arr->getObject(i);
            if (!t_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Null element at index {} in 'tables' array during AST JSON deserialization", i);
            /// Read both scalars strictly so a non-string database/table is rejected rather than coerced.
            JSONObjectReader t_reader(*t_obj);
            tables.emplace_back(
                t_reader.getString("database"),
                t_reader.getString("table"));
        }
    }
    /// Validate per-`type` required fields so the deserialized AST cannot reach
    /// a null-dereference path in `formatImpl`.
    switch (type)
    {
        case Type::SCHEDULE_MERGE:
            if (!table)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`SYSTEM SCHEDULE_MERGE` requires 'table' during AST JSON deserialization");
            if (!scheduled_merge_parts)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`SYSTEM SCHEDULE_MERGE` requires 'scheduled_merge_parts' during AST JSON deserialization");
            break;
        case Type::FLUSH_OBJECT_STORAGE_QUEUE:
        case Type::RESET_FILELOG:
        case Type::REFRESH_VIEW:
        case Type::START_VIEW:
        case Type::START_REPLICATED_VIEW:
        case Type::STOP_VIEW:
        case Type::STOP_REPLICATED_VIEW:
        case Type::PAUSE_VIEW:
        case Type::CANCEL_VIEW:
        case Type::WAIT_VIEW:
        case Type::TEST_VIEW:
        case Type::STOP:
        case Type::START:
        case Type::PAUSE:
        case Type::CANCEL:
        case Type::REFRESH:
        case Type::CLEAR_TIME_SERIES_CACHES:
        case Type::PREWARM_VECTOR_SIMILARITY_INDEX_CACHE:
            if (!table)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`SYSTEM {}` requires 'table' during AST JSON deserialization", typeToString(type));
            break;
        case Type::SYNC_DATABASE_REPLICA:
            if (!database)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`SYSTEM SYNC_DATABASE_REPLICA` requires 'database' during AST JSON deserialization");
            break;
        case Type::START_LISTEN:
        case Type::STOP_LISTEN:
            /// `formatImpl` unconditionally reads `server_type.type` for these queries.
            /// Without a 'server_type' field the AST would carry a default-constructed
            /// `ServerType` and silently format as an unrelated server type, so require it.
            if (!r.has("server_type"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "`SYSTEM {}` requires 'server_type' during AST JSON deserialization", typeToString(type));
            break;
        default:
            break;
    }

    if (r.has("server_type"))
    {
        auto srv_obj = r.getNestedObject("server_type");
        if (!srv_obj)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'server_type' is not a JSON object");
        /// Read the scalar fields strictly so wrong JSON scalar types are rejected with `BAD_ARGUMENTS`
        /// instead of being coerced (e.g. a string parsed into the type enum, or a number into a name).
        JSONObjectReader srv_reader(*srv_obj);
        if (!srv_obj->has("type"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'server_type' is missing 'type' during AST JSON deserialization");
        String srv_type_str = srv_reader.getString("type");
        auto srv_type_opt = magic_enum::enum_cast<ServerType::Type>(srv_type_str);
        /// `ServerType::Type::END` bounds the enumeration instead of naming a port; no parse produces it.
        if (!srv_type_opt || *srv_type_opt == ServerType::Type::END)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown SYSTEM server_type.type: '{}'", srv_type_str);
        server_type.type = *srv_type_opt;
        server_type.custom_name = srv_reader.getString("custom_name");
        if (srv_obj->has("exclude_types"))
        {
            auto arr = srv_obj->getArray("exclude_types");
            if (!arr)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'server_type.exclude_types' is not a JSON array");
            for (unsigned int i = 0; i < arr->size(); ++i)
            {
                /// Non-AST array: count each entry against `max_ast_elements`.
                countJSONDeserializationElement();
                /// Require a JSON string so a coerced value (e.g. a number or a boolean) is not accepted
                /// as an enum name.
                const auto elem = arr->get(i);
                if (!elem.isString())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "'server_type.exclude_types[{}]' must be a string during AST JSON deserialization", i);
                String v = arr->getElement<std::string>(i);
                auto opt = magic_enum::enum_cast<ServerType::Type>(v);
                if (!opt || *opt == ServerType::Type::END)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown SYSTEM server_type.exclude_types[{}]: '{}'", i, v);
                server_type.exclude_types.insert(*opt);
            }
        }
        if (srv_obj->has("exclude_custom_names"))
        {
            auto arr = srv_obj->getArray("exclude_custom_names");
            if (!arr)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'server_type.exclude_custom_names' is not a JSON array");
            for (unsigned int i = 0; i < arr->size(); ++i)
            {
                /// Non-AST array: count each entry against `max_ast_elements`.
                countJSONDeserializationElement();
                /// Require a JSON string so a coerced number (e.g. `123`) is not accepted as a name.
                const auto elem = arr->get(i);
                if (!elem.isString())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "'server_type.exclude_custom_names[{}]' must be a string during AST JSON deserialization", i);
                server_type.exclude_custom_names.insert(elem.extract<String>());
            }
        }
    }
    cluster = r.getString("cluster");
}


}
