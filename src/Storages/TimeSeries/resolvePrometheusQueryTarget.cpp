#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Client/ConnectionPool.h>
#include <Columns/ColumnBLOB.h>
#include <Common/Exception.h>
#include <Common/NetException.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/addMissingDefaults.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Parsers/parseQuery.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSink.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <ranges>


namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsBool insert_distributed_one_random_shard;
    extern const SettingsUInt64 insert_shard_id;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool push_external_roles_in_interserver_queries;
}

namespace DistributedSetting
{
    extern const DistributedSettingsBool skip_unavailable_shards;
    extern const DistributedSettingsSkipUnavailableShardsMode skip_unavailable_shards_mode;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int INCOMPATIBLE_SCHEMA;
    extern const int NOT_IMPLEMENTED;
    extern const int TYPE_MISMATCH;
    extern const int UNEXPECTED_TABLE_ENGINE;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_FUNCTION;
    extern const int UNKNOWN_SETTING;
    extern const int UNKNOWN_TABLE;
}

std::optional<PrometheusQueryDistributedTarget> resolvePrometheusQueryTarget(const IStorage & storage)
{
    const auto * distributed = typeid_cast<const StorageDistributed *>(&storage);
    if (!distributed)
    {
        if (typeid_cast<const StorageTimeSeries *>(&storage))
            return {};

        throw Exception(
            ErrorCodes::UNEXPECTED_TABLE_ENGINE,
            "This operation can be executed on a TimeSeries table or on a Distributed table over TimeSeries tables only, "
            "the engine of table {} is not TimeSeries",
            storage.getStorageID().getNameForLogs());
    }

    PrometheusQueryDistributedTarget target;

    /// getClusterName() returns "<remote>" for ENGINE=Remote(), which is not a name we can pass to cluster().
    target.cluster_name = distributed->getClusterName();
    if (target.cluster_name == "<remote>")
        throw Exception(
            ErrorCodes::UNEXPECTED_TABLE_ENGINE,
            "This operation is not supported over table {} because it has no cluster name: "
            "a prometheus query over a Distributed table requires a cluster defined in the server configuration",
            storage.getStorageID().getNameForLogs());

    target.remote_time_series_storage_id.database_name = distributed->getRemoteDatabaseName();
    target.remote_time_series_storage_id.table_name = distributed->getRemoteTableName();
    /// Restated on the generated cluster() call as its own declaration, so ClusterProxy applies its usual precedence.
    const auto & declared = distributed->getDistributedSettingsRef();
    target.skip_unavailable_shards = declared[DistributedSetting::skip_unavailable_shards].value;
    target.skip_unavailable_shards_mode = declared[DistributedSetting::skip_unavailable_shards_mode].toString();
    return target;
}

namespace
{
bool hasInstantSelector(const PrometheusQueryTree::Node * node)
{
    return node
        && (node->node_type == PrometheusQueryTree::NodeType::InstantSelector || std::ranges::any_of(node->children, hasInstantSelector));
}
}

bool prometheusQueryReadsTimeSeries(const PrometheusQueryTree & promql_query)
{
    /// A range selector carries an instant selector as its child, so one node type covers both.
    return hasInstantSelector(promql_query.getRoot());
}

UInt64 outerSamplesVersion(const IStorage & storage, const StorageInMemoryMetadata & metadata)
{
    if (const auto * time_series = typeid_cast<const StorageTimeSeries *>(&storage))
        return time_series->getVersion();
    /// A Distributed table is created `AS <TimeSeries table>` or declares the columns itself, so its columns
    /// are the only statement it makes about the version, and a write to a shard naming the other is refused.
    /// With the `histograms` column the result has the columns of the histogram samples, as over its shard-local tables.
    if (metadata.columns.has(TimeSeriesColumnNames::Histograms))
        return TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS;
    return metadata.columns.has(TimeSeriesColumnNames::Samples) ? TimeSeriesVersion::MIN_WITH_SAMPLES_OUTER_COLUMN
                                                                : TimeSeriesVersion::MIN_SUPPORTED;
}

namespace
{
    /// Parsed as the planner parses it: a literal true, which isAlwaysTrue() exempts for a row policy, restricts nothing.
    bool isRestrictiveFilter(const String & filter, const ContextPtr & context)
    {
        if (filter.empty())
            return false;
        const auto & settings = context->getSettingsRef();
        ParserExpression parser;
        const auto ast = parseQuery(
            parser, filter.data(), filter.data() + filter.size(), "additional filter",
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        bool value = false;
        return !(tryGetLiteralBool(ast.get(), value) && value);
    }

    /// The engine a replica's own DDL names, empty when it names none.
    String engineOfCreateQuery(const String & create_query, const ContextPtr & context)
    {
        const auto & settings = context->getSettingsRef();
        ParserCreateQuery parser;
        const auto ast = parseQuery(
            parser, create_query.data(), create_query.data() + create_query.size(), "SHOW CREATE TABLE",
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        const auto * create = ast->as<ASTCreateQuery>();
        return create && create->storage && create->storage->engine ? create->storage->engine->name : "";
    }

    /// Asks every replica itself, not one per shard as cluster() would, and afresh on every request: a verdict kept
    /// for later would let a same-schema table swapped in under the name meanwhile take a write unchecked.
    void checkShardTargets(
        const IStorage & storage,
        const PrometheusQueryDistributedTarget & target,
        const ContextPtr & context,
        const ClusterPtr & cluster,
        bool for_write)
    {
        const auto & remote_id = target.remote_time_series_storage_id;
        const auto metadata = storage.getInMemoryMetadataPtr(context, false);
        /// Whichever of the two names the wrapper declares: a shard naming the other one is reported as a target
        /// the request has not got, because the sink sends the column the wrapper declares and no other.
        const auto * samples_column = TimeSeriesColumnNames::getOuterSamples(outerSamplesVersion(storage, *metadata));
        const auto time_series_type = metadata->columns.get(samples_column).type->getName();
        /// The sink sends the wrapper's whole sample block, so its INSERT on a shard-local table asks for every
        /// column the wrapper declares, not only those this request fills (StorageDistributed::write).
        const auto columns_to_send = context->getSettingsRef()[Setting::insert_allow_materialized_columns]
            ? metadata->getSampleBlock().getNames()
            : metadata->getSampleBlockNonMaterialized().getNames();

        /// An undeclared database is each replica's own default, as it is for the read and the write themselves.
        const String qualified_name = remote_id.database_name.empty()
            ? backQuoteIfNeed(remote_id.table_name)
            : backQuoteIfNeed(remote_id.database_name) + "." + backQuoteIfNeed(remote_id.table_name);
        const auto string_type = make_intrusive<DataTypeString>();
        const auto create_header = std::make_shared<const Block>(Block{ColumnWithTypeAndName{string_type, "statement"}});
        const auto describe_header = std::make_shared<const Block>(Block{ColumnWithTypeAndName{string_type, "name"}, ColumnWithTypeAndName{string_type, "type"}});
        const auto setting_header = std::make_shared<const Block>(Block{ColumnWithTypeAndName{string_type, "s"}});
        const auto targets_header = std::make_shared<const Block>(
            Block{ColumnWithTypeAndName{string_type, "target_database"}, ColumnWithTypeAndName{string_type, "target_table"}, ColumnWithTypeAndName{make_intrusive<DataTypeUInt8>(), "granted"}});

        /// On the server's own context, and only ever after the caller's own grants are checked: a read
        /// requires READ ON REMOTE above, so the probe reports nothing the caller's own cluster() could not.
        auto probe_context = Context::createCopy(context->getGlobalContext());
        probe_context->makeQueryContext();
        /// The caller's user and active roles, so a read probe forwards the same roles the read does.
        if (const auto user_id = context->getUserID())
        {
            probe_context->setUser(*user_id, context->getExternalRoles());
            probe_context->setCurrentRoles(context->getCurrentRoles(), /* check_grants = */ false);
        }
        /// A secondary query of the request it serves, as the wire already sends it: a shard can then name that
        /// request, and the kind pins the per-probe id ask() sets out of the initial one.
        probe_context->setQueryKind(ClientInfo::QueryKind::SECONDARY_QUERY);
        /// An interserver secret runs a secondary query as the initial user it names, so the probe asks as the caller.
        probe_context->setInitialUserName(context->getClientInfo().initial_user);
        probe_context->setCurrentUserName(context->getClientInfo().current_user);
        probe_context->setInitialQueryId(context->getInitialQueryId());
        if (const auto & initial_address = context->getClientInfo().initial_address)
            probe_context->setInitialAddress(*initial_address);
        /// An unreachable replica then answers nothing rather than failing the probe; a missing table is still
        /// an exception, which the caller of a shard cannot be left to discover for itself.
        probe_context->setSetting("skip_unavailable_shards", true);
        probe_context->setSetting("skip_unavailable_shards_mode", String("unavailable"));
        /// The type must come back as the column declares it.
        probe_context->setSetting("print_pretty_type_names", false);
        /// A write probe forwards no roles: the shard insert sends none either, so the shard uses the user's default roles.
        probe_context->setSetting("push_external_roles_in_interserver_queries",
            !for_write && context->getSettingsRef()[Setting::push_external_roles_in_interserver_queries].value);
        /// Like the fan-out, send no initiator-only setting, so a replica resolves the table in its own default database.
        {
            Settings probe_settings = probe_context->getSettingsRef();
            ClusterProxy::stripInitiatorOnlySettings(probe_settings);
            probe_context->setSettings(probe_settings);
        }

        Strings wrong_engine_replicas;
        Strings wrong_type_replicas;
        /// Unreachable, or without the table: the sink cannot use them either, and what answers to the name later is unchecked.
        Strings unavailable_replicas;
        Strings unavailable_on_shard;
        UInt64 verified_on_shard = 0;
        /// Two entries of one cluster can differ only by the database each selects, so every reason names the table
        /// as its own replica resolves it: an address alone tells those two apart in neither refusal.
        auto judge = [&](const String & replica, const String & replica_table, const String & engine,
                         const String & ts_type, const String & unavailable)
        {
            if (!unavailable.empty())
                unavailable_on_shard.push_back(fmt::format("{} ({})", replica, unavailable));
            /// A replica that answered but names no engine of its own holds a view or a dictionary.
            else if (engine != "TimeSeries")
                wrong_engine_replicas.push_back(fmt::format("{} ({})", replica, replica_table));
            /// Not exposed to the probe, or not there at all: the type went unchecked either way.
            else if (ts_type.empty())
                unavailable_on_shard.push_back(fmt::format(
                    "{} (no `{}` column on {})", replica, samples_column, replica_table));
            else if (ts_type != time_series_type)
                wrong_type_replicas.push_back(fmt::format("{} on {} ({})", ts_type, replica, replica_table));
            else
                ++verified_on_shard;
        };

        /// One service query on the replica's own connection, block by block.
        auto ask = [&](const auto & pool, const String & query, const auto & header, auto && on_block)
        {
            /// Its own query id, so the shards do not log every probe of one request under one.
            probe_context->setCurrentQueryId("");
            RemoteQueryExecutor probe(pool, query, header, probe_context);
            for (Block block = probe.readBlock(); !block.empty(); block = probe.readBlock())
                on_block(convertBLOBColumns(block));
        };

        /// getSetting needs no grant. A server that knows this setting checks the target of its own insert and the access of
        /// its timeSeriesSelector, which came in the same release; an older one refuses the name.
        enum class Capability { Current, Older, Unknown, Unreachable };
        auto replica_capability = [&](const auto & pool)
        {
            bool answered = false;
            try
            {
                ask(pool, "SELECT getSetting('insert_expected_table_engine') AS s", setting_header,
                    [&](const Block &) { answered = true; });
            }
            catch (const NetException &)
            {
                /// A pooled connection to a replica that went away unnoticed fails on first use.
                return Capability::Unreachable;
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::UNKNOWN_SETTING || e.code() == ErrorCodes::UNKNOWN_FUNCTION)
                    return Capability::Older;
                /// Neither proven current nor proven older: not allowed to run, below.
                return Capability::Unknown;
            }
            /// A connection the pool could not open answers nothing and raises nothing.
            return answered ? Capability::Current : Capability::Unreachable;
        };
        /// Such a replica would take a write unchecked or answer a read past the policies of its shard-local table.
        Strings older_replicas;
        /// A replica whose probe failed with an exception: it may be an older one, so it is not allowed to run either.
        Strings unproven_replicas;

        /// CHECK GRANT needs no grant itself, and asks on the connection the sink's own insert uses.
        String check_insert_grant = "CHECK GRANT INSERT(";
        for (size_t i = 0; i != columns_to_send.size(); ++i)
            check_insert_grant += (i ? ", " : "") + backQuoteIfNeed(columns_to_send[i]);
        check_insert_grant += ") ON " + qualified_name;
        const auto grant_header = std::make_shared<const Block>(Block{ColumnWithTypeAndName{make_intrusive<DataTypeUInt8>(), "result"}});
        /// Why the sink's insert would be refused on the replica, empty when it would not.
        auto insert_refusal = [&](const auto & pool, const String & replica_table) -> String
        {
            bool granted = false;
            try
            {
                ask(pool, check_insert_grant, grant_header, [&](const Block & block)
                {
                    granted = block.rows() && (*block.getByPosition(0).column)[0].safeGet<UInt64>();
                });
            }
            catch (const Exception &)
            {
                return "unreachable";
            }
            return granted ? "" : fmt::format("no INSERT grant on {}", replica_table);
        };

        /// A string literal for the function's arguments, escaped as the parser reads it back.
        auto sql_string = [](const String & value)
        {
            String literal;
            literal.reserve(value.size() + 2);
            literal += '\'';
            for (const char c : value)
            {
                if (c == '\'' || c == '\\')
                    literal += '\\';
                literal += c;
            }
            literal += '\'';
            return literal;
        };
        /// Why the sink's own insert into the target tables of the replica's table would be refused there, empty when it
        /// would not: the function enumerates them on the replica, in the order the insert writes them.
        auto inner_target_refusal = [&](const auto & pool) -> String
        {
            String query = "SELECT target_database, target_table, granted FROM timeSeriesWriteTargets(";
            query += sql_string(remote_id.database_name) + ", " + sql_string(remote_id.table_name);
            for (const auto & column : columns_to_send)
                query += ", " + sql_string(column);
            query += ")";
            String refusal;
            try
            {
                ask(pool, query, targets_header, [&](const Block & block)
                {
                    const auto & databases = block.getByPosition(0).column;
                    const auto & tables = block.getByPosition(1).column;
                    const auto & granted_flags = block.getByPosition(2).column;
                    for (size_t row = 0; row != block.rows() && refusal.empty(); ++row)
                        if (!(*granted_flags)[row].safeGet<UInt64>())
                            refusal = fmt::format("no INSERT grant on {}.{}",
                                backQuoteIfNeed((*databases)[row].safeGet<String>()),
                                backQuoteIfNeed((*tables)[row].safeGet<String>()));
                });
            }
            catch (const Exception & e)
            {
                /// A replica that does not know the function yet, or finds no TimeSeries table there, is left to the
                /// checks of its own insert, as an older one is; anything else leaves the target unverified.
                if (e.code() == ErrorCodes::UNKNOWN_FUNCTION || e.code() == ErrorCodes::UNEXPECTED_TABLE_ENGINE)
                    return "";
                return "unreachable";
            }
            return refusal;
        };

        for (const auto [shard_info, shard_addresses] : std::views::zip(cluster->getShardsInfo(), cluster->getShardsAddresses()))
        {
            unavailable_on_shard.clear();
            verified_on_shard = 0;
            for (const auto [pool, address] : std::views::zip(shard_info.per_replica_pools, shard_addresses))
            {
                /// The name this replica resolves: its own entry's default database is selected on the connection
                /// before the query, and an entry that declares one is never local (Cluster::Address::isLocal).
                const String replica_table = remote_id.database_name.empty() && !address.default_database.empty()
                    ? backQuoteIfNeed(address.default_database) + "." + backQuoteIfNeed(remote_id.table_name)
                    : qualified_name;

                /// A replica that is this server itself is read and written in-process on this context (both pin
                /// prefer_localhost_replica on, the read parallel replicas off), so its table is resolved here, as they will.
                if (address.is_local)
                {
                    const auto local_id = context->tryResolveStorageID(remote_id);
                    /// As for a remote replica that denies the probe: a caller without the grant the sink's own
                    /// insert asks for here is told nothing about this table, and left to that insert's check.
                    if (for_write && local_id
                        && !context->getAccess()->isGranted(
                            AccessType::INSERT, local_id.database_name, local_id.table_name, columns_to_send))
                        continue;

                    String engine;
                    String ts_type;
                    String unavailable;
                    const String local_table = local_id ? local_id.getFullTableName() : replica_table;
                    if (const auto table = DatabaseCatalog::instance().tryGetTable(local_id, context))
                    {
                        engine = table->getName();
                        const auto local_metadata = table->getInMemoryMetadataPtr(context, false);
                        if (const auto * column = local_metadata->columns.tryGet(samples_column))
                            ts_type = column->type->getName();
                    }
                    else
                        unavailable = fmt::format("no table {}", local_table);
                    judge(pool->getAddress(), local_table, engine, ts_type, unavailable);
                    continue;
                }

                const auto capability = replica_capability(pool);
                if (capability == Capability::Older)
                {
                    older_replicas.push_back(fmt::format("{} ({})", pool->getAddress(), replica_table));
                    continue;
                }
                if (capability == Capability::Unknown)
                {
                    unproven_replicas.push_back(fmt::format("{} ({})", pool->getAddress(), replica_table));
                    continue;
                }
                if (capability == Capability::Unreachable)
                {
                    judge(pool->getAddress(), replica_table, "", "", "unreachable");
                    continue;
                }

                /// SHOW CREATE TABLE and DESC TABLE ask the replica for SHOW COLUMNS on that table alone, so the
                /// probe reads no `system` table of its own; a replica that will not answer even that is skipped below.
                String engine;
                String ts_type;
                String unavailable;
                bool answered = false;
                try
                {
                    ask(pool, "SHOW CREATE TABLE " + qualified_name, create_header, [&](const Block & block)
                    {
                        answered = true;
                        engine = engineOfCreateQuery((*block.getByPosition(0).column)[0].safeGet<String>(), context);
                    });
                    /// The DDL of a table attached from an older version can still name the outer columns it had then.
                    if (engine == "TimeSeries")
                        ask(pool, "DESC TABLE " + qualified_name, describe_header, [&](const Block & block)
                        {
                            const auto & names = *block.getByPosition(0).column;
                            const auto & types = *block.getByPosition(1).column;
                            for (size_t row = 0; row != names.size(); ++row)
                                if (names[row].safeGet<String>() == samples_column)
                                    ts_type = types[row].safeGet<String>();
                        });
                }
                catch (const Exception & e)
                {
                    /// A column-level INSERT, all the write itself needs, does not carry the right to read metadata:
                    /// a replica that may not answer here is left to the check its own insert makes on its target.
                    if (e.code() == ErrorCodes::ACCESS_DENIED)
                    {
                        if (!for_write)
                        {
                            ++verified_on_shard;
                            continue;
                        }
                        /// Refused before any shard is written, rather than by that insert once another shard took its rows.
                        unavailable = insert_refusal(pool, replica_table);
                        if (unavailable.empty())
                            unavailable = inner_target_refusal(pool);
                        if (unavailable.empty())
                        {
                            ++verified_on_shard;
                            continue;
                        }
                    }
                    /// The entry's own database is selected on the connection and the wrapper's qualifies the
                    /// name, so either of the two can be the one the replica could not find; name both, once each.
                    else if (e.code() == ErrorCodes::UNKNOWN_DATABASE)
                    {
                        Strings databases;
                        if (!remote_id.database_name.empty())
                            databases.push_back(backQuoteIfNeed(remote_id.database_name));
                        if (!address.default_database.empty() && address.default_database != remote_id.database_name)
                            databases.push_back(backQuoteIfNeed(address.default_database));
                        unavailable = databases.empty()
                            ? "unknown database"
                            : fmt::format("unknown database {}", fmt::join(databases, " or "));
                    }
                    /// SHOW CREATE TABLE reports a name it cannot produce a DDL for as its own code, DESC as
                    /// the plain one; anything else leaves the target unverified, as an unreachable replica does.
                    else if (e.code() == ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY || e.code() == ErrorCodes::UNKNOWN_TABLE)
                        unavailable = fmt::format("no table {}", replica_table);
                    else
                        unavailable = "unreachable";
                }
                /// A connection the pool could not open is skipped rather than raised, so it answers nothing.
                if (unavailable.empty() && !answered)
                    unavailable = "unreachable";
                /// The success path proves metadata visibility only; for a write, prove on this same
                /// connection that the write subject may also INSERT the outer table before it counts.
                if (for_write && unavailable.empty() && engine == "TimeSeries" && !ts_type.empty()
                    && ts_type == time_series_type)
                {
                    unavailable = insert_refusal(pool, replica_table);
                    /// And the target tables that insert writes in-process, as a local shard's checks name them.
                    if (unavailable.empty())
                        unavailable = inner_target_refusal(pool);
                }
                judge(pool->getAddress(), replica_table, engine, ts_type, unavailable);
            }

            /// An internally replicated shard takes the batch on one replica, which the sink picks by
            /// failover, so one verified target is a target; otherwise every replica is written and must be one.
            if (!shard_info.hasInternalReplication() || !verified_on_shard)
                unavailable_replicas.insert(unavailable_replicas.end(), unavailable_on_shard.begin(), unavailable_on_shard.end());
        }

        if (!wrong_engine_replicas.empty())
            throw Exception(
                ErrorCodes::UNEXPECTED_TABLE_ENGINE,
                "This operation is not supported over table {}: {} shard-local target(s) named {} are not TimeSeries tables on {}",
                storage.getStorageID().getNameForLogs(), wrong_engine_replicas.size(), backQuoteIfNeed(remote_id.table_name),
                fmt::join(wrong_engine_replicas, ", "));

        /// A caller who may not see this column of the table is told neither of its two types.
        const auto & wrapper_id = storage.getStorageID();
        if (!wrong_type_replicas.empty()
            && !context->getAccess()->isGranted(
                AccessType::SHOW_COLUMNS, wrapper_id.database_name, wrapper_id.table_name, std::string_view{samples_column}))
            throw Exception(
                for_write ? ErrorCodes::INCOMPATIBLE_SCHEMA : ErrorCodes::TYPE_MISMATCH,
                "This operation is not supported over table {}: {} shard-local target(s) named {} declare a column "
                "with another type than the table",
                wrapper_id.getNameForLogs(), wrong_type_replicas.size(), backQuoteIfNeed(remote_id.table_name));

        if (!wrong_type_replicas.empty())
            throw Exception(
                /// A write must be refused with a retryable status, or Prometheus drops the batch it could resend.
                for_write ? ErrorCodes::INCOMPATIBLE_SCHEMA : ErrorCodes::TYPE_MISMATCH,
                "This operation is not supported over table {}: {} shard-local target(s) named {} declare `{}` as {} "
                "while the table declares {}",
                storage.getStorageID().getNameForLogs(), wrong_type_replicas.size(), backQuoteIfNeed(remote_id.table_name),
                samples_column, fmt::join(wrong_type_replicas, ", "), time_series_type);

        /// Retryable: the replicas pass once they are upgraded.
        if (!older_replicas.empty())
            throw Exception(
                ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
                "{} over table {} is refused while {} replica(s) run an older server, which checks neither the target "
                "of an insert nor the access of timeSeriesSelector, retry once they are upgraded: {}",
                for_write ? "Remote write" : "A prometheus query", storage.getStorageID().getNameForLogs(),
                older_replicas.size(), fmt::join(older_replicas, ", "));

        /// Retryable: the probe may succeed next time.
        if (!unproven_replicas.empty())
            throw Exception(
                ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
                "{} over table {} is refused while the server version of {} replica(s) could not be determined, "
                "retry later: {}",
                for_write ? "Remote write" : "A prometheus query", storage.getStorageID().getNameForLogs(),
                unproven_replicas.size(), fmt::join(unproven_replicas, ", "));

        /// A replica the check could not see would take the samples unchecked.
        if (for_write && !unavailable_replicas.empty())
            throw Exception(
                ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
                "Remote write over table {} is refused while it has no verified target on {}: retry once it has one",
                storage.getStorageID().getNameForLogs(), fmt::join(unavailable_replicas, ", "));
    }
}

void checkNoBypassedReadRestriction(
    const StorageID & storage_id, const ContextPtr & context, std::string_view operation, std::string_view rewrite)
{
    auto row_policy_filter
        = context->getRowPolicyFilter(storage_id.database_name, storage_id.table_name, RowPolicyFilterType::SELECT_FILTER);
    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "{} is not supported on table {} while a row policy applies to it: {} and the policy would not be applied",
            operation, storage_id.getNameForLogs(), rewrite);

    /// Matched by the names the planner matches on: the short name only from the same current database,
    /// the full unquoted name from anywhere. Every entry is judged, where the planner applies the first.
    for (const auto & filter_entry : context->getSettingsRef()[Setting::additional_table_filters].value)
    {
        const auto & name_and_filter = filter_entry.safeGet<Tuple>();
        const auto & filtered_table = name_and_filter.at(0).safeGet<String>();
        bool matches = (filtered_table == storage_id.getTableName() && context->getCurrentDatabase() == storage_id.getDatabaseName())
            || filtered_table == storage_id.getFullNameNotQuoted();
        if (matches && isRestrictiveFilter(name_and_filter.at(1).safeGet<String>(), context))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "{} is not supported on table {} with an additional_table_filters entry for it: {} and the filter would not be applied",
                operation, storage_id.getNameForLogs(), rewrite);
    }
}

namespace
{
    /// The caller's filters reach every shard, whose selector refuses one on its table only after the fan-out:
    /// refused here instead, for every name that table answers to on some replica (the planner's matching).
    void checkNoShardLocalFilter(
        const IStorage & storage, const PrometheusQueryDistributedTarget & target, const Cluster & cluster, const ContextPtr & context)
    {
        const auto & remote_id = target.remote_time_series_storage_id;
        for (const auto & filter_entry : context->getSettingsRef()[Setting::additional_table_filters].value)
        {
            const auto & name_and_filter = filter_entry.safeGet<Tuple>();
            const auto & filtered_table = name_and_filter.at(0).safeGet<String>();
            bool binds = false;
            for (const auto & shard_addresses : cluster.getShardsAddresses())
            {
                for (const auto & address : shard_addresses)
                {
                    /// The replica's current database, empty when only the replica itself knows it.
                    const String current_database = address.is_local ? context->getCurrentDatabase() : address.default_database;
                    const String database = remote_id.database_name.empty() ? current_database : remote_id.database_name;
                    if (filtered_table == remote_id.table_name)
                        binds |= current_database.empty() || current_database == database;
                    else if (database.empty())
                        binds |= filtered_table.ends_with("." + remote_id.table_name);
                    else
                        binds |= filtered_table == database + "." + remote_id.table_name;
                }
            }
            if (binds && isRestrictiveFilter(name_and_filter.at(1).safeGet<String>(), context))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "A prometheus query over a Distributed table is not supported on table {} with an additional_table_filters "
                    "entry for its shard-local table `{}`: the read is rewritten to the shard-local TimeSeries tables and the "
                    "filter would not be applied",
                    storage.getStorageID().getNameForLogs(), filtered_table);
        }
    }
}

void checkPrometheusQueryDistributedRead(
    const IStorage & storage, const PrometheusQueryDistributedTarget & target, const ContextPtr & context)
{
    /// A plain SELECT through the wrapper applies both; the generated read never names the wrapper.
    /// The shard-local table's own policy is each shard's to check, in the selector.
    checkNoBypassedReadRestriction(storage.getStorageID(), context, "A prometheus query over a Distributed table",
        "the read is rewritten to the shard-local TimeSeries tables");

    /// Grant before existence: the probe below runs on the server's own context, so the grant the generated
    /// cluster() call enforces only later is required here, before it can report on a shard-local target.
    context->checkAccess(AccessType::READ, AccessTypeObjects::toStringSource(AccessTypeObjects::Source::REMOTE));

    /// A shard that is this server itself is read in-process on the caller's context, with no remote fallback, so
    /// its selector's grant is asked for before the probe; a name that resolves to nothing is left to the probe.
    const auto cluster = typeid_cast<const StorageDistributed &>(storage).getCluster();
    if (cluster->getLocalShardCount())
    {
        if (const auto local_id = context->tryResolveStorageID(target.remote_time_series_storage_id))
            context->checkAccess(AccessType::SELECT, local_id);
    }

    checkNoShardLocalFilter(storage, target, *cluster, context);

    /// Whether an unavailable replica fails the read is the read's own decision, as for any cluster() call.
    checkShardTargets(storage, target, context, cluster, /* for_write = */ false);
}

void pinDistributedReadSettings(const ContextMutablePtr & context)
{
    /// A shard that is this server itself is always read in-process, as the shard-target check assumes.
    context->setSetting("prefer_localhost_replica", true);
    context->setSetting("enable_parallel_replicas", false);
    /// Ship the query text: a serialized plan binds an unqualified name on the initiator (#112891).
    context->setSetting("serialize_query_plan", false);
}

namespace
{
    /// The inserts into the target tables that the insert into the shard-local table makes in-process, on the same context.
    std::vector<std::pair<StorageID, Names>> getLocalShardTargetInserts(
        const StorageID & local_id, const Names & columns_to_send, const ContextPtr & context)
    {
        const auto table = DatabaseCatalog::instance().tryGetTable(local_id, context);
        if (const auto * time_series = typeid_cast<const StorageTimeSeries *>(table.get()))
            return TimeSeriesSink::getTargetInserts(*time_series, columns_to_send, context);
        return {};
    }
}

void checkPrometheusQueryDistributedWrite(
    const IStorage & storage, const PrometheusQueryDistributedTarget & target, const ContextPtr & context, const Block & block)
{
    /// The sink honours both as for any INSERT (the second only without a key); here a batch goes where the key sends it or nowhere.
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::insert_shard_id] || settings[Setting::insert_distributed_one_random_shard])
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Remote write over table {} does not accept insert_shard_id or insert_distributed_one_random_shard: "
            "samples are routed by the table's sharding key alone",
            storage.getStorageID().getNameForLogs());

    /// A shard that is this server itself is written in-process on the caller's context, and the sink skips a shard
    /// whose split is empty, so its own insert asks for the INSERT grant there exactly when this batch needs it.
    const auto & distributed = typeid_cast<const StorageDistributed &>(storage);
    const auto cluster = distributed.getCluster();

    const auto metadata = storage.getInMemoryMetadataPtr(context, false);
    const auto block_to_send = settings[Setting::insert_allow_materialized_columns]
        ? metadata->getSampleBlock()
        : metadata->getSampleBlockNonMaterialized();

    /// Authorized for the shards this server writes in-process before any shard is sent data: that insert's own check
    /// would otherwise deny the caller after a remote shard has committed its part of the batch. A split that cannot
    /// be evaluated here counts as non-empty for every shard, so the refusal errs on the side of nothing written.
    std::vector<bool> receives_rows(cluster->getShardsInfo().size(), true);
    if (receives_rows.size() > 1)
    {
        try
        {
            /// Routed as the insert routes it: with the defaults of the columns the request leaves out. The insert evaluates
            /// them again, so the routing is known here only if the defaults the sharding key reads are deterministic.
            const auto & sharding_key_expr = distributed.getShardingKeyExpr();
            if (sharding_key_expr
                && !addMissingDefaults(block, sharding_key_expr->getRequiredColumnsWithTypes(), metadata->columns, context)
                        .hasNonDeterministic())
            {
                Block completed_block = block;
                ExpressionActions(addMissingDefaults(block, block_to_send.getNamesAndTypesList(), metadata->columns, context))
                    .execute(completed_block);
                receives_rows = distributed.getShardsReceivingRows(cluster, completed_block);
            }
        }
        catch (...) /// NOLINT(bugprone-empty-catch)
        {
            /// Ok: every shard stays marked as receiving rows.
        }
    }
    const auto & remote_id = target.remote_time_series_storage_id;
    const auto columns_to_send = block_to_send.getNames();
    const auto & all_addresses = cluster->getShardsAddresses();
    for (size_t shard_index = 0; shard_index != all_addresses.size(); ++shard_index)
    {
        if (!receives_rows[shard_index]
            || !std::ranges::any_of(all_addresses[shard_index], [](const auto & address) { return address.is_local; }))
            continue;
        if (const auto local_id = context->tryResolveStorageID(remote_id))
        {
            context->checkAccess(AccessType::INSERT, local_id, columns_to_send);
            for (const auto & [target_id, target_columns] : getLocalShardTargetInserts(local_id, columns_to_send, context))
                context->checkAccess(AccessType::INSERT, target_id, target_columns);
        }
    }

    checkShardTargets(storage, target, context, cluster, /* for_write = */ true);
}

bool isLocalShardInsertGranted(
    const IStorage & storage, const PrometheusQueryDistributedTarget & target, const ContextPtr & context)
{
    const auto cluster = typeid_cast<const StorageDistributed &>(storage).getCluster();
    const auto is_local = [](const auto & address) { return address.is_local; };
    if (!std::ranges::any_of(cluster->getShardsAddresses(), [&](const auto & shard) { return std::ranges::any_of(shard, is_local); }))
        return true;

    const auto local_id = context->tryResolveStorageID(target.remote_time_series_storage_id);
    if (!local_id)
        return true;

    const auto metadata = storage.getInMemoryMetadataPtr(context, false);
    const auto columns_to_send = context->getSettingsRef()[Setting::insert_allow_materialized_columns]
        ? metadata->getSampleBlock().getNames()
        : metadata->getSampleBlockNonMaterialized().getNames();
    const auto access = context->getAccess();
    const auto is_granted = [&](const StorageID & table_id, const Names & columns)
    { return access->isGranted(AccessType::INSERT, table_id.database_name, table_id.table_name, columns); };
    return is_granted(local_id, columns_to_send)
        && std::ranges::all_of(
               getLocalShardTargetInserts(local_id, columns_to_send, context),
               [&](const auto & target_insert) { return is_granted(target_insert.first, target_insert.second); });
}

}
