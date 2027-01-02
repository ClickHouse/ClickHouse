#include <base/pathToString.h>
#include <memory>
#include <optional>
#include <DataTypes/DataTypesNumber.h>
#include <IO/copyData.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Storages/StorageKeeperMap.h>

#include <Columns/ColumnString.h>

#include <Databases/DatabaseReplicated.h>

#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>

#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/Context.h>
#include <Interpreters/KeeperPathOwner.h>

#include <Compression/CompressionFactory.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressedReadBufferFromFile.h>

#include <Core/Defines.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Executors/PullingPipelineExecutor.h>

#include <Storages/ColumnsDescription.h>
#include <Storages/KVStorageUtils.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/JSONBuilder.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/IBackupCoordination.h>
#include <Backups/IBackupEntriesLazyBatch.h>
#include <Backups/BackupEntryFromAppendOnlyFile.h>
#include <Backups/BackupEntryReference.h>
#include <Backups/IBackup.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Backups/WithRetries.h>

#include <Disks/IO/createReadBufferFromFileBase.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <base/types.h>

#include <boost/core/noncopyable.hpp>
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
    extern const SettingsBool keeper_map_strict_mode;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
}

namespace FailPoints
{
    extern const char keepermap_fail_drop_data[];
    extern const char keeper_map_delete_pause_before_multi[];
    extern const char keeper_path_pause_before_creating_object[];
    extern const char keeper_path_pause_before_using_object[];
    extern const char keeper_path_fail_to_publish_table_name[];
    extern const char keepermap_create_pause_before_drop_lock_version[];
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int FAULT_INJECTED;
    extern const int KEEPER_EXCEPTION;
    extern const int LOGICAL_ERROR;
    extern const int LIMIT_EXCEEDED;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int INVALID_STATE;
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int TABLE_WAS_NOT_DROPPED;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int ILLEGAL_COLUMN;
}

namespace
{

constexpr std::string_view version_column_name = "_version";

std::string formattedAST(const ASTPtr & ast)
{
    if (!ast)
        return "";
    return ast->formatWithSecretsOneLine();
}

/// Some builds persisted a single primary-key expression as `(key)`, while others wrote `key`.
/// Normalize only outer parentheses that wrap one complete expression. This works with parsers
/// that either preserve or discard those parentheses and rejects comments or trailing syntax.
std::optional<std::string> tryCanonicalPrimaryKey(const std::string & primary_key)
{
    if (!primary_key.ends_with('\n'))
        return std::nullopt;

    std::string_view expression(primary_key);
    expression.remove_suffix(1);

    auto try_parse = [](std::string_view text)
    {
        ParserExpression parser;
        const char * pos = text.data();
        const char * end = pos + text.size();
        std::string error_message;
        return tryParseQuery(
            parser,
            pos,
            end,
            error_message,
            /*hilite=*/ false,
            /*description=*/ "KeeperMap primary key",
            /*allow_multi_statements=*/ false,
            text.size(),
            DBMS_DEFAULT_MAX_PARSER_DEPTH,
            DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
            /*skip_insignificant=*/ true);
    };

    ASTPtr ast = try_parse(expression);
    if (!ast)
        return std::nullopt;

    while (expression.size() >= 2 && expression.front() == '(' && expression.back() == ')')
    {
        auto inner_expression = expression.substr(1, expression.size() - 2);
        auto inner_ast = try_parse(inner_expression);
        if (!inner_ast)
            break;

        expression = inner_expression;
        ast = std::move(inner_ast);
    }

    if (expression != ast->formatWithSecretsOneLine())
        return std::nullopt;

    return std::string(expression);
}

std::string formatPrimaryKeyForMetadata(const ASTPtr & ast)
{
    const auto * expression_list = ast ? ast->as<ASTExpressionList>() : nullptr;
    if (expression_list && expression_list->children.size() == 1)
    {
        auto primary_key = expression_list->children.front()->clone();
        primary_key->setParenthesized(false);
        return formattedAST(primary_key);
    }

    /// Preserve expression-list spelling until every supported reader canonicalizes each element.
    return formattedAST(ast);
}

void verifyTableId(const StorageID & table_id)
{
    if (!table_id.hasUUID())
    {
        auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "KeeperMap cannot be used with '{}' database because it uses {} engine. Please use Atomic or Replicated database",
            table_id.getDatabaseName(),
            database->getEngineName());
    }
}

}

class StorageKeeperMapSink final : public SinkToStorage
{
    StorageKeeperMap & storage;
    std::unordered_map<std::string, std::string> new_values;
    std::unordered_map<std::string, int32_t> versions;
    size_t primary_key_pos;
    ContextPtr context;

public:
    StorageKeeperMapSink(StorageKeeperMap & storage_, SharedHeader header, ContextPtr context_)
        : SinkToStorage(std::move(header)), storage(storage_), context(std::move(context_))
    {
        auto primary_key = storage.getPrimaryKey();
        chassert(primary_key.size() == 1);
        primary_key_pos = getHeader().getPositionByName(primary_key[0]);
    }

    std::string getName() const override { return "StorageKeeperMapSink"; }

    void consume(Chunk & chunk) override
    {
        auto rows = chunk.getNumRows();
        auto block = getHeader().cloneWithColumns(chunk.getColumns());

        WriteBufferFromOwnString wb_key;
        WriteBufferFromOwnString wb_value;

        for (size_t i = 0; i < rows; ++i)
        {
            wb_key.restart();
            wb_value.restart();

            size_t idx = 0;

            int32_t version = -1;
            for (const auto & elem : block)
            {
                if (elem.name == version_column_name)
                {
                    version = assert_cast<const ColumnVector<Int32> &>(*elem.column).getData()[i];
                    continue;
                }

                elem.type->getDefaultSerialization()->serializeBinary(*elem.column, i, idx == primary_key_pos ? wb_key : wb_value, getDefaultFormatSettings());
                ++idx;
            }

            auto key = base64Encode(wb_key.str(), /* url_encoding */ true);

            if (version != -1)
                versions[key] = version;

            new_values[std::move(key)] = std::move(wb_value.str());
        }
    }

    void onFinish() override { finalize<false>(/*strict*/ context->getSettingsRef()[Setting::keeper_map_strict_mode]); }

    template <bool for_update>
    void finalize(bool strict)
    {
        auto component_guard = Coordination::setCurrentComponent("StorageKeeperMapSink::finalize");
        const auto & settings = context->getSettingsRef();

        ZooKeeperRetriesControl zk_retry{
            getName(),
            getLogger(getName()),
            ZooKeeperRetriesInfo{
                settings[Setting::insert_keeper_max_retries],
                settings[Setting::insert_keeper_retry_initial_backoff_ms],
                settings[Setting::insert_keeper_retry_max_backoff_ms],
                context->getProcessListElement()}};

        zk_retry.retryLoop([&]()
        {
            auto zookeeper = storage.getClient();
            auto keys_limit = storage.keysLimit();

            size_t current_keys_num = 0;
            size_t new_keys_num = 0;

            // We use keys limit as a soft limit so we ignore some cases when it can be still exceeded
            // (e.g if parallel insert queries are being run)
            if (keys_limit != 0)
            {
                Coordination::Stat data_stat;
                zookeeper->get(storage.dataPath(), &data_stat);
                current_keys_num = data_stat.numChildren;
            }

            /// Kept alongside the paths rather than recovered from them afterwards: a Keeper path is
            /// not a filesystem path, so there is no portable `filename()` to take of it.
            std::vector<std::string> keys;
            std::vector<std::string> key_paths;
            keys.reserve(new_values.size());
            key_paths.reserve(new_values.size());
            for (const auto & [key, _] : new_values)
            {
                keys.push_back(key);
                key_paths.push_back(storage.fullPathForKey(key));
            }

            zkutil::ZooKeeper::MultiExistsResponse results;

            if constexpr (!for_update)
            {
                if (!strict)
                    results = zookeeper->exists(key_paths);
            }

            Coordination::Requests requests;
            requests.reserve(key_paths.size());
            for (size_t i = 0; i < key_paths.size(); ++i)
            {
                const auto & key = keys[i];

                if constexpr (for_update)
                {
                    int32_t version = -1;
                    if (strict)
                        version = versions.at(key);

                    requests.push_back(zkutil::makeSetRequest(key_paths[i], new_values[key], version));
                }
                else
                {
                    if (!strict && results[i].error == Coordination::Error::ZOK)
                    {
                        requests.push_back(zkutil::makeSetRequest(key_paths[i], new_values[key], -1));
                    }
                    else
                    {
                        requests.push_back(zkutil::makeCreateRequest(key_paths[i], new_values[key], zkutil::CreateMode::Persistent));
                        ++new_keys_num;
                    }
                }
            }

            if (new_keys_num != 0)
            {
                auto will_be = current_keys_num + new_keys_num;
                if (keys_limit != 0 && will_be > keys_limit)
                    throw Exception(
                        ErrorCodes::LIMIT_EXCEEDED,
                        "Limit would be exceeded by inserting {} new key(s). Limit is {}, while the number of keys would be {}",
                        new_keys_num,
                        keys_limit,
                        will_be);
            }

            zookeeper->multi(requests, /* check_session_valid */ true);
        });
    }
};

template <typename KeyContainer>
class StorageKeeperMapSource final : public ISource, WithContext
{
    const StorageKeeperMap & storage;
    size_t max_block_size;

    using KeyContainerPtr = std::shared_ptr<KeyContainer>;
    KeyContainerPtr container;
    using KeyContainerIter = typename KeyContainer::const_iterator;
    KeyContainerIter it;
    KeyContainerIter end;

    bool with_version_column = false;

public:
    StorageKeeperMapSource(
        const StorageKeeperMap & storage_,
        SharedHeader header,
        size_t max_block_size_,
        KeyContainerPtr container_,
        KeyContainerIter begin_,
        KeyContainerIter end_,
        bool with_version_column_,
        ContextPtr context_)
        : ISource(std::move(header))
        , WithContext(std::move(context_))
        , storage(storage_)
        , max_block_size(max_block_size_)
        , container(std::move(container_))
        , it(begin_)
        , end(end_)
        , with_version_column(with_version_column_)
    {
    }

    std::string getName() const override { return "StorageKeeperMapSource"; }

    Chunk generate() override
    {
        auto component_guard = Coordination::setCurrentComponent("StorageKeeperMapSource::generate");
        if (it >= end)
        {
            it = {};
            return {};
        }

        using KeyType = typename KeyContainer::value_type;
        if constexpr (std::same_as<KeyType, Field>)
        {
            const auto & sample_block = getPort().getHeader();
            const auto & key_column_type = sample_block.getByName(storage.getPrimaryKey().at(0)).type;
            auto raw_keys = serializeKeysToRawString(it, end, key_column_type, max_block_size);

            for (auto & raw_key : raw_keys)
                raw_key = base64Encode(raw_key, /* url_encoding */ true);

            return storage.getBySerializedKeys(raw_keys, nullptr, with_version_column, getContext());
        }
        else
        {
            size_t elem_num = std::min(max_block_size, static_cast<size_t>(end - it));
            auto chunk = storage.getBySerializedKeys(std::span{it, it + elem_num}, nullptr, with_version_column, getContext());
            it += elem_num;
            return chunk;
        }
    }
};

StorageKeeperMap::StorageKeeperMap(
    ContextPtr context_,
    const StorageID & table_id,
    const StorageInMemoryMetadata & metadata,
    bool attach,
    bool fresh_definition,
    std::string_view primary_key_,
    const std::string & zk_root_path_,
    UInt64 keys_limit_,
    bool override_metadata,
    const KeeperPathClaim & keeper_path_claim)
    : StorageWithCommonVirtualColumns(table_id)
    , WithContext(context_->getGlobalContext())
    , zk_root_path(zkutil::extractZooKeeperPath(zk_root_path_, false))
    , primary_key(primary_key_)
    , zookeeper_name(zkutil::extractZooKeeperName(zk_root_path_))
    , keys_limit(keys_limit_)
    , log(getLogger(fmt::format("StorageKeeperMap ({})", table_id.getNameForLogs())))
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::StorageKeeperMap");
    std::string path_prefix = context_->getConfigRefSlow().getString("keeper_map_path_prefix", "");

    /// The query that creates the table with a temporary name tells the name that the table is going to have.
    if (!keeper_path_claim.table_name.empty() && keeper_path_claim.table_name != table_id.table_name)
        published_table_name = keeper_path_claim.table_name;

    verifyTableId(table_id);
    setInMemoryMetadata(metadata.withVirtuals(createVirtuals()));

    WriteBufferFromOwnString out;
    out << "KeeperMap metadata format version: 1\n"
        << "columns: " << metadata.columns.toString(true)
        << "primary key: " << formatPrimaryKeyForMetadata(metadata.getPrimaryKey().expression_list_ast) << "\n";
    metadata_string = out.str();

    if (zk_root_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "zk_root_path should not be empty");
    if (!zk_root_path.starts_with('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "zk_root_path should start with '/'");

    auto config_keys_limit = context_->getConfigRefSlow().getUInt64("keeper_map_keys_limit", 0);
    if (config_keys_limit != 0 && (keys_limit == 0 || keys_limit > config_keys_limit))
    {
        LOG_WARNING(
            log,
            "Keys limit defined by argument ({}) is larger than the one defined by 'keeper_map_keys_limit' config ({}). Will use "
            "config defined value",
            keys_limit,
            config_keys_limit);
        keys_limit = config_keys_limit;
    }
    else if (keys_limit > 0)
    {
        LOG_INFO(log, "Keys limit will be set to {}", keys_limit);
    }

    zk_root_path = getRootPathWithPrefix(path_prefix, zk_root_path);

    zk_data_path = zk_root_path + "/data";

    zk_metadata_path = zk_root_path + "/metadata";
    zk_tables_path = zk_metadata_path + "/tables";

    table_unique_id = toString(table_id.uuid) + toString(ServerUUID::get());
    zk_table_path = zkutil::joinZooKeeperPath(zk_tables_path, table_unique_id);

    zk_dropped_path = zk_metadata_path + "/dropped";
    zk_dropped_lock_path = zk_dropped_path + "/lock";
    zk_dropped_lock_version_path = zk_metadata_path + "/drop_lock_version";

    if (attach)
    {
        /// A full-syntax ATTACH is a definition that the user supplies now, so its path is checked before anything is read
        /// from it (see `KeeperPathOwner.h`). The table at the path could be dropped after the check, and another one could
        /// be created there. It is not the table that the query was checked for. So the status of the table is accepted only
        /// after the table has made sure that the table at the path is still the same, and an exception that is thrown
        /// in between is not thrown if the table is another one: it can tell the definition that the path has.
        KeeperPathObject table_in_keeper;
        if (keeper_path_claim.check_access)
            table_in_keeper = keeper_path_claim.check_access().object;
        if (table_in_keeper.needsVerification())
            FailPointInjection::pauseFailPoint(FailPoints::keeper_path_pause_before_using_object);

        try
        {
            /// The definition of the query is compared with the stored one only after the table has made sure that it is
            /// of the table that the query was checked for: the status of the table below reports the definition of another table.
            if (table_in_keeper.needsVerification())
            {
                auto client = getClient();
                std::string stored_metadata_string;
                const bool has_metadata = client->tryGet(zk_metadata_path, stored_metadata_string);
                throwIfObjectAtKeeperPathIsReplaced(client, table_in_keeper);
                if (has_metadata)
                    isMetadataStringCompatible(stored_metadata_string, metadata_string, /*throw_on_error=*/ true);
            }

            /// A definition supplied by the user must match the stored one, as on `CREATE`. An unknown status means Keeper
            /// did not answer, and the definition is not accepted unverified: the read below throws if Keeper is still unavailable.
            if (fresh_definition)
            {
                const auto status = getTableStatus(context_);
                if (status == TableStatus::INVALID_METADATA || status == TableStatus::UNKNOWN)
                    isMetadataStringCompatible(getClient()->get(zk_metadata_path), metadata_string, /*throw_on_error=*/ true);
            }
            checkTable<false>(context_);
        }
        catch (...)
        {
            if (table_in_keeper.needsVerification())
                throwIfObjectAtKeeperPathIsReplaced(getClient(), table_in_keeper);
            throw;
        }

        if (table_in_keeper.needsVerification())
            throwIfObjectAtKeeperPathIsReplaced(getClient(), table_in_keeper);
        return;
    }

    /// The table keeps its name in the node that it registers itself with, and the table that creates the path
    /// also writes it to the root node. It is the name that the users know the table by. See `KeeperPathOwner.h`.
    const String name_for_keeper = formatKeeperPathOwner(
        KeeperPathKind::KeeperMapTable,
        table_id.database_name,
        keeper_path_claim.table_name.empty() ? table_id.table_name : keeper_path_claim.table_name);

    const auto & settings = context_->getSettingsRef();
    ZooKeeperRetriesControl zk_retry{
        getName(),
        getLogger(getName()),
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            context_->getProcessListElement()}};

    int32_t drop_lock_version = -1;
    for (size_t i = 0; i < 1000; ++i)
    {
        bool success = false;
        zk_retry.retryLoop(
            [&]
            {
                auto client = getClient();
                std::shared_ptr<zkutil::EphemeralNodeHolder> metadata_drop_lock;
                std::string stored_metadata_string;
                auto exists = client->tryGet(zk_metadata_path, stored_metadata_string);

                if (exists)
                {
                    /// The path was checked before the table was looked for there, and another query could create
                    /// the table in between. So a definition that turns out to be one more table over the path
                    /// is checked now, when the table is known to exist. See `KeeperPathOwner.h`.
                    KeeperPathObject table_in_keeper;
                    if (keeper_path_claim.check_access)
                        table_in_keeper = keeper_path_claim.check_access().object;

                    /// The table could be dropped after the check, and another one could be created at its path.
                    /// It is not the table that the query was checked for, so the next attempt checks the path again.
                    auto check_path_again = [&]
                    {
                        LOG_INFO(log, "The table at the path {} has been replaced by another one, will check the path again", zk_root_path);
                    };

                    if (table_in_keeper.needsVerification())
                    {
                        FailPointInjection::pauseFailPoint(FailPoints::keeper_path_pause_before_using_object);

                        /// The definition that is compared with the one of the query is the one of the table
                        /// that the query was checked for: what was read before the check could be of another table.
                        if (!client->tryGet(zk_metadata_path, stored_metadata_string))
                        {
                            check_path_again();
                            return;
                        }
                    }

                    try
                    {
                        isMetadataStringCompatible(stored_metadata_string, metadata_string, /*throw_on_error=*/ true);
                    }
                    catch (...)
                    {
                        /// The exception tells the definition that the path has.
                        if (isSameObjectAtKeeperPath(client, table_in_keeper))
                            throw;

                        check_path_again();
                        return;
                    }

                    /// The table registers itself by a request that makes sure by itself that the table at the path
                    /// is the one that the query was checked for, see `addKeeperPathObjectChecks`. So it is either
                    /// registered with this table, with its name, or not registered at all.
                    Coordination::Requests register_requests;
                    const size_t num_checks_of_table = addKeeperPathObjectChecks(register_requests, client, table_in_keeper);
                    register_requests.push_back(zkutil::makeCreateRequest(zk_table_path, name_for_keeper, zkutil::CreateMode::Persistent));

                    Coordination::Responses register_responses;
                    auto code = client->tryMulti(register_requests, register_responses);

                    if (isKeeperPathObjectCheckFailed(code, register_responses, num_checks_of_table))
                    {
                        check_path_again();
                        return;
                    }

                    /// A table on the same Keeper path already exists, we just appended our table id to subscribe as a new replica
                    /// We still don't know if the table matches the expected metadata so table_is_valid is not changed
                    /// It will be checked lazily on the first operation
                    if (code == Coordination::Error::ZOK)
                    {
                        success = true;
                        return;
                    }

                    /// We most likely created the path but got a timeout or disconnect
                    if (code == Coordination::Error::ZNODEEXISTS && (zk_retry.isRetry() || override_metadata))
                    {
                        success = true;
                        return;
                    }

                    if (code != Coordination::Error::ZNONODE)
                        throw zkutil::KeeperException(
                            code, "Failed to create table on path {} because a table with same UUID already exists", zk_root_path);

                    /// ZNONODE means we dropped zk_tables_path but didn't finish drop completely
                }

                if (client->exists(zk_dropped_path))
                {
                    /// The leftovers are removed with everything inside the node `data`, so the path is checked before that:
                    /// they could appear after the query has checked it. See `checkAccessToKeeperPath`.
                    if (keeper_path_claim.check_access)
                        keeper_path_claim.check_access();

                    LOG_INFO(log, "Removing leftover nodes");

                    bool drop_finished = false;
                    if (zk_retry.isRetry() && drop_lock_version != -1)
                    {
                        /// if we have leftover lock from previous try, we need to recreate the ephemeral with our session
                        Coordination::Requests drop_lock_requests{
                            zkutil::makeSetRequest(zk_dropped_lock_version_path, table_unique_id, drop_lock_version),
                            zkutil::makeRemoveRequest(zk_dropped_lock_path, drop_lock_version),
                            zkutil::makeCreateRequest(zk_dropped_lock_path, "", zkutil::CreateMode::Ephemeral),
                        };

                        Coordination::Responses drop_lock_responses;
                        auto lock_code = client->tryMulti(drop_lock_requests, drop_lock_responses);
                        if (lock_code == Coordination::Error::ZBADVERSION)
                        {
                            LOG_INFO(log, "Someone else is removing leftover nodes");
                            return;
                        }

                        if (drop_lock_responses[0]->error == Coordination::Error::ZNONODE)
                        {
                            /// someone else removed metadata nodes or the previous ephemeral node expired
                            /// we will try creating dropped lock again to make sure
                        }
                        else if (lock_code == Coordination::Error::ZOK)
                        {
                            metadata_drop_lock = zkutil::EphemeralNodeHolder::existing(zk_dropped_lock_path, *client);
                            drop_lock_version = dynamic_cast<const Coordination::SetResponse &>(*drop_lock_responses[0]).stat.version;
                            if (!dropTableData(client, metadata_drop_lock))
                                return;
                            drop_finished = true;
                        }
                    }

                    if (!drop_finished)
                    {
                        /// Backward compatibility: tables created before 25.1 don't have
                        /// the drop_lock_version node. Create it if missing so the set below
                        /// doesn't fail with ZNONODE (same pattern as drop() uses).
                        /// A concurrent drop may have removed the parent already; the tryMulti below handles that.
                        FailPointInjection::pauseFailPoint(FailPoints::keepermap_create_pause_before_drop_lock_version);
                        client->tryCreate(zk_dropped_lock_version_path, "", zkutil::CreateMode::Persistent);

                        Coordination::Requests drop_lock_requests{
                            zkutil::makeCreateRequest(zk_dropped_lock_path, "", zkutil::CreateMode::Ephemeral),
                            zkutil::makeSetRequest(zk_dropped_lock_version_path, table_unique_id, -1),
                        };

                        Coordination::Responses drop_lock_responses;
                        auto code = client->tryMulti(drop_lock_requests, drop_lock_responses);

                        if (code == Coordination::Error::ZNONODE)
                        {
                            LOG_INFO(log, "Someone else removed leftover nodes");
                        }
                        else if (code == Coordination::Error::ZNODEEXISTS)
                        {
                            LOG_INFO(log, "Someone else is removing leftover nodes");
                            return;
                        }
                        else if (code != Coordination::Error::ZOK)
                        {
                            throw Coordination::Exception::fromPath(code, zk_dropped_lock_path);
                        }
                        else
                        {
                            metadata_drop_lock = zkutil::EphemeralNodeHolder::existing(zk_dropped_lock_path, *client);
                            drop_lock_version = dynamic_cast<const Coordination::SetResponse &>(*drop_lock_responses[1]).stat.version;
                            if (!dropTableData(client, metadata_drop_lock))
                                return;
                        }
                    }
                }

                /// The path is checked once more, now for the request that creates the table: an object could be created
                /// above the path, and nodes inside it, after the query has checked it. See `KeeperPathOwner.h`.
                KeeperPathConditions keeper_path_conditions;
                if (keeper_path_claim.check_access)
                    keeper_path_conditions = keeper_path_claim.check_access();

                /// The root node keeps the name of the table that creates the path.
                Coordination::Requests create_requests;
                if (keeper_path_conditions.is_checked)
                {
                    /// A path that is checked gets the nodes above it and the root node from the request that creates
                    /// the table, so that nothing is written inside the path of an object that has been created above.
                    /// A node that exists is the root of the table only if it has nothing inside. So it is removed
                    /// and created again by the same request: a node with other nodes inside cannot be removed.
                    addKeeperPathConditions(create_requests, client, keeper_path_conditions);
                    if (client->exists(zk_root_path))
                        create_requests.push_back(zkutil::makeRemoveRequest(zk_root_path, -1));
                    create_requests.push_back(zkutil::makeCreateRequest(zk_root_path, name_for_keeper, zkutil::CreateMode::Persistent));
                }
                else if (zk_root_path != "/" && !client->exists(zk_root_path))
                {
                    /// The root path does not exist yet, or it has been removed by dropTableData above.
                    LOG_TRACE(log, "Creating root path {}", zk_root_path);
                    client->createAncestors(zk_root_path);
                    client->createIfNotExists(zk_root_path, "");
                }

                create_requests.push_back(zkutil::makeCreateRequest(zk_metadata_path, metadata_string, zkutil::CreateMode::Persistent));
                create_requests.push_back(zkutil::makeCreateRequest(zk_data_path, metadata_string, zkutil::CreateMode::Persistent));
                create_requests.push_back(zkutil::makeCreateRequest(zk_dropped_lock_version_path, "", zkutil::CreateMode::Persistent));
                create_requests.push_back(zkutil::makeCreateRequest(zk_tables_path, "", zkutil::CreateMode::Persistent));
                create_requests.push_back(zkutil::makeCreateRequest(zk_table_path, name_for_keeper, zkutil::CreateMode::Persistent));

                if (zk_root_path != "/" && !keeper_path_conditions.is_checked)
                    create_requests.push_back(zkutil::makeSetRequest(zk_root_path, name_for_keeper, -1));

                FailPointInjection::pauseFailPoint(FailPoints::keeper_path_pause_before_creating_object);

                Coordination::Responses create_responses;
                auto code = client->tryMulti(create_requests, create_responses);
                if (code == Coordination::Error::ZNODEEXISTS)
                {
                    LOG_INFO(
                        log, "It looks like a table on path {} was created by another server at the same moment, will retry", zk_root_path);
                    return;
                }

                /// The root node of a path that is checked has got nodes inside.
                /// The next attempt checks the path again, which tells what is wrong with it.
                if (keeper_path_conditions.is_checked && code == Coordination::Error::ZNOTEMPTY)
                {
                    LOG_INFO(log, "The root node {} has got nodes inside from another query at the same moment, will retry", zk_root_path);
                    return;
                }

                if (code != Coordination::Error::ZOK)
                    zkutil::KeeperMultiException::check(code, create_requests, create_responses);

                table_status = TableStatus::VALID;
                /// we are the first table created for the specified Keeper path, i.e. we are the first replica
                success = true;
            });

        if (success)
            return;
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Cannot create metadata for table, because it is removed concurrently or because "
        "of wrong zk_root_path ({})",
        zk_root_path);
}

class ReadFromKeeperMap : public SourceStepWithFilter
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromKeeperMap"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    void applyFilters(ActionDAGNodes added_filter_nodes) override;
    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

    ReadFromKeeperMap(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        const StorageKeeperMap & storage_,
        size_t max_block_size_,
        size_t num_streams_,
        bool with_version_column_)
        : SourceStepWithFilter(std::move(sample_block), column_names_, query_info_, storage_snapshot_, context_)
        , storage(storage_)
        , max_block_size(max_block_size_)
        , num_streams(num_streams_)
        , with_version_column(with_version_column_)
    {
    }

private:
    const StorageKeeperMap & storage;

    size_t max_block_size;
    size_t num_streams;
    bool with_version_column;

    FieldVectorPtr keys;
    bool all_scan = true;

    template<typename KeyContainerPtr>
    void initializePipelineImpl(QueryPipelineBuilder & pipeline, KeyContainerPtr key_container);

    [[nodiscard]] Strings getAllKeys() const;
};

VirtualColumnsDescription StorageKeeperMap::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral(String(version_column_name), make_intrusive<DataTypeInt32>(), "", VirtualsMaterializationPlace::Reader);
    return desc;
}

bool StorageKeeperMap::isMetadataStringCompatible(
    const std::string & zk_metadata_string,
    const std::string & local_metadata_string,
    bool throw_on_error) const
{
    if (zk_metadata_string == local_metadata_string)
        return true;

    const std::string_view metadata_format_version_prefix = "KeeperMap metadata format version: 1\ncolumns: ";
    const std::string_view primary_key_header = "\nprimary key: ";

    /// The stored value is untrusted: anything with write access to the Keeper path can leave arbitrary
    /// bytes there, and a caller that did not ask for errors must still get an answer.
    bool columns_equal = false;
    try
    {
        if (!zk_metadata_string.starts_with(metadata_format_version_prefix))
            throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "Invalid KeeperMap metadata format version or columns definition in ZK: {}", zk_metadata_string);

        if (!local_metadata_string.starts_with(metadata_format_version_prefix))
            throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "Invalid local KeeperMap metadata format version or columns definition: {}", local_metadata_string);

        auto zk_pk_pos = zk_metadata_string.find(primary_key_header, metadata_format_version_prefix.size());
        if (zk_pk_pos == std::string::npos)
            throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "Invalid KeeperMap metadata format version or primary key definition in ZK: {}", zk_metadata_string);

        auto local_pk_pos = local_metadata_string.find(primary_key_header, metadata_format_version_prefix.size());
        if (local_pk_pos == std::string::npos)
            throw Exception(ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED, "Invalid local KeeperMap metadata format version or primary key definition: {}", local_metadata_string);

        auto local_columns = ColumnsDescription::parse(local_metadata_string.substr(metadata_format_version_prefix.size(), local_pk_pos + 1 - metadata_format_version_prefix.size()));
        auto zk_columns = ColumnsDescription::parse(zk_metadata_string.substr(metadata_format_version_prefix.size(), zk_pk_pos + 1 - metadata_format_version_prefix.size()));

        /// Comment may be added later with ALTER command, and since we don't update metadata during ALTER, we should not compare comments
        columns_equal = zk_columns.toString(/*include_comments=*/ false) == local_columns.toString(/*include_comments=*/ false);

        auto zk_pk = zk_metadata_string.substr(zk_pk_pos + primary_key_header.size());
        auto local_pk = local_metadata_string.substr(local_pk_pos + primary_key_header.size());

        if (zk_pk == local_pk)
        {
            if (columns_equal)
                return true;
        }
        else if (columns_equal)
        {
            const auto canonical_zk_pk = tryCanonicalPrimaryKey(zk_pk);
            const auto canonical_local_pk = tryCanonicalPrimaryKey(local_pk);
            if (canonical_zk_pk && canonical_local_pk && *canonical_zk_pk == *canonical_local_pk)
                return true;
        }
    }
    catch (const std::bad_alloc &)
    {
        /// `operator new` signals allocation failure by throwing this directly, so it carries no error code.
        throw;
    }
    catch (...)
    {
        if (throw_on_error)
            throw;

        /// A failure to allocate says nothing about the stored bytes, and the invalid-metadata verdict is
        /// cached for the lifetime of the table, so reporting one as corruption would strand a healthy
        /// table until restart.
        const auto code = getCurrentExceptionCode();
        if (code == ErrorCodes::MEMORY_LIMIT_EXCEEDED || code == ErrorCodes::CANNOT_ALLOCATE_MEMORY)
            throw;

        tryLogCurrentException(
            log,
            fmt::format("Cannot parse metadata of path {}, will treat the table as having invalid metadata", zk_root_path),
            LogsLevel::warning);
        return false;
    }

    if (throw_on_error)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Path {} is already used but the stored {} definition doesn't match. Stored metadata: {}, local metadata: {}",
            zk_root_path,
            columns_equal ? "primary key" : "columns",
            zk_metadata_string,
            local_metadata_string);
    }

    LOG_WARNING(
        log,
        "Path {} is already used but the stored {} definition doesn't match. Stored metadata: {}, local metadata: {}. "
        "Will use stored metadata",
        zk_root_path,
        columns_equal ? "primary key" : "columns",
        zk_metadata_string,
        local_metadata_string);

    return false;
}


void StorageKeeperMap::readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context_,
        QueryProcessingStage::Enum /*processed_stage*/,
        size_t max_block_size,
        size_t num_streams)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::read");
    checkTable<true>(context_);
    storage_snapshot->check(column_names);
    Block sample_block = storage_snapshot->metadata->getSampleBlock();

    bool with_version_column = false;
    for (const auto & column : column_names)
    {
        if (column == version_column_name)
        {
            with_version_column = true;
            break;
        }
    }

    if (with_version_column)
        sample_block.insert({DataTypeInt32{}.createColumn(),
                    make_intrusive<DataTypeInt32>(), std::string{version_column_name}});

    auto reading = std::make_unique<ReadFromKeeperMap>(
        column_names, query_info, storage_snapshot, context_, std::make_shared<const Block>(std::move(sample_block)), *this, max_block_size, num_streams, with_version_column);

    query_plan.addStep(std::move(reading));
}

void ReadFromKeeperMap::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    auto component_guard = Coordination::setCurrentComponent("ReadFromKeeperMap::initializePipeline");
    if (all_scan)
        initializePipelineImpl(pipeline, std::make_shared<Strings>(getAllKeys()));
    else
        initializePipelineImpl(pipeline, keys);
}

void ReadFromKeeperMap::applyFilters(ActionDAGNodes added_filter_nodes)
{
    SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));

    const auto & sample_block = getOutputHeader();
    auto primary_key_data_type = sample_block->getByName(storage.primary_key).type;
    std::tie(keys, all_scan) = getFilterKeys(storage.primary_key, primary_key_data_type, filter_actions_dag.get(), context);
}

template<typename KeyContainerPtr>
void ReadFromKeeperMap::initializePipelineImpl(QueryPipelineBuilder & pipeline, KeyContainerPtr key_container)
{
    const auto & sample_block = getOutputHeader();

    if (key_container->empty())
    {
        pipeline.init(Pipe(std::make_shared<NullSource>(sample_block)));
        return;
    }

    ::sort(key_container->begin(), key_container->end());
    key_container->erase(std::unique(key_container->begin(), key_container->end()), key_container->end());

    Pipes pipes;

    size_t num_keys = key_container->size();
    size_t num_threads = std::min<size_t>(num_streams, key_container->size());

    chassert(num_keys <= std::numeric_limits<uint32_t>::max());
    chassert(num_threads <= std::numeric_limits<uint32_t>::max());

    for (size_t thread_idx = 0; thread_idx < num_threads; ++thread_idx)
    {
        size_t begin = num_keys * thread_idx / num_threads;
        size_t end = num_keys * (thread_idx + 1) / num_threads;

        using KeyContainer = typename KeyContainerPtr::element_type;
        pipes.emplace_back(std::make_shared<StorageKeeperMapSource<KeyContainer>>(
            storage, sample_block, max_block_size, key_container, key_container->begin() + begin, key_container->begin() + end, with_version_column, context));
    }
    pipeline.init(Pipe::unitePipes(std::move(pipes)));
}

Strings ReadFromKeeperMap::getAllKeys() const
{
    const auto & settings = context->getSettingsRef();
    ZooKeeperRetriesControl zk_retry{
        getName(),
        getLogger(getName()),
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            context->getProcessListElement()}};

    Strings children;
    zk_retry.retryLoop([&]
    {
        auto client = storage.getClient();
        children = client->getChildren(storage.zk_data_path);
    });

    return children;
}

void ReadFromKeeperMap::describeActions(FormatSettings & format_settings) const
{
    const std::string & prefix = format_settings.detail_prefix;
    if (!all_scan)
    {
        format_settings.out << prefix << "ReadType: GetKeys\n";
        format_settings.out << prefix << "Keys: " << keys->size() << '\n';
    }
    else
        format_settings.out << prefix << "ReadType: FullScan\n";
}

void ReadFromKeeperMap::describeActions(JSONBuilder::JSONMap & map) const
{
    if (!all_scan)
    {
        map.add("Read Type", "GetKeys");
        map.add("Keys", keys->size());
    }
    else
        map.add("Read Type", "FullScan");
}

SinkToStoragePtr StorageKeeperMap::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::write");
    checkTable<true>(local_context);
    return std::make_shared<StorageKeeperMapSink>(*this, std::make_shared<const Block>(metadata_snapshot->getSampleBlock()), local_context);
}

void StorageKeeperMap::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr local_context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::truncate");
    checkTable<true>(local_context);
    const auto & settings = local_context->getSettingsRef();
    ZooKeeperRetriesControl zk_retry{
        getName(),
        getLogger(getName()),
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            local_context->getProcessListElement()}};

    zk_retry.retryLoop([&]
    {
        auto client = getClient();
        client->tryRemoveChildrenRecursive(zk_data_path, true);
    });
}

String StorageKeeperMap::getRootPathWithPrefix(const String & path_prefix, const String & zk_root_path)
{
    if (path_prefix.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "KeeperMap is disabled because 'keeper_map_path_prefix' config is not defined");

    /// Plain concatenation: `fs::path` operator `/` drops the prefix when the right side is absolute (`//x`). The result always
    /// starts with the prefix, and Keeper does not resolve `.` and `..`, so the table cannot use nodes outside of the prefix.
    std::string_view prefix = path_prefix;
    while (prefix.ends_with('/'))
        prefix.remove_suffix(1);
    return String(prefix) + zk_root_path;
}

void StorageKeeperMap::dropTableFromZooKeeper(zkutil::ZooKeeperPtr zookeeper, const String & path_prefix_, String zk_root_path_, const String & uuid, LoggerPtr logger)
{
    zk_root_path_ = getRootPathWithPrefix(path_prefix_, zk_root_path_);

    String zk_data_path_to_remove = zk_root_path_ + "/data";

    String zk_metadata_path_to_remove = zk_root_path_ + "/metadata";
    String zk_tables_path_to_remove = zk_metadata_path_to_remove + "/tables";

    String zk_dropped_path_to_remove = zk_metadata_path_to_remove + "/dropped";
    String zk_dropped_lock_path_to_remove = zk_dropped_path_to_remove + "/lock";
    String zk_dropped_lock_version_path = zk_metadata_path_to_remove + "/drop_lock_version";

    LOG_INFO(logger, "Removing table data in ZooKeeper at {}", zk_root_path_);

    if (!zookeeper->exists(zk_root_path_))
    {
        LOG_INFO(logger, "Table at {} does not exist", zk_root_path_);
        return;
    }

    Strings tables;
    zookeeper->tryGetChildren(zk_tables_path_to_remove, tables);
    std::sort(tables.begin(), tables.end());

    for (const auto & table : tables)
    {
        if (table.starts_with(uuid))
        {
            LOG_INFO(logger, "Removing table {} in /tables", table);
            auto code = zookeeper->tryRemove(zkutil::joinZooKeeperPath(zk_tables_path_to_remove, table));
            if (code == Coordination::Error::ZNONODE)
                throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Table at {} is already started to be removed by another replica right now", zk_root_path_);
        }
    }

    Coordination::Requests ops;
    Coordination::Responses responses;

    /// Previous drop attempts might have failed
    if (zookeeper->exists(zk_tables_path_to_remove))
        ops.emplace_back(zkutil::makeRemoveRequest(zk_tables_path_to_remove, -1));

    if (!zookeeper->exists(zk_dropped_path_to_remove))
        ops.emplace_back(zkutil::makeCreateRequest(zk_dropped_path_to_remove, "", zkutil::CreateMode::Persistent));

    if (!zookeeper->exists(zk_dropped_lock_version_path))
        ops.emplace_back(zkutil::makeCreateRequest(zk_dropped_lock_version_path, "", zkutil::CreateMode::Persistent));

    ops.emplace_back(zkutil::makeCreateRequest(zk_dropped_lock_path_to_remove, "", zkutil::CreateMode::Ephemeral));
    auto code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNOTEMPTY)
        return;

    if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Table at {} is already started to be removed by another replica right now", zk_root_path_);

    zkutil::KeeperMultiException::check(code, ops, responses);

    auto drop_lock = zkutil::EphemeralNodeHolder::existing(zk_dropped_lock_path_to_remove, *zookeeper);
    if (!dropTableData(zookeeper, drop_lock, zk_data_path_to_remove, zk_metadata_path_to_remove, zk_dropped_path_to_remove, zk_dropped_lock_version_path, zk_root_path_, logger))
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Table at {} is already started to be removed by another replica right now", zk_root_path_);
}

bool StorageKeeperMap::dropTableData(zkutil::ZooKeeperPtr zookeeper, const zkutil::EphemeralNodeHolder::Ptr & metadata_drop_lock)
{
    return dropTableData(zookeeper, metadata_drop_lock, zk_data_path, zk_metadata_path, zk_dropped_path, zk_dropped_lock_version_path, zk_root_path, log);
}


bool StorageKeeperMap::dropTableData(
    zkutil::ZooKeeperPtr zookeeper,
    const zkutil::EphemeralNodeHolder::Ptr & metadata_drop_lock,
    const String & zk_data_path_,
    const String & zk_metadata_path_,
    const String & zk_dropped_path_,
    const String & zk_dropped_lock_version_path_,
    const String & zk_root_path_,
    LoggerPtr logger)
{
    fiu_do_on(FailPoints::keepermap_fail_drop_data,
    {
        throw zkutil::KeeperException(Coordination::Error::ZOPERATIONTIMEOUT, "Manually triggered operation timeout");
    });
    auto throw_if_shutting_down = [&]
    {
        if (DatabaseCatalog::instance().isShuttingDown())
            throw Exception(
                ErrorCodes::TABLE_WAS_NOT_DROPPED,
                "Stopped removing the data of the table at {} because the server is shutting down",
                zk_root_path_);
    };
    bool remove_data_recursively = zookeeper->isFeatureEnabled(DB::KeeperFeatureFlag::REMOVE_RECURSIVE);
    if (!remove_data_recursively)
        zookeeper->tryRemoveChildrenRecursive(zk_data_path_, /*probably_flat=*/ true, zkutil::RemoveException{}, throw_if_shutting_down);

    bool completely_removed = false;
    Coordination::Requests ops;
    Coordination::Responses responses;
    auto remove_metadata = [&]
    {
        ops.clear();
        responses.clear();
        ops.emplace_back(zkutil::makeRemoveRequest(metadata_drop_lock->getPath(), -1));
        ops.emplace_back(zkutil::makeRemoveRequest(zk_dropped_path_, -1));
        if (remove_data_recursively)
            ops.emplace_back(zkutil::makeRemoveRecursiveRequest(*zookeeper, zk_data_path_, /*remove_nodes_limit=*/ 1000));
        else
            ops.emplace_back(zkutil::makeRemoveRequest(zk_data_path_, -1));
        ops.emplace_back(zkutil::makeRemoveRequest(zk_dropped_lock_version_path_, -1));
        ops.emplace_back(zkutil::makeRemoveRequest(zk_metadata_path_, -1));
        ops.emplace_back(zkutil::makeRemoveRequest(zk_root_path_, -1));
        return zookeeper->tryMulti(ops, responses);
    };

    auto code = remove_metadata();
    /// RemoveRecursive returns ZNOTEMPTY above its node limit.
    if (code == Coordination::Error::ZNOTEMPTY && remove_data_recursively)
    {
        remove_data_recursively = false;
        zookeeper->tryRemoveChildrenRecursive(zk_data_path_, /*probably_flat=*/ true, zkutil::RemoveException{}, throw_if_shutting_down);
        code = remove_metadata();
    }
    using enum Coordination::Error;
    switch (code)
    {
        case ZOK:
        {
            metadata_drop_lock->setAlreadyRemoved();
            completely_removed = true;
            LOG_INFO(logger, "Metadata ({}) and data ({}) was successfully removed from ZooKeeper", zk_metadata_path_, zk_data_path_);
            break;
        }
        case ZNONODE:
        {
            size_t failed_op = zkutil::getFailedOpIndex(code, responses);
            LOG_ERROR(logger, "Got ZNONODE code while trying to drop {}", ops[failed_op]->getPath());
            throw Exception(ErrorCodes::LOGICAL_ERROR, "There is a race condition between creation and removal of metadata. It's a bug");
        }
        case ZNOTEMPTY:
            LOG_ERROR(logger, "Metadata was not completely removed from ZooKeeper");
            break;
        default:
            zkutil::KeeperMultiException::check(code, ops, responses);
            break;
    }
    return completely_removed;
}

void StorageKeeperMap::drop()
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::drop");
    auto current_table_status = getTableStatus(getContext());
    if (current_table_status == TableStatus::UNKNOWN)
    {
            static constexpr auto error_msg = "Failed to activate table because of connection issues. It will be activated "
                                              "once a connection is established and metadata is verified";
            throw Exception(ErrorCodes::INVALID_STATE, error_msg);
    }

    /// if only column metadata is wrong we can still drop the table correctly
    if (current_table_status == TableStatus::INVALID_METADATA)
        return;

    auto client = getClient();

    // we allow ZNONODE in case we got hardware error on previous drop
    if (auto code = client->tryRemove(zk_table_path); code == Coordination::Error::ZNOTEMPTY)
    {
        throw zkutil::KeeperException(
            code, "{} contains children which shouldn't happen. Please DETACH the table if you want to delete it", zk_table_path);
    }

    std::vector<std::string> children;
    // if the tables_path is not found, some other table removed it
    // if there are children, some other tables are still using this path as storage
    if (auto code = client->tryGetChildren(zk_tables_path, children);
        code != Coordination::Error::ZOK || !children.empty())
        return;

    // used in private build
    bool do_not_drop_table_data_in_keeper = false;
#if CLICKHOUSE_CLOUD
    /// In case of Shared Catalog, table data in ZooKeeper will be dropped separately
    do_not_drop_table_data_in_keeper = SharedDatabaseCatalog::initialized() && SharedDatabaseCatalog::instance().isTableInLocalDropOrDetachQueue(getStorageID().uuid);
#endif
    if (do_not_drop_table_data_in_keeper)
        return;

    Coordination::Requests ops;
    Coordination::Responses responses;

    ops.emplace_back(zkutil::makeRemoveRequest(zk_tables_path, -1));
    ops.emplace_back(zkutil::makeCreateRequest(zk_dropped_path, "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(zk_dropped_lock_path, "", zkutil::CreateMode::Ephemeral));

    /// 'zk_dropped_lock_version_path' node was added in 25.1, so we need to check if it exists
    if (client->exists(zk_dropped_lock_version_path))
        ops.emplace_back(zkutil::makeSetRequest(zk_dropped_lock_version_path, table_unique_id, -1));
    else
        ops.emplace_back(zkutil::makeCreateRequest(zk_dropped_lock_version_path, table_unique_id, zkutil::CreateMode::Persistent));

    auto code = client->tryMulti(ops, responses);

    if (code == Coordination::Error::ZNONODE || code == Coordination::Error::ZNODEEXISTS)
    {
        LOG_INFO(log, "Metadata is being removed by another table");
        return;
    }
    if (code == Coordination::Error::ZNOTEMPTY)
    {
        LOG_WARNING(log, "Another table is using the same path, metadata will not be deleted");
        return;
    }
    if (code != Coordination::Error::ZOK)
        zkutil::KeeperMultiException::check(code, ops, responses);

    auto metadata_drop_lock = zkutil::EphemeralNodeHolder::existing(zk_dropped_lock_path, *client);
    dropTableData(client, metadata_drop_lock);
}

namespace
{

/// contains serialized key value pairs for all the data nodes used by this KeeperMap table
constexpr std::string_view backup_data_filename = "data.bin";

class KeeperMapBackup : public IBackupEntriesLazyBatch, boost::noncopyable
{
public:
    KeeperMapBackup(
        const std::string & data_zookeeper_path_,
        const std::string & data_path_in_backup,
        const TemporaryDataOnDiskScopePtr & tmp_data_,
        std::shared_ptr<WithRetries> with_retries_)
        : data_zookeeper_path(data_zookeeper_path_)
        , tmp_data(tmp_data_)
        , with_retries(std::move(with_retries_))
    {
        file_path = joinBackupPath(data_path_in_backup, backup_data_filename);
    }

private:
    size_t getSize() const override
    {
        return 1;
    }

    const String & getName(size_t i) const override
    {
        chassert(i == 0);
        return file_path;
    }

    BackupEntries generate() override
    {
        auto component_guard = Coordination::setCurrentComponent("KeeperMapBackup::generate");
        auto data_out = std::make_unique<TemporaryDataBuffer>(tmp_data);
        std::vector<std::string> data_children;
        with_retries->retryLoop("getKeeperMapDataKeys",
        [&](const WithRetries::FaultyKeeper & zk)
        {
            data_children = zk->getChildren(data_zookeeper_path);
        });

        const auto write_rows = [&](std::span<std::string> keys)
        {
            std::vector<std::string> keys_full_path;
            keys_full_path.reserve(keys.size());

            for (const auto & key : keys)
                keys_full_path.push_back(zkutil::joinZooKeeperPath(data_zookeeper_path, key));

            zkutil::ZooKeeper::MultiTryGetResponse data;
            with_retries->retryLoop("getKeeperMapDataKeys",
            [&](const WithRetries::FaultyKeeper & zk)
            {
                data = zk->tryGet(keys_full_path);
                data.waitForResponses();
            });

            for (size_t i = 0; i < keys.size(); ++i)
            {
                auto & child_data = data[i];
                if (child_data.error != Coordination::Error::ZOK)
                    continue;

                writeStringBinary(keys[i], *data_out);
                writeStringBinary(child_data.data, *data_out);
            }
        };

        auto max_multiread_size = with_retries->getKeeperSettings().batch_size_for_multiread;

        auto keys_it = data_children.begin();
        while (keys_it != data_children.end())
        {
            auto step = std::min(static_cast<UInt64>(std::distance(keys_it, data_children.end())), max_multiread_size);
            write_rows(std::span{keys_it, keys_it + step});
            keys_it = keys_it + step;
        }

        data_out->finishWriting();
        return {{file_path, std::make_shared<BackupEntryFromAppendOnlyFile>(std::move(data_out))}};
    }

    String data_zookeeper_path;
    TemporaryDataOnDiskScopePtr tmp_data;
    String file_path;
    std::shared_ptr<WithRetries> with_retries;
};
}

void StorageKeeperMap::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & /*partitions*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::backupData");
    auto coordination = backup_entries_collector.getBackupCoordination();
    coordination->addKeeperMapTable(zk_root_path, table_unique_id, data_path_in_backup);

    /// This task will be executed after all tables have registered their root zk path and the coordination is ready to
    /// assign each path to a single table only.
    auto post_collecting_task = [coordination, &backup_entries_collector, my_data_path_in_backup = data_path_in_backup, this]
    {
        auto local_component_guard = Coordination::setCurrentComponent("StorageKeeperMap::post_collecting_task");
        auto path_with_data = coordination->getKeeperMapDataPath(zk_root_path);
        if (path_with_data != my_data_path_in_backup)
        {
            std::string source_path = joinBackupPath(my_data_path_in_backup, backup_data_filename);
            std::string target_path = joinBackupPath(path_with_data, backup_data_filename);
            backup_entries_collector.addBackupEntries({{source_path, std::make_shared<BackupEntryReference>(std::move(target_path))}});
            return;
        }

        TemporaryDataOnDiskSettings tmp_data_settings;
        tmp_data_settings.buffer_size = backup_entries_collector.getContext()->getSettingsRef()[Setting::temporary_files_buffer_size];

        auto tmp_data = std::make_shared<TemporaryDataOnDiskScope>(backup_entries_collector.getContext()->getTempDataOnDisk(), tmp_data_settings);

        auto self = std::static_pointer_cast<StorageKeeperMap>(shared_from_this());
        auto with_retries = std::make_shared<WithRetries>
        (
            getLogger(fmt::format("StorageKeeperMapBackup ({})", getStorageID().getNameForLogs())),
            [self] { return self->getClient(); },
            BackupKeeperSettings(backup_entries_collector.getContext()),
            backup_entries_collector.getContext()->getProcessListElement()
        );

        backup_entries_collector.addBackupEntries(
            std::make_shared<KeeperMapBackup>(
                this->zk_data_path, path_with_data, tmp_data, std::move(with_retries))
                ->getBackupEntries());
    };

    backup_entries_collector.addPostTask(post_collecting_task);
}

void StorageKeeperMap::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & /*partitions*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::restoreDataFromBackup");
    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    if (!restorer.getRestoreCoordination()->acquireInsertingDataForKeeperMap(zk_root_path, table_unique_id))
    {
        /// Other table is already restoring the data for this Keeper path.
        /// Tables defined on the same path share data
        return;
    }

    auto with_retries = std::make_shared<WithRetries>
    (
        getLogger(fmt::format("StorageKeeperMapRestore ({})", getStorageID().getNameForLogs())),
        [&] { return getClient(); },
        BackupKeeperSettings(restorer.getContext()),
        restorer.getContext()->getProcessListElement()
    );

    bool allow_non_empty_tables = restorer.isNonEmptyTableAllowed();
    if (!allow_non_empty_tables)
    {
        Coordination::Stat data_stats;

        with_retries->retryLoop("checkKeeperMapData",
        [&](const WithRetries::FaultyKeeper & zk)
        {
            zk->get(zk_data_path, &data_stats);
        });

        if (data_stats.numChildren != 0)
            RestorerFromBackup::throwTableIsNotEmpty(getStorageID());
    }

    /// only 1 table should restore data for a single path
    restorer.addDataRestoreTask(
        [storage = std::static_pointer_cast<StorageKeeperMap>(shared_from_this()),
         backup,
         data_path_in_backup,
         with_retries,
         allow_non_empty_tables] { storage->restoreDataImpl(backup, data_path_in_backup, with_retries, allow_non_empty_tables); });
}

void StorageKeeperMap::restoreDataImpl(
    const BackupPtr & backup,
    const String & data_path_in_backup,
    std::shared_ptr<WithRetries> with_retries,
    bool allow_non_empty_tables)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::restoreDataImpl");
    const auto & table_id = toString(getStorageID().uuid);

    String data_file = joinBackupPath(data_path_in_backup, backup_data_filename);

    if (!backup->fileExists(data_file))
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", data_file);

    CompressedReadBufferFromFile compressed_in{backup->readFile(data_file)};

    auto max_multi_size = with_retries->getKeeperSettings().batch_size_for_multi;

    Coordination::Requests create_requests;
    const auto flush_create_requests = [&]
    {
        with_retries->retryLoop("addKeeperMapData",
        [&](const WithRetries::FaultyKeeper & zk)
        {
            Coordination::Responses create_responses;
            if (auto res = zk->tryMulti(create_requests, create_responses);
                res != Coordination::Error::ZOK && res != Coordination::Error::ZNODEEXISTS)
                throw zkutil::KeeperMultiException(res, create_requests, create_responses);
        });
    };

    while (!compressed_in.eof())
    {
        std::string key;
        std::string value;
        readStringBinary(key, compressed_in);
        readStringBinary(value, compressed_in);

        /// Plain concatenation: `fs::path` operator `/` drops the data path when the key from the backup starts with '/'.
        const String key_path = zk_data_path + "/" + key;

        /// if a table can be non empty we can have conflicting keys so we need to do single create for each row
        if (allow_non_empty_tables)
        {
            with_retries->retryLoop("addKeeperMapData",
            [&](const WithRetries::FaultyKeeper & zk)
            {
                if (auto res = zk->tryCreate(key_path, value, zkutil::CreateMode::Persistent);
                    res != Coordination::Error::ZOK && res != Coordination::Error::ZNODEEXISTS)
                    throw zkutil::KeeperException::fromPath(res, key_path);
            });
        }
        /// otherwise we can do multi requests
        else
        {
            create_requests.push_back(zkutil::makeCreateRequest(key_path, value, zkutil::CreateMode::Persistent));

            if (create_requests.size() == max_multi_size)
            {
                flush_create_requests();
                create_requests.clear();
            }
        }
    }

    if (!create_requests.empty())
        flush_create_requests();
}

zkutil::ZooKeeperPtr StorageKeeperMap::getClient() const
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::getClient");
    std::lock_guard lock{zookeeper_mutex};
    if (!zookeeper_client || zookeeper_client->expired())
    {
        zookeeper_client = nullptr;
        if (zookeeper_name == "default")
            zookeeper_client = getContext()->getZooKeeper();
        else
            zookeeper_client = getContext()->getAuxiliaryZooKeeper(zookeeper_name);

        zookeeper_client->sync(zk_root_path);
    }

    return zookeeper_client;
}

const std::string & StorageKeeperMap::dataPath() const
{
    return zk_data_path;
}

std::string StorageKeeperMap::fullPathForKey(const std::string_view key) const
{
    return zkutil::joinZooKeeperPath(zk_data_path, key);
}

UInt64 StorageKeeperMap::keysLimit() const
{
    return keys_limit;
}

StorageKeeperMap::TableStatus StorageKeeperMap::getTableStatus(const ContextPtr & local_context) const
{
    std::lock_guard lock{init_mutex};
    if (table_status != TableStatus::UNKNOWN)
    {
        if (table_status == TableStatus::VALID && name_in_keeper_is_outdated)
        {
            std::lock_guard name_lock(name_in_keeper_mutex);
            writeNameToKeeper();
        }
        return table_status;
    }

    [&]
    {
        try
        {
            const auto & settings = local_context->getSettingsRef();
            ZooKeeperRetriesControl zk_retry{
                getName(),
                getLogger(getName()),
                ZooKeeperRetriesInfo{
                    settings[Setting::keeper_max_retries],
                    settings[Setting::keeper_retry_initial_backoff_ms],
                    settings[Setting::keeper_retry_max_backoff_ms],
                    local_context->getProcessListElement()}};

            zk_retry.retryLoop([&]
            {
                auto client = getClient();

                Coordination::Stat metadata_stat;
                auto stored_metadata_string = client->get(zk_metadata_path, &metadata_stat);

                if (metadata_stat.numChildren == 0)
                {
                    table_status = TableStatus::INVALID_KEEPER_STRUCTURE;
                    return;
                }

                if (!isMetadataStringCompatible(stored_metadata_string, metadata_string, /*throw_on_error=*/ false))
                {
                    table_status = TableStatus::INVALID_METADATA;
                    return;
                }

                // validate all metadata and data nodes are present
                Coordination::Requests requests;
                requests.push_back(zkutil::makeCheckRequest(zk_table_path, -1));
                requests.push_back(zkutil::makeCheckRequest(zk_data_path, -1));
                requests.push_back(zkutil::makeCheckRequest(zk_dropped_path, -1));

                Coordination::Responses responses;
                client->tryMulti(requests, responses);

                table_status = TableStatus::INVALID_KEEPER_STRUCTURE;
                if (responses[0]->error != Coordination::Error::ZOK)
                {
                    LOG_ERROR(log, "Table node ({}) is missing", zk_table_path);
                    return;
                }

                if (responses[1]->error != Coordination::Error::ZOK)
                {
                    LOG_ERROR(log, "Data node ({}) is missing", zk_data_path);
                    return;
                }

                if (responses[2]->error == Coordination::Error::ZOK)
                {
                    LOG_ERROR(log, "Tables with root node {} are being dropped", zk_root_path);
                    return;
                }

                table_status = TableStatus::VALID;
            });

            /// A table created by a version that does not write the name, or renamed while Keeper was not available.
            if (table_status == TableStatus::VALID)
            {
                std::lock_guard name_lock(name_in_keeper_mutex);
                writeNameToKeeper();
            }
        }
        catch (const Coordination::Exception & e)
        {
            tryLogCurrentException(log);

            if (!Coordination::isHardwareError(e.code))
                table_status = TableStatus::INVALID_KEEPER_STRUCTURE;
        }
    }();

    return table_status;
}

Chunk StorageKeeperMap::getByKeys(const ColumnsWithTypeAndName & keys, const Names &, PaddedPODArray<UInt8> & null_map, IColumn::Offsets & /* out_offsets */) const
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::getByKeys");

    if (keys.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "StorageKeeperMap supports only one key, got: {}", keys.size());

    /// `StorageMetadataHandle` owns the snapshot, so it has to be bound to a named local:
    /// `operator->` is deleted on a temporary.
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto pk_type = metadata_snapshot->getSampleBlock().getByName(primary_key).type;
    /// `null_map` is an output parameter, so start from a clean state: `resize_fill` alone would keep
    /// pre-existing values if the caller passed an already sized array.
    null_map.clear();
    null_map.resize_fill(keys[0].column->size(), 1);
    auto raw_keys = serializeKeysToRawString(keys[0], pk_type, &null_map);

    if (raw_keys.size() != keys[0].column->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Assertion failed: {} != {}", raw_keys.size(), keys[0].column->size());

    for (auto & raw_key : raw_keys)
        raw_key = base64Encode(raw_key, /* url_encoding */ true);

    return getBySerializedKeys(raw_keys, &null_map, /* version_column */ false, getContext());
}

Chunk StorageKeeperMap::getBySerializedKeys(
    const std::span<const std::string> keys, PaddedPODArray<UInt8> * null_map, bool with_version, const ContextPtr & local_context) const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    Block sample_block = metadata_snapshot->getSampleBlock();
    MutableColumns columns = sample_block.cloneEmptyColumns();
    MutableColumnPtr version_column = nullptr;

    if (with_version)
        version_column = ColumnVector<Int32>::create();

    size_t primary_key_pos = getPrimaryKeyPos(sample_block, getPrimaryKey());

    if (null_map && null_map->size() != keys.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "StorageKeeperMap::getBySerializedKeys: null_map size {} does not match keys size {}",
            null_map->size(), keys.size());

    Strings full_key_paths;
    full_key_paths.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i)
    {
        if (null_map && !(*null_map)[i])
        {
            /// Use a placeholder path; the result will be discarded below.
            full_key_paths.emplace_back(fullPathForKey({}));
            continue;
        }
        full_key_paths.emplace_back(fullPathForKey(keys[i]));
    }

    const auto & settings = local_context->getSettingsRef();
    ZooKeeperRetriesControl zk_retry{
        getName(),
        getLogger(getName()),
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            local_context->getProcessListElement()}};

    zkutil::ZooKeeper::MultiTryGetResponse values;
    zk_retry.retryLoop([&]{
        auto client = getClient();
        values = client->tryGet(full_key_paths);
    });

    for (size_t i = 0; i < keys.size(); ++i)
    {
        if (null_map && !(*null_map)[i])
        {
            for (size_t col_idx = 0; col_idx < sample_block.columns(); ++col_idx)
                columns[col_idx]->insert(sample_block.getByPosition(col_idx).type->getDefault());

            if (version_column)
                version_column->insert(-1);
            continue;
        }

        auto response = values[i];

        Coordination::Error code = response.error;

        if (code == Coordination::Error::ZOK)
        {
            fillColumns(base64Decode(keys[i], true), response.data, primary_key_pos, sample_block, columns);

            if (version_column)
                version_column->insert(response.stat.version);
        }
        else if (code == Coordination::Error::ZNONODE)
        {
            if (null_map)
            {
                (*null_map)[i] = 0;
                for (size_t col_idx = 0; col_idx < sample_block.columns(); ++col_idx)
                    columns[col_idx]->insert(sample_block.getByPosition(col_idx).type->getDefault());

                if (version_column)
                    version_column->insert(-1);
            }
        }
        else
        {
            throw DB::Exception(ErrorCodes::KEEPER_EXCEPTION, "Failed to fetch value: {}", code);
        }
    }

    size_t num_rows = columns.at(0)->size();

    if (version_column)
        columns.push_back(std::move(version_column));

    return Chunk(std::move(columns), num_rows);
}

Block StorageKeeperMap::getSampleBlock(const Names &) const
{
    auto metadata = getInMemoryMetadataPtr(getContext(), false);
    return metadata->getSampleBlock();
}

void StorageKeeperMap::checkTableCanBeRenamed(const StorageID & new_name) const
{
    verifyTableId(new_name);
}

void StorageKeeperMap::rename(const String & /*new_path_to_table_data*/, const StorageID & new_table_id)
{
    checkTableCanBeRenamed(new_table_id);

    /// A rename in a database with UUIDs does not call this method, and the database does the same around the rename.
    NamesOfRenamedTablesInKeeper names_in_keeper(getContext());
    names_in_keeper.withdraw(shared_from_this());

    renameInMemory(new_table_id);

    names_in_keeper.publish();
}

void StorageKeeperMap::withdrawNameInKeeper() const
{
    /// The name is read and written under the mutex: the last write has the last name.
    std::lock_guard lock(name_in_keeper_mutex);

    /// From now on the node is written without the name, by whoever writes it.
    name_in_keeper_is_withdrawn = true;

    try
    {
        writeNameToKeeperOrThrow();
    }
    catch (...)
    {
        /// The table is not going to be renamed. A request that has failed could reach Keeper,
        /// so the name is written once more: `name_in_keeper_is_outdated` is set.
        name_in_keeper_is_withdrawn = false;
        throw;
    }
}

void StorageKeeperMap::updateNameInKeeper(bool is_renamed) const
{
    /// The name is read and written under the mutex: the last write has the last name.
    std::lock_guard lock(name_in_keeper_mutex);

    /// The table has been renamed, so the users know it by the name that it has.
    if (is_renamed)
        published_table_name.clear();

    name_in_keeper_is_withdrawn = false;
    writeNameToKeeper();
}

void StorageKeeperMap::writeNameToKeeper() const
{
    try
    {
        writeNameToKeeperOrThrow();
    }
    catch (...)
    {
        LOG_WARNING(log, "Cannot update the name of the table in Keeper (the node {}): {}", zk_table_path, getCurrentExceptionMessage(false));
    }
}

void StorageKeeperMap::writeNameToKeeperOrThrow() const
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::writeNameToKeeper");

    /// A table that is being renamed has no name in Keeper: its node is empty,
    /// as the node of a table of a version that does not write the name.
    String name_for_keeper;
    if (!name_in_keeper_is_withdrawn)
    {
        const auto table_id = getStorageID();
        name_for_keeper = formatKeeperPathOwner(
            KeeperPathKind::KeeperMapTable,
            table_id.database_name,
            published_table_name.empty() ? table_id.table_name : published_table_name);
    }

    /// If the write fails, it is repeated when the table is used the next time.
    name_in_keeper_is_outdated = true;

    fiu_do_on(FailPoints::keeper_path_fail_to_publish_table_name,
    {
        if (!name_in_keeper_is_withdrawn)
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before the name of the table is written to Keeper");
    });

    auto client = getClient();
    String name_in_keeper;
    if (client->tryGet(zk_table_path, name_in_keeper) && name_in_keeper != name_for_keeper)
        client->set(zk_table_path, name_for_keeper);

    name_in_keeper_is_outdated = false;
}

void StorageKeeperMap::checkMutationIsPossible(const MutationCommands & commands, const Settings & /*settings*/) const
{
    if (commands.empty())
        return;

    if (commands.size() > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mutations cannot be combined for KeeperMap");

    const auto command_type = commands.front().type;
    if (command_type != MutationCommand::Type::UPDATE && command_type != MutationCommand::Type::DELETE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only DELETE and UPDATE mutation supported for KeeperMap");
}

void StorageKeeperMap::mutate(const MutationCommands & commands, ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageKeeperMap::mutate");
    checkTable<true>(local_context);

    if (commands.empty())
        return;

    bool strict = local_context->getSettingsRef()[Setting::keeper_map_strict_mode];

    chassert(commands.size() == 1);

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    auto storage = getStorageID();
    auto storage_ptr = DatabaseCatalog::instance().getTable(storage, local_context);

    auto mutation_columns = metadata_snapshot->getColumns().getNamesOfPhysical();
    mutation_columns.push_back(String(version_column_name));

    if (commands.front().type == MutationCommand::Type::DELETE)
    {
        MutationsInterpreter::Settings mutation_settings(true);
        mutation_settings.return_all_columns = true;
        mutation_settings.return_mutated_rows = true;

        auto interpreter = std::make_unique<MutationsInterpreter>(
            storage_ptr,
            metadata_snapshot,
            commands,
            mutation_columns,
            local_context,
            mutation_settings);

        auto pipeline = QueryPipelineBuilder::getPipeline(interpreter->execute());
        PullingPipelineExecutor executor(pipeline);

        auto header = interpreter->getUpdatedHeader();
        auto primary_key_pos = header.getPositionByName(primary_key);
        auto version_position = header.getPositionByName(std::string{version_column_name});

        const auto & settings = local_context->getSettingsRef();
        ZooKeeperRetriesInfo retries_info{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            local_context->getProcessListElement()};

        /// In strict mode the delete has to be atomic with respect to the versions read by the mutation scan, so the
        /// requests of every block are accumulated here and sent as a single `multi` request once the scan is over.
        /// Committing block by block would leave the earlier blocks deleted when a later block hits a conflict.
        Coordination::Requests strict_delete_requests;

        Block block;
        while (executor.pull(block))
        {
            auto & column_type_name = block.getByPosition(primary_key_pos);
            auto column = column_type_name.column;
            auto size = column->size();


            WriteBufferFromOwnString wb_key;
            Coordination::Requests delete_requests;

            for (size_t i = 0; i < size; ++i)
            {
                int32_t version = -1;
                if (strict)
                {
                    const auto & version_column = block.getByPosition(version_position).column;
                    version = assert_cast<const ColumnVector<Int32> &>(*version_column).getData()[i];
                }

                wb_key.restart();

                column_type_name.type->getDefaultSerialization()->serializeBinary(*column, i, wb_key, getDefaultFormatSettings());
                delete_requests.emplace_back(zkutil::makeRemoveRequest(fullPathForKey(base64Encode(wb_key.str(), true)), version));
            }

            if (strict)
            {
                strict_delete_requests.insert(
                    strict_delete_requests.end(),
                    std::make_move_iterator(delete_requests.begin()),
                    std::make_move_iterator(delete_requests.end()));
                continue;
            }

            Coordination::Responses responses;
            ZooKeeperRetriesControl zk_retry{getName(), getLogger(getName()), retries_info};

            Coordination::Error status = {};

            /// Lets a test modify the keys behind our back after the block has been read.
            FailPointInjection::pauseFailPoint(FailPoints::keeper_map_delete_pause_before_multi);

            zk_retry.retryLoop([&]
            {
                auto client = getClient();
                status = client->tryMulti(delete_requests, responses, /* check_session_valid */ true);
            });

            if (status == Coordination::Error::ZOK)
                continue;

            if (status != Coordination::Error::ZNONODE)
                throw zkutil::KeeperMultiException(status, delete_requests, responses);

            LOG_INFO(log, "Failed to delete all nodes at once, will try one by one");

            for (const auto & delete_request : delete_requests)
            {
                zk_retry.retryLoop([&]
                {
                    auto client = getClient();
                    status = client->tryRemove(delete_request->getPath());
                });

                if (status != Coordination::Error::ZOK && status != Coordination::Error::ZNONODE)
                    throw zkutil::KeeperException::fromPath(status, delete_request->getPath());
            }
        }

        if (!strict_delete_requests.empty())
        {
            Coordination::Responses responses;
            ZooKeeperRetriesControl zk_retry{getName(), getLogger(getName()), retries_info};

            Coordination::Error status = {};

            /// Lets a test modify the keys behind our back after every block (and its versions) has been read.
            FailPointInjection::pauseFailPoint(FailPoints::keeper_map_delete_pause_before_multi);

            zk_retry.retryLoop([&]
            {
                auto client = getClient();
                status = client->tryMulti(strict_delete_requests, responses, /* check_session_valid */ true);
            });

            /// Any failure, including `ZNONODE`, is surfaced as is. Retrying key by key would drop the version checks
            /// and could remove a row that another session has updated in the meantime, and skipping the failed keys
            /// would apply the delete partially - both contradict the documented strict mode guarantee.
            if (status != Coordination::Error::ZOK)
                throw zkutil::KeeperMultiException(status, strict_delete_requests, responses);
        }

        return;
    }

    chassert(commands.front().type == MutationCommand::Type::UPDATE);
    auto alter = commands.front().ast();
    if (getColumnToUpdateExpression(*alter).contains(primary_key))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Primary key cannot be updated (cannot update column {})", primary_key);

    MutationsInterpreter::Settings settings(true);
    settings.return_all_columns = true;
    settings.return_mutated_rows = true;

    auto interpreter = std::make_unique<MutationsInterpreter>(
        storage_ptr,
        metadata_snapshot,
        commands,
        mutation_columns,
        local_context,
        settings);

    auto pipeline = QueryPipelineBuilder::getPipeline(interpreter->execute());
    PullingPipelineExecutor executor(pipeline);

    auto sink = std::make_shared<StorageKeeperMapSink>(*this, executor.getSharedHeader(), local_context);

    Block block;
    while (executor.pull(block))
    {
        auto chunk = Chunk(block.getColumns(), block.rows());
        sink->consume(chunk);
    }

    sink->finalize<true>(strict);
}

namespace
{

StoragePtr create(const StorageFactory::Arguments & args)
{
    ASTs & engine_args = args.engine_args;
    if (engine_args.empty() || engine_args.size() > 2)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage KeeperMap requires 1-3 arguments:\n"
            "zk_root_path: path in the Keeper where the values will be stored (required)\n"
            "keys_limit: number of keys allowed to be stored, 0 is no limit (default: 0)");

    engine_args[0] = evaluateConstantExpressionAsLiteral(engine_args[0], args.getLocalContext());
    auto zk_root_path = checkAndGetLiteralArgument<std::string>(engine_args[0], "zk_root_path");

    UInt64 keys_limit = 0;
    if (engine_args.size() > 1)
        keys_limit = checkAndGetLiteralArgument<UInt64>(engine_args[1], "keys_limit");

    if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()) && args.columns.hasNotAlias(String(version_column_name)))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Cannot create table with column '{}' for KeeperMap engine because it is reserved for a virtual column. Use another name",
            version_column_name);

    StorageInMemoryMetadata metadata;
    metadata.setColumns(args.columns);
    metadata.setConstraints(args.constraints);
    metadata.setComment(args.comment);

    if (!args.storage_def->primary_key)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "StorageKeeperMap requires one column in primary key");

    metadata.primary_key = KeyDescription::getKeyFromAST(args.storage_def->primary_key->ptr(), metadata.columns, {}, args.getContext());
    auto primary_key_names = metadata.getColumnsRequiredForPrimaryKey();
    if (primary_key_names.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "StorageKeeperMap requires one column in primary key");

    /// The path may be the one of another table. Only a definition that the user supplies now is checked.
    /// A path that is not valid is refused by the constructor.
    /// The table repeats the check before it creates the path, and if it finds out that it is one more table
    /// over a path that is in use.
    KeeperPathClaim keeper_path_claim{.table_name = args.getPublishedTableName(), .check_access = {}};
    if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()))
    {
        const String path = zkutil::extractZooKeeperPath(zk_root_path, /* check_starts_with_slash= */ false);
        if (path.starts_with('/'))
        {
            keeper_path_claim.check_access = [local_context = args.getLocalContext(),
                zookeeper_name = zkutil::extractZooKeeperName(zk_root_path),
                path_with_prefix = StorageKeeperMap::getRootPathWithPrefix(
                    args.getContext()->getConfigRefSlow().getString("keeper_map_path_prefix", ""), path),
                database_name = args.table_id.database_name,
                table_name = args.getPublishedTableName()]
            {
                return checkAccessToKeeperPath(
                    local_context, zookeeper_name, path_with_prefix, KeeperPathKind::KeeperMapTable, database_name, table_name);
            };
            keeper_path_claim.check_access();
        }
    }

    // used in private build
#if CLICKHOUSE_CLOUD
    const auto & client_info = args.getLocalContext()->getClientInfo();
    bool override_metadata = client_info.is_shared_catalog_internal && !SharedDatabaseCatalog::isInitialQuery(args.getLocalContext());
#else
    bool override_metadata = false;
#endif

    return std::make_shared<StorageKeeperMap>(
        args.getContext(), args.table_id, metadata, args.query.attach, isFreshDefinition(args.mode), primary_key_names[0], zk_root_path, keys_limit, override_metadata, keeper_path_claim); // STYLE_CHECK_ALLOW_ATTACH_FLAG
}

}

void registerStorageKeeperMap(StorageFactory & factory);
void registerStorageKeeperMap(StorageFactory & factory)
{
    factory.registerStorage(
        "KeeperMap",
        create,
        SecretArgumentsSpec{},
        {
            .supports_sort_order = true,
        },
        Documentation{
            .description = R"DOCS_MD(
This engine allows you to use Keeper/ZooKeeper cluster as consistent key-value store with linearizable writes and sequentially consistent reads.

To enable KeeperMap storage engine, you need to define a ZooKeeper path where the tables will be stored using `<keeper_map_path_prefix>` config.

For example:

```xml
<clickhouse>
    <keeper_map_path_prefix>/keeper_map_tables</keeper_map_path_prefix>
</clickhouse>
```

where path can be any other valid ZooKeeper path.

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    name2 [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = KeeperMap(root_path, [keys_limit]) PRIMARY KEY(primary_key_name)
```

Engine parameters:

- `root_path` - ZooKeeper path where the `table_name` will be stored.
This path should not contain the prefix defined by `<keeper_map_path_prefix>` config because the prefix will be automatically appended to the `root_path`.
Additionally, format of `auxiliary_zookeeper_cluster_name:/some/path` is also supported where `auxiliary_zookeeper_cluster` is a ZooKeeper cluster defined inside `<auxiliary_zookeepers>` config.
By default, ZooKeeper cluster defined inside `<zookeeper>` config is used.
- `keys_limit` - number of keys allowed inside the table.
This limit is a soft limit and it can be possible that more keys will end up in the table for some edge cases.
- `primary_key_name` – any column name in the column list.
- `primary key` must be specified, it supports only one column in the primary key. The primary key will be serialized in binary as a `node name` inside ZooKeeper.
- columns other than the primary key will be serialized to binary in corresponding order and stored as a value of the resulting node defined by the serialized key.
- queries with key `equals` or `in` filtering will be optimized to multi keys lookup from `Keeper`, otherwise all values will be fetched.

Example:

```sql
CREATE TABLE keeper_map_table
(
    `key` String,
    `v1` UInt32,
    `v2` String,
    `v3` Float32
)
ENGINE = KeeperMap('/keeper_map_table', 4)
PRIMARY KEY key
```

with

```xml
<clickhouse>
    <keeper_map_path_prefix>/keeper_map_tables</keeper_map_path_prefix>
</clickhouse>
```

Each value, which is binary serialization of `(v1, v2, v3)`, will be stored inside `/keeper_map_tables/keeper_map_table/data/serialized_key` in `Keeper`.
Additionally, number of keys will have a soft limit of 4 for the number of keys.

If multiple tables are created on the same ZooKeeper path, the values are persisted until there exists at least 1 table using it.
As a result, it is possible to use `ON CLUSTER` clause when creating the table and sharing the data from multiple ClickHouse instances.
Of course, it's possible to manually run `CREATE TABLE` with same path on unrelated ClickHouse instances to have same data sharing effect.

## Supported operations {#supported-operations}

### Inserts {#inserts}

When new rows are inserted into `KeeperMap`, if the key does not exist, a new entry for the key is created.
If the key exists, and setting `keeper_map_strict_mode` is set to `true`, an exception is thrown, otherwise, the value for the key is overwritten.

Example:

```sql
INSERT INTO keeper_map_table VALUES ('some key', 1, 'value', 3.2);
```

### Deletes {#deletes}

Rows can be deleted using `DELETE` query or `TRUNCATE`.
If the key exists, and setting `keeper_map_strict_mode` is set to `true`, fetching and deleting data will succeed only if it can be executed atomically.

```sql
DELETE FROM keeper_map_table WHERE key LIKE 'some%' AND v1 > 1;
```

```sql
ALTER TABLE keeper_map_table DELETE WHERE key LIKE 'some%' AND v1 > 1;
```

```sql
TRUNCATE TABLE keeper_map_table;
```

### Updates {#updates}

Values can be updated using `ALTER TABLE` query. Primary key cannot be updated.
If setting `keeper_map_strict_mode` is set to `true`, fetching and updating data will succeed only if it's executed atomically.

```sql
ALTER TABLE keeper_map_table UPDATE v1 = v1 * 10 + 2 WHERE key LIKE 'some%' AND v3 > 3.1;
```

## Related content {#related-content}

- Blog: [Building a Real-time Analytics Apps with ClickHouse and Hex](https://clickhouse.com/blog/building-real-time-applications-with-clickhouse-and-hex-notebook-keeper-engine)
)DOCS_MD",
            .syntax = "ENGINE = KeeperMap(root_path[, keys_limit]) PRIMARY KEY(primary_key_name)",
        });
}

}
