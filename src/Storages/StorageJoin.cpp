#include <base/pathToString.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageSet.h>
#include <Storages/TableLockHolder.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Core/ColumnNumbers.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/hasNullable.h>
#include <Interpreters/joinDispatch.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/JoinParameters.h>
#include <Interpreters/castColumn.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/CurrentThread.h>
#include <Common/quoteString.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/BaseSettings.h>
#include <Core/Settings.h>
#include <Disks/DiskFromAST.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <Formats/NativeWriter.h>

#include <Compression/CompressedWriteBuffer.h>
#include <Processors/ISource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Poco/String.h>
#include <filesystem>
#include <unordered_set>


namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsBool any_join_distinct_right_table_keys;
    extern const SettingsBool join_any_take_last_row;
    extern const SettingsOverflowMode join_overflow_mode;
    extern const SettingsBool join_use_nulls;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_rows_in_join;
    extern const SettingsUInt64 max_bytes_in_join;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DEADLOCK_AVOIDED;
    extern const int INCOMPATIBLE_TYPE_OF_JOIN;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// The table stores every column as `Nullable` when a join of its kind returns the right columns as `Nullable`.
bool storesNullableColumns(bool use_nulls, JoinKind kind)
{
    return use_nulls && isLeftOrFull(kind);
}

JoinParametersPtr makeBuildParameters(
    const StorageMetadataHandle & metadata,
    const Names & key_names,
    bool use_nulls,
    SizeLimits limits,
    JoinKind kind,
    JoinStrictness strictness)
{
    for (const auto & key : key_names)
        if (!metadata->getColumns().hasPhysical(key))
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Key column ({}) does not exist in table declaration.", key);

    Block header = metadata->getSampleBlock();
    if (storesNullableColumns(use_nulls, kind))
        for (auto & column : header)
            JoinCommon::convertColumnToNullable(column);

    Block distinct_keys;
    JoinClauseSpec clause;
    for (const auto & key : key_names)
    {
        if (!distinct_keys.has(key))
            distinct_keys.insert(header.getByName(key));
        clause.keys.push_back({.left = distinct_keys.getPositionByName(key), .right = header.getPositionByName(key)});
    }

    auto spec = std::make_shared<JoinSpec>();
    spec->left_header = std::make_shared<const Block>(std::move(distinct_keys));
    spec->right_header = std::make_shared<const Block>(std::move(header));
    spec->result_header = std::make_shared<const Block>();
    spec->kind = kind;
    spec->strictness = strictness;
    spec->clauses.push_back(std::move(clause));

    auto parameters = std::make_shared<JoinParameters>();
    parameters->spec = std::move(spec);
    parameters->join_use_nulls = use_nulls;
    parameters->is_join_engine_table = true;
    /// The settings of a query do not change the build of the table.
    parameters->settings.join_algorithms = {JoinAlgorithm::HASH};
    parameters->settings.max_rows_in_join = limits.max_rows;
    parameters->settings.max_bytes_in_join = limits.max_bytes;
    parameters->settings.join_overflow_mode = limits.overflow_mode;
    return parameters;
}

/// Whether a join of the query can read a hash table that was built for a join of the engine.
bool canReadHashTableOf(const JoinSpec & engine, const JoinSpec & query)
{
    if (engine.kind == query.kind && engine.strictness == query.strictness)
        return true;

    /// Compatibility: old ANY INNER == new SEMI LEFT
    const auto is_left_semi = [](const JoinSpec & spec) { return isLeft(spec.kind) && spec.strictness == JoinStrictness::Semi; };
    const auto is_old_any_inner = [](const JoinSpec & spec) { return isInner(spec.kind) && spec.strictness == JoinStrictness::RightAny; };
    return (is_left_semi(engine) && is_old_any_inner(query)) || (is_old_any_inner(engine) && is_left_semi(query));
}

}

StorageJoin::StorageJoin(
    DiskPtr disk_,
    const String & relative_path_,
    const StorageID & table_id_,
    const Names & key_names_,
    bool use_nulls_,
    SizeLimits limits_,
    JoinKind kind_,
    JoinStrictness strictness_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    bool overwrite_,
    bool persistent_)
    : StorageSetOrJoinBase{disk_, relative_path_, table_id_, columns_, constraints_, comment, persistent_}
    , build_parameters(makeBuildParameters(
          getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false), key_names_, use_nulls_, limits_, kind_, strictness_))
    , overwrite(overwrite_)
    , join(createEmptyJoin())
{
    restore();
    optimizeUnlocked();
}

bool StorageJoin::useNulls() const
{
    return build_parameters->join_use_nulls;
}

const Block & StorageJoin::getStorageHeader() const
{
    return *build_parameters->spec->right_header;
}

Names StorageJoin::getKeyNames() const
{
    const auto & spec = *build_parameters->spec;
    return spec.getKeyNames(spec.getOnlyClause(), JoinTableSide::Right);
}

HashJoinPtr StorageJoin::createEmptyJoin() const
{
    /// Filled from one thread, then shared unchanged. A `SELECT` from the table can read only the serial map layout.
    return HashJoin::create(build_parameters, build_parameters->spec->right_header, HashJoinBuildLayout::oneBucket(1), overwrite);
}

RWLockImpl::LockHolder StorageJoin::lockTimed(
    const RWLock & lock, RWLockImpl::Type type, const String & query_id, std::chrono::milliseconds acquire_timeout) const
{
    auto holder = lock->getLock(type, query_id, acquire_timeout, /*throw_in_fast_path=*/ false);
    if (!holder)
        throw Exception(
            ErrorCodes::DEADLOCK_AVOIDED,
            "Cannot lock Join table {} for {}: a query with the same initial query id holds the lock, "
            "or the locking attempt timed out ({} ms). Owner query ids: {}",
            getStorageID().getNameForLogs(),
            type == RWLockImpl::Read ? "reading" : "writing",
            acquire_timeout.count(),
            lock->getOwnerQueryIdsDescription());
    return holder;
}

RWLockImpl::LockHolder StorageJoin::tryLockTimedWithContext(const RWLock & lock, RWLockImpl::Type type, ContextPtr context) const
{
    const String query_id = context ? context->getInitialQueryId() : RWLockImpl::NO_QUERY;
    const std::chrono::milliseconds acquire_timeout
        = context ? std::chrono::milliseconds(context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds()) : std::chrono::seconds(DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC);
    return lockTimed(lock, type, query_id, acquire_timeout);
}

RWLockImpl::LockHolder StorageJoin::tryLockForCurrentQueryTimedWithContext(const RWLock & lock, RWLockImpl::Type type, ContextPtr context)
{
    const String query_id = context ? context->getInitialQueryId() : RWLockImpl::NO_QUERY;
    const std::chrono::milliseconds acquire_timeout
        = context ? std::chrono::milliseconds(context->getSettingsRef()[Setting::lock_acquire_timeout].totalMilliseconds()) : std::chrono::seconds(DBMS_DEFAULT_LOCK_ACQUIRE_TIMEOUT_SEC);
    return lock->getLock(type, query_id, acquire_timeout, false);
}

SinkToStoragePtr StorageJoin::write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool /*async_insert*/)
{
    std::lock_guard mutate_lock(mutate_mutex);
    return StorageSetOrJoinBase::write(query, metadata_snapshot, context, /*async_insert=*/false);
}

bool StorageJoin::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & /* deduplicate_by_columns */,
    bool cleanup,
    ContextPtr context)
{

    if (partition)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Partition cannot be specified when optimizing table of type Join");

    if (final)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FINAL cannot be specified when optimizing table of type Join");

    if (deduplicate)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DEDUPLICATE cannot be specified when optimizing table of type Join");

    if (cleanup)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CLEANUP cannot be specified when optimizing table of type Join");

    std::lock_guard mutate_lock(mutate_mutex);
    TableLockHolder lock_holder = tryLockTimedWithContext(rwlock, RWLockImpl::Write, context);

    optimizeUnlocked();
    return true;
}

void StorageJoin::optimizeUnlocked()
{
    size_t current_bytes = join->getTotalByteCount();
    {
        /// Table data belongs to the server, not to the query releasing it.
        ServerOwnedMemoryScope table_data_not_charged_to_the_query;
        join->shrinkStoredBlocksToFit();
    }

    size_t optimized_bytes = join->getTotalByteCount();
    if (current_bytes > optimized_bytes)
        LOG_INFO(getLogger("StorageJoin"), "Optimized Join storage from {} to {} bytes", current_bytes, optimized_bytes);
}

void StorageJoin::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageJoin::truncate");
    std::lock_guard mutate_lock(mutate_mutex);
    TableLockHolder holder = tryLockTimedWithContext(rwlock, RWLockImpl::Write, context);

    if (disk->existsDirectory(path))
        disk->removeRecursive(path);
    else
        LOG_INFO(getLogger("StorageJoin"), "Path {} is already removed from disk {}", path, disk->getName());

    disk->createDirectories(path);
    disk->createDirectories(pathToGenericString(fs::path(path) / "tmp/"));

    increment = 0;
    {
        ServerOwnedMemoryScope table_data_not_charged_to_the_query;
        join = createEmptyJoin();
    }
}

void StorageJoin::checkMutationIsPossible(const MutationCommands & commands, const Settings & /* settings */) const
{
    for (const auto & command : commands)
        if (command.type != MutationCommand::DELETE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine Join supports only DELETE mutations");
}

void StorageJoin::mutate(const MutationCommands & commands, ContextPtr context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageJoin::mutate");
    /// Firstly acquire lock for mutation, that locks changes of data.
    /// We cannot acquire rwlock here, because read lock is needed
    /// for execution of mutation interpreter.
    std::lock_guard mutate_lock(mutate_mutex);

    constexpr auto tmp_backup_file_name = "tmp/mut.bin";
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);

    auto backup_buf = disk->writeFile(path + tmp_backup_file_name);
    auto compressed_backup_buf = CompressedWriteBuffer(*backup_buf);
    auto backup_stream = NativeWriter(compressed_backup_buf, 0, std::make_shared<const Block>(metadata_snapshot->getSampleBlock()));

    auto new_data = createEmptyJoin();

    // New scope controls lifetime of pipeline.
    {
        auto storage_ptr = DatabaseCatalog::instance().getTable(getStorageID(), context);
        MutationsInterpreter::Settings settings(true);
        auto interpreter = std::make_unique<MutationsInterpreter>(storage_ptr, metadata_snapshot, commands, context, settings);
        auto pipeline = QueryPipelineBuilder::getPipeline(interpreter->execute());
        PullingPipelineExecutor executor(pipeline);

        Block block;
        while (executor.pull(block))
        {
            Block block_to_insert = block;
            convertRightBlock(block_to_insert);
            new_data->insertStorageJoinChunk(Chunk(block_to_insert.getColumns(), block_to_insert.rows()));
            if (persistent)
                backup_stream.write(block);
        }
    }

    /// Now acquire exclusive lock and modify storage.
    TableLockHolder holder = tryLockTimedWithContext(rwlock, RWLockImpl::Write, context);

    {
        ServerOwnedMemoryScope table_data_not_charged_to_the_query;
        join = std::move(new_data);
    }
    setCurrentQueryMemoryDriftExpected();
    increment = 1;

    if (persistent)
    {
        backup_stream.flush();
        compressed_backup_buf.finalize();
        backup_buf->finalize();

        std::vector<std::string> files;
        disk->listFiles(path, files);
        for (const auto & file_name: files)
        {
            if (file_name.ends_with(".bin"))
                disk->removeFileIfExists(path + file_name);
        }

        disk->replaceFile(path + tmp_backup_file_name, path + std::to_string(increment) + ".bin");
    }
    else
    {
        compressed_backup_buf.cancel();
        backup_buf->cancel();
    }
}

HashJoinPtr StorageJoin::getJoinLocked(
    const JoinParameters & query_parameters,
    const String & query_id,
    std::chrono::milliseconds acquire_timeout) const
{
    const Names key_names = getKeyNames();
    const auto & query_spec = *query_parameters.spec;

    if (!canReadHashTableOf(*build_parameters->spec, query_spec))
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN, "Table '{}' has incompatible type of JOIN", getStorageID().getNameForLogs());

    if (isLeftOrFull(query_spec.kind) && query_parameters.join_use_nulls != useNulls())
        throw Exception(
            ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
            "Table {} needs the same join_use_nulls setting as present in LEFT or FULL JOIN",
            getStorageID().getNameForLogs());

    if (!query_spec.hasOneClause())
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN, "JOIN keys should match to the Join engine keys [{}]",
                        fmt::join(key_names, ", "));

    const auto & query_clause = query_spec.clauses.front();

    /// The prebuilt join is reused as is (see reuseJoinedData below), so it cannot serve an
    /// expression the query derived: the names are unqualified, the saved block has a different
    /// layout and the maps variant may differ.
    if (query_spec.mixed)
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
            "ON section of JOIN with a condition involving columns from both tables is not implemented for the Join table engine");

    if (key_names.size() != query_clause.keys.size())
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
            "Number of keys in JOIN ON section ({}) doesn't match number of keys in Join engine ({})",
            query_clause.keys.size(), key_names.size());

    /// The table is built already, so a condition on its columns cannot filter the rows of the build.
    if (query_clause.right_condition)
        throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
            "ON section of JOIN with a condition on the columns of the Join table engine is not implemented");

    /* Order the equalities of the query as the keys of StorageJoin
     * We can't change the order of keys in StorageJoin
     * because the hash table was already built with tuples serialized in the order of key_names.
     * If we try to use the same hash table with different order of keys,
     * then calculated hashes and the result of the comparison will be wrong.
     *
     * Example:
     * ```
     * CREATE TABLE t_right (a UInt32, b UInt32) ENGINE = Join(ALL, INNER, a, b);
     * SELECT * FROM t_left JOIN t_right ON t_left.y = t_right.b AND t_left.x = t_right.a;
     * ```
     * In that case right keys should still be (a, b), so the equalities become (x = a, y = b).
     */
    JoinClauseSpec clause = query_clause;
    clause.keys.clear();
    const auto & storage_columns = query_parameters.right_storage_columns;
    VectorWithMemoryTracking<bool> is_used_equality(query_clause.keys.size(), false);
    for (const auto & key_name : key_names)
    {
        /// The first equality of the clause that uses the key of the table and that no earlier key took.
        /// So each equality on a key that the engine lists twice is checked.
        size_t equality = 0;
        while (equality < query_clause.keys.size()
            && (is_used_equality[equality] || storage_columns.at(query_clause.keys[equality].right) != key_name))
            ++equality;
        if (equality == query_clause.keys.size())
            throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
                "Key '{}' not found in JOIN ON section. Join engine key{} '{}' have to be used",
                key_name, key_names.size() > 1 ? "s" : "", fmt::join(key_names, ", "));
        is_used_equality[equality] = true;
        clause.keys.push_back(query_clause.keys[equality]);
    }

    auto spec = std::make_shared<JoinSpec>(query_spec);
    spec->clauses.front() = std::move(clause);

    /// The columns of the table that the right header of the query has, under their names in the query.
    ColumnsWithTypeAndName right_columns;
    VectorWithMemoryTracking<size_t> build_positions;
    for (size_t position = 0; position < storage_columns.size(); ++position)
    {
        build_positions.push_back(getStorageHeader().getPositionByName(storage_columns[position]));
        auto & column = right_columns.emplace_back(getStorageHeader().getByPosition(build_positions.back()));
        column.name = query_spec.right_header->getByPosition(position).name;
    }

    auto parameters = std::make_shared<JoinParameters>(query_parameters);
    parameters->spec = std::move(spec);
    HashJoinPtr join_clone = HashJoin::create(
        std::move(parameters), std::make_shared<const Block>(std::move(right_columns)), HashJoinBuildLayout::oneBucket(1));

    RWLockImpl::LockHolder holder = lockTimed(rwlock, RWLockImpl::Read, query_id, acquire_timeout);
    join_clone->setLock(holder);
    join_clone->reuseJoinedData(*join, build_positions);

    return join_clone;
}

void StorageJoin::insertBlock(const Block & block, ContextPtr context)
{
    Block block_to_insert = block;
    convertRightBlock(block_to_insert);
    TableLockHolder holder = tryLockForCurrentQueryTimedWithContext(rwlock, RWLockImpl::Write, context);

    /// Protection from `INSERT INTO test_table_join SELECT * FROM test_table_join`
    if (!holder)
        throw Exception(ErrorCodes::DEADLOCK_AVOIDED, "StorageJoin: cannot insert data because current query tries to read from this storage");

    join->insertStorageJoinChunk(Chunk(block_to_insert.getColumns(), block_to_insert.rows()));
}

size_t StorageJoin::getSize(ContextPtr context) const
{
    TableLockHolder holder = tryLockTimedWithContext(rwlock, RWLockImpl::Read, context);
    return join->getTotalRowCount();
}

namespace
{

/// Whether a read of the table returns every stored row of a key rather than one row per key.
constexpr bool readsAllRowsOfKey(JoinKind kind, JoinStrictness strictness)
{
    return strictness == JoinStrictness::All || (kind == JoinKind::Right && strictness != JoinStrictness::RightAny);
}

}

std::optional<UInt64> StorageJoin::totalRows(ContextPtr query_context) const
{
    const auto & settings = query_context->getSettingsRef();
    TableLockHolder holder = tryLockTimed(rwlock, RWLockImpl::Read, RWLockImpl::NO_QUERY, settings[Setting::lock_acquire_timeout]);
    if (!readsAllRowsOfKey(join->getKind(), join->getStrictness()))
        return join->getTotalRowCount();

    /// getTotalRowCount counts keys, so the rows of each key are summed here.
    const auto data = join->getJoinedData();
    const HashJoinTable & table = *data->tables.front();
    if (!table.holds<HashJoin::MapsAll>())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "StorageJoin keeps every row of a key in a map that is not MapsAll");

    UInt64 rows = 0;
    auto count_rows = [&](const auto &, const RowRefList & mapped)
    {
        rows += mapped.rows();
        return size_t(0);
    };
    HashJoinTable::Cursor cursor;
    table.forEachCell<HashJoin::MapsAll>(cursor, std::numeric_limits<size_t>::max(), count_rows);
    return rows;
}

std::optional<UInt64> StorageJoin::totalBytes(ContextPtr query_context) const
{
    const auto & settings = query_context->getSettingsRef();
    TableLockHolder holder = tryLockTimed(rwlock, RWLockImpl::Read, RWLockImpl::NO_QUERY, settings[Setting::lock_acquire_timeout]);
    return join->getTotalByteCount();
}

DataTypePtr StorageJoin::joinGetCheckAndGetReturnType(const DataTypes & data_types, const String & column_name, bool or_null, ContextPtr context) const
{
    /// `truncate` and `mutate` replace `join` under the write lock and destroy the previous instance,
    /// so it must not be accessed without the lock, even to check the types.
    TableLockHolder holder = tryLockTimedWithContext(rwlock, RWLockImpl::Read, context);
    return join->joinGetCheckAndGetReturnType(data_types, column_name, or_null);
}

ColumnPtr StorageJoin::joinGet(Chunk keys, const NameAndTypePair & result_column, ContextPtr context) const
{
    TableLockHolder holder = tryLockTimedWithContext(rwlock, RWLockImpl::Read, context);
    return join->joinGet(std::move(keys), result_column);
}

void StorageJoin::convertRightBlock(Block & block) const
{
    /// The join reads a block by the positions of the header of the table.
    Block ordered_block;
    for (const auto & column : getStorageHeader())
        ordered_block.insert(block.getByName(column.name));
    block = std::move(ordered_block);

    if (!storesNullableColumns(useNulls(), build_parameters->spec->kind))
        return;

    for (auto & col : block)
        JoinCommon::convertColumnToNullable(col);
}

void registerStorageJoin(StorageFactory & factory);
void registerStorageJoin(StorageFactory & factory)
{
    auto has_builtin_fn = [](std::string_view name)
    {
        static const std::unordered_set<std::string_view> valid_settings
            = {"join_use_nulls",
               "max_rows_in_join",
               "max_bytes_in_join",
               "join_overflow_mode",
               "join_any_take_last_row",
               "any_join_distinct_right_table_keys",
               "disk",
               "persistent"};
        return valid_settings.contains(name);
    };

    auto creator_fn = [](const StorageFactory::Arguments & args)
    {
        /// Join(ANY, LEFT, k1, k2, ...)

        ASTs & engine_args = args.engine_args;

        const auto & settings = args.getContext()->getSettingsRef();

        auto join_use_nulls = settings[Setting::join_use_nulls];
        auto max_rows_in_join = settings[Setting::max_rows_in_join];
        auto max_bytes_in_join = settings[Setting::max_bytes_in_join];
        auto join_overflow_mode = settings[Setting::join_overflow_mode];
        auto join_any_take_last_row = settings[Setting::join_any_take_last_row];
        auto old_any_join = settings[Setting::any_join_distinct_right_table_keys];
        bool persistent = true;
        String disk_name = "default";

        if (args.storage_def && args.storage_def->settings)
        {
            for (const auto & setting : args.storage_def->settings->changes)
            {
                /// These settings are read here rather than applied to a `BaseSettings`, so there is no
                /// settings schema to check the value-less form `SETTINGS name` against - it stands for
                /// `name = true` and is only meaningful for the Bool ones. Without this check
                /// `SETTINGS max_rows_in_join` would silently become `max_rows_in_join = 1`.
                if (setting.shorthand && setting.name != "join_use_nulls" && setting.name != "join_any_take_last_row"
                    && setting.name != "any_join_distinct_right_table_keys" && setting.name != "persistent")
                    BaseSettingsHelpers::throwValuelessSettingIsNotBool(setting.name);

                if (setting.name == "join_use_nulls")
                    join_use_nulls = setting.value;
                else if (setting.name == "max_rows_in_join")
                    max_rows_in_join = setting.value;
                else if (setting.name == "max_bytes_in_join")
                    max_bytes_in_join = setting.value;
                else if (setting.name == "join_overflow_mode")
                    join_overflow_mode = setting.value;
                else if (setting.name == "join_any_take_last_row")
                    join_any_take_last_row = setting.value;
                else if (setting.name == "any_join_distinct_right_table_keys")
                    old_any_join = setting.value;
                else if (setting.name == "disk")
                {
                    DiskFromAST::ensureDiskIsNotInline(setting.value);
                    disk_name = setting.value.safeGet<String>();
                }
                else if (setting.name == "persistent")
                {
                    persistent = setting.value.safeGet<bool>();
                }
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown setting {} for storage {}", setting.name, args.engine_name);
            }
        }

        DiskPtr disk = args.getDisk(disk_name);

        if (engine_args.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Storage Join requires at least 3 parameters: "
                            "Join(ANY|ALL|SEMI|ANTI, LEFT|INNER|RIGHT, keys...).");

        JoinStrictness strictness = JoinStrictness::Unspecified;
        JoinKind kind = JoinKind::Comma;

        if (auto opt_strictness_id = tryGetIdentifierName(engine_args[0]))
        {
            const String strictness_str = Poco::toLower(*opt_strictness_id);

            if (strictness_str == "any")
            {
                if (old_any_join)
                    strictness = JoinStrictness::RightAny;
                else
                    strictness = JoinStrictness::Any;
            }
            else if (strictness_str == "all")
                strictness = JoinStrictness::All;
            else if (strictness_str == "semi")
                strictness = JoinStrictness::Semi;
            else if (strictness_str == "anti")
                strictness = JoinStrictness::Anti;
        }

        if (strictness == JoinStrictness::Unspecified)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "First parameter of storage Join must be ANY or ALL or SEMI or ANTI (without quotes).");

        if (auto opt_kind_id = tryGetIdentifierName(engine_args[1]))
        {
            const String kind_str = Poco::toLower(*opt_kind_id);

            if (kind_str == "left")
                kind = JoinKind::Left;
            else if (kind_str == "inner")
                kind = JoinKind::Inner;
            else if (kind_str == "right")
                kind = JoinKind::Right;
            else if (kind_str == "full")
            {
                if (strictness == JoinStrictness::Any)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "ANY FULL JOINs are not implemented");
                kind = JoinKind::Full;
            }
        }

        if ((strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti) && (kind != JoinKind::Left && kind != JoinKind::Right))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, " SEMI|ANTI JOIN should be LEFT or RIGHT");

        if (kind == JoinKind::Comma)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second parameter of storage Join must be LEFT or INNER or RIGHT or FULL (without quotes).");

        Names key_names;
        key_names.reserve(engine_args.size() - 2);
        for (size_t i = 2, size = engine_args.size(); i < size; ++i)
        {
            auto opt_key = tryGetIdentifierName(engine_args[i]);
            if (!opt_key)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter №{} of storage Join don't look like column name.", i + 1);

            key_names.push_back(*opt_key);
        }

        return std::make_shared<StorageJoin>(
            disk,
            args.relative_data_path,
            args.table_id,
            key_names,
            join_use_nulls,
            SizeLimits{max_rows_in_join, max_bytes_in_join, join_overflow_mode},
            kind,
            strictness,
            args.columns,
            args.constraints,
            args.comment,
            join_any_take_last_row,
            persistent);
    };

    factory.registerStorage(
        "Join",
        creator_fn,
        SecretArgumentsSpec{},
        StorageFactory::StorageFeatures{
            .supports_settings = true,
            .has_builtin_setting_fn = has_builtin_fn,
            .stores_data_on_disk = true,
            .supports_temporary = true,
        },
        Documentation{
            .description = R"DOCS_MD(
Optional prepared data structure for usage in [JOIN](/reference/statements/select/join) operations.

<Note>
In ClickHouse Cloud, if your service was created with a version earlier than 25.4, you will need to set the compatibility to at least 25.4 using  `SET compatibility=25.4`.
</Note>

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    name2 [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
) ENGINE = Join(join_strictness, join_type, k1[, k2, ...])
```

See the detailed description of the [CREATE TABLE](/reference/statements/create/table) query.

## Engine parameters {#engine-parameters}

### `join_strictness` {#join_strictness}

`join_strictness` – [JOIN strictness](/reference/statements/select/join#supported-types-of-join).

### `join_type` {#join_type}

`join_type` – [JOIN type](/reference/statements/select/join#supported-types-of-join).

### Key columns {#key-columns}

`k1[, k2, ...]` – Key columns from the `USING` clause that the `JOIN` operation is made with.

Enter `join_strictness` and `join_type` parameters without quotes, for example, `Join(ANY, LEFT, col1)`. They must match the `JOIN` operation that the table will be used for. If the parameters do not match, ClickHouse does not throw an exception and may return incorrect data.

## Specifics and recommendations {#specifics-and-recommendations}

### Data storage {#data-storage}

`Join` table data is always located in the RAM. When inserting rows into a table, ClickHouse writes data blocks to the directory on the disk so that they can be restored when the server restarts.

If the server restarts incorrectly, the data block on the disk might get lost or damaged. In this case, you may need to manually delete the file with damaged data.

### Selecting and Inserting Data {#selecting-and-inserting-data}

You can use `INSERT` queries to add data to the `Join`-engine tables. If the table was created with the `ANY` strictness, data for duplicate keys are ignored. With the `ALL` strictness, all rows are added.

Main use-cases for `Join`-engine tables are following:

- Place the table to the right side in a `JOIN` clause.
- Call the [joinGet](/reference/functions/regular-functions/other-functions#joinGet) function, which lets you extract data from the table the same way as from a dictionary.

### Deleting data {#deleting-data}

`ALTER DELETE` queries for `Join`-engine tables are implemented as [mutations](/reference/statements/alter/index#mutations). `DELETE` mutation reads filtered data and overwrites data of memory and disk.

### Limitations and settings {#join-limitations-and-settings}

When creating a table, the following settings are applied:

#### `join_use_nulls` {#join_use_nulls}

[join_use_nulls](/reference/settings/session-settings/join#join_use_nulls)

#### `max_rows_in_join` {#max_rows_in_join}

[max_rows_in_join](/reference/settings/session-settings/max-rows#max_rows_in_join)

#### `max_bytes_in_join` {#max_bytes_in_join}

[max_bytes_in_join](/reference/settings/session-settings/max-bytes#max_bytes_in_join)

#### `join_overflow_mode` {#join_overflow_mode}

[join_overflow_mode](/reference/settings/session-settings/join#join_overflow_mode)

#### `join_any_take_last_row` {#join_any_take_last_row}

[join_any_take_last_row](/reference/settings/session-settings/join#join_any_take_last_row)
#### `join_use_nulls` {#join_use_nulls-1}

#### Persistent {#persistent}

Disables persistency for the Join and [Set](/reference/engines/table-engines/special/set) table engines.

Reduces the I/O overhead. Suitable for scenarios that pursue performance and do not require persistence.

Possible values:

- 1 — Enabled.
- 0 — Disabled.

Default value: `1`.

The `Join`-engine tables can't be used in `GLOBAL JOIN` operations.

A [row policy](/reference/statements/create/row-policy) on a `Join`-engine table filters a plain `SELECT` from it, but a `JOIN` or `joinGet` reads the prepared hash table as is and cannot filter its rows, so while a policy applies to the table such queries fail with `ACCESS_DENIED`.

The `Join`-engine allows to specify [join_use_nulls](/reference/settings/session-settings/join#join_use_nulls) setting in the `CREATE TABLE` statement. [SELECT](/reference/statements/select/index) query should have the same `join_use_nulls` value.

## Usage examples {#example}

Creating the left-side table:

```sql
CREATE TABLE id_val(`id` UInt32, `val` UInt32) ENGINE = TinyLog;
```

```sql
INSERT INTO id_val VALUES (1,11), (2,12), (3,13);
```

Creating the right-side `Join` table:

```sql
CREATE TABLE id_val_join(`id` UInt32, `val` UInt8) ENGINE = Join(ANY, LEFT, id);
```

```sql
INSERT INTO id_val_join VALUES (1,21), (1,22), (3,23);
```

Joining the tables:

```sql
SELECT * FROM id_val ANY LEFT JOIN id_val_join USING (id);
```

```text
┌─id─┬─val─┬─id_val_join.val─┐
│  1 │  11 │              21 │
│  2 │  12 │               0 │
│  3 │  13 │              23 │
└────┴─────┴─────────────────┘
```

As an alternative, you can retrieve data from the `Join` table, specifying the join key value:

```sql
SELECT joinGet('id_val_join', 'val', toUInt32(1));
```

```text
┌─joinGet('id_val_join', 'val', toUInt32(1))─┐
│                                         21 │
└────────────────────────────────────────────┘
```

Deleting a row from the `Join` table:

```sql
ALTER TABLE id_val_join DELETE WHERE id = 3;
```

```text
┌─id─┬─val─┐
│  1 │  21 │
└────┴─────┘
```
)DOCS_MD",
            .syntax = "ENGINE = Join(join_strictness, join_type, k1[, k2, ...])",
            .related = {"Set"}});
}

class JoinSource final : public ISource
{
public:
    JoinSource(HashJoinPtr join_, TableLockHolder lock_holder_, UInt64 max_block_size_, SharedHeader sample_block_)
        : ISource(sample_block_)
        , join(join_)
        , lock_holder(std::move(lock_holder_))
        , max_block_size(max_block_size_)
        , sample_block(std::move(sample_block_))
    {
        column_indices.resize(sample_block->columns());

        const auto joined_data = join->getJoinedData();
        auto & saved_block = joined_data->sample_block;
        /// The header of the table. A read gives the names of the columns of the table.
        const auto & storage_header = join->right_sample_block;
        /// The output position of a column of the table that is a key.
        VectorWithMemoryTracking<std::optional<size_t>> key_output_positions(storage_header.columns());

        for (size_t i = 0; i < sample_block->columns(); ++i)
        {
            const size_t storage_position = storage_header.getPositionByName(sample_block->getByPosition(i).name);
            const auto key = std::ranges::find(join->right_table_keys_positions, storage_position);
            if (key != join->right_table_keys_positions.end())
            {
                key_output_positions[storage_position] = i;
                const auto & column = join->right_table_keys.getByPosition(key - join->right_table_keys_positions.begin());
                restored_block.insert(column);
                /// The rows hold the inserted value of a float key, the map holds it with negative zeros replaced.
                const auto stored_position = join->saved_positions[storage_position];
                if (stored_position && hasTypeThatCanContainFloat(column.type))
                    stored_float_keys.emplace_back(i, *stored_position);
            }
            else
            {
                size_t pos = join->getSavedPosition(storage_position);
                column_indices[i] = pos;

                const auto & column = saved_block.getByPosition(pos);
                restored_block.insert(column);
            }
        }

        /// The output position of each key, in clause order. It comes from the clause and not from
        /// `right_table_keys`, which deduplicates a repeated key while the packed key does not.
        is_key_column.assign(sample_block->columns(), false);
        for (size_t right_key : join->clauses.front().right_keys)
        {
            auto & output = key_outputs.emplace_back();
            if (const auto output_position = key_output_positions[right_key])
            {
                output = *output_position;
                is_key_column[*output_position] = true;
            }
        }
    }

    String getName() const override { return "Join"; }

protected:
    Chunk generate() override
    {
        if (join->data->blocks.empty())
            return {};

        Chunk chunk;
        if (!dispatchJoinShape(
                join->kind,
                join->strictness,
                join->getMapsKind(),
                [&]<JoinKind kind, JoinStrictness strictness, typename Maps>()
                {
                    /// `StorageJoin` reads the right rows back out of the maps, so it never stores them
                    /// in a map that keeps none.
                    if constexpr (SetJoinMaps<Maps>)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "StorageJoin cannot read rows from a set map");
                    else
                        chunk = createChunk<kind, strictness, Maps>();
                }))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown JOIN strictness");
        return chunk;
    }

private:
    HashJoinPtr join;
    TableLockHolder lock_holder;

    UInt64 max_block_size;
    SharedHeader sample_block;
    Block restored_block; /// sample_block with parent column types

    ColumnNumbers column_indices;
    /// One entry per engine key argument, in clause order: the position of the key in the output, if it is selected.
    std::vector<std::optional<size_t>> key_outputs;
    /// Indexed by output column position, so the fill loops test a column in constant time.
    std::vector<bool> is_key_column;
    /// (output position, stored position) of each selected float key that the rows also store.
    VectorWithMemoryTracking<std::pair<size_t, size_t>> stored_float_keys;
    /// The ref word of each output row of the chunk being filled, kept only when `stored_float_keys` is not empty.
    PaddedPODArray<UInt64> row_refs;

    HashJoinTable::Cursor position;

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename Maps>
    Chunk createChunk()
    {
        MutableColumns mut_columns = restored_block.cloneEmpty().mutateColumns();

        const size_t rows_added = fillColumns<KIND, STRICTNESS, Maps>(mut_columns);
        if (!rows_added)
            return {};

        Columns columns;
        columns.reserve(mut_columns.size());
        for (auto & col : mut_columns)
            columns.emplace_back(std::move(col));

        /// Correct nullability and LowCardinality types
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const auto & src = restored_block.getByPosition(i);
            const auto & dst = sample_block->getByPosition(i);

            if (!src.type->equals(*dst.type))
            {
                auto arg = src;
                arg.column = std::move(columns[i]);
                columns[i] = castColumn(arg, dst.type);
            }
        }

        UInt64 num_rows = columns.at(0)->size();
        return Chunk(std::move(columns), num_rows);
    }

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename Maps>
    size_t fillColumns(MutableColumns & columns)
    {
        const StoredBlock * const * stored_columns = join->getJoinedData()->stored_columns_index->blocksData();
        if (stored_float_keys.empty())
            return readRows<KIND, STRICTNESS, Maps, false>(columns, stored_columns);

        row_refs.clear();
        const size_t rows = readRows<KIND, STRICTNESS, Maps, true>(columns, stored_columns);
        restoreZeroKeys(columns, stored_columns);
        return rows;
    }

    template <JoinKind KIND, JoinStrictness STRICTNESS, typename Maps, bool record_refs>
    size_t readRows(MutableColumns & columns, const StoredBlock * const * stored_columns)
    {
        return join->data->tables.front()->readCells<Maps>(
            position,
            max_block_size,
            key_outputs,
            columns,
            [&]([[maybe_unused]] const auto & mapped) -> size_t
            {
                if constexpr (STRICTNESS == JoinStrictness::Asof)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This JOIN is not implemented yet");
                /// RIGHT ANTI has a map with one row per key only for `EXCEPT DISTINCT`, never in a `Join` table.
                else if constexpr (readsAllRowsOfKey(KIND, STRICTNESS) && std::is_same_v<std::decay_t<decltype(mapped)>, RowRefList>)
                    return fillAll<record_refs>(columns, column_indices, is_key_column, mapped, stored_columns, row_refs);
                else
                    return fillOne<record_refs>(columns, column_indices, is_key_column, mapped, stored_columns, row_refs);
            });
    }

    void restoreZeroKeys(MutableColumns & columns, const StoredBlock * const * stored_columns)
    {
        /// Only a zero key can differ from its stored value.
        for (const auto & [output_position, stored_position] : stored_float_keys)
        {
            const IColumn & from_map = *columns[output_position];
            const auto values = removeNullable(from_map.convertToFullColumnIfLowCardinality());
            if (values->getNumberOfDefaultRows() == 0)
                continue;

            const size_t num_rows = from_map.size();
            chassert(row_refs.size() == num_rows);
            IColumn::Offsets non_zero_rows;
            values->getIndicesOfNonDefaultRows(non_zero_rows, 0, num_rows);

            auto column = from_map.cloneEmpty();
            column->reserve(num_rows);
            size_t row = 0;
            size_t next_non_zero = 0;
            while (row < num_rows)
            {
                const size_t run_start = row;
                for (; next_non_zero < non_zero_rows.size() && non_zero_rows[next_non_zero] == row; ++next_non_zero)
                    ++row;
                if (row > run_start)
                    column->insertRangeFrom(from_map, run_start, row - run_start);

                const size_t zeros_end = next_non_zero < non_zero_rows.size() ? non_zero_rows[next_non_zero] : num_rows;
                for (; row < zeros_end; ++row)
                    column->insertFrom(*stored_columns[refWordBlockNo(row_refs[row])]->columns[stored_position], refWordRowNo(row_refs[row]));
            }
            columns[output_position] = std::move(column);
        }
    }

    template <bool record_refs, typename Mapped>
    static size_t fillOne(MutableColumns & columns, const ColumnNumbers & column_indices, const std::vector<bool> & is_key_column,
                          const Mapped & mapped, const StoredBlock * const * stored_columns, PaddedPODArray<UInt64> & row_refs)
    {
        /// The mapped value of MapsOne is a single encoded ref; the mapped value of MapsAll
        /// (RightAny under preferUseMapsAll) is a tagged ref list whose first element is taken.
        const UInt64 ref_word = firstRefWord(mapped);
        const StoredBlock * block = stored_columns[refWordBlockNo(ref_word)];
        for (size_t j = 0; j < columns.size(); ++j)
            if (!is_key_column[j])
                columns[j]->insertFrom(*block->columns[column_indices[j]], refWordRowNo(ref_word));
        if constexpr (record_refs)
            row_refs.push_back(ref_word);
        return 1;
    }

    template <bool record_refs, typename Mapped>
    static size_t fillAll(MutableColumns & columns, const ColumnNumbers & column_indices, const std::vector<bool> & is_key_column,
                          const Mapped & mapped, const StoredBlock * const * stored_columns, PaddedPODArray<UInt64> & row_refs)
    {
        size_t rows_added = 0;
        for (auto ref_it = mapped.begin(); ref_it.ok(); ++ref_it)
        {
            const UInt64 ref_word = *ref_it;
            const StoredBlock * block = stored_columns[refWordBlockNo(ref_word)];
            for (size_t j = 0; j < columns.size(); ++j)
                if (!is_key_column[j])
                    columns[j]->insertFrom(*block->columns[column_indices[j]], refWordRowNo(ref_word));
            if constexpr (record_refs)
                row_refs.push_back(ref_word);
            ++rows_added;
        }
        return rows_added;
    }
};


// TODO: multiple stream read and index read
Pipe StorageJoin::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);

    auto source_sample_block = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names));
    RWLockImpl::LockHolder holder = tryLockTimedWithContext(rwlock, RWLockImpl::Read, context);
    return Pipe(std::make_shared<JoinSource>(join, std::move(holder), max_block_size, source_sample_block));
}

QualifiedTableName StorageJoin::qualifyTableNameWithDatabase(const String & table_name, const ContextPtr & context)
{
    /// The lookup of `getJoin` (`FunctionJoinGet.cpp`), which finds a temporary table first. Only the name is resolved:
    /// the database is not asked whether the table exists, because this runs before `getJoin` checks the access to the
    /// table, and an external database (e.g. `PostgreSQL`) would answer by querying its remote server.
    return QualifiedTableName::qualifyWithDatabaseIfExists(table_name, context->getCurrentDatabase(), [&](const QualifiedTableName & qualified)
    {
        auto storage_id = context->tryResolveStorageID({"", qualified.table});
        return storage_id && storage_id.database_name == qualified.database;
    });
}

}
