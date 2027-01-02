#include <Storages/StorageSQLite.h>

#if USE_SQLITE
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Processors/Sources/SQLiteSource.h>
#include <Databases/SQLite/SQLiteUtils.h>
#include <Databases/SQLite/fetchSQLiteTableStructure.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatFactory.h>
#include <IO/Operators.h>
#include <IO/WriteHelpers.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/QueryNode.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSubquery.h>
#include <Processors/Formats/Impl/SQLiteCommon.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageFactory.h>
#include <Storages/TableNameOrQuery.h>
#include <Storages/transformQueryForExternalDatabase.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <QueryPipeline/Pipe.h>
#include <Common/filesystemHelpers.h>
#include <Common/CurrentThread.h>

#include <mutex>
#include <unordered_map>

namespace DB::ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SQLITE_ENGINE_ERROR;
    extern const int INCORRECT_QUERY;
}

namespace
{

using namespace DB;

/// The `MATERIALIZED` classification of SQLite generated columns is derived from the remote schema and is
/// not preserved by the local metadata: a `MATERIALIZED` column without a default expression is formatted
/// without the `MATERIALIZED` keyword, so an explicit `CREATE TABLE ... ENGINE = SQLite(...)`, the stored
/// table definition replayed on `ATTACH`, and a `SHOW CREATE TABLE` round-trip all spell a generated column
/// as an ordinary one. Re-consult the remote schema for such an explicit column list so that a generated
/// column stays non-insertable regardless of how the metadata was obtained.
///
/// Best-effort: if the remote schema cannot be read (e.g. the database file is temporarily unavailable while
/// a persisted table is attached), the declared classification is kept rather than failing the whole
/// `CREATE`/`ATTACH` - `StorageSQLite::reclassifyGeneratedColumnsFromRemote` then re-applies the marking on
/// the first successful open in `read`/`write`.
///
/// Returns whether the remote table schema was actually observed. `false` means the schema could not be read
/// (an error, or a database that does not contain the table - e.g. an empty database created in place of a
/// missing file), so the caller must not treat the classification as finalized.
bool markRemoteGeneratedColumns(sqlite3 * sqlite_db, const String & table_name, ColumnsDescription & columns, LoggerPtr log)
{
    std::optional<ColumnsDescription> remote_columns;
    try
    {
        remote_columns = fetchSQLiteTableStructure(sqlite_db, table_name);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to read the SQLite schema of " + table_name + " while classifying generated columns");
        return false;
    }

    if (!remote_columns)
        return false;

    for (const auto & generated : remote_columns->getMaterialized())
    {
        if (!columns.has(generated.name))
            continue;

        const auto & existing = columns.get(generated.name);

        /// A `DEFAULT` or `MATERIALIZED` expression makes the column part of the block that reaches
        /// `SQLiteSink`, which writes it through - and SQLite rejects any write to a generated column with
        /// `cannot INSERT into generated column`. Remote generated-ness wins over the local declaration, but
        /// silently dropping the user's expression would be surprising, so reject the mismatch outright.
        if ((existing.default_desc.kind == ColumnDefaultKind::Default
             || existing.default_desc.kind == ColumnDefaultKind::Materialized)
            && existing.default_desc.expression)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "Column `{}` of the SQLite table `{}` is a generated column (`GENERATED ALWAYS AS`), which SQLite "
                "does not allow to be written, so it cannot be declared with a `{}` expression: the value computed "
                "by ClickHouse would be sent in the `INSERT` and rejected by SQLite. Declare it as an ordinary "
                "column - the storage classifies it as `MATERIALIZED` on its own and reads the value that SQLite "
                "generates",
                generated.name,
                table_name,
                toString(existing.default_desc.kind));

        /// Only re-classify a plain ordinary column. An `ALIAS`/`EPHEMERAL` column is neither stored nor sent
        /// to the sink, so such a declaration stays a purely local matter.
        if (existing.default_desc.kind != ColumnDefaultKind::Default)
            continue;

        columns.modify(generated.name, [](ColumnDescription & column)
        {
            column.default_desc.kind = ColumnDefaultKind::Materialized;
        });
    }

    return true;
}

/// The writer lock of one SQLite database, shared by all `SQLiteSink`s of this server that write into it.
///
/// SQLite admits a single writer per database, and a connection waiting for the lock can only poll for it. With
/// several sinks committing chunk after chunk, a polling writer can starve: the lock is re-acquired by one of the
/// others in the short window between their transactions, so an insert fails with `database is locked` after
/// waiting for a long time although every transaction is short. Taking this mutex around each chunk transaction
/// queues the writers of this server instead; the SQLITE_BUSY retry of the transaction remains for the locks
/// taken by other processes and by the readers.
std::shared_ptr<std::timed_mutex> getSQLiteWriterMutex(const String & database_file)
{
    static std::mutex registry_mutex;
    static std::unordered_map<String, std::weak_ptr<std::timed_mutex>> registry;

    std::lock_guard lock(registry_mutex);

    /// Drop the entries of databases that nobody writes into anymore, so the registry does not grow unbounded.
    std::erase_if(registry, [](const auto & entry) { return entry.second.expired(); });

    auto & entry = registry[database_file];
    auto writer_mutex = entry.lock();
    if (!writer_mutex)
    {
        writer_mutex = std::make_shared<std::timed_mutex>();
        entry = writer_mutex;
    }
    return writer_mutex;
}

/// The names of the columns that the `WHERE` / `PREWHERE` of the analyzed query may refer to, or `std::nullopt`
/// when the query was not analyzed into a query tree. Only a column named here can appear in the filter that
/// `transformQueryForExternalDatabase` pushes down, so only these columns need the (metadata-probing) pushdown
/// safety check. The set is a superset: it also collects the columns of other tables and of subqueries inside the
/// filter, and every dot-separated prefix of a name, so that a filter over a subcolumn (`x.null`) still checks
/// the column it belongs to.
std::optional<NameSet> getColumnNamesReferencedByFilter(const SelectQueryInfo & query_info)
{
    if (query_info.syntax_analyzer_result || !query_info.query_tree)
        return std::nullopt;

    const auto * query_node = query_info.query_tree->as<QueryNode>();
    if (!query_node)
        return std::nullopt;

    NameSet names;
    std::vector<const IQueryTreeNode *> nodes;
    if (query_node->hasWhere())
        nodes.push_back(query_node->getWhere().get());
    if (query_node->hasPrewhere())
        nodes.push_back(query_node->getPrewhere().get());

    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        if (const auto * column_node = node->as<ColumnNode>())
        {
            const auto & name = column_node->getColumnName();
            names.insert(name);
            for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
                names.insert(name.substr(0, pos));
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes.push_back(child.get());
    }

    return names;
}

}


namespace DB
{

namespace Setting
{
    extern const SettingsBool transform_null_in;
}

namespace
{
/// Infer the structure of a result of a user-provided query by preparing it and reading the result columns metadata.
ColumnsDescription doQueryResultStructure(sqlite3 * sqlite_db, const String & query);
}

StorageSQLite::StorageSQLite(
    const StorageID & table_id_,
    SQLitePtr sqlite_db_,
    const String & database_path_,
    const TableNameOrQuery & remote_table_or_query_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_,
    bool generated_columns_reclassification_pending_)
    : StorageWithCommonVirtualColumns(table_id_)
    , WithContext(context_->getGlobalContext())
    , remote_table_or_query(remote_table_or_query_)
    , database_path(database_path_)
    , log(getLogger("StorageSQLite (" + table_id_.getFullTableName() + ")"))
{
    StorageInMemoryMetadata storage_metadata;

    /// `sqlite_db_` serves construction-time schema inference only and is not retained (see the header): every
    /// query opens its own connection, so the storage never pins a database file that was replaced at the same path.
    if (columns_.empty())
    {
        auto columns = getTableStructureFromData(sqlite_db_, remote_table_or_query);
        storage_metadata.setColumns(columns);
    }
    else
        storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    /// The explicit-column path (`registerStorageSQLite`) re-derives the generated-column classification from
    /// the remote schema when the schema is observable at construction time. If the database file is unavailable,
    /// or it opens successfully but the remote table/schema is still unavailable, the classification is still
    /// pending: `updateExternalDynamicMetadataIfExists` reopens/rechecks the database and repairs it before the
    /// query's metadata snapshot is taken (with `read`/`write` as a fallback), so a generated column does not stay
    /// insertable for the rest of the table's lifetime. The auto-inferred case (empty column list) gets the
    /// classification straight from `getTableStructureFromData` above, and a query-backed source is read-only, so
    /// neither needs the lazy repair.
    generated_columns_reclassification_pending = generated_columns_reclassification_pending_;
}

void StorageSQLite::reclassifyGeneratedColumnsFromRemote(ContextPtr query_context, sqlite3 * connection)
{
    if (!generated_columns_reclassification_pending.load(std::memory_order_acquire))
        return;

    std::lock_guard lock(reclassify_mutex);
    if (!generated_columns_reclassification_pending.load(std::memory_order_relaxed))
        return;

    /// The caller has just opened `connection` on the database file, so the remote schema that was unavailable
    /// at construction time is now reachable and the pending generated-column classification can be re-derived
    /// and stored in the in-memory metadata, where subsequent reads and writes pick it up.
    ///
    /// `connection` is a freshly opened one, so it sees the current database file even after the file has been
    /// replaced at the same path. A retained handle would keep the file it was first opened on: if the table (or
    /// its generated column) only exists in the replacement, a repair probing through it would keep observing the
    /// stale schema and never complete, while `read`/`write` - which run on fresh per-query connections - see the
    /// replacement.
    auto old_metadata = getInMemoryMetadataPtr(query_context, false);
    ColumnsDescription columns = old_metadata->getColumns();

    /// Only treat the classification as repaired once the remote schema was actually observed. Opening a
    /// database that does not contain the table (e.g. an empty database that would be created in place of a
    /// still-missing file) must leave the flag set, otherwise the repair would be lost permanently once the
    /// real file becomes reachable.
    if (!markRemoteGeneratedColumns(connection, remote_table_or_query.getTableName(), columns, log))
        return;

    StorageInMemoryMetadata new_metadata = *old_metadata;
    new_metadata.setColumns(std::move(columns));
    setInMemoryMetadata(new_metadata);

    generated_columns_reclassification_pending.store(false, std::memory_order_release);
}

void StorageSQLite::updateExternalDynamicMetadataIfExists(ContextPtr query_context)
{
    if (!generated_columns_reclassification_pending.load(std::memory_order_acquire))
        return;

    /// The interpreters call this hook right before they freeze the query's metadata snapshot and run the
    /// materialized-column checks (`InterpreterInsertQuery`, `InterpreterSelectQuery`, `InterpreterDescribeQuery`),
    /// so repairing the pending generated-column classification here - rather than only in `read`/`write`, which
    /// run after the snapshot is taken - lets even the first query after the database file becomes reachable
    /// (including an `INSERT`, whose column list and `SQLiteSink` omit-set both depend on the classification)
    /// see the corrected metadata.
    ///
    /// Best-effort: if the file is still unavailable, keep the classification pending and do nothing. The
    /// subsequent `read`/`write` reopen the database with `throw_on_error = true` and surface the error, so no
    /// operation runs on a stale classification silently.
    /// Non-creating probe: if the database file is still missing, keep the classification pending rather
    /// than opening a freshly created empty database (which contains no table and would otherwise mark the
    /// repair as done). The real file becoming reachable later then still repairs the classification.
    ///
    /// The probe is a fresh connection, like every other connection this storage opens: a retained handle would
    /// be pinned to the file it was first opened on, so after a same-path replacement of the database file it
    /// would keep observing the old schema and the repair would never complete (see
    /// `reclassifyGeneratedColumnsFromRemote`).
    auto probe_connection = openSQLiteDB(database_path, getContext(), /* throw_on_error */ false, SQLiteOpenMode::ReadOnly);
    if (!probe_connection)
        return;

    reclassifyGeneratedColumnsFromRemote(query_context, probe_connection.get());
}

VirtualColumnsDescription StorageSQLite::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


ColumnsDescription StorageSQLite::getTableStructureFromData(
    const SQLitePtr & sqlite_db_,
    const TableNameOrQuery & table_or_query)
{
    if (table_or_query.isQuery())
        return doQueryResultStructure(sqlite_db_.get(), table_or_query.getQuery());

    const auto & table = table_or_query.getTableName();
    auto columns = fetchSQLiteTableStructure(sqlite_db_.get(), table);

    if (!columns)
        throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR, "Failed to fetch table structure for {}", table);

    return std::move(*columns);
}


Pipe StorageSQLite::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context_,
    QueryProcessingStage::Enum,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    /// Each read runs on its own dedicated connection: `SQLiteSource::onCancel` aborts a running statement
    /// with `sqlite3_interrupt`, which is connection-wide in SQLite. On a connection shared by every concurrent
    /// query on this table, cancelling one query could interrupt an unrelated sibling statement mid-scan.
    ///
    /// A read must never modify the SQLite database, so the connection is read-only: a missing or inaccessible
    /// file fails closed here instead of being materialized, and a hot journal left by a crashed writer is not
    /// rolled back as a side effect of a `SELECT`.
    ///
    /// The connection is opened before the pushdown decision below because that decision must be derived from
    /// the very database the scan will run against. A connection retained across queries would keep the file it
    /// was opened on: after the database file has been replaced at the same path (`mv new.sqlite data.sqlite`),
    /// it would still see the old, unlinked file, while a fresh open sees the replacement. Classifying the columns
    /// through such a handle would reason about one database (an old STRICT table with a BINARY collation) and
    /// query another (a non-STRICT replacement, or a NOCASE collation), and a predicate pushed down on the
    /// strength of the stale metadata would drop rows the local re-filtering never sees.
    auto read_connection = openSQLiteDB(database_path, getContext(), /* throw_on_error */ true, SQLiteOpenMode::ReadOnly);

    /// Fallback: `updateExternalDynamicMetadataIfExists` normally repairs the pending classification before the
    /// snapshot is taken; this covers any path that reaches `read` without going through that hook. Idempotent.
    /// Probes through the fresh per-query connection, i.e. the database the scan will actually run against.
    reclassifyGeneratedColumnsFromRemote(context_, read_connection.get());

    storage_snapshot->check(column_names);
    NameSet local_only_columns = getLocalOnlyColumnNames(storage_snapshot->metadata);

    String query;
    if (remote_table_or_query.isQuery())
    {
        /// The user-provided query is passed to SQLite as is; no outer predicate is pushed down into it, so
        /// reject any outer filter under external_table_strict_query.
        rejectOuterFilterForQueryBackedExternalSourceIfStrict(
            query_info, storage_snapshot->metadata->getColumns().getAllPhysical(), context_, getStorageID(), local_only_columns);
        query = buildQueryForExternalDatabaseSubquery(
            remote_table_or_query.getQuery(), column_names, IdentifierQuotingStyle::BackticksSQLite);
    }
    else
    {
        /// Use all physical columns (ordinary + the MATERIALIZED generated columns) as the pushdown-eligible
        /// set: SQLite can filter on generated columns too, so a `WHERE` over them is still pushed down.
        ///
        /// The exceptions are columns whose two sides do not provably compare the same way, in which case a
        /// pushed-down predicate could drop the wrong rows before the local re-filtering ever sees them (see
        /// `isPushdownSafeColumn`). That covers both sides of the mapping: ClickHouse types the sink stores
        /// as SQLite TEXT while ClickHouse compares them by value (`UInt64`, the wider integers, `Decimal`,
        /// dates and times, ...), for which SQLite's lexicographic TEXT ordering makes `u > 2` treat `'10'`
        /// as smaller than `'2'`; and the remote side, where only a STRICT table pins the storage class of
        /// every cell to the declared column type - in an ordinary table any cell can carry any storage
        /// class (an INTEGER-declared column holding the TEXT cell `'abc'`), which SQLite compares by its
        /// runtime storage class while ClickHouse reads it through a coercing accessor, so the two sides
        /// disagree. Ineligible columns are passed as `local_only_columns` instead of simply being dropped
        /// from the set: `transformQueryForExternalDatabase` must distinguish them from columns of other
        /// tables of the query, because a disjunction with a branch over such a column has to stay local as
        /// a whole (pushing down the remaining branches would narrow the remote filter and drop rows the
        /// local re-filtering never sees), and `external_table_strict_query = 1` has to reject the query.
        /// Every physical column is passed as an available column of this table - the ineligible ones are
        /// named in `local_only_columns` and subtracted from the pushdown-eligible set by
        /// `transformQueryForExternalDatabase` itself. Removing them here as well would hide them from the
        /// set of columns known to belong to this table, and a predicate over such a column would then look
        /// like a predicate of another table of the query: it would be dropped as foreign instead of being
        /// kept local, and `external_table_strict_query = 1` would silently accept the query.
        ///
        /// The safety check probes the remote metadata, so it runs only for the columns the filter can refer to
        /// (none for a query without `WHERE` / `PREWHERE`): the eligibility of any other column does not affect
        /// the rewritten query.
        NamesAndTypesList available_columns = storage_snapshot->metadata->getColumns().getAllPhysical();
        const auto filter_column_names = getColumnNamesReferencedByFilter(query_info);
        std::optional<bool> table_is_strict;
        for (const auto & column : available_columns)
        {
            if (filter_column_names && !filter_column_names->contains(column.name))
                continue;

            if (!SQLiteFormatImpl::isPushdownSafeColumn(
                    read_connection.get(), remote_table_or_query.getTableName(), column.name, column.type, table_is_strict))
                local_only_columns.insert(column.name);
        }

        /// `LIKE` and `NOT LIKE` differ in case sensitivity and escaping between the two sides.
        ///
        /// `NOT IN` and, with `transform_null_in`, `IN` differ in how a `NULL` participates in the set
        /// membership test. SQLite follows the SQL three-valued logic, ClickHouse does not:
        ///  - `2 NOT IN (1, NULL)` is `1` in ClickHouse but `NULL` in SQLite, so the row is dropped
        ///    remotely - and that happens for any `NULL` in the set, whatever the column type is;
        ///  - with `transform_null_in = 1` a `NULL` is an ordinary value, so `NULL IN (1, NULL)` and
        ///    `NULL NOT IN (1, 2)` are both `1` in ClickHouse while SQLite evaluates them to `NULL`.
        /// A row dropped by the remote filter never reaches the local re-filtering, so these predicates
        /// stay local. `IN` without `transform_null_in` matches the same non-`NULL` values on both sides
        /// (a `NULL` on either side makes the predicate non-true for both) and remains pushed down.
        NameSet unsupported_functions{"like", "notLike", "notIn"};
        if (context_->getSettingsRef()[Setting::transform_null_in])
            unsupported_functions.insert("in");

        query = transformQueryForExternalDatabase(
            query_info,
            column_names,
            available_columns,
            /// SQLite has no escape sequences inside quoted identifiers or string literals: an embedded quote
            /// is doubled and every other byte - a backslash or a control character such as `\n`/`\t` - stays
            /// literal. The ClickHouse-style backslash escaping of `DoubleQuotes`/`Regular` (and even the
            /// `PostgreSQL` literal style, which still backslash-escapes control characters) would make the
            /// pushed-down query look up a different identifier or match a different literal than the value
            /// actually stored, so a filter such as `WHERE s = 'a\nb'` would silently miss its rows.
            IdentifierQuotingStyle::BackticksSQLite,
            LiteralEscapingStyle::SQLite,
            "",
            remote_table_or_query.getTableName(),
            getStorageID(),
            context_,
            {},
            unsupported_functions,
            local_only_columns,
            /* require_dialect_neutral_literals = */ false,
            /* allow_limit_push_down = */ true,
            /* limit_for_caller = */ nullptr,
            /* literal_converter = */ {},
            /// A `String` column is pushdown-eligible only with the byte-wise BINARY collation (see
            /// `isPushdownSafeColumn`), so a filter over it selects the same rows on both sides.
            /* string_comparisons_are_byte_wise = */ true);
    }
    LOG_TRACE(log, "Query: {}", query);

    Block sample_block;
    for (const String & column_name : column_names)
    {
        auto column_data = storage_snapshot->metadata->getColumns().getPhysical(column_name);
        sample_block.insert({column_data.type, column_data.name});
    }

    /// The declared types of a user-provided query are not a contract for its rows: SQLite reports a
    /// declared type for the result column of a compound `SELECT` too, taken from one of its arms, while
    /// the rows come from all of them. Such a read is fail-closed for every column (see
    /// `SQLiteStatementReader::DeclaredTypeTrust`).
    const auto declared_type_trust = remote_table_or_query.isQuery()
        ? SQLiteStatementReader::DeclaredTypeTrust::Untrusted
        : SQLiteStatementReader::DeclaredTypeTrust::Trusted;

    return Pipe(std::make_shared<SQLiteSource>(read_connection, query, sample_block, max_block_size, declared_type_trust));
}


class SQLiteSink final : public SinkToStorage
{
public:
    explicit SQLiteSink(
        const StorageSQLite & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        StorageSQLite::SQLitePtr sqlite_db_,
        const String & remote_table_name_,
        const Names & explicitly_inserted_columns_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , metadata_snapshot(metadata_snapshot_)
        , sqlite_db(sqlite_db_)
        /// `sqlite3_db_filename` is the absolute path of the opened file, so every spelling of the database path
        /// maps to the same lock.
        , writer_mutex(getSQLiteWriterMutex(sqlite3_db_filename(sqlite_db_.get(), "main")))
        , remote_table_name(remote_table_name_)
        , explicitly_inserted_columns(explicitly_inserted_columns_.begin(), explicitly_inserted_columns_.end())
        , format_settings(getFormatSettings(storage_.getContext()))
    {
        /// SQLite generated columns are kept in the table structure as `MATERIALIZED` (readable but not
        /// insertable). ClickHouse still computes a placeholder for them and includes them in the block
        /// reaching the sink, so collect their names to omit automatically added placeholders from the SQLite
        /// INSERT while retaining explicitly inserted columns for SQLite to reject.
        ///
        /// Only the synthetic columns count: they are the expressionless `MATERIALIZED` columns produced by
        /// `fetchSQLiteTableStructure` / `markRemoteGeneratedColumns` from the remote schema. A `MATERIALIZED`
        /// column the user declared with an expression (`b Int32 MATERIALIZED a + 1`) is an ordinary column on
        /// the SQLite side whose value ClickHouse computes, so it must be written through, like in the `MySQL`
        /// and `PostgreSQL` sinks.
        for (const auto & column : metadata_snapshot_->getColumns())
            if (column.default_desc.kind == ColumnDefaultKind::Materialized && !column.default_desc.expression)
                generated_columns.insert(column.name);
    }

    String getName() const override { return "SQLiteSink"; }

    void consume(Chunk & chunk) override
    {
        auto block = getHeader().cloneWithColumns(chunk.getColumns());

        /// Drop generated columns that the insert pipeline added automatically: SQLite computes them itself,
        /// so they must not appear in the INSERT column list. A generated column explicitly named by the user
        /// is preserved, allowing SQLite to reject the unsupported write instead of silently discarding its value.
        Block insertable_block;
        for (const auto & elem : block)
            if (!generated_columns.contains(elem.name) || explicitly_inserted_columns.contains(elem.name))
                insertable_block.insert(elem);

        const size_t num_columns = insertable_block.columns();
        if (num_columns == 0)
            return;

        /// Build a parameterized statement `INSERT INTO t (c1, ...) VALUES (?, ...)` and bind each row's
        /// values instead of formatting them into the SQL text. SQLite string literals have no escape
        /// sequences, so serializing values as text would corrupt control characters and truncate on NUL;
        /// binding passes every byte to SQLite faithfully.
        WriteBufferFromOwnString sqlbuf;
        sqlbuf << "INSERT INTO " << quoteSQLiteIdentifier(remote_table_name) << " (";
        for (size_t i = 0; i < num_columns; ++i)
        {
            if (i != 0)
                sqlbuf << ", ";
            sqlbuf << quoteSQLiteIdentifier(insertable_block.getByPosition(i).name);
        }
        sqlbuf << ") VALUES (";
        for (size_t i = 0; i < num_columns; ++i)
            sqlbuf << (i == 0 ? "?" : ", ?");
        sqlbuf << ")";

        const auto query = sqlbuf.str();

        std::vector<SerializationPtr> serializations;
        serializations.reserve(num_columns);
        for (size_t i = 0; i < num_columns; ++i)
            serializations.emplace_back(insertable_block.getByPosition(i).type->getDefaultSerialization());

        /// Reusing a single-row prepared statement executes one SQLite statement per row. Without an explicit
        /// transaction, SQLite autocommits every successful row and a later constraint violation leaves a partial
        /// chunk behind. Keep the previous multi-row INSERT semantics by committing the whole chunk atomically.
        ///
        /// Every sink has its own connection, so concurrent inserts into the same database compete for its single
        /// writer lock. A deferred `BEGIN` would only take that lock on the first `sqlite3_step`, and SQLite does not
        /// allow retrying a statement that failed with SQLITE_BUSY inside an explicit transaction - so the losing
        /// insert would fail with `database is locked`. `BEGIN IMMEDIATE` takes the writer lock up front, where a
        /// busy database can safely be waited for; `COMMIT` may still have to wait for readers to release their
        /// locks, and a busy `COMMIT` keeps the transaction open, so it is retried as well. The writers of this
        /// server are queued on `writer_mutex` first (see `getSQLiteWriterMutex`); the wait stays cancellable.
        while (!writer_mutex->try_lock_for(std::chrono::milliseconds(100)))
            CurrentThread::checkIfNotCancelled();
        std::unique_lock writer_lock(*writer_mutex, std::adopt_lock);

        SQLiteFormatImpl::executeSQLiteRetryOnBusy(sqlite_db.get(), "BEGIN IMMEDIATE");
        try
        {
            sqlite3_stmt * compiled_stmt = nullptr;
            int status = sqlite3_prepare_v2(sqlite_db.get(), query.c_str(), static_cast<int>(query.size() + 1), &compiled_stmt, nullptr);
            if (status != SQLITE_OK)
                throw Exception(
                    ErrorCodes::SQLITE_ENGINE_ERROR,
                    "Cannot prepare sqlite INSERT statement. Status: {}. Message: {}",
                    status,
                    sqlite3_errmsg(sqlite_db.get()));

            std::unique_ptr<sqlite3_stmt, StatementDeleter> statement(compiled_stmt, StatementDeleter());

            const size_t num_rows = insertable_block.rows();
            for (size_t row = 0; row < num_rows; ++row)
            {
                for (size_t i = 0; i < num_columns; ++i)
                {
                    const auto & elem = insertable_block.getByPosition(i);
                    const int sqlite_index = static_cast<int>(i + 1);
                    if (elem.column->isNullAt(row))
                        SQLiteFormatImpl::checkSQLiteStatus(
                            sqlite_db.get(), sqlite3_bind_null(statement.get(), sqlite_index), "Cannot bind NULL value");
                    else
                        /// The shared binder keeps the dispatch identical to the `SQLite` output format: `Bool` is
                        /// bound as 0/1, `UInt64` (which can exceed the SQLite INTEGER range) and NaN (which
                        /// `sqlite3_bind_double` would turn into SQLite NULL) go through the text path.
                        SQLiteFormatImpl::bindSQLiteValue(
                            sqlite_db.get(),
                            statement.get(),
                            sqlite_index,
                            *elem.column,
                            row,
                            elem.type,
                            *serializations[i],
                            format_settings);
                }

                status = sqlite3_step(statement.get());
                if (status != SQLITE_DONE)
                    throw Exception(
                        ErrorCodes::SQLITE_ENGINE_ERROR,
                        "Failed to execute sqlite INSERT query. Status: {}. Message: {}",
                        status,
                        sqlite3_errmsg(sqlite_db.get()));

                sqlite3_reset(statement.get());
                sqlite3_clear_bindings(statement.get());
            }

            statement.reset();
            SQLiteFormatImpl::executeSQLiteRetryOnBusy(sqlite_db.get(), "COMMIT");
        }
        catch (...)
        {
            /// A conflict handler may have rolled the transaction back already.
            if (!sqlite3_get_autocommit(sqlite_db.get()))
            {
                try
                {
                    SQLiteFormatImpl::executeSQLite(sqlite_db.get(), "ROLLBACK");
                }
                catch (...)
                {
                    tryLogCurrentException(getLogger("SQLiteSink"), "Failed to roll back SQLite chunk transaction");
                }
            }
            throw;
        }
    }

private:
    struct StatementDeleter
    {
        void operator()(sqlite3_stmt * stmt) const { sqlite3_finalize(stmt); }
    };

    StorageMetadataPtr metadata_snapshot;
    StorageSQLite::SQLitePtr sqlite_db;
    std::shared_ptr<std::timed_mutex> writer_mutex;
    String remote_table_name;
    std::unordered_set<String> generated_columns;
    std::unordered_set<String> explicitly_inserted_columns;
    FormatSettings format_settings;
};


SinkToStoragePtr StorageSQLite::write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context_, bool /*async_insert*/)
{
    if (remote_table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot write into a SQLite table representing the result of a query");

    /// A transaction is connection-wide in SQLite. Give every sink its own connection so chunk transactions from
    /// concurrent inserts cannot overlap.
    ///
    /// A write must never materialize a missing SQLite database either: this storage never creates the
    /// remote table or schema itself, so a freshly created empty database could not satisfy the insert
    /// anyway - the file would be left behind as junk after the `INSERT` fails with "no such table".
    /// Fail closed on a missing file, exactly like the read path and the `sqlite` table function.
    auto write_connection = openSQLiteDB(database_path, getContext(), /* throw_on_error */ true, SQLiteOpenMode::ReadWrite);

    /// Last-resort repair for a path that reaches `write` without the pre-snapshot metadata hook. The snapshot
    /// passed to this call is already frozen, so this cannot repair the current pipeline, but it prevents the
    /// stale classification from persisting into later queries. Idempotent once the classification is repaired.
    /// Probes through the fresh per-query connection, i.e. the database the sink will actually write to.
    reclassifyGeneratedColumnsFromRemote(context_, write_connection.get());

    Names explicitly_inserted_columns;
    /// The context records the explicit column list of the INSERT being executed. Adopt it when this storage
    /// is the insert's direct target: either a named table matching the recorded insertion table, or an INSERT
    /// INTO TABLE FUNCTION `sqlite`. The latter leaves the recorded insertion table unset (and `StorageID`'s
    /// comparison throws on an empty id, so check for emptiness first), but the column list is still recorded,
    /// and a generated column named in it must reach SQLite to be rejected there instead of being dropped.
    /// The direct target receives the original insert query AST here, while a materialized-view push receives
    /// the view's select query and a non-empty recorded insertion table, so it never adopts the list.
    const auto & insertion_table = context_->getInsertionTable();
    const auto * insert_query = query ? query->as<ASTInsertQuery>() : nullptr;
    bool is_direct_insert_target = insertion_table.empty()
        ? (insert_query && insert_query->table_function)
        : insertion_table == getStorageID();
    if (is_direct_insert_target)
    {
        const auto & insertion_column_names = context_->getInsertionTableColumnNames();
        if (insertion_column_names)
            explicitly_inserted_columns = *insertion_column_names;
    }

    return std::make_shared<SQLiteSink>(
        *this, metadata_snapshot, write_connection, remote_table_or_query.getTableName(), explicitly_inserted_columns);
}


void registerStorageSQLite(StorageFactory & factory);
void registerStorageSQLite(StorageFactory & factory)
{
    factory.registerStorage("SQLite", [](const StorageFactory::Arguments & args) -> StoragePtr
    {
        ASTs & engine_args = args.engine_args;

        if (engine_args.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "SQLite database requires 2 arguments: database path, table name (or query)");

        /// The 2nd argument is either a table name, or a query passed to SQLite as is - `(SELECT ...)` or `query('SELECT ...')`.
        auto maybe_query = tryGetExternalDatabaseQuery(
            engine_args[1],
            args.getLocalContext(),
            IdentifierQuotingStyle::BackticksSQLite,
            LiteralEscapingStyle::SQLite,
            IdentifierQuotingRule::Always);
        for (size_t i = 0; i < engine_args.size(); ++i)
        {
            if (i == 1 && maybe_query)
                continue;
            engine_args[i] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[i], args.getLocalContext());
        }

        const auto database_path = checkAndGetLiteralArgument<String>(engine_args[0], "database_path");
        TableNameOrQuery table_or_query = maybe_query
            ? TableNameOrQuery(TableNameOrQuery::Type::QUERY, *maybe_query)
            : TableNameOrQuery(TableNameOrQuery::Type::TABLE, checkAndGetLiteralArgument<String>(engine_args[1], "table_name"));

        /// Only a genuine `CREATE` with an explicitly declared column list may materialize a missing database
        /// file. An `ATTACH` (or a server restart replaying the stored definition) must not create it as a side
        /// effect: the table has to come up without touching the file, so that a later read fails closed while
        /// the file is unavailable (`read`/`write` never create the file when opening their connections) instead
        /// of silently querying a fabricated empty database. A schema-inference `CREATE` (`args.columns.empty()`) must not create it either: the
        /// storage constructor immediately reads the shape of the remote table or query, so a missing file can
        /// never make the statement succeed, and creating the file first would leave an empty database behind in
        /// `user_files` after the rejected DDL. A query-backed source must not create it even with an explicit
        /// column list: it is read-only, so the fabricated empty database could never be written through, and
        /// the first read would only fail against it later.
        const bool is_create = args.mode == LoadingStrictnessLevel::CREATE;
        const bool allow_create = is_create && !args.columns.empty() && !table_or_query.isQuery();
        /// Otherwise the connection only infers the schema and reclassifies generated columns, so it is read-only.
        auto sqlite_db = openSQLiteDB(database_path, args.getContext(), /* throw_on_error */ is_create,
                                      allow_create ? SQLiteOpenMode::ReadWriteCreate : SQLiteOpenMode::ReadOnly);

        ColumnsDescription columns = args.columns;
        /// An `ATTACH TABLE ... ENGINE = SQLite(...)` without a column list has to infer the schema immediately.
        /// Unlike the explicit-schema path below, it cannot be attached with an unopened connection: passing a
        /// null connection to `getTableStructureFromData` would dereference it while preparing the table or query.
        /// Re-open in throwing mode to surface `PATH_ACCESS_DENIED` for an unavailable file.
        if (columns.empty() && !sqlite_db)
            sqlite_db = openSQLiteDB(database_path, args.getContext(), /* throw_on_error */ true, SQLiteOpenMode::ReadOnly);

        /// Re-apply the generated-column classification from the remote schema for an explicitly declared
        /// column list (an explicit `CREATE`, an `ATTACH` replaying the stored definition, or a `SHOW CREATE`
        /// round-trip). The auto-inferred case (empty column list) already gets the classification straight
        /// from `fetchSQLiteTableStructure` in the storage constructor, and a query-backed source is
        /// read-only, so it needs no insertability classification.
        bool generated_columns_reclassification_pending = !columns.empty() && !table_or_query.isQuery();
        if (generated_columns_reclassification_pending && sqlite_db)
            generated_columns_reclassification_pending =
                !markRemoteGeneratedColumns(sqlite_db.get(), table_or_query.getTableName(), columns, getLogger("StorageSQLite"));

        return std::make_shared<StorageSQLite>(args.table_id, sqlite_db, database_path,
                                     table_or_query, columns, args.constraints, args.comment, args.getContext(),
                                     generated_columns_reclassification_pending);
    },
    SecretArgumentsSpec{},
    {
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::SQLITE,
        /// A query sent to SQLite as text.
        .is_expression_argument_fn = [](const ASTs & arguments, size_t position)
        { return position == 1 && arguments[1]->as<ASTSubquery>(); },
    },
    Documentation{
        .description = R"DOCS_MD(
# SQLite table engine

<CloudNotSupportedBadge/>

The engine allows to import and export data to SQLite and supports queries to SQLite tables directly from ClickHouse.

## Creating a table {#creating-a-table}

```sql
    CREATE TABLE [IF NOT EXISTS] [db.]table_name
    (
        name1 [type1],
        name2 [type2], ...
    ) ENGINE = SQLite('db_path', 'table')
```

**Engine Parameters**

- `db_path` — Path to SQLite file with a database.
- `table` — Name of a table in the SQLite database, or a query passed to SQLite as is (see [Passing a query instead of a table name](#passing-a-query)).

## Query push-down {#query-push-down}

When reading a SQLite table by name, simple `WHERE` conditions are executed on the SQLite side. The `LIMIT` clause is pushed to SQLite only when it is safe and [external_storage_push_down_limit](/reference/settings/session-settings/external-storage#external_storage_push_down_limit) is enabled; otherwise, it is executed in ClickHouse. Joins, aggregations and sorting are always executed in ClickHouse.

## Passing a query instead of a table name {#passing-a-query}

Instead of a table name, the `table` argument can be a `SELECT` query that is passed to SQLite as is. The structure of the table is inferred from the query result. SQLite reports a declared type only for a result column that is a direct column of a table; for an expression, a literal or an aggregate it reports nothing. A declared type that maps to `String` (see the [type mapping](/reference/engines/database-engines/sqlite#data_types-support)) is used as is. A column without a declared type is typed from the storage class of its value in the first row of the query result: an `INTEGER` value gives `Int64`, a `REAL` value gives `Float64`, and any other value (`TEXT`, `BLOB`, `NULL`), as well as an empty result, gives `String`. A numeric declared type is checked against that first row as well, because SQLite reports a declared type for a compound `SELECT` too, taken from one of its arms while the rows come from all of them. It is kept when the storage class of the value agrees with it (`INTEGER` for an integer type, `INTEGER` or `REAL` for a floating-point type), and also when the value is `NULL` or the result is empty, since neither carries any type information that could contradict it; otherwise the column is typed from the storage class, like an undeclared one. The inferred type is therefore only ever widened, never narrowed. Inferring such a column starts the query in SQLite. The first row does not speak for the rest: SQLite is free to return a different storage class in every row (for example, `CASE WHEN id = 1 THEN 1 ELSE 1.5 END`), so a query-backed read is fail-closed for every column read through a numeric type - not only for the ones without a declared type. A value whose storage class does not match that type, or which is not exactly representable in it (an `INTEGER` cell of `300` in a `UInt8` column, a `REAL` cell of `16777217` in a `Float32` column), fails the read instead of being silently coerced. To read a column with values of mixed storage classes, declare it as `String` or cast it to text in the SQLite query. Every inferred column is `Nullable`. The query can be written either as a subquery, or wrapped into the `query` function:

```sql
CREATE TABLE sqlite_table ENGINE = SQLite('sqlite.db', (SELECT col1, col2 FROM table1 WHERE col2 > 1));
CREATE TABLE sqlite_table ENGINE = SQLite('sqlite.db', query('SELECT col1, col2 FROM table1 WHERE col2 > 1'));
```

Passing a query is supported starting from version 26.7. ClickHouse wraps the query into `SELECT ... FROM (<query>)` before sending it to SQLite, so it must not end with a semicolon.

Such a table is read-only: `INSERT` into it is not allowed. The same syntax is supported by the [`sqlite`](/reference/functions/table-functions/sqlite) table function.

<Note>
The subquery form `(SELECT ...)` is parsed by ClickHouse and re-serialized before being sent to SQLite. It must therefore be valid ClickHouse SQL. To pass SQLite-specific syntax that ClickHouse does not parse, use the `query('...')` form, whose text is sent to SQLite verbatim.

Any outer `WHERE`, `LIMIT`, aggregation, etc. of the surrounding ClickHouse query is **not** pushed down into the passed query — it is applied in ClickHouse after the full query result is fetched. To restrict the data read from SQLite, put the filter inside the passed query. With [`external_table_strict_query = 1`](/reference/settings/session-settings/external-table#external_table_strict_query) an outer filter on the columns of the table is rejected with an exception instead of being applied locally, because it cannot be pushed into the passed query. The check covers the top-level `WHERE` predicate and each conjunct of a top-level `AND`. A `PREWHERE` on the columns of this table is not a case for this setting: this table engine do not support `PREWHERE`, and such a query is rejected with `ILLEGAL_PREWHERE` regardless of the setting. The check runs only where a filter could be pushed down at all: when this table is the only table of the query, on either side of an `INNER JOIN`, or on the preserving side of an outer join (the left side of a `LEFT JOIN`, the right side of a `RIGHT JOIN`). On the non-preserving side of a `LEFT`/`RIGHT JOIN` and on either side of a `FULL JOIN` nothing is pushed down and nothing is checked, so a filter on the columns of this table is applied locally after the join even in strict mode. Where the check runs, a predicate that references other tables joined in the surrounding query is not pushed down and is excluded from the check, whether it references only the joined side or mixes it with this table inside one non-`AND` expression (for example an `OR`); such a predicate keeps its usual ClickHouse evaluation point (`WHERE` after the join, `PREWHERE` before it) and is not rejected.
</Note>

## Data types support {#data-types-support}

When you explicitly specify ClickHouse column types in the table definition, the following ClickHouse types can be parsed from SQLite TEXT columns:

- [Date](/reference/data-types/date), [Date32](/reference/data-types/date32)
- [DateTime](/reference/data-types/datetime), [DateTime64](/reference/data-types/datetime64)
- [UUID](/reference/data-types/uuid)
- [Enum8, Enum16](/reference/data-types/enum)
- [Decimal32, Decimal64, Decimal128, Decimal256](/reference/data-types/decimal)
- [FixedString](/reference/data-types/fixedstring)
- All integer types ([UInt8, UInt16, UInt32, UInt64, UInt128, UInt256, Int8, Int16, Int32, Int64, Int128, Int256](/reference/data-types/int-uint))
- [Float32, Float64](/reference/data-types/float)

See [SQLite database engine](/reference/engines/database-engines/sqlite#data_types-support) for the default type mapping.

A SQLite `NULL` read into an explicitly non-`Nullable` ClickHouse column raises the `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN` exception. Declare the column [Nullable](/reference/data-types/nullable) to read `NULL` values. An inferred schema follows the SQLite metadata: a column is `Nullable` unless it is declared `NOT NULL`.

## Usage example {#usage-example}

Shows a query creating the SQLite table:

```sql
SHOW CREATE TABLE sqlite_db.table2;
```

```text
CREATE TABLE SQLite.table2
(
    `col1` Nullable(Int64),
    `col2` Nullable(String)
)
ENGINE = SQLite('sqlite.db','table2');
```

Returns the data from the table:

```sql
SELECT * FROM sqlite_db.table2 ORDER BY col1;
```

```text
┌─col1─┬─col2──┐
│    1 │ text1 │
│    2 │ text2 │
│    3 │ text3 │
└──────┴───────┘
```

**See Also**

- [SQLite](/reference/engines/database-engines/sqlite) engine
- [sqlite](/reference/functions/table-functions/sqlite) table function
)DOCS_MD",
        .syntax = "ENGINE = SQLite('path_to_database_file', 'table')",
        .related = {"MySQL", "PostgreSQL"}});
}

namespace
{
/// The ClickHouse type for a result column that has no declared SQLite type, derived from the storage class
/// of its value in the first result row. `TEXT`, `BLOB` and `NULL` are read as `String`, like a declared
/// type without a numeric affinity. The first row is not a contract for the rest of the result: SQLite may
/// return another storage class in a later row, and the read path fails closed on such a cell instead of
/// coercing it (see `SQLiteStatementReader::checkStorageClass`).
DataTypePtr typeFromStorageClass(int storage_class)
{
    switch (storage_class)
    {
        case SQLITE_INTEGER:
            return make_intrusive<DataTypeInt64>();
        case SQLITE_FLOAT:
            return make_intrusive<DataTypeFloat64>();
        default:
            return make_intrusive<DataTypeString>();
    }
}

/// Whether the value of this storage class is read into the ClickHouse type mapped from a declared SQLite
/// type without being coerced into another value. `String` is read from the text rendering of the cell, so
/// every storage class agrees with it. A `NULL` cell carries no type information at all, so it cannot
/// contradict the declared type either: it leaves the declared type in place, exactly like an empty result
/// does, instead of widening a declared `INTEGER` column whose first value happens to be `NULL` to `String`.
/// A later row of another storage class is caught by the fail-closed read path of a query-backed source.
bool declaredTypeAgreesWithStorageClass(const IDataType & declared_type, int storage_class)
{
    if (storage_class == SQLITE_NULL || isString(declared_type))
        return true;

    if (isFloat(declared_type))
        return storage_class == SQLITE_FLOAT || storage_class == SQLITE_INTEGER;

    return storage_class == SQLITE_INTEGER;
}

ColumnsDescription doQueryResultStructure(sqlite3 * sqlite_db, const String & query)
{
    /// Wrap the query into a subquery (mirroring how the data is read) and prepare it to read the result
    /// columns metadata. SQLite is dynamically typed: `sqlite3_column_decltype` reports the declared type of
    /// a result column that is a direct column of a table (`SELECT id FROM t`), and nothing for any other
    /// result column - an expression (`id + 1`, `CAST(id AS REAL)`), a literal (`1`), an aggregate
    /// (`count(*)`). Such a column is typed from the storage class of its value in the first result row,
    /// which is the only type information SQLite has for it. That requires stepping the statement once, i.e.
    /// starting the query in SQLite. When the query returns no rows, or the value is `NULL`, such a column is
    /// `String`, like every declared type without a numeric affinity. A numeric type inferred this way is
    /// enforced by the read path: a later row of another storage class fails the read instead of being
    /// coerced (`SQLiteStatementReader::checkStorageClass`), and the user can declare the column as `String`
    /// to read mixed values.
    ///
    /// A declared type is not trusted blindly either. SQLite reports one for the result column of a compound
    /// `SELECT` as well, taken from one of its arms, while the rows come from all of them:
    /// `SELECT * FROM (SELECT name FROM t UNION ALL SELECT id FROM t) AS __subquery` reports `INTEGER` and
    /// returns the TEXT cells of `name` first. Inferring `Int64` from that would read those cells through
    /// `sqlite3_column_int64` and silently turn them into `0`. So whenever a declared type maps to a numeric
    /// ClickHouse type - the only case with a coercing accessor to guard - the first row is fetched and the
    /// declared type is used only if the storage class of that row agrees with it; otherwise the column is
    /// typed from the storage class, exactly like an undeclared one. A `NULL` first value and an empty result
    /// are no evidence against the declared type, so both keep it. This only ever widens the inferred type
    /// (to `Float64`, or to `String`), never narrows it. Later rows are covered by the read path, which is
    /// fail-closed for every column of a query-backed read.
    const auto wrapped = buildQueryForExternalDatabaseSubquery(query, {}, IdentifierQuotingStyle::BackticksSQLite);

    /// Preparing loads the database schema and needs a shared lock; retry instead of failing while a
    /// concurrent writer holds an exclusive lock, like the scan paths do.
    auto statement = SQLiteFormatImpl::prepareSQLiteStatementRetryOnBusy(sqlite_db, wrapped);
    sqlite3_stmt * compiled_stmt = statement.get();

    const int column_count = sqlite3_column_count(compiled_stmt);
    if (column_count == 0)
        throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR, "SQLite query returned no columns: {}", query);

    std::vector<DataTypePtr> declared_data_types(column_count);
    bool needs_first_row = false;
    for (int i = 0; i < column_count; ++i)
    {
        if (const char * declared_type = sqlite3_column_decltype(compiled_stmt, i))
        {
            declared_data_types[i] = convertSQLiteDataType(declared_type);
            /// A declared type that maps to `String` is read through the text path, which renders every
            /// storage class, so there is nothing for the first row to invalidate.
            needs_first_row |= !isString(declared_data_types[i]);
        }
        else
        {
            needs_first_row = true;
        }
    }

    /// Fetch the first row only when a column needs it, so that a query whose every result column is a
    /// declared textual table column is still described without being executed.
    bool has_first_row = false;
    if (needs_first_row)
    {
        int status = SQLiteFormatImpl::stepSQLiteStatementRetryOnBusy(compiled_stmt);
        if (status != SQLITE_ROW && status != SQLITE_DONE)
            throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR,
                            "Cannot fetch the first row of the SQLite query to infer its structure. Error status: {}. Message: {}",
                            status, sqlite3_errmsg(sqlite_db));
        has_first_row = status == SQLITE_ROW;
    }

    NamesAndTypesList columns;
    for (int i = 0; i < column_count; ++i)
    {
        const char * name = sqlite3_column_name(compiled_stmt, i);

        DataTypePtr type;
        if (declared_data_types[i] && (!has_first_row || declaredTypeAgreesWithStorageClass(*declared_data_types[i], sqlite3_column_type(compiled_stmt, i))))
            type = declared_data_types[i];
        else if (has_first_row)
            type = typeFromStorageClass(sqlite3_column_type(compiled_stmt, i));
        else
            type = make_intrusive<DataTypeString>();

        columns.emplace_back(String(name), make_intrusive<DataTypeNullable>(type));
    }

    return ColumnsDescription{columns};
}
}

}

#endif
