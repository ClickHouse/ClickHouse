#include <Storages/StoragePostgreSQL.h>

#if USE_LIBPQXX
#include <Processors/Sources/PostgreSQLSource.h>

#include <Common/parseAddress.h>
#include <Common/assert_cast.h>
#include <Common/parseRemoteDescription.h>
#include <Common/logger_useful.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/RemoteHostFilter.h>
#include <Common/thread_local_rng.h>
#include <Common/ThreadPool.h>

#include <Core/Settings.h>
#include <Core/PostgreSQL/PoolWithFailover.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeNullable.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>

#include <Formats/FormatSettings.h>

#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sinks/SinkToStorage.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Storages/MutationCommands.h>
#include <Storages/StorageFactory.h>
#include <Storages/TableNameOrQuery.h>
#include <Storages/transformQueryForExternalDatabase.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/PostgreSQL/PostgreSQLSettings.h>

#include <Databases/PostgreSQL/fetchPostgreSQLTableStructure.h>

#include <base/range.h>
#include <base/scope_guard.h>

#include <boost/algorithm/string/join.hpp>
#include <fmt/format.h>

#include <array>
#include <condition_variable>
#include <mutex>
#include <unordered_map>

#include <libpq-fe.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_postgresql_mutations;
    extern const SettingsBool external_table_functions_use_nulls;
    extern const SettingsUInt64 glob_expansion_max_elements;
}

namespace PostgreSQLSetting
{
    extern const PostgreSQLSettingsUInt64 postgresql_connection_pool_size;
    extern const PostgreSQLSettingsUInt64 postgresql_connection_pool_wait_timeout;
    extern const PostgreSQLSettingsUInt64 postgresql_connection_pool_retries;
    extern const PostgreSQLSettingsBool postgresql_connection_pool_auto_close_connection;
    extern const PostgreSQLSettingsUInt64 postgresql_connection_attempt_timeout;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int POSTGRESQL_CONNECTION_FAILURE;
    extern const int POSTGRESQL_QUERY_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{
/// Infer the structure of a result of a user-provided query by running it with `LIMIT 0` on the PostgreSQL side.
ColumnsDescription doQueryResultStructure(pqxx::connection & connection, const String & query, bool use_nulls);
}

namespace
{

/// Stable built-in PostgreSQL type OIDs (from `pg_type.h`). Used to prove a remote column's type before
/// a DELETE predicate that references it is pushed down.
constexpr int PG_TYPE_OID_INT8 = 20;
constexpr int PG_TYPE_OID_INT2 = 21;
constexpr int PG_TYPE_OID_INT4 = 23;
constexpr int PG_TYPE_OID_TEXT = 25;
constexpr int PG_TYPE_OID_VARCHAR = 1043;
constexpr int PG_TYPE_OID_UUID = 2950;

struct RemoteColumnForMutation
{
    int type_oid = 0;
    bool collation_is_deterministic = true;
    bool is_nullable = true;
};

/// Read, in the caller's transaction (so it is the same snapshot the delete runs against), the type OID
/// and collation determinism of every column of the target table. The relation is resolved with the
/// already-quoted identifier cast to `regclass`, exactly as the delete statement resolves it (honouring
/// the search path), so a table that does not exist raises PostgreSQL's own `42P01` here rather than a
/// misleading per-column error. `pg_collation.collisdeterministic` exists only in PostgreSQL 12+, but
/// non-deterministic collations were introduced in 12 too, so on older servers every collation is
/// deterministic and the column is simply not referenced.
std::unordered_map<String, RemoteColumnForMutation>
fetchRemoteColumnsForMutation(pqxx::work & tx, const String & quoted_table)
{
    const bool has_collation_determinism
        = tx.exec("SELECT current_setting('server_version_num')::int >= 120000")[0][0].as<bool>();
    const String determinism = has_collation_determinism ? "COALESCE(c.collisdeterministic, true)" : "true";

    const String query = fmt::format(
        "SELECT a.attname, a.atttypid, {}, a.attnotnull "
        "FROM pg_attribute a "
        "LEFT JOIN pg_collation c ON c.oid = a.attcollation "
        "WHERE a.attrelid = {}::regclass AND NOT a.attisdropped AND a.attnum > 0",
        determinism, tx.quote(quoted_table));

    std::unordered_map<String, RemoteColumnForMutation> columns;
    const pqxx::result rows = tx.exec(query);
    /// The row iterator yields a lightweight `row_ref` by value, so bind it by value (a reference
    /// would bind to a temporary, which `-Wrange-loop-bind-reference` rejects).
    for (const auto row : rows)
        columns.emplace(
            row[0].as<std::string>(),
            RemoteColumnForMutation{
                .type_oid = row[1].as<int>(),
                .collation_is_deterministic = row[2].as<bool>(),
                .is_nullable = !row[3].as<bool>()});
    return columns;
}

/// Throw unless the remote column's comparison semantics are provably identical to the ClickHouse
/// column's for this usage, so a pushed-down DELETE removes exactly the rows the query selected. This is
/// a deliberately small v1 allowlist (fail-closed): integer and uuid columns, and text/varchar columns
/// used only with equality under a deterministic collation; and a nullable remote column requires a
/// Nullable ClickHouse column. Everything else — decimals, floats, booleans, dates, timestamps, char(n),
/// enums, text ordering/LIKE, non-deterministic collations — is rejected and left to a follow-up. See
/// `transformMutationPredicateForExternalDatabase` for why a mutation (unlike a SELECT) cannot re-filter
/// the remote's match locally.
void checkRemoteColumnEquivalenceForDelete(
    const String & column,
    ExternalDatabaseMutationColumnUsage usage,
    const NamesAndTypesList & clickhouse_columns,
    const std::unordered_map<String, RemoteColumnForMutation> & remote_columns,
    const String & predicate_for_message)
{
    DataTypePtr clickhouse_type;
    for (const auto & name_and_type : clickhouse_columns)
        if (name_and_type.name == column)
        {
            clickhouse_type = name_and_type.type;
            break;
        }

    const auto remote_it = remote_columns.find(column);

    auto reject = [&](const String & reason)
    {
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "The DELETE predicate '{}' cannot be pushed down to PostgreSQL: column '{}' {}. A mutation "
            "applies whatever rows the remote matches and cannot re-check them locally, so it is pushed "
            "down only when the remote column's comparison semantics are provably identical to "
            "ClickHouse's. Supported for delete: integer and uuid columns, and text/varchar columns "
            "compared only with =, != or IN under a deterministic collation; a nullable remote column "
            "requires a Nullable ClickHouse column.",
            predicate_for_message, column, reason);
    };

    if (!clickhouse_type || remote_it == remote_columns.end())
    {
        reject("could not be resolved to a PostgreSQL column");
        return;
    }

    const auto & remote = remote_it->second;

    /// A remote NULL is materialized into the column's default for a non-Nullable ClickHouse type
    /// (see PostgreSQLSource), so a predicate on such a column — `isNull`, or a comparison whose result
    /// differs between NULL and the default — matches different rows in the two engines. Require a
    /// Nullable ClickHouse column whenever the remote column is nullable. Applies to every usage.
    if (remote.is_nullable && !isNullableOrLowCardinalityNullable(clickhouse_type))
        reject("is nullable in PostgreSQL but the ClickHouse column is not Nullable, so a remote NULL is "
               "read as the column default and the predicate can match different rows");

    /// An `IS NULL` / `IS NOT NULL` test compares no values, so once nullability matches (above) it is
    /// equivalent for the scalar types this validator supports, regardless of the ClickHouse type's width
    /// or collation. It is NOT equivalent for a composite (row) type: PostgreSQL reports a composite whose
    /// fields are all NULL as `IS NULL`, while ClickHouse reads that value as the non-null string `'(,)'`,
    /// so a pushed-down `isNull` / `isNotNull` would match different rows than ClickHouse's own predicate.
    /// Restrict the test to the supported scalar OIDs and fail-close on everything else (composite/row
    /// types, arrays, json, …), rather than accepting every remote type as the early return here
    /// previously did whenever the operand was a plain identifier.
    if (usage == ExternalDatabaseMutationColumnUsage::IsNull)
    {
        switch (remote.type_oid)
        {
            case PG_TYPE_OID_INT2:
            case PG_TYPE_OID_INT4:
            case PG_TYPE_OID_INT8:
            case PG_TYPE_OID_UUID:
            case PG_TYPE_OID_TEXT:
            case PG_TYPE_OID_VARCHAR:
                return;
            default:
                reject(fmt::format(
                    "has PostgreSQL type OID {}, whose IS NULL / IS NOT NULL semantics are not provably "
                    "identical to ClickHouse's (for example a composite/row type, which PostgreSQL reports "
                    "as NULL when all of its fields are NULL while ClickHouse reads it as a non-null value)",
                    remote.type_oid));
                return;
        }
    }

    const WhichDataType which(removeLowCardinalityAndNullable(clickhouse_type));

    if (usage == ExternalDatabaseMutationColumnUsage::Pattern)
    {
        reject("is used with LIKE/NOT LIKE, which is not pushed down for deletes");
        return;
    }

    switch (remote.type_oid)
    {
        case PG_TYPE_OID_INT2:
        case PG_TYPE_OID_INT4:
        case PG_TYPE_OID_INT8:
        {
            /// The remote value is read into the ClickHouse column with a `static_cast` to its type, so
            /// the ClickHouse type must represent the whole range of the remote integer without narrowing
            /// or a sign change — otherwise the row ClickHouse sees (e.g. a remote `255` as `Int8` -> -1,
            /// or a negative value as a `UInt`) differs from the row the remote matches, and the
            /// pushed-down predicate would delete a row ClickHouse's own predicate does not. PostgreSQL
            /// integers are signed, so require a signed ClickHouse integer at least as wide.
            if (!which.isInteger())
                reject("is an integer in PostgreSQL but not an integer in ClickHouse");
            const int remote_bits
                = remote.type_oid == PG_TYPE_OID_INT2 ? 16 : (remote.type_oid == PG_TYPE_OID_INT4 ? 32 : 64);
            int clickhouse_signed_bits = 0;
            if (which.isInt8())
                clickhouse_signed_bits = 8;
            else if (which.isInt16())
                clickhouse_signed_bits = 16;
            else if (which.isInt32())
                clickhouse_signed_bits = 32;
            else if (which.isInt64())
                clickhouse_signed_bits = 64;
            else if (which.isInt128())
                clickhouse_signed_bits = 128;
            else if (which.isInt256())
                clickhouse_signed_bits = 256;
            if (clickhouse_signed_bits < remote_bits)
                reject(fmt::format(
                    "is a {}-bit signed integer in PostgreSQL that the ClickHouse column cannot hold without "
                    "narrowing or a sign change (use a signed ClickHouse integer at least {} bits wide)",
                    remote_bits, remote_bits));
            return;
        }
        case PG_TYPE_OID_UUID:
            if (!which.isUUID())
                reject("is a uuid in PostgreSQL but not a UUID in ClickHouse");
            return;
        case PG_TYPE_OID_TEXT:
        case PG_TYPE_OID_VARCHAR:
            if (!which.isString())
                reject("is text in PostgreSQL but not String in ClickHouse");
            if (usage != ExternalDatabaseMutationColumnUsage::Equality)
                reject("is a text column compared with an ordering operator, whose result depends on the remote collation");
            if (!remote.collation_is_deterministic)
                reject("is a text column with a non-deterministic collation, under which PostgreSQL may treat as equal strings ClickHouse does not");
            return;
        default:
            reject(fmt::format("has PostgreSQL type OID {}, which is not supported for delete pushdown", remote.type_oid));
    }
}

}

StoragePostgreSQL::StoragePostgreSQL(
    const StorageID & table_id_,
    postgres::PoolWithFailoverPtr pool_,
    const TableNameOrQuery & remote_table_or_query_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_,
    const String & remote_table_schema_,
    const String & on_conflict_)
    : StorageWithCommonVirtualColumns(table_id_)
    , remote_table_or_query(remote_table_or_query_)
    , remote_table_schema(remote_table_schema_)
    , on_conflict(on_conflict_)
    , pool(std::move(pool_))
    , log(getLogger("StoragePostgreSQL (" + table_id_.getFullTableName() + ")"))
{
    StorageInMemoryMetadata storage_metadata;

    if (columns_.empty())
    {
        auto columns = getTableStructureFromData(pool, remote_table_or_query, remote_table_schema, context_);
        storage_metadata.setColumns(columns);
    }
    else
        storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StoragePostgreSQL::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

ColumnsDescription StoragePostgreSQL::getTableStructureFromData(
    const postgres::PoolWithFailoverPtr & pool_,
    const TableNameOrQuery & table_or_query,
    const String & schema,
    const ContextPtr & context_)
{
    const bool use_nulls = context_->getSettingsRef()[Setting::external_table_functions_use_nulls];
    auto connection_holder = pool_->get();

    if (table_or_query.isQuery())
        return doQueryResultStructure(connection_holder->get(), table_or_query.getQuery(), use_nulls);

    auto columns_info = fetchPostgreSQLTableStructure(
            connection_holder->get(), table_or_query.getTableName(), schema, use_nulls).physical_columns;

    if (!columns_info)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table structure not returned");

    return ColumnsDescription{columns_info->columns};
}

namespace
{

class ReadFromPostgreSQL : public SourceStepWithFilter
{
public:
    ReadFromPostgreSQL(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        size_t max_block_size_,
        String remote_table_schema_,
        TableNameOrQuery remote_table_or_query_,
        NameSet local_only_columns_,
        postgres::PoolWithFailoverPtr pool_)
        : SourceStepWithFilter(std::move(sample_block), column_names_, query_info_, storage_snapshot_, context_)
        , logger(getLogger("ReadFromPostgreSQL"))
        , max_block_size(max_block_size_)
        , remote_table_schema(remote_table_schema_)
        , remote_table_or_query(remote_table_or_query_)
        , local_only_columns(std::move(local_only_columns_))
        , pool(std::move(pool_))
    {
    }

    [[nodiscard]] std::string getName() const override { return "ReadFromPostgreSQL"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<ReadFromPostgreSQL>(
            requiredSourceColumns(),
            query_info,
            storage_snapshot,
            context,
            getOutputHeader(),
            max_block_size,
            remote_table_schema,
            remote_table_or_query,
            local_only_columns,
            pool);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        String query;
        if (remote_table_or_query.isQuery())
        {
            /// The user-provided query is passed to PostgreSQL as is, wrapped into a subquery to project
            /// only the required columns. Predicate and LIMIT pushdown are not applied in this case, so
            /// reject any outer filter under external_table_strict_query.
            rejectOuterFilterForQueryBackedExternalSourceIfStrict(
                query_info,
                storage_snapshot->metadata->getColumns().getAllPhysical(),
                context,
                storage_snapshot->storage.getStorageID(),
                local_only_columns);
            query = buildQueryForExternalDatabaseSubquery(
                remote_table_or_query.getQuery(), required_source_columns, IdentifierQuotingStyle::DoubleQuotesPostgreSQL);
        }
        else
        {
            std::optional<size_t> transform_query_limit;
            if (limit && !filter_actions_dag)
                transform_query_limit = limit;

            /// Connection is already made to the needed database, so it should not be present in the query;
            /// remote_table_schema is empty if it is not specified, will access only table_name.
            ///
            /// All physical columns are pushdown-eligible: a `MATERIALIZED` column is a column of the remote
            /// table (its value is written there on `INSERT` and read back from there), so a predicate over it
            /// is pushed down like one over an ordinary column.
            query = transformQueryForExternalDatabase(
                query_info,
                required_source_columns,
                storage_snapshot->metadata->getColumns().getAllPhysical(),
                IdentifierQuotingStyle::DoubleQuotesPostgreSQL,
                LiteralEscapingStyle::PostgreSQL,
                remote_table_schema,
                remote_table_or_query.getTableName(),
                storage_snapshot->storage.getStorageID(),
                context,
                transform_query_limit,
                {},
                local_only_columns);
        }
        LOG_TRACE(logger, "Query: {}", query);

        pipeline.init(Pipe(std::make_shared<PostgreSQLSource<>>(pool->get(), query, getOutputHeader(), max_block_size)));
    }

    LoggerPtr logger;
    size_t max_block_size;
    String remote_table_schema;
    TableNameOrQuery remote_table_or_query;
    NameSet local_only_columns;
    postgres::PoolWithFailoverPtr pool;
};

}

void StoragePostgreSQL::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);

    Block sample_block;
    for (const String & column_name : column_names)
    {
        auto column_data = storage_snapshot->metadata->getColumns().getPhysical(column_name);
        sample_block.insert({ column_data.type, column_data.name });
    }

    auto reading = std::make_unique<ReadFromPostgreSQL>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        std::make_shared<const Block>(sample_block),
        max_block_size,
        remote_table_schema,
        remote_table_or_query,
        getLocalOnlyColumnNames(storage_snapshot->metadata),
        pool);
    query_plan.addStep(std::move(reading));
}


class PostgreSQLSink final : public SinkToStorage
{

using Row = std::vector<std::optional<std::string>>;

public:
    explicit PostgreSQLSink(
        const StorageMetadataPtr & metadata_snapshot_,
        postgres::ConnectionHolderPtr connection_holder_,
        const String & remote_table_name_,
        const String & remote_table_schema_,
        const String & on_conflict_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , metadata_snapshot(metadata_snapshot_)
        , connection_holder(std::move(connection_holder_))
        , remote_table_name(remote_table_name_)
        , remote_table_schema(remote_table_schema_)
        , on_conflict(on_conflict_)
    {
    }

    String getName() const override { return "PostgreSQLSink"; }

    void consume(Chunk & chunk) override
    {
        auto block = getHeader().cloneWithColumns(chunk.getColumns());
        if (!inserter)
        {
            if (on_conflict.empty())
            {
                inserter = std::make_unique<StreamTo>(connection_holder->get(),
                        remote_table_schema.empty() ? pqxx::table_path({remote_table_name})
                                                    : pqxx::table_path({remote_table_schema, remote_table_name}), block.getNames());
            }
            else
            {
                inserter = std::make_unique<PreparedInsert>(connection_holder->get(),
                        remote_table_schema.empty() ? pqxx::table_path({remote_table_name})
                                                    : pqxx::table_path({remote_table_schema, remote_table_name}),
                        block.getNames(), on_conflict);
            }
        }

        const auto columns = block.getColumns();
        const size_t num_rows = block.rows();
        const size_t num_cols = block.columns();
        const auto data_types = block.getDataTypes();

        /// std::optional lets libpqxx to know if value is NULL
        std::vector<std::optional<std::string>> row(num_cols);

        for (const auto i : collections::range(0, num_rows))
        {
            for (const auto j : collections::range(0, num_cols))
            {
                if (columns[j]->isNullAt(i))
                {
                    row[j] = std::nullopt;
                }
                else
                {
                    WriteBufferFromOwnString ostr;

                    if (isArray(data_types[j]))
                    {
                        parseArray((*columns[j])[i], data_types[j], ostr);
                    }
                    else
                    {
                        data_types[j]->getDefaultSerialization()->serializeText(*columns[j], i, ostr, getDefaultFormatSettings());
                    }

                    row[j] = ostr.str();
                }
            }

            try
            {
                inserter->insert(row);
            }
            catch (const pqxx::argument_error & e)
            {
                /// libpqxx throws pqxx::argument_error when the string contains invalid UTF-8.
                /// Since pqxx::argument_error is a std::invalid_argument, which is a std::logic_error,
                /// and unhandled std::logic_error is treated as a "Logical error" with code 1001,
                /// we need to wrap it into a DB::Exception.
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot insert data into PostgreSQL: {}", e.what());
            }
        }
    }

    void onFinish() override
    {
        if (inserter)
            inserter->complete();
    }

    /// Cannot just use serializeAsText for array data type even though it converts perfectly
    /// any dimension number array into text format, because it encloses in '[]' and for postgres it must be '{}'.
    /// Check if array[...] syntax from PostgreSQL will be applicable.
    static void parseArray(const Field & array_field, const DataTypePtr & data_type, WriteBuffer & ostr)
    {
        const auto * array_type = typeid_cast<const DataTypeArray *>(data_type.get());
        const auto & nested = array_type->getNestedType();
        const auto & array = array_field.safeGet<Array>();

        if (!isArray(nested))
        {
            parseArrayContent(array, data_type, ostr);
            return;
        }

        writeChar('{', ostr);

        const auto * nested_array_type = typeid_cast<const DataTypeArray *>(nested.get());
        for (auto iter = array.begin(); iter != array.end(); ++iter)
        {
            if (iter != array.begin())
                writeText(", ", ostr);

            if (!isArray(nested_array_type->getNestedType()))
            {
                parseArrayContent(iter->safeGet<Array>(), nested, ostr);
            }
            else
            {
                parseArray(*iter, nested, ostr);
            }
        }

        writeChar('}', ostr);
    }

    /// Conversion is done via column casting because with writeText(Array..) got incorrect conversion
    /// of Date and DateTime data types and it added extra quotes for values inside array.
    static void parseArrayContent(const Array & array_field, const DataTypePtr & data_type, WriteBuffer & ostr)
    {
        auto nested_type = typeid_cast<const DataTypeArray *>(data_type.get())->getNestedType();
        auto array_column = ColumnArray::create(nested_type->createColumn());
        array_column->insert(array_field);

        const IColumn & nested_column = array_column->getData();
        const auto serialization = nested_type->getDefaultSerialization();

        FormatSettings settings;
        settings.pretty.charset = FormatSettings::Pretty::Charset::ASCII;

        writeChar('{', ostr);
        for (size_t i = 0, size = array_field.size(); i < size; ++i)
        {
            if (i != 0)
                writeChar(',', ostr);

            serialization->serializeText(nested_column, i, ostr, settings);
        }
        writeChar('}', ostr);
    }

    static MutableColumnPtr createNested(DataTypePtr nested)
    {
        bool is_nullable = false;
        if (nested->isNullable())
        {
            is_nullable = true;
            nested = static_cast<const DataTypeNullable *>(nested.get())->getNestedType();
        }

        WhichDataType which(nested);
        MutableColumnPtr nested_column;
        if (which.isString() || which.isFixedString())   nested_column = ColumnString::create();
        else if (which.isInt8() || which.isInt16())      nested_column = ColumnInt16::create();
        else if (which.isUInt8() || which.isUInt16())    nested_column = ColumnUInt16::create();
        else if (which.isInt32())                        nested_column = ColumnInt32::create();
        else if (which.isUInt32())                       nested_column = ColumnUInt32::create();
        else if (which.isInt64())                        nested_column = ColumnInt64::create();
        else if (which.isUInt64())                       nested_column = ColumnUInt64::create();
        else if (which.isFloat32())                      nested_column = ColumnFloat32::create();
        else if (which.isFloat64())                      nested_column = ColumnFloat64::create();
        else if (which.isDate())                         nested_column = ColumnUInt16::create();
        else if (which.isDate32())                       nested_column = ColumnInt32::create();
        else if (which.isDateTime())                     nested_column = ColumnUInt32::create();
        else if (which.isUUID())                         nested_column = ColumnUUID::create();
        else if (which.isDateTime64())
        {
            nested_column = ColumnDecimal<DateTime64>::create(0, 6);
        }
        else if (which.isDecimal32())
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal32> *>(nested.get());
            nested_column = ColumnDecimal<Decimal32>::create(0, type->getScale());
        }
        else if (which.isDecimal64())
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal64> *>(nested.get());
            nested_column = ColumnDecimal<Decimal64>::create(0, type->getScale());
        }
        else if (which.isDecimal128())
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal128> *>(nested.get());
            nested_column = ColumnDecimal<Decimal128>::create(0, type->getScale());
        }
        else if (which.isDecimal256())
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal256> *>(nested.get());
            nested_column = ColumnDecimal<Decimal256>::create(0, type->getScale());
        }
        else if (which.isDecimal512())
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal512> *>(nested.get());
            nested_column = ColumnDecimal<Decimal512>::create(0, type->getScale());
        }
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Type conversion not supported");

        if (is_nullable)
            return ColumnNullable::create(std::move(nested_column), ColumnUInt8::create(nested_column->size(), static_cast<UInt8>(0)));

        return nested_column;
    }


private:
    struct Inserter
    {
        pqxx::connection & connection;
        pqxx::work tx;

        explicit Inserter(pqxx::connection & connection_)
            : connection(connection_)
            , tx(connection) {}

        virtual ~Inserter() = default;

        virtual void insert(const Row & row) = 0;
        virtual void complete() = 0;
    };

    struct StreamTo : Inserter
    {
        Names columns;
        pqxx::stream_to stream;

        StreamTo(pqxx::connection & connection_, pqxx::table_path table_, Names columns_)
            : Inserter(connection_)
            , columns(std::move(columns_))
            , stream(pqxx::stream_to::raw_table(tx, connection.quote_table(table_), connection.quote_columns(columns)))
        {
        }

        void complete() override
        {
            stream.complete();
            tx.commit();
        }

        void insert(const Row & row) override
        {
            stream.write_row(row);
        }
    };

    struct PreparedInsert : Inserter
    {
        PreparedInsert(pqxx::connection & connection_, const pqxx::table_path & table, const Names & columns, const String & on_conflict_)
            : Inserter(connection_)
            , statement_name("insert_" + getHexUIntLowercase(thread_local_rng()))
        {
            WriteBufferFromOwnString buf;
            buf << "INSERT INTO " << connection.quote_table(table) << " (" << connection.quote_columns(columns) << ") VALUES (";
            for (size_t i = 1; i <= columns.size(); ++i)
            {
                if (i > 1)
                    buf << ", ";
                buf << "$" << i;
            }
            buf << ") ";
            buf << on_conflict_;
            connection.prepare(statement_name, buf.str());
            prepared = true;
        }

        void complete() override
        {
            connection.unprepare(statement_name);
            prepared = false;
            tx.commit();
        }

        void insert(const Row & row) override
        {
            pqxx::params params;
            params.reserve(row.size());
            params.append_multi(row);
            tx.exec_prepared(statement_name, params);
        }

        ~PreparedInsert() override
        {
            try
            {
                if (prepared)
                    connection.unprepare(statement_name);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        const String statement_name;
        bool prepared = false;
    };

    StorageMetadataPtr metadata_snapshot;
    postgres::ConnectionHolderPtr connection_holder;
    const String remote_db_name, remote_table_name, remote_table_schema, on_conflict;

    std::unique_ptr<Inserter> inserter;
};


SinkToStoragePtr StoragePostgreSQL::write(
        const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr /* context */, bool /*async_insert*/)
{
    if (remote_table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot write into a PostgreSQL table representing the result of a query");

    return std::make_shared<PostgreSQLSink>(metadata_snapshot, pool->get(), remote_table_or_query.getTableName(), remote_table_schema, on_conflict);
}

void StoragePostgreSQL::checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const
{
    if (commands.empty())
        return;

    /// A mutation on a PostgreSQL table is pushed down and committed on the remote server, a new and
    /// destructive path (see `allow_experimental_postgresql_mutations`). It is opt-in while it
    /// stabilises; reads and inserts do not go through here and stay available. Checked first, and here
    /// rather than only in `mutate`, so both `DELETE FROM` and `ALTER TABLE ... DELETE` are gated at
    /// validation time (both interpreters call `checkMutationIsPossible` before executing).
    if (!settings[Setting::allow_experimental_postgresql_mutations])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Mutations (DELETE/UPDATE) on the PostgreSQL table engine are experimental and disabled by "
            "default. Set `allow_experimental_postgresql_mutations = 1` to enable them.");

    if (remote_table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot mutate a PostgreSQL table representing the result of a query");

    if (commands.size() > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mutations cannot be combined for the PostgreSQL table engine");

    if (commands.front().type != MutationCommand::Type::DELETE)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only the DELETE mutation is supported for the PostgreSQL table engine");
}

void StoragePostgreSQL::mutate(const MutationCommands & commands, ContextPtr local_context)
{
    if (commands.empty())
        return;

    checkMutationIsPossible(commands, local_context->getSettingsRef());

    /// Hoisted into a local: `ast` reparses `ast_text` on every call.
    const auto alter_command = commands.front().ast();
    if (!alter_command || !alter_command->predicate)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The DELETE mutation command has no predicate");

    /// Bound to a local: `getInMemoryMetadataPtr` returns a `StorageMetadataHandle` whose `operator->`
    /// is deleted on an rvalue, so the handle must outlive the member access.
    const auto metadata = getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ false);
    const NamesAndTypesList clickhouse_columns = metadata->getColumns().getAllPhysical();

    auto connection_holder = pool->get();
    auto & connection = connection_holder->get();

    /// `pqxx::table_path` is a `std::initializer_list`, whose backing array is destroyed at the end
    /// of the full-expression; passing the braced list straight to `quote_table` keeps it alive for
    /// the call, where storing it in a variable first would dangle (`-Wdangling`).
    const String quoted_table = remote_table_schema.empty()
        ? connection.quote_table({remote_table_or_query.getTableName()})
        : connection.quote_table({remote_table_schema, remote_table_or_query.getTableName()});

    /// Lets `KILL QUERY` and `max_execution_time` interrupt a statement blocked on a remote lock.
    const QueryStatusPtr query_status = local_context->getProcessListElement();

    /// The statement is executed in a single transaction and the function returns only after
    /// PostgreSQL confirms the commit. It is not retried on any failure: once the statement may
    /// have reached the server, a retry could apply it twice.
    try
    {
        pqxx::work tx(connection);

        /// The `LOCK TABLE`, `exec` and `commit` below all block, and libpqxx offers no way to
        /// interrupt them. So a watcher thread sends `PQcancel` (thread-safe, and built against this
        /// connection before any statement starts) while the query is killed; the cancelled statement
        /// then returns a `query_canceled` error, surfaced as the cancellation it is in the `sql_error`
        /// handler. It is set up before the relation lock below so that a delete left waiting on that
        /// lock (a concurrent `ACCESS EXCLUSIVE` holder) stays interruptible by `KILL QUERY` and
        /// `max_execution_time`. It keeps re-issuing the cancel until the statement finishes rather than
        /// sending one and stopping: a single cancel dispatched before the statement starts, or while
        /// the server is idle after `BEGIN`, interrupts nothing (a successful dispatch is not a
        /// guaranteed interrupt), and the statement could then run unprotected. The watcher is woken the
        /// instant the statement finishes, so it never outlives the call.
        auto cancel_handle = makeCancelHandle(tx);
        std::mutex watcher_mutex;
        std::condition_variable watcher_cv;
        bool statement_finished = false;

        ThreadFromGlobalPool cancel_watcher([&]
        {
            std::unique_lock lock(watcher_mutex);
            while (!statement_finished)
            {
                if (query_status && query_status->isKilled())
                {
                    std::array<char, 256> error{};
                    if (!PQcancel(cancel_handle.get(), error.data(), static_cast<int>(error.size())))
                        LOG_WARNING(log, "Cannot cancel the PostgreSQL statement: {}", error.data());
                }
                watcher_cv.wait_for(lock, std::chrono::milliseconds(100));
            }
        });

        SCOPE_EXIT({
            {
                std::lock_guard lock(watcher_mutex);
                statement_finished = true;
            }
            watcher_cv.notify_all();
            cancel_watcher.join();
        });

        /// A kill that landed while the connection was being acquired or `BEGIN` ran must stop the
        /// delete before anything is sent: nothing has been applied, so fail closed.
        if (query_status)
            query_status->throwIfKilled();

        /// Hold the relation against concurrent DDL for the whole transaction. `ACCESS SHARE` (what any
        /// reader takes, and which needs only `SELECT` privilege) conflicts with the `ACCESS EXCLUSIVE`
        /// lock an `ALTER` acquires, so the column types and collations validated below cannot change
        /// under the delete. Taken before the catalog read, it closes the window between validating the
        /// schema and deleting against it; a relation that does not exist raises `42P01` here. This wait
        /// is covered by the watcher set up above.
        tx.exec("LOCK TABLE " + quoted_table + " IN ACCESS SHARE MODE");

        /// Translate the predicate against the remote column types/collations read in THIS transaction,
        /// so the schema the delete runs against is exactly the one that was validated. The predicate is
        /// translated in full or the query fails (see `transformMutationPredicateForExternalDatabase`),
        /// and each predicate column must be provably equivalent between the two engines, because a
        /// mutation commits whatever the remote matched and cannot re-filter it locally.
        const auto remote_columns = fetchRemoteColumnsForMutation(tx, quoted_table);
        const String where = transformMutationPredicateForExternalDatabase(
            *alter_command->predicate,
            clickhouse_columns,
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL,
            LiteralEscapingStyle::PostgreSQL,
            local_context,
            [&](const String & column, ExternalDatabaseMutationColumnUsage usage)
            {
                checkRemoteColumnEquivalenceForDelete(
                    column, usage, clickhouse_columns, remote_columns,
                    alter_command->predicate->formatForErrorMessage());
            });

        const String query = fmt::format("DELETE FROM {} WHERE {}", quoted_table, where);
        LOG_TRACE(log, "Query: {}", query);

        const auto result = tx.exec(query);

        /// A kill after the statement but before the commit must not be committed: throwing here
        /// lets the transaction roll back, so an interrupted delete applies nothing.
        if (query_status)
            query_status->throwIfKilled();

        tx.commit();
        LOG_DEBUG(log, "Deleted {} rows on the PostgreSQL side", result.affected_rows());
    }
    catch (const pqxx::in_doubt_error & e)
    {
        connection_holder->setBroken();
        throw Exception(ErrorCodes::POSTGRESQL_QUERY_ERROR,
            "The outcome of the PostgreSQL transaction is unknown: the connection failed while its COMMIT was in progress. "
            "The DELETE may or may not have been applied; it is not retried automatically. Error: {}", e.what());
    }
    catch (const pqxx::statement_completion_unknown & e)
    {
        connection_holder->setBroken();
        throw Exception(ErrorCodes::POSTGRESQL_QUERY_ERROR,
            "The outcome of the PostgreSQL statement is unknown: the connection failed while it was executing. "
            "The DELETE may or may not have been applied; it is not retried automatically. Error: {}", e.what());
    }
    catch (const pqxx::broken_connection & e)
    {
        connection_holder->setBroken();
        throw Exception(ErrorCodes::POSTGRESQL_CONNECTION_FAILURE,
            "The connection to PostgreSQL failed before the transaction was committed, so nothing was applied. Error: {}", e.what());
    }
    catch (const pqxx::sql_error & e)
    {
        /// A statement cancelled by `KILL QUERY` or `max_execution_time` comes back here as a
        /// `query_canceled` error (the watcher sent `PQcancel`); report it as the cancellation it
        /// is — `QUERY_WAS_CANCELLED` / `TIMEOUT_EXCEEDED` — not a generic PostgreSQL error. The
        /// transaction was rolled back by PostgreSQL, so nothing was applied.
        if (query_status)
            query_status->throwIfKilled();
        /// Also `pqxx::transaction_rollback`: a deadlock or serialization failure ends here,
        /// rolled back on the PostgreSQL side and reported to the caller.
        throw Exception(ErrorCodes::POSTGRESQL_QUERY_ERROR,
            "PostgreSQL returned an error (SQLSTATE {}): {}", e.sqlstate(), e.what());
    }
    catch (const pqxx::failure & e)
    {
        connection_holder->setBroken();
        throw Exception(ErrorCodes::POSTGRESQL_QUERY_ERROR, "PostgreSQL error: {}", e.what());
    }
    catch (const std::logic_error & e)
    {
        /// libpqxx errors such as `pqxx::usage_error` and `pqxx::conversion_error` derive from
        /// `std::logic_error`, and an unhandled `std::logic_error` is treated as a logical error
        /// of the server, so wrap them.
        connection_holder->setBroken();
        throw Exception(ErrorCodes::POSTGRESQL_QUERY_ERROR, "PostgreSQL client error: {}", e.what());
    }
}

postgres::ConnectionSSLParams StoragePostgreSQL::getSSLParams(const NamedCollection & named_collection)
{
    /// A path to a certificate or a key is only accepted from the server configuration file: the
    /// server opens the file with its own privileges, so taking a path from SQL would let anyone
    /// who can define a PostgreSQL source probe the local filesystem, and authenticate with a
    /// client certificate they are not allowed to read themselves.
    const bool from_config = named_collection.getSourceId() == NamedCollection::SourceId::CONFIG;

    auto get_path = [&](const std::string & key, const std::string & contents_key)
    {
        auto value = named_collection.getOrDefault<String>(key, "");

        /// Checked before the empty fast path: overriding a configured path with the empty string
        /// would silently drop the credential the operator configured, e.g. disable the verification
        /// of the server certificate against `sslrootcert`.
        if (named_collection.isQueryOverridden(key))
        {
            /// Outside the server configuration file the path key is not accepted at all, overridden
            /// or not, so the override rejection would name the wrong remedy.
            if (!from_config)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "`{}` can only be specified in a named collection defined in the server configuration file. "
                    "Pass the contents of the file in `{}` instead",
                    key, contents_key);

            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`{}` cannot be overridden in a query. "
                "Pass the contents of the file in `{}` instead",
                key, contents_key);
        }

        /// An empty contents override never replaces the stored credential with another one - it can
        /// only silently drop whatever form of it the collection carries, a path or the contents
        /// alike. Checked before the empty fast path below so a credential the collection stores in
        /// the contents form is protected too. When the collection stores no credential at all
        /// (neither the path - a query cannot override it, so `value` is the collection's own - nor
        /// the contents, read in its pre-override form), there is nothing to drop and the empty
        /// override stays the no-op it is for the direct arguments.
        if (named_collection.isQueryOverridden(contents_key) && named_collection.getOrDefault<String>(contents_key, "").empty()
            && (!value.empty() || !named_collection.getValueBeforeQueryOverride(contents_key).value_or("").empty()))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`{}` cannot be overridden with an empty `{}`", key, contents_key);

        if (value.empty())
            return value;

        if (!from_config)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`{}` can only be specified in a named collection defined in the server configuration file. "
                "Pass the contents of the file in `{}` instead",
                key, contents_key);

        /// The contents are the SQL-safe form of the same credential, so a query passing them replaces
        /// the path inherited from the collection - that is the only way to override the credential
        /// from SQL at all. Both forms coming from the collection definition itself remain ambiguous.
        if (named_collection.isQueryOverridden(contents_key))
        {
            /// A credential the operator explicitly locked (`<sslrootcert overridable="false">`) cannot
            /// be replaced through the contents form either.
            if (!named_collection.isOverridable(key, /* default_value= */ true))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Override not allowed for '{}'", key);

            return String{};
        }

        if (!named_collection.getOrDefault<String>(contents_key, "").empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "`{}` and `{}` cannot be specified at the same time", key, contents_key);

        return value;
    };

    postgres::ConnectionSSLParams ssl_params;
    ssl_params.ssl_mode = named_collection.getOrDefault<String>("sslmode", "");
    ssl_params.ssl_root_cert = get_path("sslrootcert", "sslrootcert_pem");
    ssl_params.ssl_cert = get_path("sslcert", "sslcert_pem");
    ssl_params.ssl_key = get_path("sslkey", "sslkey_pem");
    ssl_params.ssl_root_cert_pem = named_collection.getOrDefault<String>("sslrootcert_pem", "");
    ssl_params.ssl_cert_pem = named_collection.getOrDefault<String>("sslcert_pem", "");
    ssl_params.ssl_key_pem = named_collection.getOrDefault<String>("sslkey_pem", "");
    return ssl_params;
}

postgres::ConnectionSSLParams StoragePostgreSQL::extractSSLParamsFromArguments(ASTs & arguments, ContextPtr context_)
{
    /// The TLS/SSL parameters may follow the positional arguments as `key = value` pairs. Only
    /// `sslmode` and the contents forms are accepted there: a certificate or key path is taken from
    /// the server configuration file alone, for the reason described at `getSSLParams`.
    static const std::initializer_list<std::pair<std::string_view, std::string_view>> tls_path_keys
        = {{"sslrootcert", "sslrootcert_pem"}, {"sslcert", "sslcert_pem"}, {"sslkey", "sslkey_pem"}};

    std::map<String, String> values;

    size_t num_positional_arguments = arguments.size();
    while (num_positional_arguments > 0)
    {
        const auto * function = arguments[num_positional_arguments - 1]->as<ASTFunction>();
        if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
            break;

        const auto * identifier = function->arguments->children[0]->as<ASTIdentifier>();
        if (!identifier)
            break;

        const String key = identifier->name();
        bool is_accepted_key = (key == "sslmode");
        for (const auto & [path_key, contents_key] : tls_path_keys)
        {
            if (key == path_key)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "`{}` can only be specified in a named collection defined in the server configuration file. "
                    "Pass the contents of the file in `{}` instead",
                    path_key, contents_key);
            if (key == contents_key)
                is_accepted_key = true;
        }

        /// Anything else is left in place, so that it is reported as an unexpected argument.
        if (!is_accepted_key)
            break;

        auto value = evaluateConstantExpressionOrIdentifierAsLiteral(function->arguments->children[1], context_);
        if (!values.emplace(key, checkAndGetLiteralArgument<String>(value, key)).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument `{}` is specified more than once", key);

        --num_positional_arguments;
    }

    arguments.resize(num_positional_arguments);

    auto get = [&](const String & key)
    {
        auto it = values.find(key);
        return it == values.end() ? String{} : it->second;
    };

    postgres::ConnectionSSLParams ssl_params;
    ssl_params.ssl_mode = get("sslmode");
    ssl_params.ssl_root_cert_pem = get("sslrootcert_pem");
    ssl_params.ssl_cert_pem = get("sslcert_pem");
    ssl_params.ssl_key_pem = get("sslkey_pem");
    return ssl_params;
}

StoragePostgreSQL::Configuration StoragePostgreSQL::processNamedCollectionResult(
    const NamedCollection & named_collection, PostgreSQLSettings * storage_settings, ContextPtr context_,
    const RemoteDescriptionCaller & caller, bool require_table)
{
    StoragePostgreSQL::Configuration configuration;
    ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> required_arguments = {"user", "username", "password", "database", "db"};
    if (require_table)
    {
        /// The data source is either a remote table or a query passed to PostgreSQL as is.
        if (named_collection.has("query"))
            required_arguments.insert("query");
        else
            required_arguments.insert("table");
    }

    ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> optional_arguments
        = {"schema", "on_conflict", "addresses_expr", "host", "hostname", "port", "use_table_cache",
           "sslmode", "sslrootcert", "sslcert", "sslkey", "sslrootcert_pem", "sslcert_pem", "sslkey_pem"};
    if (storage_settings)
        for (const auto & name : storage_settings->getAllRegisteredNames())
            optional_arguments.insert(name);

    validateNamedCollection<ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>>(named_collection, required_arguments, optional_arguments);

    configuration.addresses_expr = named_collection.getOrDefault<String>("addresses_expr", "");
    if (configuration.addresses_expr.empty())
    {
        configuration.host = named_collection.getAny<String>({"host", "hostname"});
        configuration.port = static_cast<UInt16>(named_collection.get<UInt64>("port"));
        configuration.addresses = {std::make_pair(configuration.host, configuration.port)};
    }
    else
    {
        size_t max_addresses = context_->getSettingsRef()[Setting::glob_expansion_max_elements];
        configuration.addresses = parseRemoteDescriptionForExternalDatabase(
            configuration.addresses_expr, max_addresses, 5432, caller);
    }

    configuration.username = named_collection.getAny<String>({"username", "user"});
    configuration.password = named_collection.get<String>("password");
    configuration.database = named_collection.getAny<String>({"db", "database"});
    if (require_table)
    {
        if (named_collection.has("query"))
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::QUERY, named_collection.get<String>("query"));
        else
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::TABLE, named_collection.get<String>("table"));
    }
    configuration.schema = named_collection.getOrDefault<String>("schema", "");
    configuration.on_conflict = named_collection.getOrDefault<String>("on_conflict", "");

    configuration.ssl = getSSLParams(named_collection);

    if (storage_settings)
        storage_settings->loadFromNamedCollection(named_collection);

    return configuration;
}

StoragePostgreSQL::Configuration StoragePostgreSQL::getConfiguration(
    ASTs engine_args, ContextPtr context, PostgreSQLSettings * storage_settings,
    const RemoteDescriptionCaller & caller, const StorageID * table_id, const ASTSetQuery * settings)
{
    StoragePostgreSQL::Configuration configuration;
    if (auto named_collection = tryGetNamedCollectionWithOverrides(
            engine_args, context, mysqlPostgreSQLSecretArguments(4), /*throw_unknown_collection=*/ true, /*complex_args=*/ nullptr, table_id, settings))
    {
        configuration = StoragePostgreSQL::processNamedCollectionResult(
            *named_collection, storage_settings, context, caller, /*require_table=*/ true);
    }
    else
    {
        /// `engine_args` is a copy of the stored argument list, so removing the extracted trailing
        /// `key = value` arguments here keeps them in the stored query, where they are masked when
        /// it is formatted.
        configuration.ssl = extractSSLParamsFromArguments(engine_args, context);

        if (engine_args.size() < 5 || engine_args.size() > 7)
        {
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Storage PostgreSQL requires from 5 to 7 parameters: "
                "PostgreSQL('host:port', 'database', 'table' (or query), 'username', 'password' "
                "[, 'schema', 'ON CONFLICT ...'] [, sslmode = '...', sslrootcert_pem = '...', "
                "sslcert_pem = '...', sslkey_pem = '...']. Got: {}",
                engine_args.size());
        }

        /// The 3rd argument is either a table name, or a query passed to PostgreSQL as is - `(SELECT ...)` or `query('SELECT ...')`.
        /// Identifiers are quoted only when they need to be: PostgreSQL folds an unquoted identifier to
        /// lower case, while a quoted one is matched case-sensitively, so force-quoting every identifier
        /// would make `(SELECT Foo FROM t)` look for the column `Foo` instead of `foo` and break queries
        /// that rely on the ordinary unquoted name resolution. A name without upper-case characters is
        /// quoted nonetheless: PostgreSQL resolves `"where"` and `where` to the same column, but rejects the
        /// latter as a syntax error, so a source such as `(SELECT "where" FROM "group")` keeps its quotes.
        auto maybe_query = tryGetExternalDatabaseQuery(
            engine_args[2], context, IdentifierQuotingStyle::DoubleQuotesPostgreSQL, LiteralEscapingStyle::PostgreSQL,
            IdentifierQuotingRule::AlwaysUnlessUpperCase);
        for (size_t i = 0; i < engine_args.size(); ++i)
        {
            if (i == 2 && maybe_query)
                continue;
            engine_args[i] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[i], context);
        }

        configuration.addresses_expr = checkAndGetLiteralArgument<String>(engine_args[0], "host:port");
        size_t max_addresses = context->getSettingsRef()[Setting::glob_expansion_max_elements];

        configuration.addresses = parseRemoteDescriptionForExternalDatabase(
            configuration.addresses_expr, max_addresses, 5432, caller);
        if (configuration.addresses.size() == 1)
        {
            configuration.host = configuration.addresses[0].first;
            configuration.port = configuration.addresses[0].second;
        }
        configuration.database = checkAndGetLiteralArgument<String>(engine_args[1], "database");
        if (maybe_query)
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::QUERY, *maybe_query);
        else
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::TABLE, checkAndGetLiteralArgument<String>(engine_args[2], "table"));
        configuration.username = checkAndGetLiteralArgument<String>(engine_args[3], "user");
        configuration.password = checkAndGetLiteralArgument<String>(engine_args[4], "password");

        if (engine_args.size() >= 6)
            configuration.schema = checkAndGetLiteralArgument<String>(engine_args[5], "schema");
        if (engine_args.size() >= 7)
            configuration.on_conflict = checkAndGetLiteralArgument<String>(engine_args[6], "on_conflict");
    }
    for (const auto & address : configuration.addresses)
        context->getRemoteHostFilter().checkHostAndPort(address.first, toString(address.second));

    return configuration;
}


void registerStoragePostgreSQL(StorageFactory & factory);
void registerStoragePostgreSQL(StorageFactory & factory)
{
    factory.registerStorage("PostgreSQL", [](const StorageFactory::Arguments & args)
    {
        /// Precedence: the SETTINGS clause, the named collection, the session; a new table stores the values from the session
        /// that differ from the server's.
        PostgreSQLSettings postgresql_settings;

        auto configuration = StoragePostgreSQL::getConfiguration(
            args.engine_args, args.getLocalContext(), &postgresql_settings,
            globCaller("Table engine 'PostgreSQL'"), &args.table_id, args.storage_def->settings);

        postgresql_settings.loadFromQuery(*args.storage_def);

        /// Unlike `isFreshDefinition`, also on the other replicas of a `Replicated` database, which run the original query
        /// with the initiator's settings. Not on `RESTORE`, which rejects a definition that differs from the backup.
        bool is_new_definition = !isLoadingFromExistingMetadata(args.mode) && !args.query.attach_short_syntax
            && !args.getLocalContext()->isRecoveryFromStoredMetadata() && !args.is_restore_from_backup;
        postgresql_settings.loadFromQueryContext(
            *args.getLocalContext(), args.storage_def->settings, is_new_definition ? args.storage_def : nullptr);

        if (!postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_size])
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "postgresql_connection_pool_size cannot be zero.");

        auto pool = std::make_shared<postgres::PoolWithFailover>(
            configuration,
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_size],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_wait_timeout],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_retries],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_auto_close_connection],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_attempt_timeout]);

        return std::make_shared<StoragePostgreSQL>(
            args.table_id,
            std::move(pool),
            configuration.table_or_query,
            args.columns,
            args.constraints,
            args.comment,
            args.getContext(),
            configuration.schema,
            configuration.on_conflict);
    },
    mysqlPostgreSQLSecretArguments(4),
    {
        .supports_settings = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::POSTGRES,
        .named_collection_argument = true,
        .has_builtin_setting_fn = PostgreSQLSettings::hasBuiltin,
    },
    Documentation{
        .description = R"DOCS_MD(
The PostgreSQL engine allows `SELECT`, `INSERT` and `DELETE` queries on data stored on a remote PostgreSQL server.

<Note>
Currently, only PostgreSQL versions 12 and up are supported for the table engine.
</Note>

<Tip>
Check out our [ClickHouse Managed Postgres](/products/managed-postgres/overview) service. Backed by NVMe storage that is physically co-located with compute, it delivers up to 10x faster performance for workloads that are disk-bound compared to alternatives using network-attached storage like EBS and allows you to replicate your Postgres data to ClickHouse using the Postgres CDC connector in ClickPipes.
</Tip>

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 type1 [DEFAULT|MATERIALIZED|ALIAS expr1],
    name2 type2 [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = PostgreSQL({host:port, database, table, user, password[, schema, [, on_conflict]] | named_collection[, option=value [,..]]})
SETTINGS
    [ postgresql_connection_pool_size=16, ]
    [ postgresql_connection_pool_wait_timeout=5000, ]
    [ postgresql_connection_pool_retries=2, ]
    [ postgresql_connection_pool_auto_close_connection=false, ]
    [ postgresql_connection_attempt_timeout=2 ]
;
```

See a detailed description of the [CREATE TABLE](/reference/statements/create/table) query.

The table structure can differ from the original PostgreSQL table structure:

- Column names should be the same as in the original PostgreSQL table, but you can use just some of these columns and in any order.
- Column types may differ from those in the original PostgreSQL table. ClickHouse tries to [cast](/reference/engines/database-engines/postgresql#data_types-support) values to the ClickHouse data types.
- The [external_table_functions_use_nulls](/reference/settings/session-settings/external-table#external_table_functions_use_nulls) setting defines how to handle Nullable columns. Default value: 1. If 0, the table function does not make Nullable columns and inserts default values instead of nulls. This is also applicable for NULL values inside arrays.

**Engine Parameters**

- `host:port` — PostgreSQL server address.
- `database` — Remote database name.
- `table` — Remote table name, or a query passed to PostgreSQL as is (see [Passing a query instead of a table name](#passing-a-query)).
- `user` — PostgreSQL user.
- `password` — User password.
- `schema` — Non-default table schema. Optional.
- `on_conflict` — Conflict resolution strategy. Example: `ON CONFLICT DO NOTHING`. Optional. Note: adding this option will make insertion less efficient.

[Named collections](/concepts/features/configuration/server-config/named-collections) (available since version 21.11) are recommended for production environment. Here is an example:

```xml
<named_collections>
    <postgres_creds>
        <host>localhost</host>
        <port>5432</port>
        <user>postgres</user>
        <password>****</password>
        <schema>schema1</schema>
    </postgres_creds>
</named_collections>
```

Some parameters can be overridden by key value arguments:
```sql
SELECT * FROM postgresql(postgres_creds, table='table1');
```

### TLS/SSL {#tls-ssl}

TLS/SSL parameters are forwarded to `libpq` and can be set as named collection keys or trailing key-value arguments: `sslmode` (`disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`), and the certificates and the key, in one of two forms. When unset, `libpq` defaults apply (`sslmode=prefer`).

- `sslrootcert` (CA certificate, or the special value `system`), `sslcert` (client certificate) and `sslkey` (client private key) are paths to server-local files. They can only be specified in a named collection defined in the server configuration file and cannot be overridden in a query: the server opens the files with its own privileges.
- `sslrootcert_pem`, `sslcert_pem` and `sslkey_pem` accept the literal contents of the corresponding file instead of a path. They can be specified anywhere — in a query, in a named collection created with SQL, or as an override of a named collection — and are masked in logs and `SHOW` queries like a password.

Unless both a client certificate (`sslcert` or `sslcert_pem`) and a client key (`sslkey` or `sslkey_pem`) are configured, ClickHouse sends `sslcertmode=disable`, so `libpq` does not authenticate with the service account's ambient default certificate or key (`~/.postgresql/postgresql.{crt,key}`): a connection whose endpoint and user are chosen in SQL must not reuse the service account's default credential.

For example, to require an encrypted connection and verify the server certificate:

```xml
<named_collections>
    <postgres_creds>
        <host>localhost</host>
        <port>5432</port>
        <user>postgres</user>
        <password>****</password>
        <sslmode>verify-full</sslmode>
        <sslrootcert>/etc/clickhouse-server/postgresql-ca.crt</sslrootcert>
    </postgres_creds>
</named_collections>
```

The same without a configuration file, passing the certificate contents in the query:

```sql
CREATE TABLE postgres_table (id UInt64, value String)
ENGINE = PostgreSQL('localhost:5432', 'database', 'table', 'user', 'password',
                    sslmode = 'verify-full', sslrootcert_pem = '-----BEGIN CERTIFICATE-----
...
-----END CERTIFICATE-----');
```

## Settings {#settings}

The connection pool used by the `PostgreSQL` table engine (and the [`postgresql`](/reference/functions/table-functions/postgresql) table function) can be configured per table with a `SETTINGS` clause. When a setting is not specified, it defaults to the value of the corresponding query-level `postgresql_*` setting. A new table, except one restored from a backup, adds the values it takes this way that differ from the server's values, e.g. set with `SET` or a settings profile of the user, to its `SETTINGS`, so that it keeps them after a server restart. A value equal to the server's is not stored, so such a table follows the server's value if it changes later. A setting that a named collection sets is not taken from the query-level setting, so nothing is stored for it. A stored value is a part of the `SETTINGS` of the table, so it overrides the same key added to the named collection later, and if that key is `NOT OVERRIDABLE`, the table fails to load with `Override not allowed`. In the `SETTINGS` clause of a table, a setting reset with `name = DEFAULT` is not taken from the query-level setting.

### `postgresql_connection_pool_size` {#postgresql-connection-pool-size}

Connection pool size (if all connections are in use, the query waits until some connection is freed). Must be non-zero.

Default value: `16`.

### `postgresql_connection_pool_wait_timeout` {#postgresql-connection-pool-wait-timeout}

Connection pool push/pop timeout in milliseconds on an empty pool. `0` means it blocks on an empty pool.

Default value: `5000`.

### `postgresql_connection_pool_retries` {#postgresql-connection-pool-retries}

Connection pool push/pop retries number.

Default value: `2`.

### `postgresql_connection_pool_auto_close_connection` {#postgresql-connection-pool-auto-close-connection}

Close the connection before returning it to the pool.

Default value: `false`.

### `postgresql_connection_attempt_timeout` {#postgresql-connection-attempt-timeout}

Connection timeout in seconds of a single attempt to connect to the PostgreSQL end-point. The value is passed as a `connect_timeout` parameter of the connection URL.

Default value: `2`.

Example:

```sql
CREATE TABLE pg_table
(
    `float_nullable` Nullable(Float32),
    `str` String,
    `int_id` Int32
)
ENGINE = PostgreSQL('localhost:5432', 'public', 'test', 'postgres_user', 'postgres_password')
SETTINGS postgresql_connection_pool_size = 32, postgresql_connection_pool_auto_close_connection = 1;
```

## Implementation details {#implementation-details}

`SELECT` queries on PostgreSQL side run as `COPY (SELECT ...) TO STDOUT` inside read-only PostgreSQL transaction with commit after each `SELECT` query.

Simple `WHERE` clauses such as `=`, `!=`, `>`, `>=`, `<`, `<=`, and `IN` are executed on the PostgreSQL server.

All joins, aggregations, sorting, and `IN [ array ]` conditions are executed in ClickHouse after the query to PostgreSQL finishes. The `LIMIT` sampling constraint is pushed to PostgreSQL only when it is safe and [external_storage_push_down_limit](/reference/settings/session-settings/external-storage#external_storage_push_down_limit) is enabled; otherwise, it is executed in ClickHouse.

## Deleting rows {#deleting-rows}

`DELETE FROM pg_table WHERE ...` and `ALTER TABLE pg_table DELETE WHERE ...` are executed as a single `DELETE FROM ... WHERE ...` statement on the PostgreSQL side, in its own transaction. The query returns success only after PostgreSQL confirms the commit, and it is never retried automatically: if the connection fails while the commit is in progress, the query fails reporting that the outcome is unknown.

The `WHERE` predicate must be translated into PostgreSQL SQL in full: unlike `SELECT`, a predicate is never split into a remote and a local part, because weakening it would delete rows the query did not ask to delete. A query whose predicate contains expressions with no PostgreSQL form fails with `INCORRECT_QUERY` (constant expressions are folded into literals first, so they are fine). A table backed by a query (see below) cannot be mutated. `UPDATE` is not supported yet.

A `SELECT` re-checks the pushed-down predicate locally, so it can push a comparison optimistically; a `DELETE` cannot, so it is pushed down only when every column it compares is provably equivalent between ClickHouse and PostgreSQL. The predicate's remote column types and collations are read inside the delete's own transaction and checked against the ClickHouse columns. The initial version supports integer and `uuid` columns, and `text`/`varchar` columns compared only with `=`, `!=` or `IN` under a deterministic collation; a nullable remote column additionally requires a `Nullable` ClickHouse column (a remote `NULL` is otherwise read as the column default, which changes which rows a predicate matches). Any other column or comparison (decimals, floats, booleans, dates, timestamps, `char(n)`, text ordering or `LIKE`, non-deterministic collations) fails with `INCORRECT_QUERY` rather than risk deleting rows ClickHouse would not have matched.

## Passing a query instead of a table name {#passing-a-query}

Instead of a table name, the `table` argument can be a `SELECT` query that is passed to PostgreSQL as is. The structure of the table is inferred from the query result. The query can be written either as a subquery, or wrapped into the `query` function:

```sql
CREATE TABLE pg_table ENGINE = PostgreSQL('localhost:5432', 'test', (SELECT a, b FROM t1 JOIN t2 USING (id) WHERE a > 0), 'user', 'password');
CREATE TABLE pg_table ENGINE = PostgreSQL('localhost:5432', 'test', query('SELECT a, b FROM t1 JOIN t2 USING (id) WHERE a > 0'), 'user', 'password');
```

Passing a query is supported starting from version 26.7. ClickHouse wraps the query into `SELECT ... FROM (<query>)` before sending it to PostgreSQL, so it must not end with a semicolon. The `schema` parameter does not apply to a passed query: qualify the table names in the query instead.

With a named collection, pass the query in the `query` key instead of `table`, either in the collection itself or as a key-value argument. `query` and `table` cannot be specified together:

```sql
CREATE TABLE pg_table ENGINE = PostgreSQL(postgres_creds, database = 'test', query = 'SELECT a, b FROM schema1.t1 JOIN schema1.t2 USING (id) WHERE a > 0');
```

This is useful to push down joins, aggregations or any other processing to PostgreSQL. Such a table is read-only: `INSERT` into it is not allowed. The same syntax is supported by the [`postgresql`](/reference/functions/table-functions/postgresql) table function.

<Note>
The subquery form `(SELECT ...)` is parsed by ClickHouse and re-serialized in the PostgreSQL dialect (PostgreSQL identifier quoting and string-literal escaping) before being sent to the server. It must therefore be valid ClickHouse SQL. To pass PostgreSQL-specific syntax that ClickHouse does not parse, use the `query('...')` form, whose text is sent to PostgreSQL verbatim.

Any outer `WHERE`, `LIMIT`, aggregation, etc. of the surrounding ClickHouse query is **not** pushed down into the passed query — it is applied in ClickHouse after the full query result is fetched. To restrict the data read from PostgreSQL, put the filter inside the passed query. With [`external_table_strict_query = 1`](/reference/settings/session-settings/external-table#external_table_strict_query) an outer filter on the columns of the table is rejected with an exception instead of being applied locally, because it cannot be pushed into the passed query. The check covers the top-level `WHERE` predicate and each conjunct of a top-level `AND`. A `PREWHERE` on the columns of this table is not a case for this setting: this table engine do not support `PREWHERE`, and such a query is rejected with `ILLEGAL_PREWHERE` regardless of the setting. The check runs only where a filter could be pushed down at all: when this table is the only table of the query, on either side of an `INNER JOIN`, or on the preserving side of an outer join (the left side of a `LEFT JOIN`, the right side of a `RIGHT JOIN`). On the non-preserving side of a `LEFT`/`RIGHT JOIN` and on either side of a `FULL JOIN` nothing is pushed down and nothing is checked, so a filter on the columns of this table is applied locally after the join even in strict mode. Where the check runs, a predicate that references other tables joined in the surrounding query is not pushed down and is excluded from the check, whether it references only the joined side or mixes it with this table inside one non-`AND` expression (for example an `OR`); such a predicate keeps its usual ClickHouse evaluation point (`WHERE` after the join, `PREWHERE` before it) and is not rejected.
</Note>

`INSERT` queries on PostgreSQL side run as `COPY "table_name" (field1, field2, ... fieldN) FROM STDIN` inside PostgreSQL transaction with auto-commit after each `INSERT` statement.

PostgreSQL `Array` types are converted into ClickHouse arrays.

<Note>
Be careful - in PostgreSQL an array data, created like a `type_name[]`, may contain multi-dimensional arrays of different dimensions in different table rows in same column. But in ClickHouse it is only allowed to have multidimensional arrays of the same count of dimensions in all table rows in same column.
</Note>

Supports multiple replicas that must be listed by `|`. For example:

```sql
CREATE TABLE test_replicas (id UInt32, name String) ENGINE = PostgreSQL(`postgres{2|3|4}:5432`, 'clickhouse', 'test_replicas', 'postgres', 'mysecretpassword');
```

Replicas priority for PostgreSQL dictionary source is supported. The bigger the number in map, the less the priority. The highest priority is `0`.

In the example below replica `example01-1` has the highest priority:

```xml
<postgresql>
    <port>5432</port>
    <user>clickhouse</user>
    <password>qwerty</password>
    <replica>
        <host>example01-1</host>
        <priority>1</priority>
    </replica>
    <replica>
        <host>example01-2</host>
        <priority>2</priority>
    </replica>
    <db>db_name</db>
    <table>table_name</table>
    <where>id=10</where>
    <invalidate_query>SQL_QUERY</invalidate_query>
</postgresql>
```

## Usage example {#usage-example}

### Table in PostgreSQL {#table-in-postgresql}

```text
postgres=# CREATE TABLE "public"."test" (
"int_id" SERIAL,
"int_nullable" INT NULL DEFAULT NULL,
"float" FLOAT NOT NULL,
"str" VARCHAR(100) NOT NULL DEFAULT '',
"float_nullable" FLOAT NULL DEFAULT NULL,
PRIMARY KEY (int_id));

CREATE TABLE

postgres=# INSERT INTO test (int_id, str, "float") VALUES (1,'test',2);
INSERT 0 1

postgresql> SELECT * FROM test;
int_id | int_nullable | float | str  | float_nullable
--------+--------------+-------+------+----------------
       1 |              |     2 | test |
(1 row)
```

### Creating Table in ClickHouse, and connecting to  PostgreSQL table created above {#creating-table-in-clickhouse-and-connecting-to--postgresql-table-created-above}

This example uses the [PostgreSQL table engine](/reference/engines/table-engines/integrations/postgresql) to connect the ClickHouse table to the PostgreSQL table and use both SELECT and INSERT statements to the PostgreSQL database:

```sql
CREATE TABLE default.postgresql_table
(
    `float_nullable` Nullable(Float32),
    `str` String,
    `int_id` Int32
)
ENGINE = PostgreSQL('localhost:5432', 'public', 'test', 'postgres_user', 'postgres_password');
```

### Inserting initial data from PostgreSQL table into ClickHouse table, using a SELECT query {#inserting-initial-data-from-postgresql-table-into-clickhouse-table-using-a-select-query}

The [postgresql table function](/reference/functions/table-functions/postgresql) copies the data from PostgreSQL to ClickHouse, which is often used for improving the query performance of the data by querying or performing analytics in ClickHouse rather than in PostgreSQL, or can also be used for migrating data from PostgreSQL to ClickHouse. Since we will be copying the data from PostgreSQL to ClickHouse, we will use a MergeTree table engine in ClickHouse and call it postgresql_copy:

```sql
CREATE TABLE default.postgresql_copy
(
    `float_nullable` Nullable(Float32),
    `str` String,
    `int_id` Int32
)
ENGINE = MergeTree
ORDER BY (int_id);
```

```sql
INSERT INTO default.postgresql_copy
SELECT * FROM postgresql('localhost:5432', 'public', 'test', 'postgres_user', 'postgres_password');
```

### Inserting incremental data from PostgreSQL table into ClickHouse table {#inserting-incremental-data-from-postgresql-table-into-clickhouse-table}

If then performing ongoing synchronization between the PostgreSQL table and ClickHouse table after the initial insert, you can use a WHERE clause in ClickHouse to insert only data added to PostgreSQL based on a timestamp or unique sequence ID.

This would require keeping track of the max ID or timestamp previously added, such as the following:

```sql
SELECT max(`int_id`) AS maxIntID FROM default.postgresql_copy;
```

Then inserting values from PostgreSQL table greater than the max

```sql
INSERT INTO default.postgresql_copy
SELECT * FROM postgresql('localhost:5432', 'public', 'test', 'postgres_user', 'postgres_password')
WHERE int_id > (SELECT max(int_id) FROM default.postgresql_copy);
```

### Selecting data from the resulting ClickHouse table {#selecting-data-from-the-resulting-clickhouse-table}

```sql
SELECT * FROM postgresql_copy WHERE str IN ('test');
```

```text
┌─float_nullable─┬─str──┬─int_id─┐
│           ᴺᵁᴸᴸ │ test │      1 │
└────────────────┴──────┴────────┘
```

### Using non-default schema {#using-non-default-schema}

```text
postgres=# CREATE SCHEMA "nice.schema";

postgres=# CREATE TABLE "nice.schema"."nice.table" (a integer);

postgres=# INSERT INTO "nice.schema"."nice.table" SELECT i FROM generate_series(0, 99) as t(i)
```

```sql
CREATE TABLE pg_table_schema_with_dots (a UInt32)
        ENGINE PostgreSQL('localhost:5432', 'clickhouse', 'nice.table', 'postgrsql_user', 'password', 'nice.schema');
```

**See Also**

- [The `postgresql` table function](/reference/functions/table-functions/postgresql)
- [Using PostgreSQL as a dictionary source](/reference/statements/create/dictionary/sources/postgresql)

## Related content {#related-content}

- Blog: [ClickHouse and PostgreSQL - a match made in data heaven - part 1](https://clickhouse.com/blog/migrating-data-between-clickhouse-postgres)
- Blog: [ClickHouse and PostgreSQL - a Match Made in Data Heaven - part 2](https://clickhouse.com/blog/migrating-data-between-clickhouse-postgres-part-2)
)DOCS_MD",
        .syntax = "ENGINE = PostgreSQL('host:port', 'database', 'table', 'user', 'password'[, 'schema', 'on_conflict'])",
        .related = {"MySQL", "SQLite", "MaterializedPostgreSQL"}});
}

namespace
{
ColumnsDescription doQueryResultStructure(pqxx::connection & connection, const String & query, bool use_nulls)
{
    /// Run the query with `LIMIT 0` inside a read-only transaction (so this also works against read-only
    /// replicas) to obtain the result columns without fetching any data. The wrapping mirrors how the data
    /// is read later (see buildQueryForExternalDatabaseSubquery).
    pqxx::ReadTransaction tx(connection);
    pqxx::result sample{tx.exec("SELECT * FROM (" + query + ") AS __subquery LIMIT 0")};

    const auto num_columns = sample.columns();
    if (num_columns == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "PostgreSQL query returned no columns: {}", query);

    /// Resolve the type names of the result columns from their type OIDs and type modifiers.
    /// Carrying the type modifier (`format_type(atttypid, atttypmod)`, exactly as the table path does) is
    /// required so that e.g. `numeric(78, 0)` is mapped to `Int256` instead of falling back to a generic
    /// `Decimal128`. `WITH ORDINALITY` together with the explicit `ORDER BY` keeps the resolved type names
    /// lined up with the result columns regardless of how the array is unnested.
    std::vector<std::string> oids;
    std::vector<std::string> type_modifiers;
    oids.reserve(num_columns);
    type_modifiers.reserve(num_columns);
    for (pqxx::row_size_type i = 0; i < num_columns; ++i)
    {
        oids.push_back(std::to_string(sample.column_type(i)));
        type_modifiers.push_back(std::to_string(sample.column_type_modifier(i)));
    }

    pqxx::result type_names{tx.exec(
        "SELECT format_type(type_oid, type_mod) FROM unnest(ARRAY[" + boost::algorithm::join(oids, ",")
        + "]::oid[], ARRAY[" + boost::algorithm::join(type_modifiers, ",")
        + "]::integer[]) WITH ORDINALITY AS t(type_oid, type_mod, ord) ORDER BY ord")};

    std::vector<String> resolved_types(num_columns);
    std::vector<pqxx::row_size_type> array_columns;
    for (pqxx::row_size_type i = 0; i < num_columns; ++i)
    {
        resolved_types[i] = type_names[i][0].as<std::string>();
        if (resolved_types[i].ends_with("[]"))
            array_columns.push_back(i);
    }

    /// PostgreSQL array type OIDs do not encode the number of dimensions, so an `integer[][]` result column
    /// looks exactly like `integer[]`. Probe the actual data with `array_ndims` (as the table path does via
    /// its `recheck_array` step) to learn the real dimensions; otherwise multidimensional arrays would be
    /// inferred as one-dimensional and fail at read time with `Got more dimensions than expected`. When the
    /// query returns no rows there is nothing to probe, and the dimensions stay at one (the result is empty
    /// anyway).
    std::vector<uint16_t> dimensions(num_columns, 1);
    if (!array_columns.empty())
    {
        /// Reference the result columns positionally through an explicit column alias list, so we do not have
        /// to rely on the (possibly duplicate or unnamed) result column names of an arbitrary query.
        std::vector<std::string> alias_columns;
        std::vector<std::string> ndims_exprs;
        alias_columns.reserve(num_columns);
        ndims_exprs.reserve(array_columns.size());
        for (pqxx::row_size_type i = 0; i < num_columns; ++i)
            alias_columns.push_back("c" + std::to_string(i));
        for (auto i : array_columns)
            ndims_exprs.push_back("array_ndims(c" + std::to_string(i) + ")");

        pqxx::result ndims_result{tx.exec(
            "SELECT " + boost::algorithm::join(ndims_exprs, ",") + " FROM (" + query + ") AS __subquery("
            + boost::algorithm::join(alias_columns, ",") + ") LIMIT 1")};

        if (!ndims_result.empty())
        {
            for (size_t j = 0; j < array_columns.size(); ++j)
            {
                const auto column = array_columns[j];
                const auto & field = ndims_result[0][static_cast<pqxx::row_size_type>(j)];

                /// `array_ndims` returns NULL when the sampled array value is NULL or empty, so the dimensions
                /// cannot be inferred from the first row. Fail early with a clear error (as the table path does
                /// in its `recheck_array` step) instead of silently inferring a one-dimensional array and then
                /// failing at read time with the confusing `Got more dimensions than expected`.
                if (field.is_null())
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Cannot infer the number of dimensions of the array in column {} ({}) of the PostgreSQL "
                        "query result, because its value in the first row is NULL or an empty array. "
                        "Make sure the first row contains a non-empty array value.",
                        column + 1, sample.column_name(column));

                dimensions[column] = static_cast<uint16_t>(field.as<int>());
            }
        }
    }

    tx.commit();

    NamesAndTypesList columns;
    auto recheck_array = []() {}; /// Dimensions are resolved explicitly above, so the recheck callback is unused.
    for (pqxx::row_size_type i = 0; i < num_columns; ++i)
    {
        auto data_type = convertPostgreSQLDataType(resolved_types[i], recheck_array, use_nulls, dimensions[i]);
        columns.emplace_back(sample.column_name(i), data_type);
    }

    return ColumnsDescription{columns};
}
}

}

#endif
