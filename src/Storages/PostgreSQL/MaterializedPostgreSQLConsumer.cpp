#include <Storages/PostgreSQL/MaterializedPostgreSQLConsumer.h>
#include <Core/PostgreSQL/Utils.h>

#include <Common/CurrentThread.h>
#include <Common/quoteString.h>
#include <Storages/PostgreSQL/StorageMaterializedPostgreSQL.h>
#include <Columns/ColumnNullable.h>
#include <Common/logger_useful.h>
#include <Common/Hex.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/Pipe.h>
#include <Common/SettingsChanges.h>

#include <map>
#include <set>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int POSTGRESQL_REPLICATION_INTERNAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int INCORRECT_DATA;
}

namespace
{
    /// A replication message arrives as a hex string, two characters per byte. Its content comes from the PostgreSQL
    /// server, so every read has to be checked against the size of the message.
    void checkMessageHasBytes(size_t pos, size_t size, size_t num_bytes)
    {
        if (pos > size || size - pos < 2 * num_bytes)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Replication message is too short: {} bytes are expected at position {}, but the size of the message is {}",
                num_bytes, pos, size);
    }

    using ArrayInfo = UnorderedMapWithMemoryTracking<size_t, PostgreSQLArrayInfo>;

    ArrayInfo createArrayInfos(const NamesAndTypesList & columns, const ExternalResultDescription & columns_description)
    {
        ArrayInfo array_info;
        for (size_t i = 0; i < columns.size(); ++i)
        {
            if (columns_description.types[i].first == ExternalResultDescription::ValueType::vtArray)
                preparePostgreSQLArrayInfo(array_info, i, columns_description.sample_block.getByPosition(i).type);
        }
        return array_info;
    }
}

MaterializedPostgreSQLConsumer::MaterializedPostgreSQLConsumer(
    ContextPtr context_,
    std::shared_ptr<postgres::Connection> connection_,
    const std::string & replication_slot_name_,
    const std::string & publication_name_,
    const std::string & start_lsn,
    const size_t max_block_size_,
    bool schema_as_a_part_of_table_name_,
    bool coordinated_,
    const StorageInfos & storages_info_,
    const String & name_for_logger,
    std::function<void(const String &)> verify_source_)
    : log(getLogger("PostgreSQLReplicaConsumer(" + name_for_logger + ")"))
    , context(context_)
    , replication_slot_name(replication_slot_name_)
    , publication_name(publication_name_)
    , connection(connection_)
    , current_lsn(start_lsn)
    , final_lsn(start_lsn)
    , lsn_value(getLSNValue(start_lsn))
    , max_block_size(max_block_size_)
    , schema_as_a_part_of_table_name(schema_as_a_part_of_table_name_)
    , coordinated(coordinated_)
    , verify_source(std::move(verify_source_))
{
    {
        auto tx = std::make_shared<pqxx::nontransaction>(getVerifiedConnection());
        current_lsn = advanceLSN(tx);
        tx->commit();
    }

    for (const auto & [table_name, storage_info] : storages_info_)
    {
        try
        {
            storages.emplace(table_name, StorageData(storage_info, log));
        }
        catch (const Exception & e)
        {
            /// The structure of the PostgreSQL table might no longer match the structure of
            /// the nested ClickHouse table (for example, a column was added or dropped in
            /// PostgreSQL while the server was down). Only the expected structure-mismatch error
            /// is handled here; any other error is a real problem and must propagate.
            if (e.code() != ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR)
                throw;

            /// In coordinated mode a single out-of-sync table must abort the whole attempt, exactly
            /// like a failed snapshot load does in `PostgreSQLReplicationHandler::startSynchronization`:
            /// a consumer started with a partial table set keeps advancing the shared slot's
            /// `confirmed_flush_lsn` on every commit, so the WAL of the skipped table is acknowledged
            /// and discarded - and `DETACH`/`ATTACH`, the usual repair path, is rejected in coordinated
            /// mode, so nothing could heal the subset. Throwing here makes `coordinationFunc` release
            /// the leadership, so a healthy peer can take over before any WAL is advanced.
            if (coordinated)
                throw;

            /// Without coordination the remaining tables still get a consumer, and the user can bring
            /// the skipped one back with `DETACH`/`ATTACH`.
            tryLogCurrentException(
                log,
                fmt::format("Table {} is skipped from replication because its structure does not match "
                            "the structure of the nested ClickHouse table. "
                            "Please perform manual DETACH and ATTACH of the table to bring it back",
                            table_name));
        }
    }

    LOG_TRACE(log, "Starting replication. LSN: {} (last: {}), storages: {}",
              getLSNValue(current_lsn), getLSNValue(final_lsn), storages.size());
}


MaterializedPostgreSQLConsumer::StorageData::StorageData(const StorageInfo & storage_info, LoggerPtr log_)
    : storage(storage_info.storage)
    , metadata_snapshot(storage_info.storage->getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false))
    , table_description(metadata_snapshot->getSampleBlock())
    , columns_attributes(storage_info.attributes)
    , column_names(metadata_snapshot->getColumns().getNamesOfPhysical())
    , array_info(createArrayInfos(metadata_snapshot->getColumns().getAllPhysical(), table_description))
{
    auto columns_num = table_description.sample_block.columns();
    /// +2 because of _sign and _version columns.
    /// This is an expected condition (the PostgreSQL table structure no longer matches the
    /// nested ClickHouse table, e.g. a column was added/dropped in PostgreSQL while the server
    /// was down), not an internal logic error, so it must not be a LOGICAL_ERROR (which aborts
    /// the server in debug/sanitizer builds). It is caught when constructing the consumer and
    /// the affected table is skipped from replication.
    if (columns_attributes.size() + 2 != columns_num)
    {
        throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                        "Columns number mismatch for table {}. Attributes: {}, buffer: {}",
                        storage_info.storage->getStorageID().getNameForLogs(),
                        columns_attributes.size(), columns_num);
    }

    LOG_TRACE(log_, "Adding definition for table {}, structure: {}",
              storage_info.storage->getStorageID().getNameForLogs(),
              table_description.sample_block.dumpStructure());
}

MaterializedPostgreSQLConsumer::StorageData::Buffer::Buffer(
    ColumnsWithTypeAndName && columns_,
    Int32 relation_id_,
    std::vector<size_t> key_column_indices_,
    const ExternalResultDescription & table_description_)
    : relation_id(relation_id_)
    , key_column_indices(std::move(key_column_indices_))
{
    for (const auto column_idx : key_column_indices)
    {
        if (column_idx >= columns_.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Replica identity column index {} is out of range", column_idx);
    }

    if (columns_.end() != std::find_if(
            columns_.begin(), columns_.end(),
            [](const auto & col) { return col.name == "_sign" || col.name == "_version"; }))
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                        "PostgreSQL table cannot contain `_sign` or `_version` columns "
                        "as they are reserved for internal usage");
    }

    columns_.push_back(table_description_.sample_block.getByName("_sign"));
    columns_.push_back(table_description_.sample_block.getByName("_version"));

    for (const auto & col : columns_)
    {
        if (!table_description_.sample_block.has(col.name))
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Having column {}, but no such column in table ({})",
                            col.name, table_description_.sample_block.dumpStructure());
        }

        const auto & actual_column = table_description_.sample_block.getByName(col.name);
        if (col.type != actual_column.type)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Having column {} of type {}, but expected {}",
                            col.name, col.type->getName(), actual_column.type->getName());
        }
    }

    sample_block = Block(columns_);
    columns = sample_block.cloneEmptyColumns();

    for (const auto & name : sample_block.getNames())
        columns_ast.children.emplace_back(make_intrusive<ASTIdentifier>(name));
}

MaterializedPostgreSQLConsumer::StorageData::Buffer & MaterializedPostgreSQLConsumer::StorageData::getLastBuffer()
{
    if (buffers.empty())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No data buffer for {}",
                        storage->getStorageID().getNameForLogs());
    }

    return *buffers.back();
}

MaterializedPostgreSQLConsumer::StorageData::BufferPtr MaterializedPostgreSQLConsumer::StorageData::popBuffer()
{
    if (buffers.empty())
        return nullptr;

    auto buffer = std::move(buffers.front());
    buffers.pop_front();
    return buffer;
}

void MaterializedPostgreSQLConsumer::StorageData::addBuffer(BufferPtr buffer)
{
    buffers.push_back(std::move(buffer));
}

void MaterializedPostgreSQLConsumer::StorageData::returnBuffer(BufferPtr buffer)
{
    buffers.push_front(std::move(buffer));
}

void MaterializedPostgreSQLConsumer::StorageData::Buffer::assertInsertIsPossible(size_t col_idx) const
{
    if (col_idx >= columns.size())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Attempt to insert into buffer at position: "
                        "{}, but block columns size is {} (full structure: {})",
                        col_idx, columns.size(), sample_block.dumpStructure());
    }
}


bool MaterializedPostgreSQLConsumer::insertValue(StorageData & storage_data, const std::string & value, size_t column_idx)
{
    auto & buffer = storage_data.getLastBuffer();
    buffer.assertInsertIsPossible(column_idx);

    const auto & column_type_and_name = buffer.sample_block.getByPosition(column_idx);
    auto & column = buffer.columns[column_idx];

    const size_t column_idx_in_table = storage_data.table_description.sample_block.getPositionByName(column_type_and_name.name);
    const auto & type_description = storage_data.table_description.types[column_idx_in_table];

    try
    {
        if (column_type_and_name.type->isNullable())
        {
            ColumnNullable & column_nullable = assert_cast<ColumnNullable &>(*column);
            const auto & data_type = assert_cast<const DataTypeNullable &>(*column_type_and_name.type);

            insertPostgreSQLValue(
                    column_nullable.getNestedColumn(), value, type_description.first,
                    data_type.getNestedType(), storage_data.array_info, column_idx_in_table);

            column_nullable.getNullMapData().emplace_back(false);
        }
        else
        {
            insertPostgreSQLValue(
                *column, value, type_description.first, column_type_and_name.type,
                storage_data.array_info, column_idx_in_table);
        }

        return false;
    }
    catch (const pqxx::conversion_error & e)
    {
        LOG_ERROR(log, "Conversion failed while inserting PostgreSQL value {}, "
                  "will insert default value. Error: {}", value, e.what());

        insertDefaultPostgreSQLValue(*column, *column_type_and_name.column);
        return true;
    }
    catch (const Exception & e)
    {
        /// insertPostgreSQLValue translates a foreign pqxx::conversion_error into a DB::Exception with
        /// BAD_ARGUMENTS, so a bad source value now surfaces here as that instead of the raw pqxx error.
        /// Keep handling it exactly like the raw conversion error: log and insert a default so replication
        /// keeps advancing. Letting it propagate would leave the WAL position unadvanced and cause the
        /// buffered row to be re-inserted on every retry (indefinite row duplication).
        if (e.code() != ErrorCodes::BAD_ARGUMENTS)
            throw;

        LOG_ERROR(log, "Conversion failed while inserting PostgreSQL value {}, "
                  "will insert default value. Error: {}", value, e.message());

        insertDefaultPostgreSQLValue(*column, *column_type_and_name.column);
        return true;
    }
}

void MaterializedPostgreSQLConsumer::insertDefaultValue(StorageData & storage_data, size_t column_idx)
{
    auto & buffer = storage_data.getLastBuffer();
    buffer.assertInsertIsPossible(column_idx);

    const auto & column_type_and_name = buffer.sample_block.getByPosition(column_idx);
    auto & column = buffer.columns[column_idx];

    insertDefaultPostgreSQLValue(*column, *column_type_and_name.column);
}

void MaterializedPostgreSQLConsumer::readString(const char * message, size_t & pos, size_t size, String & result)
{
    checkMessageHasBytes(pos, size, 1);
    char current = unhex2(message + pos);
    pos += 2;
    /// `size - pos >= 2`: there is a whole byte to read.
    while (size - pos >= 2 && current != '\0')
    {
        result += current;
        current = unhex2(message + pos);
        pos += 2;
    }
}

template<typename T>
T MaterializedPostgreSQLConsumer::unhexN(const char * message, size_t pos, size_t n)
{
    T result = 0;
    for (size_t i = 0; i < n; ++i)
    {
        if (i) result <<= 8;
        result |= static_cast<UInt32>(unhex2(message + pos + 2 * i));
    }
    return result;
}

Int64 MaterializedPostgreSQLConsumer::readInt64(const char * message, size_t & pos, size_t size)
{
    checkMessageHasBytes(pos, size, 8);
    Int64 result = unhexN<Int64>(message, pos, 8);
    pos += 16;
    return result;
}

Int32 MaterializedPostgreSQLConsumer::readInt32(const char * message, size_t & pos, size_t size)
{
    checkMessageHasBytes(pos, size, 4);
    Int32 result = unhexN<Int32>(message, pos, 4);
    pos += 8;
    return result;
}

Int16 MaterializedPostgreSQLConsumer::readInt16(const char * message, size_t & pos, size_t size)
{
    checkMessageHasBytes(pos, size, 2);
    Int16 result = unhexN<Int16>(message, pos, 2);
    pos += 4;
    return result;
}

Int8 MaterializedPostgreSQLConsumer::readInt8(const char * message, size_t & pos, size_t size)
{
    checkMessageHasBytes(pos, size, 1);
    Int8 result = unhex2(message + pos);
    pos += 2;
    return result;
}

size_t MaterializedPostgreSQLConsumer::readTupleData(
    StorageData & storage_data,
    const char * message,
    size_t & pos,
    size_t size,
    PostgreSQLQuery type,
    bool old_value,
    std::optional<size_t> key_source_row_idx)
{
    Int16 num_columns = readInt16(message, pos, size);
    auto & buffer = storage_data.getLastBuffer();

    /// The buffer has the columns of the relation, as its last `Relation` message listed them, followed by `_sign`
    /// and `_version`. A tuple has a value for every column of the relation, and `_sign` and `_version` are written
    /// below at the positions `num_columns` and `num_columns + 1`. The number comes from the message, so check it
    /// before anything is written.
    if (num_columns < 0 || static_cast<size_t>(num_columns) + 2 != buffer.columns.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Replication message has a tuple of {} columns for table {}, while its relation has {} columns",
            num_columns, storage_data.storage->getStorageID().getNameForLogs(), buffer.columns.size() - 2);

    const size_t row_idx = buffer.columns.front()->size();
    bool discard_row = false;

    auto process_column_value = [&](Int8 identifier, Int16 column_idx)
    {
        switch (identifier) // NOLINT(bugprone-switch-missing-default-case)
        {
            case 'n': /// NULL
            {
                insertDefaultValue(storage_data, column_idx);
                break;
            }
            case 't': /// Text formatted value
            {
                Int32 col_len = readInt32(message, pos, size);
                String value;
                for (Int32 i = 0; i < col_len; ++i)
                    value += static_cast<char>(readInt8(message, pos, size));

                if (insertValue(storage_data, value, column_idx)
                    && std::find(buffer.key_column_indices.begin(), buffer.key_column_indices.end(), static_cast<size_t>(column_idx))
                        != buffer.key_column_indices.end())
                {
                    buffer.rows_with_defaulted_key_values.insert(row_idx);
                }
                break;
            }
            case 'u': /// TOAST value && unchanged at the same time. Actual value is not sent.
            {
                /// A replica identity column that arrives as an unchanged TOAST value leaves the
                /// row unidentifiable unless an old key tuple was supplied. Inserting a default
                /// value would otherwise corrupt the key silently and make the lookup below read
                /// some unrelated row, so refuse the message instead.
                if (std::find(buffer.key_column_indices.begin(), buffer.key_column_indices.end(), static_cast<size_t>(column_idx))
                        != buffer.key_column_indices.end()
                    && !key_source_row_idx)
                {
                    discard_row = true;
                    throw Exception(
                        ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                        "Column {} of table {} belongs to the replica identity and arrived as an unchanged TOAST value, "
                        "so the row cannot be identified. Use a replica identity over columns that are not stored out of line",
                        buffer.sample_block.getByPosition(column_idx).name,
                        storage_data.storage->getStorageID().getNameForLogs());
                }

                insertDefaultValue(storage_data, column_idx);
                if (type == PostgreSQLQuery::UPDATE && !old_value)
                {
                    buffer.unchanged_toast_values.push_back(
                        {
                            .row_idx = row_idx,
                            .column_idx = static_cast<size_t>(column_idx),
                            .key_source_row_idx = key_source_row_idx.value_or(row_idx),
                        });
                }
                else
                {
                    LOG_WARNING(log, "Got an unchanged TOAST value outside the new tuple of an UPDATE");
                }
                break;
            }
            case 'b': /// Binary formatted value
            {
                /// It has the layout of a text formatted value: the length and the bytes. The value is not processed,
                /// but its bytes have to be skipped, so that the next value is read from its own position.
                Int32 col_len = readInt32(message, pos, size);
                if (col_len < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Replication message has a value of a negative size {} in column {}", col_len, column_idx);
                checkMessageHasBytes(pos, size, static_cast<size_t>(col_len));
                pos += 2 * static_cast<size_t>(col_len);

                LOG_WARNING(log, "We do not yet process this format of data, will insert default value");
                insertDefaultValue(storage_data, column_idx);
                break;
            }
            default:
            {
                LOG_WARNING(log, "Unexpected identifier: {}. This is a bug! Please report an issue on github", identifier);
                chassert(false);

                insertDefaultValue(storage_data, column_idx);
                break;
            }
        }
    };

    std::exception_ptr error;
    std::exception_ptr unrecoverable_error;
    for (Int16 column_idx = 0; column_idx < num_columns; ++column_idx)
    {
        try
        {
            process_column_value(readInt8(message, pos, size), column_idx);
        }
        catch (const Exception & e)
        {
            LOG_ERROR(log,
                      "Got error while receiving value for column {}, will insert default value. Error: {}",
                      column_idx, getCurrentExceptionMessage(true));

            insertDefaultValue(storage_data, column_idx);
            if (e.code() == ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR)
            {
                /// An unchanged TOAST replica identity value makes this row unidentifiable. It
                /// must take precedence over any earlier defaultable conversion error so the
                /// caller can skip this table and advance the replication stream.
                unrecoverable_error = std::current_exception();
            }
            /// Let's collect only the first exception.
            /// This delaying of error throw is needed because
            /// some errors can be ignored and just logged,
            /// but in this case we need to finish insertion to all columns.
            else if (!error)
                error = std::current_exception();
        }
        catch (...)
        {
            LOG_ERROR(log,
                      "Got error while receiving value for column {}, will insert default value. Error: {}",
                      column_idx, getCurrentExceptionMessage(true));

            insertDefaultValue(storage_data, column_idx);
            if (!error)
                error = std::current_exception();
        }
    }

    auto & columns = storage_data.getLastBuffer().columns;
    switch (type)
    {
        case PostgreSQLQuery::INSERT:
        {
            columns[num_columns]->insert(static_cast<Int8>(1));
            columns[num_columns + 1]->insert(lsn_value);

            break;
        }
        case PostgreSQLQuery::DELETE:
        {
            columns[num_columns]->insert(static_cast<Int8>(-1));
            columns[num_columns + 1]->insert(lsn_value);

            break;
        }
        case PostgreSQLQuery::UPDATE:
        {
            /// Process old value in case changed value is a primary key.
            if (old_value)
                columns[num_columns]->insert(static_cast<Int8>(-1));
            else
                columns[num_columns]->insert(static_cast<Int8>(1));

            columns[num_columns + 1]->insert(lsn_value);

            break;
        }
    }

    if (discard_row)
    {
        for (auto & column : columns)
            column->popBack(1);

        std::erase_if(buffer.unchanged_toast_values, [row_idx](const auto & value) { return value.row_idx == row_idx; });
    }

    if (unrecoverable_error)
        std::rethrow_exception(unrecoverable_error);

    if (error)
        std::rethrow_exception(error);

    return row_idx;
}

void MaterializedPostgreSQLConsumer::preserveUnchangedToastValues(StorageData & storage_data, StorageData::Buffer & buffer)
{
    if (buffer.unchanged_toast_values.empty())
        return;

    if (buffer.key_column_indices.empty())
    {
        throw Exception(
            ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
            "Cannot preserve unchanged TOAST values for table {} because the replication message has no replica identity columns",
            storage_data.storage->getStorageID().getNameForLogs());
    }

    const size_t rows = buffer.columns.front()->size();
    const size_t sign_column_idx = buffer.sample_block.getPositionByName("_sign");

    std::vector<std::vector<const StorageData::Buffer::UnchangedToastValue *>> unchanged_values_by_row(rows);
    std::set<size_t> affected_columns;
    for (const auto & value : buffer.unchanged_toast_values)
    {
        if (value.row_idx >= rows || value.key_source_row_idx >= rows)
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Invalid row index while preserving an unchanged TOAST value for table {}",
                storage_data.storage->getStorageID().getNameForLogs());
        }

        unchanged_values_by_row[value.row_idx].push_back(&value);
        affected_columns.insert(value.column_idx);
    }

    auto get_key = [&](size_t row_idx)
    {
        Row key;
        key.reserve(buffer.key_column_indices.size());
        for (const auto column_idx : buffer.key_column_indices)
            key.push_back((*buffer.columns[column_idx])[row_idx]);
        return key;
    };

    std::set<Row> keys_to_read;
    for (size_t row_idx = 0; row_idx < rows; ++row_idx)
    {
        for (const auto * value : unchanged_values_by_row[row_idx])
        {
            if (buffer.rows_with_defaulted_key_values.contains(value->key_source_row_idx))
            {
                throw Exception(
                    ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                    "Cannot preserve an unchanged TOAST value for table {} because replica identity column conversion failed for the source row",
                    storage_data.storage->getStorageID().getNameForLogs());
            }
            keys_to_read.insert(get_key(value->key_source_row_idx));
        }
    }

    std::vector<size_t> affected_column_indices(affected_columns.begin(), affected_columns.end());
    std::map<size_t, size_t> affected_column_offsets;
    for (size_t offset = 0; offset < affected_column_indices.size(); ++offset)
        affected_column_offsets[affected_column_indices[offset]] = offset;

    std::map<Row, Row> stored_values;
    constexpr size_t max_keys_per_query = 1000;
    /// Read the current rows in batches to avoid one query per unchanged value
    /// and to keep the generated `IN` expression reasonably small.
    for (auto key_it = keys_to_read.begin(); key_it != keys_to_read.end();)
    {
        auto select = make_intrusive<ASTSelectQuery>();
        auto select_list = make_intrusive<ASTExpressionList>();

        for (const auto column_idx : buffer.key_column_indices)
            select_list->children.push_back(make_intrusive<ASTIdentifier>(buffer.sample_block.getByPosition(column_idx).name));
        for (const auto column_idx : affected_column_indices)
            select_list->children.push_back(make_intrusive<ASTIdentifier>(buffer.sample_block.getByPosition(column_idx).name));
        select_list->children.push_back(make_intrusive<ASTIdentifier>("_sign"));
        select->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list));

        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        auto table_element = make_intrusive<ASTTablesInSelectQueryElement>();
        auto table_expression = make_intrusive<ASTTableExpression>();
        table_expression->database_and_table_name
            = make_intrusive<ASTTableIdentifier>(storage_data.storage->getStorageID());
        table_expression->final = true;
        table_expression->children.push_back(table_expression->database_and_table_name);
        table_element->table_expression = table_expression;
        table_element->children.push_back(table_expression);
        tables->children.push_back(table_element);
        select->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

        ASTs key_identifiers;
        for (const auto column_idx : buffer.key_column_indices)
            key_identifiers.push_back(make_intrusive<ASTIdentifier>(buffer.sample_block.getByPosition(column_idx).name));

        ASTPtr key_expression;
        if (key_identifiers.size() == 1)
            key_expression = std::move(key_identifiers.front());
        else
            key_expression = makeASTFunction("tuple", std::move(key_identifiers));

        ASTs keys;
        size_t keys_in_query = 0;
        for (; key_it != keys_to_read.end() && keys_in_query < max_keys_per_query; ++key_it, ++keys_in_query)
        {
            ASTs key_values;
            for (size_t key_idx = 0; key_idx < key_it->size(); ++key_idx)
            {
                const auto column_idx = buffer.key_column_indices[key_idx];
                key_values.push_back(
                    makeASTFunction(
                        "cast",
                        make_intrusive<ASTLiteral>((*key_it)[key_idx]),
                        make_intrusive<ASTLiteral>(buffer.sample_block.getByPosition(column_idx).type->getName())));
            }

            if (key_values.size() == 1)
                keys.push_back(std::move(key_values.front()));
            else
                keys.push_back(makeASTFunction("tuple", std::move(key_values)));
        }

        select->setExpression(
            ASTSelectQuery::Expression::WHERE,
            makeASTFunction("in", std::move(key_expression), makeASTFunction("tuple", std::move(keys))));

        auto select_context = Context::createCopy(context);
        select_context->makeQueryContext();
        select_context->setInternalQuery(true);

        InterpreterSelectQueryAnalyzer interpreter(
            select,
            select_context,
            SelectQueryOptions().setInternal(true).ignoreAccessCheck());
        auto io = interpreter.execute();
        PullingPipelineExecutor executor(io.pipeline);

        Block block;
        while (executor.pull(block))
        {
            for (size_t row_idx = 0; row_idx < block.rows(); ++row_idx)
            {
                if (block.getByPosition(block.columns() - 1).column->getInt(row_idx) != 1)
                    continue;

                Row key;
                key.reserve(buffer.key_column_indices.size());
                for (size_t column_idx = 0; column_idx < buffer.key_column_indices.size(); ++column_idx)
                    key.push_back((*block.getByPosition(column_idx).column)[row_idx]);

                Row values;
                values.reserve(affected_column_indices.size());
                for (size_t offset = 0; offset < affected_column_indices.size(); ++offset)
                {
                    values.push_back((*block.getByPosition(buffer.key_column_indices.size() + offset).column)[row_idx]);
                }
                stored_values[std::move(key)] = std::move(values);
            }
        }
    }

    std::map<size_t, MutableColumnPtr> restored_columns;
    for (const auto column_idx : affected_column_indices)
    {
        const auto & old_column = buffer.columns[column_idx];
        auto new_column = old_column->cloneEmpty();
        new_column->reserve(rows);
        restored_columns.emplace(column_idx, std::move(new_column));
    }

    std::map<Row, size_t> latest_buffer_rows;
    /// Rebuild affected columns together. The latest-row map must use the
    /// restored values of every replica-identity column, otherwise a later
    /// update in the same transaction cannot find a prior row with an
    /// unchanged TOAST key component.
    for (size_t row_idx = 0; row_idx < rows; ++row_idx)
    {
        for (const auto column_idx : affected_column_indices)
        {
            auto & new_column = restored_columns.at(column_idx);
            const auto & old_column = buffer.columns[column_idx];
            const auto marker = std::find_if(
                unchanged_values_by_row[row_idx].begin(),
                unchanged_values_by_row[row_idx].end(),
                [column_idx](const auto * value) { return value->column_idx == column_idx; });

            if (marker == unchanged_values_by_row[row_idx].end())
            {
                new_column->insertFrom(*old_column, row_idx);
            }
            else
            {
                const auto source_key = get_key((*marker)->key_source_row_idx);
                const auto buffer_source = latest_buffer_rows.find(source_key);
                if (buffer_source != latest_buffer_rows.end())
                {
                    new_column->insertFrom(*new_column, buffer_source->second);
                }
                else
                {
                    const auto stored_source = stored_values.find(source_key);
                    if (stored_source == stored_values.end())
                    {
                        throw Exception(
                            ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                            "Cannot preserve an unchanged TOAST value for column {} of table {} because the previous row was not found",
                            buffer.sample_block.getByPosition(column_idx).name,
                            storage_data.storage->getStorageID().getNameForLogs());
                    }

                    new_column->insert(stored_source->second[affected_column_offsets.at(column_idx)]);
                }
            }
        }

        if (buffer.columns[sign_column_idx]->getInt(row_idx) == 1)
        {
            Row key;
            key.reserve(buffer.key_column_indices.size());
            for (const auto column_idx : buffer.key_column_indices)
            {
                if (const auto it = restored_columns.find(column_idx); it != restored_columns.end())
                    key.push_back((*it->second)[row_idx]);
                else
                    key.push_back((*buffer.columns[column_idx])[row_idx]);
            }
            latest_buffer_rows[std::move(key)] = row_idx;
        }
    }

    for (auto & [column_idx, column] : restored_columns)
    {
        buffer.columns[column_idx] = std::move(column);
    }

    buffer.unchanged_toast_values.clear();
}

size_t MaterializedPostgreSQLConsumer::checkTupleData(const char * message, size_t pos, size_t size, size_t expected_num_columns)
{
    Int16 num_columns = readInt16(message, pos, size);
    if (num_columns < 0 || static_cast<size_t>(num_columns) != expected_num_columns)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Replication message has a tuple of {} columns, while its relation has {} columns", num_columns, expected_num_columns);

    for (Int16 column_idx = 0; column_idx < num_columns; ++column_idx)
    {
        Int8 identifier = readInt8(message, pos, size);
        switch (identifier)
        {
            case 'n': /// NULL
            case 'u': /// Unchanged TOAST value
                break;
            case 't': /// Text formatted value
            case 'b': /// Binary formatted value: the same layout, the length and the bytes
            {
                Int32 value_size = readInt32(message, pos, size);
                if (value_size < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Replication message has a value of a negative size {} in column {}", value_size, column_idx);
                checkMessageHasBytes(pos, size, static_cast<size_t>(value_size));
                pos += 2 * static_cast<size_t>(value_size);
                break;
            }
            default:
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Replication message has a value of an unknown kind {} in column {}", static_cast<int>(identifier), column_idx);
        }
    }
    return pos;
}

void MaterializedPostgreSQLConsumer::checkTuplesOfChange(char change_type, const char * message, size_t pos, size_t size, size_t num_columns)
{
    Int8 marker = readInt8(message, pos, size);
    switch (change_type)
    {
        case 'I':
        {
            if (marker != 'N')
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Replication message Insert has an unexpected marker {} instead of the new tuple", static_cast<int>(marker));
            checkTupleData(message, pos, size, num_columns);
            break;
        }
        case 'U':
        {
            /// Either 'K' or 'O' with the old tuple, or none of them, and then 'N' with the new tuple.
            if (marker == 'K' || marker == 'O')
            {
                pos = checkTupleData(message, pos, size, num_columns);
                marker = readInt8(message, pos, size);
            }
            if (marker != 'N')
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Replication message Update has an unexpected marker {} instead of the new tuple", static_cast<int>(marker));
            checkTupleData(message, pos, size, num_columns);
            break;
        }
        case 'D':
        {
            if (marker != 'K' && marker != 'O')
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Replication message Delete has an unexpected marker {} instead of the old tuple", static_cast<int>(marker));
            checkTupleData(message, pos, size, num_columns);
            break;
        }
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of a change: {}", static_cast<int>(change_type));
    }
}

/// https://www.postgresql.org/docs/13/protocol-logicalrep-message-formats.html
void MaterializedPostgreSQLConsumer::processReplicationMessage(const char * replication_message, size_t size)
{
    /// The tuples of a message are written to the buffer of the table as they are read, and an error in the middle
    /// would leave a part of the change there: a row with default values, or the old row of an update without the new one.
    /// So the layout of the whole message is checked first, and then nothing in it can fail for a reason of its layout.
    auto check_tuples_of_change = [&](char change_type, size_t tuples_pos, StorageData & storage_data)
    {
        try
        {
            checkTuplesOfChange(change_type, replication_message, tuples_pos, size, storage_data.getLastBuffer().columns.size() - 2);
        }
        catch (Exception & e)
        {
            e.addMessage("While checking a change of table {}", storage_data.storage->getStorageID().getNameForLogs());
            throw;
        }
    };

    /// Skip '\x'
    size_t pos = 2;
    char type = readInt8(replication_message, pos, size);
    // LOG_DEBUG(log, "Message type: {}, lsn string: {}, lsn value {}", type, current_lsn, lsn_value);

    switch (type)
    {
        case 'B': // Begin
        {
            /// The final LSN of the transaction, that is, the position of its commit record. A snapshot exported
            /// at the consistent point `S` contains exactly the transactions committed before `S`, and the
            /// stream delivers the ones committed at or after `S`, so this is what `isSyncAllowed` compares
            /// with the snapshot LSN of a table. The LSN of an individual change must not be used for that:
            /// a transaction that was still running at `S` has changes below `S` that are not in the snapshot.
            transaction_final_lsn_value = readInt64(replication_message, pos, size);
            /// It is also the `_version` of the changes of the transaction: transactions are streamed in commit
            /// order, but a change's own LSN can be lower than a change of a transaction that committed earlier.
            lsn_value = static_cast<UInt64>(transaction_final_lsn_value);
            readInt64(replication_message, pos, size); /// Int64 transaction commit timestamp
            break;
        }
        case 'I': // Insert
        {
            Int32 relation_id = readInt32(replication_message, pos, size);
            const auto & table_name = relation_id_to_name[relation_id];
            if (table_name.empty())
            {
                LOG_ERROR(log, "No table mapping for relation id: {}. It's a bug", relation_id);
                return;
            }

            auto * storage_data_ptr = getStorageDataForChange(relation_id, table_name);
            if (!storage_data_ptr)
                return;

            auto & storage_data = *storage_data_ptr;

            check_tuples_of_change('I', pos, storage_data);

            readInt8(replication_message, pos, size); /// 'N', the marker of the new tuple
            readTupleData(storage_data, replication_message, pos, size, PostgreSQLQuery::INSERT);

            break;
        }
        case 'U': // Update
        {
            Int32 relation_id = readInt32(replication_message, pos, size);
            const auto & table_name = relation_id_to_name[relation_id];
            if (table_name.empty())
            {
                LOG_ERROR(log, "No table mapping for relation id: {}. It's a bug", relation_id);
                return;
            }

            auto * storage_data_ptr = getStorageDataForChange(relation_id, table_name);
            if (!storage_data_ptr)
                return;

            auto & storage_data = *storage_data_ptr;

            check_tuples_of_change('U', pos, storage_data);

            std::optional<size_t> old_row_idx;

            auto process_identifier = [&](Int8 identifier) -> bool
            {
                bool read_next = true;
                switch (identifier) // NOLINT(bugprone-switch-missing-default-case)
                {
                    /// Only if changed column(s) are part of replica identity index (or primary keys if they are used instead).
                    /// In this case, first comes a tuple with old replica identity indexes and all other values will come as
                    /// nulls. Then comes a full new row.
                    case 'K': [[fallthrough]];
                    /// Old row. Only if replica identity is set to full. Does not really make sense to use it as
                    /// it is much more efficient to use replica identity index, but support all possible cases.
                    case 'O':
                    {
                        old_row_idx = readTupleData(storage_data, replication_message, pos, size, PostgreSQLQuery::UPDATE, true);
                        break;
                    }
                    case 'N':
                    {
                        /// New row.
                        try
                        {
                            readTupleData(
                                storage_data,
                                replication_message,
                                pos,
                                size,
                                PostgreSQLQuery::UPDATE,
                                false,
                                old_row_idx);
                        }
                        catch (const Exception & e)
                        {
                            if (e.code() != ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR)
                                throw;

                            tryLogCurrentException(
                                log,
                                fmt::format("Table {} is skipped from replication because an UPDATE contains an "
                                            "unchanged TOAST replica identity value that cannot identify the row",
                                            table_name));
                            markTableAsSkipped(
                                relation_id,
                                table_name,
                                "because an unchanged TOAST replica identity value cannot identify the row");
                        }
                        read_next = false;
                        break;
                    }
                }

                return read_next;
            };

            /// Read either 'K' or 'O'. Never both of them. Also possible not to get both of them.
            bool read_next = process_identifier(readInt8(replication_message, pos, size));

            /// 'N'. Always present, but could come in place of 'K' and 'O'.
            if (read_next)
                process_identifier(readInt8(replication_message, pos, size));

            break;
        }
        case 'D': // Delete
        {
            Int32 relation_id = readInt32(replication_message, pos, size);
            const auto & table_name = relation_id_to_name[relation_id];
            if (table_name.empty())
            {
                LOG_ERROR(log, "No table mapping for relation id: {}. It's a bug", relation_id);
                return;
            }

            auto * storage_data_ptr = getStorageDataForChange(relation_id, table_name);
            if (!storage_data_ptr)
                return;

            auto & storage_data = *storage_data_ptr;

            check_tuples_of_change('D', pos, storage_data);

            /// 'K' if the tuple is the key (the replica identity), or 'O' if it is the old row (replica identity full).
            /// For now only the default replica identity is supported (with primary keys).
            readInt8(replication_message, pos, size);
            readTupleData(storage_data, replication_message, pos, size, PostgreSQLQuery::DELETE);
            break;
        }
        case 'C': // Commit
        {
            constexpr size_t unused_flags_len = 1;
            constexpr size_t commit_lsn_len = 8;
            constexpr size_t transaction_end_lsn_len = 8;
            constexpr size_t transaction_commit_timestamp_len = 8;
            pos += unused_flags_len + commit_lsn_len + transaction_end_lsn_len + transaction_commit_timestamp_len;

            final_lsn = current_lsn;
            committed = true;
            break;
        }
        case 'R': // Relation
        {
            Int32 relation_id = readInt32(replication_message, pos, size);

            String relation_namespace;
            String relation_name;
            readString(replication_message, pos, size, relation_namespace);
            readString(replication_message, pos, size, relation_name);

            String table_name;
            if (!relation_namespace.empty() && schema_as_a_part_of_table_name)
                table_name = relation_namespace + '.' + relation_name;
            else
                table_name = relation_name;

            if (!relation_id_to_name.contains(relation_id))
                relation_id_to_name[relation_id] = table_name;

            /// The gate must be consulted under the very key the rest of the consumer uses
            /// (`waiting_list`, `deleted_tables`, `storages` and `tables_to_sync` are all keyed by
            /// `postgres_table_name`, which is schema-qualified in multi-schema mode). With the bare
            /// PostgreSQL name a pre-`start_lsn` `Relation` message for `schema1.t` would bypass the
            /// waiting gate, and a structure or replica-identity mismatch below would then erase
            /// `storages["schema1.t"]` while `waiting_list["schema1.t"]` stayed behind - the first later
            /// `I`/`U`/`D` for that relation would consume the waiting entry and dereference the missing
            /// storage.
            if (!isSyncAllowed(relation_id, table_name))
            {
                /// The table has a storage but waits for its snapshot LSN (see `waiting_list` and `skip_list`).
                /// Its changes in this transaction are not applied, but the definition must not be lost:
                /// `pgoutput` sends the `Relation` message of a table once per decoding call and does not
                /// repeat it for a later transaction of the same call, and processing it is the only way to
                /// create the buffer the changes are decoded into. Keep the message and process it when the
                /// first change of the table is allowed (see `getStorageDataForChange`).
                if (storages.contains(table_name))
                    pending_relation_messages[relation_id] = String(replication_message, size);
                return;
            }

            /// This definition supersedes the one kept while the table was waiting.
            pending_relation_messages.erase(relation_id);

            auto storage_iter = storages.find(table_name);
            if (storage_iter == storages.end())
            {
                /// FIXME: This can happen if we created a publication with this table but then got an exception that this
                /// table has primary key or something else.
                LOG_ERROR(log,
                          "Storage for table {} does not exist, but is included in replication stream. (Storages number: {}) "
                          "Please manually remove this table from replication (DETACH TABLE query) to avoid redundant replication",
                          table_name, storages.size());
                markTableAsSkipped(relation_id, table_name);
                return;
            }

            /// 'd' - default (primary key if any)
            /// 'n' - nothing
            /// 'f' - all columns (set replica identity full)
            /// 'i' - user defined index with indisreplident set
            /// Only 'd' and 'i' - are supported.
            char replica_identity = readInt8(replication_message, pos, size);
            if (replica_identity != 'd' && replica_identity != 'i')
            {
                LOG_WARNING(log,
                    "Table has replica identity {} - not supported. A table must have a primary key or a replica identity index",
                    replica_identity);
                markTableAsSkipped(relation_id, table_name);
                return;
            }

            auto log_table_structure_changed = [&](const std::string & reason)
            {
                LOG_INFO(log, "Table structure of the table {} changed ({}), "
                         "will mark it as skipped from replication. {}",
                         table_name, reason,
                         coordinated
                             ? "Recreate the coordinated database after reconciling the PostgreSQL schema "
                               "to resume replication"
                             : "Please perform manual DETACH and ATTACH of the table to bring it back");
            };

            Int16 num_columns = readInt16(replication_message, pos, size);

            auto & storage_data = storage_iter->second;
            const auto & description = storage_data.table_description;

            const size_t actual_columns_num = storage_data.getColumnsNum();
            if (size_t(num_columns) > actual_columns_num - 2)
            {
                log_table_structure_changed(fmt::format("received {} columns, expected {}", num_columns, actual_columns_num - 2));
                markTableAsSkipped(relation_id, table_name);
                return;
            }

            Int32 data_type_id = 0;
            Int32 type_modifier = 0; /// For example, n in varchar(n)

            std::set<std::string> all_columns(storage_data.column_names.begin(), storage_data.column_names.end());
            std::set<std::string> received_columns;
            ColumnsWithTypeAndName columns;
            std::vector<size_t> key_column_indices;

            for (uint16_t i = 0; i < num_columns; ++i)
            {
                String column_name;
                const auto flags = readInt8(replication_message, pos, size);
                if (flags & 1) /// Marks the column as part of the replica identity.
                    key_column_indices.push_back(i);
                readString(replication_message, pos, size, column_name);

                if (!all_columns.contains(column_name))
                {
                    log_table_structure_changed(fmt::format("column {} is not known", column_name));
                    markTableAsSkipped(relation_id, table_name);
                    return;
                }

                data_type_id = readInt32(replication_message, pos, size);
                type_modifier = readInt32(replication_message, pos, size);

                columns.push_back(description.sample_block.getByName(column_name));
                received_columns.emplace(column_name);

                const auto & attributes_it = storage_data.columns_attributes.find(column_name);
                if (attributes_it == storage_data.columns_attributes.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "No column {} in attributes", column_name);

                const auto & attributes = attributes_it->second;
                if (attributes.atttypid != data_type_id || attributes.atttypmod != type_modifier)
                {
                    log_table_structure_changed(fmt::format("column {} has a different type", column_name));
                    markTableAsSkipped(relation_id, table_name);
                    return;
                }
            }


            if (size_t(num_columns) < actual_columns_num)
            {
                std::vector<std::string> absent_columns;
                std::set_difference(
                    all_columns.begin(), all_columns.end(),
                    received_columns.begin(), received_columns.end(), std::back_inserter(absent_columns));

                for (const auto & name : absent_columns)
                {
                    if (name == "_sign" || name == "_version")
                        continue;

                    const auto & attributes_it = storage_data.columns_attributes.find(name);
                    if (attributes_it == storage_data.columns_attributes.end())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "No column {} in attributes", name);

                    /// Column has a default value or it is a GENERATED columns.
                    if (!attributes_it->second.attr_def.empty())
                        continue;

                    log_table_structure_changed(fmt::format("column {} was not found", name));
                    markTableAsSkipped(relation_id, table_name);
                    return;
                }
            }

            storage_data.addBuffer(
                std::make_unique<StorageData::Buffer>(
                    std::move(columns), relation_id, std::move(key_column_indices), description));
            tables_to_sync.insert(table_name);
            break;
        }
        case 'O': // Origin
            break;
        case 'Y': // Type
            break;
        case 'T': // Truncate
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Unexpected byte1 value {} while parsing replication message", type);
    }
}

void MaterializedPostgreSQLConsumer::syncTables()
{
    size_t synced_tables = 0;
    while (!tables_to_sync.empty())
    {
        auto table_name = *tables_to_sync.begin();

        /// The storage might have been removed after the table was queued in `tables_to_sync`: a
        /// `Relation` message adds the table there, but a later structure change (`markTableAsSkipped`)
        /// or a `DETACH TABLE` (`removeNested`) erases the storage. Dereferencing the result of
        /// `storages.find` past `end()` in that case reads uninitialized memory and crashes the server
        /// (https://github.com/ClickHouse/ClickHouse/issues/68032). The queued buffers of a table without
        /// a storage cannot be inserted anywhere, so just drop the stale entry.
        auto storage_iter = storages.find(table_name);
        if (storage_iter == storages.end())
        {
            tables_to_sync.erase(table_name);
            continue;
        }
        auto & storage_data = storage_iter->second;

        while (auto buffer = storage_data.popBuffer())
        {
            const String skip_reason = buffer->rows_with_defaulted_key_values.empty()
                ? "because an unchanged TOAST value cannot be restored"
                : "because a replica identity column could not be converted";

            try
            {
                if (!buffer->rows_with_defaulted_key_values.empty())
                {
                    throw Exception(
                        ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                        "Cannot replicate table {} because replica identity column conversion failed",
                        storage_data.storage->getStorageID().getNameForLogs());
                }

                preserveUnchangedToastValues(storage_data, *buffer);
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR)
                {
                    storage_data.returnBuffer(std::move(buffer));
                    throw;
                }

                tryLogCurrentException(
                    log,
                    fmt::format("Table {} is skipped from replication {}", table_name, skip_reason));

                markTableAsSkipped(buffer->relation_id, table_name, skip_reason);
                break;
            }

            Block result_rows = buffer->sample_block.cloneWithColumns(std::move(buffer->columns));
            try
            {
                if (result_rows.rows())
                {
                    auto storage = storage_data.storage;

                    auto insert_context = Context::createCopy(context);
                    insert_context->makeQueryContext();
                    insert_context->setInternalQuery(true);

                    auto insert = make_intrusive<ASTInsertQuery>();
                    insert->table_id = storage->getStorageID();
                    insert->columns = make_intrusive<ASTExpressionList>(buffer->columns_ast);

                    InterpreterInsertQuery interpreter(
                        insert,
                        insert_context,
                        /* allow_materialized */ true,
                        /* no_squash */ false,
                        /* no_destination */ false,
                        /* async_isnert */ false);
                    auto io = interpreter.execute();
                    auto input = std::make_shared<SourceFromSingleChunk>(
                        std::make_shared<const Block>(result_rows.cloneEmpty()), Chunk(result_rows.getColumns(), result_rows.rows()));

                    assertBlocksHaveEqualStructure(input->getPort().getHeader(), io.pipeline.getHeader(), "postgresql replica table sync");
                    io.pipeline.complete(Pipe(std::move(input)));

                    CompletedPipelineExecutor executor(io.pipeline);
                    executor.execute();
                    ++synced_tables;
                }
            }
            catch (...)
            {
                /// Retry this buffer later.
                buffer->columns = result_rows.mutateColumns();
                storage_data.returnBuffer(std::move(buffer));
                throw;
            }
        }

        tables_to_sync.erase(table_name);
    }

    LOG_DEBUG(log, "Table sync end for {} tables, last lsn: {} = {}, (attempted lsn {})",
              synced_tables, current_lsn, getLSNValue(current_lsn), getLSNValue(final_lsn));

    updateLsn();
}

void MaterializedPostgreSQLConsumer::updateLsn()
{
    try
    {
        auto tx = std::make_shared<pqxx::nontransaction>(getVerifiedConnection());
        current_lsn = advanceLSN(tx);
        tables_to_sync.clear();
        tx->commit();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

pqxx::connection & MaterializedPostgreSQLConsumer::getVerifiedConnection()
{
    pqxx::connection & result = connection->getRef();
    if (verify_source && connection->getGeneration() != verified_connection_generation)
    {
        try
        {
            /// Read the identifier through this very connection: a separate connection to the same endpoint
            /// may reach another backend (the endpoint could have been switched in between, or a proxy routes
            /// each connection on its own), which would prove nothing about the one the slot is used through.
            pqxx::nontransaction tx(result);
            const String source_system_identifier = postgres::fetchSystemIdentifier(tx);
            tx.commit();
            verify_source(source_system_identifier);
        }
        catch (...)
        {
            /// Never read or advance the slot through this connection. Breaking the consumer makes the
            /// replication handler release the leadership; whoever takes over checks the source again.
            broken = true;
            throw;
        }
        verified_connection_generation = connection->getGeneration();
    }
    return result;
}

String MaterializedPostgreSQLConsumer::advanceLSN(std::shared_ptr<pqxx::nontransaction> tx)
{
    std::string query_str = fmt::format("SELECT end_lsn FROM pg_replication_slot_advance({}, {})", quoteStringPostgreSQL(replication_slot_name), quoteStringPostgreSQL(final_lsn));
    pqxx::result result{tx->exec(query_str)};

    final_lsn = result[0][0].as<std::string>();
    LOG_TRACE(log, "Advanced LSN up to: {}", getLSNValue(final_lsn));

    /// Every transaction the slot delivers from now on is committed after this position, so a table whose
    /// snapshot LSN is not above it does not have to be checked any more.
    const Int64 confirmed_lsn_value = getLSNValue(final_lsn);
    std::erase_if(waiting_list, [&](const auto & waiting_table)
    {
        return getLSNValue(waiting_table.second.start_lsn) <= confirmed_lsn_value;
    });
    committed = false;
    return final_lsn;
}

/// Sync for some table might not be allowed if:
/// 1. Table schema changed and might break synchronization.
/// 2. There is no storage for this table. (As a result of some exception or incorrect pg_publication)
/// 3. A new table was added to replication, it was loaded via snapshot, but consumer has not yet
///    read wal up to the lsn position of snapshot, from which table was loaded.
bool MaterializedPostgreSQLConsumer::isSyncAllowed(Int32 relation_id, const String & relation_name)
{
    if (deleted_tables.contains(relation_name))
        return false;

    auto new_table_with_lsn = waiting_list.find(relation_name);

    if (new_table_with_lsn != waiting_list.end())
    {
        auto & waiting_table = new_table_with_lsn->second;
        chassert(!waiting_table.start_lsn.empty());

        if (transaction_final_lsn_value >= getLSNValue(waiting_table.start_lsn))
        {
            /// The entry is not removed here. The slot is not advanced yet, so if this batch fails to be
            /// decoded or inserted, the next one starts from the same position and delivers the changes
            /// committed before the snapshot again; they must be rejected again. `advanceLSN` removes the
            /// entry once the slot is past the snapshot LSN.
            if (!waiting_table.started)
            {
                LOG_TRACE(log, "Synchronization is started for table: {} (start_lsn: {})", relation_name, waiting_table.start_lsn);
                waiting_table.started = true;
            }
            return true;
        }

        /// The table was loaded from a snapshot taken at `table_start_lsn`, which already contains every
        /// change committed before that position. Replaying such a change on top of the snapshot is wrong:
        /// for example, an update with an unchanged `TOAST` value of a row deleted before the snapshot
        /// cannot find the previous row and would make the table skipped. So do not fall through to the
        /// skip list (`addNested` clears its entries for this table) and wait for `table_start_lsn`.
        return false;
    }

    auto skipped_table_with_lsn = skip_list.find(relation_id);

    /// Table is not present in a skip list - allow synchronization.
    if (skipped_table_with_lsn == skip_list.end())
    {
        return true;
    }

    const auto & table_start_lsn = skipped_table_with_lsn->second;

    /// Table is in a skip list and has not yet received a valid lsn == it has not been reloaded.
    if (table_start_lsn.empty())
        return false;

    /// Table has received a valid lsn, but it is not yet at a position, from which synchronization is
    /// allowed. It is allowed only after lsn position, returned with snapshot, from which
    /// table was reloaded.
    if (transaction_final_lsn_value >= getLSNValue(table_start_lsn))
    {
        LOG_TRACE(log, "Synchronization is resumed for table: {} (start_lsn: {})",
                relation_id_to_name[relation_id], table_start_lsn);

        skip_list.erase(skipped_table_with_lsn);

        return true;
    }

    return false;
}

MaterializedPostgreSQLConsumer::StorageData * MaterializedPostgreSQLConsumer::getStorageDataForChange(
    Int32 relation_id, const String & relation_name)
{
    if (!isSyncAllowed(relation_id, relation_name))
        return nullptr;

    /// The definition of the table arrived while the table was still waiting for its snapshot LSN.
    /// Process it now: it creates the buffer for the change. It can also find that the structure does
    /// not match and mark the table as skipped, so ask again afterwards.
    if (auto pending_relation_message = pending_relation_messages.extract(relation_id))
    {
        const String & message = pending_relation_message.mapped();
        processReplicationMessage(message.data(), message.size());

        if (!isSyncAllowed(relation_id, relation_name))
            return nullptr;
    }

    /// The storage of a table can be gone while the id of its relation is still known: a table is removed from `storages`
    /// when it is skipped under another relation id. Skip the relation in that case.
    auto storage_iter = storages.find(relation_name);
    if (storage_iter == storages.end())
    {
        LOG_ERROR(log, "Storage for table {} does not exist, but the replication stream has a change for it", relation_name);
        markTableAsSkipped(relation_id, relation_name);
        return nullptr;
    }

    return &storage_iter->second;
}

void MaterializedPostgreSQLConsumer::markTableAsSkipped(
    Int32 relation_id, const String & relation_name, const String & skip_reason)
{
    /// In coordinated mode a table must never be skipped while the consumer keeps running: every later
    /// commit would still advance the shared slot's `confirmed_flush_lsn`, so the WAL of the skipped table
    /// would be acknowledged and discarded, and `DETACH`/`ATTACH`, the usual repair path, is rejected in
    /// coordinated mode. This is the same partial-table-set problem that a failed snapshot load or a
    /// structure mismatch at startup abort on. Break the consumer instead, without touching any state:
    /// `consume` rethrows from now on, and the replication handler tears the consumer down and releases
    /// the leadership, so nothing past the last confirmed LSN is acknowledged.
    if (coordinated)
    {
        broken = true;
        throw Exception(
            ErrorCodes::INCOMPATIBLE_COLUMNS,
            "Table {} cannot be replicated any more {}. A coordinated `MaterializedPostgreSQL` setup does not skip "
            "tables, so the replication is stopped without advancing the replication slot. "
            "Recreate the coordinated database after reconciling the PostgreSQL schema to resume replication",
            relation_name,
            skip_reason);
    }

    skip_list.insert({relation_id, ""}); /// Empty lsn string means - continue waiting for valid lsn.
    storages.erase(relation_name);
    /// A table can be skipped while it is still waiting for its `start_lsn` (it was added to replication
    /// and its snapshot was loaded, but the consumer has not read the WAL up to that position yet). Its
    /// `waiting_list` entry must go with the storage: `isSyncAllowed` consults `waiting_list` before the
    /// skip list, so a leftover entry would let the table pass the gate as soon as the LSN is reached and
    /// the DML paths would dereference the storage that was just erased.
    waiting_list.erase(relation_name);
    /// The storage is gone, so its queued buffers can no longer be flushed. Drop them to keep
    /// `tables_to_sync` consistent with `storages` (`syncTables` looks the table up there).
    tables_to_sync.erase(relation_name);
    LOG_WARNING(
        log,
        "Table {} is skipped from replication stream {}. Please detach this table and reattach to resume replication "
        "(relation id: {})",
        relation_name,
        skip_reason,
        relation_id);
}

void MaterializedPostgreSQLConsumer::addNested(
    const String & postgres_table_name, const StorageInfo & nested_storage_info, const String & table_start_lsn)
{
    chassert(!storages.contains(postgres_table_name));
    storages.emplace(postgres_table_name, StorageData(nested_storage_info, log));

    auto it = deleted_tables.find(postgres_table_name);
    if (it != deleted_tables.end())
        deleted_tables.erase(it);

    /// The table might already be in the skip list - for example, it was skipped at startup because
    /// its structure did not match the nested table and then received WAL (the `Relation` message
    /// stored an empty `skip_list` entry for it), or its structure changed in the replication stream.
    /// Now that the table is brought back (DETACH/ATTACH reloads its structure), drop the stale
    /// skip-list entry. Otherwise `isSyncAllowed` would keep skipping the table indefinitely once the
    /// `waiting_list` entry set below is consumed, so the promised DETACH/ATTACH recovery would not work.
    for (auto skip_it = skip_list.begin(); skip_it != skip_list.end();)
    {
        const auto name_it = relation_id_to_name.find(skip_it->first);
        if (name_it != relation_id_to_name.end() && name_it->second == postgres_table_name)
            skip_it = skip_list.erase(skip_it);
        else
            ++skip_it;
    }

    /// Replication consumer will read wall and check for currently processed table whether it is allowed to start applying
    /// changes to this table.
    waiting_list[postgres_table_name] = WaitingTable{.start_lsn = table_start_lsn};
}

void MaterializedPostgreSQLConsumer::updateNested(const String & table_name, const StorageInfo & nested_storage_info, Int32 table_id, const String & table_start_lsn)
{
    chassert(!storages.contains(table_name));
    storages.emplace(table_name, StorageData(nested_storage_info, log));

    /// Set start position to valid lsn. Before it was an empty string. Further read for table allowed, if it has a valid lsn.
    skip_list[table_id] = table_start_lsn;
}

void MaterializedPostgreSQLConsumer::removeNested(const String & postgres_table_name)
{
    auto it = storages.find(postgres_table_name);
    if (it != storages.end())
        storages.erase(it);
    /// Same reason as in `markTableAsSkipped`: with the storage removed, any buffers still queued for
    /// this table must be dropped so `syncTables` does not look up (and dereference) a missing storage
    /// (https://github.com/ClickHouse/ClickHouse/issues/68032).
    tables_to_sync.erase(postgres_table_name);
    deleted_tables.insert(postgres_table_name);
}

void MaterializedPostgreSQLConsumer::setSetting(const SettingChange & setting)
{
    if (setting.name == "materialized_postgresql_max_block_size")
        max_block_size = setting.value.safeGet<UInt64>();
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported setting: {}", setting.name);
}

/// Read binary changes from replication slot via COPY command (starting from current lsn in a slot).
void MaterializedPostgreSQLConsumer::throwIfBroken() const
{
    if (broken)
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "The coordinated replication consumer stopped because a table cannot be replicated any more "
            "or the connection does not lead to the recorded source PostgreSQL cluster");
}

bool MaterializedPostgreSQLConsumer::consume()
{
    throwIfBroken();

    if (!tables_to_sync.empty())
    {
        syncTables();

        /// `syncTables` swallows the exceptions of `updateLsn`, so the consumer may have been marked broken there
        /// (e.g. the source verification of `getVerifiedConnection` failed). The broken state is terminal: do not
        /// read another batch, even if a retried verification would succeed.
        throwIfBroken();
    }

    bool slot_empty = true;
    try
    {
        auto tx = std::make_shared<pqxx::nontransaction>(getVerifiedConnection());

        /// Read up to max_block_size rows changes (upto_n_changes parameter). It might return larger number as the limit
        /// is checked only after each transaction block.
        /// Returns less than max_block_changes, if reached end of wal. Sync to table in this case.

        /// The publication name is passed to the `pgoutput` plugin as the value of the
        /// `publication_names` option, which PostgreSQL parses with `SplitIdentifierString`. That
        /// folds unquoted identifiers to lower case, so a publication created with `CREATE PUBLICATION
        /// "<name>"` (case-preserving) for a database/table with upper-case letters would not be found
        /// (`publication "..." does not exist`). Quote the name so its case is preserved on this side too.
        std::string query_str = fmt::format(
                "select lsn, data FROM pg_logical_slot_peek_binary_changes("
                "{}, NULL, {}, 'publication_names', {}, 'proto_version', '1')",
                quoteStringPostgreSQL(replication_slot_name), max_block_size, quoteStringPostgreSQL(doubleQuoteStringPostgreSQL(publication_name)));

        /// Each call decodes from the confirmed position of the slot and sends every `Relation` message anew.
        pending_relation_messages.clear();

        auto stream{pqxx::stream_from::query(*tx, query_str)};

        while (true)
        {
            const std::vector<std::string_view> * row{stream.read_row()};

            if (!row)
            {
                stream.complete();

                if (slot_empty)
                {
                    tx->commit();
                    return false;
                }

                break;
            }

            if (row->size() != 2)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "A row of the replication stream has {} fields instead of the LSN and the data", row->size());

            slot_empty = false;
            current_lsn = (*row)[0];

            try
            {
                /// LOG_DEBUG(log, "Current message: {}", (*row)[1]);
                processReplicationMessage((*row)[1].data(), (*row)[1].size());
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR && !broken)
                    continue;

                throw;
            }
        }
    }
    catch (const Exception &)
    {
        if (broken)
            throw;

        tryLogCurrentException(__PRETTY_FUNCTION__);
        return false;
    }
    catch (const pqxx::broken_connection &)
    {
        LOG_DEBUG(log, "Connection was broken");
        connection->tryUpdateConnection();
        return false;
    }
    catch (const pqxx::sql_error & e)
    {
        /// For now sql replication interface is used and it has the problem that it registers relcache
        /// callbacks on each pg_logical_slot_get_changes and there is no way to invalidate them:
        /// https://github.com/postgres/postgres/blob/master/src/backend/replication/pgoutput/pgoutput.c#L1128
        /// So at some point will get out of limit and then they will be cleaned.
        std::string error_message = e.what();
        if (!error_message.contains("out of relcache_callback_list slots"))
            tryLogCurrentException(__PRETTY_FUNCTION__);

        connection->tryUpdateConnection();
        return false;
    }
    catch (const pqxx::conversion_error & e)
    {
        LOG_ERROR(log, "Conversion error: {}", e.what());
        return false;
    }
    catch (const pqxx::internal_error & e)
    {
        LOG_ERROR(log, "PostgreSQL library internal error: {}", e.what());
        return false;
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        return false;
    }

    if (!tables_to_sync.empty())
    {
        syncTables();
    }
    else if (committed)
    {
        updateLsn();
    }

    return true;
}

}
