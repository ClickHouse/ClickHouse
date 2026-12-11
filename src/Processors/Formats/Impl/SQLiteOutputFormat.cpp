#include "config.h"

#if USE_SQLITE
#include <Common/VectorWithMemoryTracking.h>

#    include <Columns/IColumn.h>
#    include <Databases/SQLite/SQLiteUtils.h>
#    include <DataTypes/DataTypeLowCardinality.h>
#    include <DataTypes/DataTypeNullable.h>
#    include <DataTypes/IDataType.h>
#    include <DataTypes/Serializations/ISerialization.h>
#    include <Formats/FormatFactory.h>
#    include <IO/WriteBufferFromFile.h>
#    include <IO/WriteBufferFromString.h>
#    include <IO/WriteHelpers.h>
#    include <Processors/Formats/IOutputFormat.h>
#    include <Processors/Formats/Impl/SQLiteCommon.h>
#    include <Common/NaNUtils.h>

#    include <sys/stat.h>

namespace DB
{

namespace ErrorCodes
{
extern const int SQLITE_ENGINE_ERROR;
extern const int QUERY_WAS_CANCELLED;
}

namespace
{

using namespace SQLiteFormatImpl;

SQLiteFormatImpl::SQLitePtr openSQLiteDatabaseForOutput(WriteBuffer & out, bool & write_serialized_database_to_output)
{
    if (auto * file_out = dynamic_cast<WriteBufferFromFile *>(&out))
    {
        const auto file_name = file_out->getFileName();
        struct stat statbuf{};
        if (fstat(file_out->getFD(), &statbuf) == 0 && S_ISREG(statbuf.st_mode) && !file_name.empty() && !file_name.starts_with("(fd = "))
        {
            write_serialized_database_to_output = false;
            return openSQLiteDatabase(file_name);
        }
    }

    write_serialized_database_to_output = true;
    return openSQLiteDatabase(":memory:");
}

void writeSerializedSQLiteDatabase(sqlite3 * db, WriteBuffer & out)
{
    sqlite3_int64 database_size = 0;
    unsigned char * data = sqlite3_serialize(db, "main", &database_size, 0);
    if (!data)
        throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR, "Cannot serialize SQLite database to memory");

    std::unique_ptr<unsigned char, decltype(&sqlite3_free)> serialized_database(data, sqlite3_free);
    out.write(reinterpret_cast<const char *>(serialized_database.get()), static_cast<size_t>(database_size));
}

String sqliteTypeName(const DataTypePtr & type)
{
    auto nested_type = removeLowCardinalityAndNullable(type);
    WhichDataType which(nested_type);

    if (which.isUInt64() || which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256()
        || which.isInt512() || which.isUInt512())
        return "TEXT";

    if (which.isInt() || which.isUInt())
        return "INTEGER";

    if (which.isFloat())
        return "REAL";

    return "TEXT";
}

String makeCreateTableQuery(const Block & header, const String & table_name)
{
    WriteBufferFromOwnString query;
    writeCString("CREATE TABLE ", query);
    writeString(quoteSQLiteIdentifier(table_name), query);
    writeCString(" (", query);

    for (size_t i = 0; i != header.columns(); ++i)
    {
        if (i)
            writeCString(", ", query);

        const auto & column = header.getByPosition(i);
        writeString(quoteSQLiteIdentifier(column.name), query);
        writeChar(' ', query);
        writeString(sqliteTypeName(column.type), query);

        if (!canContainNull(*column.type))
            writeCString(" NOT NULL", query);
    }

    writeChar(')', query);
    return query.str();
}

String makeInsertQuery(const Block & header, const String & table_name)
{
    WriteBufferFromOwnString query;
    writeCString("INSERT INTO ", query);
    writeString(quoteSQLiteIdentifier(table_name), query);
    writeCString(" (", query);

    for (size_t i = 0; i != header.columns(); ++i)
    {
        if (i)
            writeCString(", ", query);
        writeString(quoteSQLiteIdentifier(header.getByPosition(i).name), query);
    }

    writeCString(") VALUES (", query);
    for (size_t i = 0; i != header.columns(); ++i)
    {
        if (i)
            writeCString(", ", query);
        writeChar('?', query);
    }

    writeChar(')', query);
    return query.str();
}

class SQLiteOutputFormat final : public IOutputFormat
{
public:
    SQLiteOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & settings_)
        : IOutputFormat(header_, out_)
        , header(std::move(header_))
        , settings(settings_)
        , sqlite_db(openSQLiteDatabaseForOutput(out, write_serialized_database_to_output))
    {
        for (const auto & column : *header)
            serializations.emplace_back(column.type->getDefaultSerialization());
    }

    String getName() const override { return "SQLite"; }

    void writePrefix() override
    {
        /// Start the transaction before the DDL so that the table creation and the row inserts commit or roll back together.
        /// Otherwise `CREATE TABLE` would be autocommitted, and a later failure during inserts would leave an empty table
        /// behind in the direct local-file output path.
        ///
        /// In the direct local-file output path another connection may have the same database open. Like the sink of
        /// the `SQLite` storage engine, take the writer lock up front with `BEGIN IMMEDIATE`, where a busy database can
        /// safely be waited for: a deferred `BEGIN` would take it on the first `sqlite3_step`, and a statement that
        /// fails with SQLITE_BUSY inside an explicit transaction cannot be retried.
        executeSQLiteRetryOnBusy(sqlite_db.get(), "BEGIN IMMEDIATE");
        executeSQLite(sqlite_db.get(), makeCreateTableQuery(*header, settings.sqlite.output_table_name));
        insert_statement = prepareSQLiteStatement(sqlite_db.get(), makeInsertQuery(*header, settings.sqlite.output_table_name));
    }

    void consume(Chunk chunk) override
    {
        /// Binding and stepping a row is real work on the SQLite side - and, for the direct local-file
        /// output path, real disk I/O. Check for cancellation per row, like `MySQLOutputFormat` and
        /// `PostgreSQLOutputFormat` do, so that a `KILL QUERY` or a timeout does not have to wait for the
        /// whole chunk to be written out.
        if (isCancelled())
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");

        const auto & columns = chunk.getColumns();

        for (size_t row = 0; row != chunk.getNumRows(); ++row)
        {
            if (isCancelled())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");

            sqlite3_clear_bindings(insert_statement.get());
            sqlite3_reset(insert_statement.get());

            for (size_t column_index = 0; column_index != columns.size(); ++column_index)
            {
                int sqlite_index = static_cast<int>(column_index + 1);
                if (columns[column_index]->isNullAt(row))
                {
                    checkSQLiteStatus(sqlite_db.get(), sqlite3_bind_null(insert_statement.get(), sqlite_index), "Cannot bind NULL value");
                    continue;
                }

                bindSQLiteValue(
                    sqlite_db.get(),
                    insert_statement.get(),
                    sqlite_index,
                    *columns[column_index],
                    row,
                    header->getByPosition(column_index).type,
                    *serializations[column_index],
                    settings);
            }

            int status = sqlite3_step(insert_statement.get());
            checkSQLiteStatus(sqlite_db.get(), status, "Cannot insert row into SQLite database");
        }
    }

    void writeSuffix() override
    {
        insert_statement.reset();
        /// `COMMIT` may have to wait for readers to release their locks; a busy `COMMIT` keeps the transaction open
        /// and can be retried.
        executeSQLiteRetryOnBusy(sqlite_db.get(), "COMMIT");

        if (write_serialized_database_to_output)
            writeSerializedSQLiteDatabase(sqlite_db.get(), out);

        sqlite_db.reset();
    }

private:
    SharedHeader header;
    FormatSettings settings;
    VectorWithMemoryTracking<SerializationPtr> serializations;
    bool write_serialized_database_to_output = false;
    SQLiteFormatImpl::SQLitePtr sqlite_db;
    SQLiteStatementPtr insert_statement{nullptr, sqlite3_finalize};
};

}

void registerOutputFormatSQLite(FormatFactory & factory);
void registerOutputFormatSQLite(FormatFactory & factory)
{
    factory.registerOutputFormat(
        "SQLite",
        [](WriteBuffer & buf, const Block & sample, const FormatSettings & settings, FormatFilterInfoPtr /*format_filter_info*/)
        { return std::make_shared<SQLiteOutputFormat>(buf, std::make_shared<const Block>(sample), settings); });

    factory.markFormatHasNoAppendSupport("SQLite");
    factory.markOutputFormatNotTTYFriendly("SQLite");
    factory.setContentType("SQLite", "application/vnd.sqlite3");
}

}

#endif
