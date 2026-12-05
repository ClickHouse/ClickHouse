#pragma once

#include <Core/MSSQL/ConnectionPool.h>
#include <Processors/ISource.h>

#include <mutex>
#include <optional>


namespace DB
{

/** Reads the result of a query to Microsoft SQL Server.
  *
  * The columns of the result are matched with the columns of the header by position.
  * A value is read into a column of the ClickHouse data type that corresponds to the SQL Server data type,
  * and if the header has another type, the column is converted with the rules of `CAST`.
  * A `NULL` in a column that is not `Nullable` is replaced by the default value of its type.
  */
class MSSQLSource final : public ISource
{
public:
    MSSQLSource(MSSQL::ConnectionPoolPtr pool_, const String & query_, SharedHeader header, UInt64 max_block_size_);
    ~MSSQLSource() override;

    String getName() const override { return "MSSQL"; }

protected:
    Chunk generate() override;
    void onCancel() noexcept override;

private:
    struct ColumnReader
    {
        std::unique_ptr<MSSQL::ValueReader> reader;
        /// The type of the column that the values are read into: the type that corresponds to the SQL Server type.
        DataTypePtr type;
        bool is_nullable = false;
        bool needs_conversion = false;
    };

    void start();
    void releaseConnection();

    MSSQL::ConnectionPoolPtr pool;
    const String query;
    const UInt64 max_block_size;

    /// The connection is interrupted by `onCancel` from another thread.
    std::mutex connection_mutex;
    std::optional<MSSQL::ConnectionPool::Entry> connection;

    bool started = false;
    bool result_is_read = false;
    VectorWithMemoryTracking<ColumnReader> readers;
};

}
