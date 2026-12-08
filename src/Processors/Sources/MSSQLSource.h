#pragma once

#include <Core/MSSQL/ConnectionPool.h>
#include <Processors/ISource.h>

#include <mutex>
#include <optional>


namespace DB
{

/** Reads the result of a query to Microsoft SQL Server.
  *
  * The columns of the result are matched with the columns of the header by position, if ClickHouse has written
  * the query and has listed the columns in it. For a query of the user, which is sent as it is, they are matched by name:
  * the result may have other columns, in another order, and the columns that the header does not have are skipped.
  * A value is read into a column of the ClickHouse data type that corresponds to the SQL Server data type,
  * and if the header has another type, the column is converted with the rules of `CAST`.
  * A `NULL` in a column that is not `Nullable` is replaced by the default value of its type.
  */
class MSSQLSource final : public ISource
{
public:
    enum class ColumnMatching : UInt8
    {
        ByPosition,
        ByName,
    };

    MSSQLSource(
        MSSQL::ConnectionPoolPtr pool_, const String & query_, SharedHeader header, UInt64 max_block_size_, ColumnMatching column_matching_);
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
        /// A column of the result that the header does not have has none: its values are skipped.
        DataTypePtr type;
        /// The position of the column in the header. A column of the result that the header does not have has none.
        std::optional<size_t> position;
        bool is_nullable = false;
        bool needs_conversion = false;
    };

    void start();
    void releaseConnection();

    MSSQL::ConnectionPoolPtr pool;
    const String query;
    const UInt64 max_block_size;
    const ColumnMatching column_matching;

    /// The connection is interrupted by `onCancel` from another thread.
    std::mutex connection_mutex;
    std::optional<MSSQL::ConnectionPool::Entry> connection;

    bool started = false;
    bool result_is_read = false;
    VectorWithMemoryTracking<ColumnReader> readers;
};

}
