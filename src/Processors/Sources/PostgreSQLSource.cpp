#include <Processors/Sources/PostgreSQLSource.h>
#include <Common/Exception.h>

#if USE_LIBPQXX
#include <Core/PostgreSQL/bytea.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnDecimal.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/convertFieldToType.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <Common/assert_cast.h>
#include <Common/ErrnoException.h>
#include <Common/quoteString.h>
#include <base/range.h>
#include <Common/logger_useful.h>

#include <libpq-fe.h>

#include <array>
#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int POSTGRESQL_CONNECTION_FAILURE;
    extern const int TOO_MANY_COLUMNS;
}

void PostgreSQLCancelDeleter::operator()(pg_cancel * cancel) const noexcept
{
    PQfreeCancel(cancel);
}

namespace
{

std::unique_ptr<pg_cancel, PostgreSQLCancelDeleter> makeCancelHandle(const pqxx::dbtransaction & tx)
{
    std::unique_ptr<pg_cancel, PostgreSQLCancelDeleter> handle(PQgetCancel(getLibpqConnection(tx)));
    if (!handle)
        throw Exception(ErrorCodes::POSTGRESQL_CONNECTION_FAILURE, "Cannot prepare the cancellation of the PostgreSQL query");
    return handle;
}

}

template<typename T>
PostgreSQLSource<T>::PostgreSQLSource(
    postgres::ConnectionHolderPtr connection_holder_,
    const std::string & query_str_,
    SharedHeader sample_block,
    UInt64 max_block_size_,
    const String & structure_hint_,
    PostgreSQLByteaOptions bytea_options_)
    : ISource(std::make_shared<const Block>(sample_block->cloneEmpty()))
    , max_block_size(max_block_size_)
    , structure_hint(structure_hint_)
    , bytea_options(std::move(bytea_options_))
    , connection_holder(std::move(connection_holder_))
    , query_str(query_str_)
{
    init(*sample_block);
}


template<typename T>
PostgreSQLSource<T>::PostgreSQLSource(
    std::shared_ptr<T> tx_,
    const std::string & query_str_,
    SharedHeader sample_block,
    UInt64 max_block_size_,
    bool auto_commit_)
    : ISource(std::make_shared<const Block>(sample_block->cloneEmpty()))
    , max_block_size(max_block_size_)
    , auto_commit(auto_commit_)
    , query_str(query_str_)
    , tx(std::move(tx_))
{
    init(*sample_block);
}

template<typename T>
void PostgreSQLSource<T>::init(const Block & sample_block)
{
    description.init(sample_block);

    for (const auto idx : collections::range(0, description.sample_block.columns()))
        if (description.types[idx].first == ExternalResultDescription::ValueType::vtArray)
            preparePostgreSQLArrayInfo(array_info, idx, description.sample_block.getByPosition(idx).type);

    /// pqxx::stream_from uses COPY command, will get error if ';' is present
    if (query_str.ends_with(';'))
        query_str.resize(query_str.size() - 1);
}


template<typename T>
void PostgreSQLSource<T>::prepareBytea()
{
    const auto & sample_block = description.sample_block;
    if (!bytea_options.decode
        || std::ranges::none_of(sample_block, [](const auto & column) { return canHoldBytea(column.type); }))
        return;

    const auto & describe_query = bytea_options.describe_query.empty() ? query_str : bytea_options.describe_query;
    auto columns = describeByteaColumns(*tx, describe_query);

    /// A result with a wrong number of columns is reported when the first row is read.
    columns.resize(sample_block.columns());

    NameSet names;
    VectorWithMemoryTracking<bool> decode(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
    {
        /// A column whose shape differs from the remote one, e.g. `String` over `bytea[]`, is read in its text form.
        const auto & column = sample_block.getByPosition(i);
        if (!canHoldBytea(column.type, columns[i]))
            continue;

        decode[i] = true;
        names.insert(column.name);
        if (columns[i] == ByteaKind::Array)
            preparePostgreSQLArrayInfo(array_info, i, column.type, /* decode_bytea = */ true);
    }

    if (names.empty())
        return;

    bytea_columns = std::move(decode);

    if (bytea_options.rewrite_query)
    {
        query_str = bytea_options.rewrite_query(names);
        if (query_str.ends_with(';'))
            query_str.pop_back();
        LOG_TRACE(getLogger("PostgreSQLSource"), "Query with the conditions on bytea columns adjusted: {}", query_str);
    }
}


/// Finalizes the state of the source: cancels the query still running on the connection, closes the
/// COPY stream and marks the connection broken. A null argument means there is nothing of that kind
/// to finalize. Must be called with tx_mutex released, since the calls below block.
template<typename T>
void PostgreSQLSource<T>::finalize(pg_cancel * cancel, pqxx::stream_from * stream_to_close) noexcept
{
    try
    {
        if (cancel)
        {
            std::array<char, 256> error{};
            if (!PQcancel(cancel, error.data(), static_cast<int>(error.size())))
                LOG_ERROR(getLogger("PostgreSQLSource"), "Cannot cancel the query on the PostgreSQL server: {}", error.data());
        }

        /// Closing it here keeps the exception out of the transaction's pending error, where it
        /// would hide the message.
        if (stream_to_close)
            stream_to_close->close();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    if (connection_holder)
        connection_holder->setBroken();
}

template<typename T>
void PostgreSQLSource<T>::onStart()
{
    if (stop_requested.load())
        return;

    if (!tx)
    {
        /// Construct outside tx_mutex: the transaction constructor issues BEGIN, i.e. network I/O.
        std::shared_ptr<T> new_tx;
        try
        {
            auto & conn = connection_holder->get();
            new_tx = std::make_shared<T>(conn);
        }
        catch (const pqxx::broken_connection &)
        {
            connection_holder->update();
            new_tx = std::make_shared<T>(connection_holder->get());
        }
        catch (...)
        {
            /// BEGIN failed on a connection we already took out of the pool - do not hand it back
            /// for reuse. The destructor cannot do this: there is no transaction for it to see.
            connection_holder->setBroken();
            throw;
        }

        auto cancel = makeCancelHandle(*new_tx);

        /// Our own handle on the socket, taken on the owning thread before the read starts. Refuse to
        /// start rather than run a read that could not be interrupted.
        int fd = ::dup(new_tx->conn().sock());
        if (fd < 0)
            throw ErrnoException(
                ErrorCodes::CANNOT_OPEN_FILE, "Cannot duplicate the socket of the PostgreSQL connection");

        std::lock_guard lock(tx_mutex);
        tx = std::move(new_tx);
        interrupt_fd = fd;
        cancel_handle = std::move(cancel);
    }
    else
    {
        auto cancel = makeCancelHandle(*tx);
        std::lock_guard lock(tx_mutex);
        cancel_handle = std::move(cancel);
    }

    /// A cancel during the constructor found `tx` null and could only ask us to stop. Do not open
    /// the COPY then - the destructor tears the transaction down.
    if (stop_requested.load())
        return;

    prepareBytea();

    LOG_TEST(getLogger("PostgreSQLSource"), "Stream data from database");
    stream = std::make_unique<pqxx::stream_from>(*tx, pqxx::from_query, std::string_view{query_str});

    /// No recheck for a cancel racing the line above: it may have interrupted nothing, and the
    /// destructor cancels the stream that exists by then.
}

template<typename T>
IProcessor::Status PostgreSQLSource<T>::prepare()
{
    if (!started.load())
    {
        try
        {
            onStart();
        }
        catch (const pqxx::failure &)
        {
            /// A start that onCancel() interrupted fails instead of returning. Report the cancellation.
            if (!stop_requested.load())
                throw;
        }
        started.store(true);
    }

    auto status = ISource::prepare();
    if (status == Status::Finished && !stop_requested.load() && !teardown_started.exchange(true))
    {
        /// Only a finish that was not cancelled commits here and claims the teardown. After a
        /// cancel it is left to the destructor: the cancelling thread may be taking the
        /// connection down under it.
        if (stream)
            stream->close();

        if (tx && auto_commit)
            tx->commit();

        stop_requested.store(true);
        finalized.store(true);
    }

    return status;
}

template<typename T>
Chunk PostgreSQLSource<T>::generate()
{
    LOG_TEST(getLogger("PostgreSQLSource"), "Generate a chunk from stream");

    /// Check if source was cancelled or completed
    if (stop_requested.load() || isCancelled())
        return {};

    /// Check if pqxx::stream_from is finished
    if (!stream || !(*stream))
        return {};

    MutableColumns columns = description.sample_block.cloneEmptyColumns();
    size_t num_rows = 0;

    while (!isCancelled() && !stop_requested.load())
    {
        const std::vector<std::string_view> * row{nullptr}; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `pqxx::stream_from::read_row` returns a std::vector owned by the library
        try
        {
            row = stream->read_row();
        }
        catch (const pqxx::failure &)
        {
            /// An interrupted read fails here instead of returning. Report the cancellation.
            if (stop_requested.load())
                break;
            throw;
        }

        /// row is nullptr if pqxx::stream_from is finished
        if (!row)
            break;

        if (row->size() != description.sample_block.columns())
            throw Exception(
                row->size() > description.sample_block.columns() ? ErrorCodes::TOO_MANY_COLUMNS
                                                                  : ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                "Row has {} columns instead of {}, expected structure: {}{}",
                row->size(),
                description.sample_block.columns(),
                description.sample_block.dumpStructure(),
                structure_hint.empty() ? "" : ": " + structure_hint);

        for (const auto idx : collections::range(0, row->size()))
        {
            const auto & sample = description.sample_block.getByPosition(idx);

            /// A SQL NULL is reported as a view with a null data pointer.
            if ((*row)[idx].data())
            {
                try
                {
                    std::string_view value = (*row)[idx];
                    if (!bytea_columns.empty() && bytea_columns[idx]
                        && description.types[idx].first != ExternalResultDescription::ValueType::vtArray)
                    {
                        decodeBytea(value, decoded_bytea);
                        value = decoded_bytea;
                    }

                    if (description.types[idx].second)
                    {
                        ColumnNullable & column_nullable = assert_cast<ColumnNullable &>(*columns[idx]);
                        const auto & data_type = assert_cast<const DataTypeNullable &>(*sample.type);

                        insertPostgreSQLValue(
                                column_nullable.getNestedColumn(), value,
                                description.types[idx].first, data_type.getNestedType(), array_info, idx);

                        column_nullable.getNullMapData().emplace_back(false);
                    }
                    else
                    {
                        insertPostgreSQLValue(
                                *columns[idx], value, description.types[idx].first, sample.type, array_info, idx);
                    }
                }
                catch (Exception & e)
                {
                    /// Name the destination column, so a result whose columns are in the wrong order
                    /// does not read as bad data. Keeps the error code intact.
                    e.addMessage("while reading column {} of the result into {}", idx + 1, backQuote(sample.name));
                    if (!structure_hint.empty())
                        e.addMessage(structure_hint);
                    throw;
                }
            }
            else if (description.types[idx].second)
            {
                /// The sample holds the default of a dictionary attribute, which is only for a missing key.
                columns[idx]->insertDefault();
            }
            else
            {
                insertDefaultPostgreSQLValue(*columns[idx], *sample.column);
            }

        }

        ++num_rows;
        if (num_rows == max_block_size)
            break;
    }

    return Chunk(std::move(columns), num_rows);
}


template<typename T>
void PostgreSQLSource<T>::onCancel() noexcept
{
    /// A signal, not a claim on the teardown: this runs while onStart() may still be creating `tx`
    /// and `stream`, so it cannot finish the job, and taking the claim here would leave nobody to.
    stop_requested.store(true);

    /// Outer try/catch: this function is noexcept, and locking tx_mutex may throw.
    try
    {
        /// Snapshot under the lock, then use it with the lock released: the calls below block.
        pg_cancel * cancel = nullptr;
        int fd = -1;
        {
            std::lock_guard lock(tx_mutex);
            cancel = cancel_handle.get();
            fd = interrupt_fd;
        }

        if (!cancel)
            return;

        /// The connection is ours to discard. Ask the server to cancel, then take the transport away, which wakes the
        /// read whether or not the server obliged.
        if (connection_holder)
        {
            /// A finish already under way has nothing left to wake, and its COMMIT must not be broken.
            if (teardown_started.exchange(true))
                return;

            finalize(cancel, nullptr);

            /// `shutdown` and not `close` keeps the descriptor valid for the thread still reading it.
            ::shutdown(fd, SHUT_RDWR);
            connection_holder->setBroken();
            LOG_DEBUG(getLogger("PostgreSQLSource"), "Shut the connection down to interrupt the read");
        }
        /// A connection handed in with the transaction stays in use by its owner, so it is not ours to take
        /// away. Ask the server instead, which only helps while the COPY is starting.
        else if (!started.load())
        {
            finalize(cancel, nullptr);
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

template<typename T>
PostgreSQLSource<T>::~PostgreSQLSource()
{
    /// The teardown owner for every path but a clean finish, which prepare() claims. Without
    /// cancelling the COPY the ROLLBACK issued during transaction abort waits for it. With no
    /// transaction nothing reached the connection, so it stays healthy and is left in the pool.
    /// A connection already cancelled and taken down has nothing left to cancel, and the attempt would block.
    if (!finalized.exchange(true) && tx)
        finalize((stream && !teardown_started.load()) ? cancel_handle.get() : nullptr, stream.get());

    stream.reset();
    tx.reset();

    if (interrupt_fd >= 0)
    {
        [[maybe_unused]] int err = ::close(interrupt_fd);
        chassert(!err || errno == EINTR);
    }
}

template
class PostgreSQLSource<pqxx::ReplicationTransaction>;

template
class PostgreSQLSource<pqxx::ReadTransaction>;

}

#endif
