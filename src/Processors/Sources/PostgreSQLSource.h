#pragma once

#include "config.h"

#if USE_LIBPQXX
#include <Processors/ISource.h>
#include <Processors/Port.h>
#include <Core/ExternalResultDescription.h>
#include <Core/Names.h>
#include <Core/PostgreSQL/insertPostgreSQLValue.h>
#include <Core/PostgreSQL/ConnectionHolder.h>
#include <Core/PostgreSQL/Utils.h>

#include <functional>
#include <memory>
#include <mutex>

/// libpq's PGcancel.
struct pg_cancel;


namespace DB
{

struct PostgreSQLCancelDeleter
{
    void operator()(pg_cancel * cancel) const noexcept;
};

/// Builds a libpq cancellation handle for a transaction's connection: a
/// snapshot that `PQcancel` may be called on from another thread to interrupt a blocking statement.
std::unique_ptr<pg_cancel, PostgreSQLCancelDeleter> makeCancelHandle(const pqxx::dbtransaction & tx);

/// How to read `bytea` columns.
struct PostgreSQLByteaOptions
{
    /// Convert the values of `bytea` columns into bytes. Otherwise they are read in their text form.
    bool decode = false;

    /// The query that is described to find the `bytea` columns, with the same columns as the query to execute.
    /// If empty, it is the query to execute.
    String describe_query;

    /// Called if there are `bytea` columns, returns the query to execute instead of the original one: a constant to
    /// compare a `bytea` column with is written in another way than for a column of a text type.
    std::function<String(const NameSet & bytea_columns)> rewrite_query;
};

template <typename T = pqxx::ReadTransaction>
class PostgreSQLSource : public ISource
{

public:
    /// structure_hint_, if set, is appended to the error of a failed value conversion or of a row of the wrong
    /// width. Callers that map the result positionally use it to state the column order the result must be in.
    PostgreSQLSource(
        postgres::ConnectionHolderPtr connection_holder_,
        const String & query_str_,
        SharedHeader sample_block,
        UInt64 max_block_size_,
        const String & structure_hint_ = {},
        PostgreSQLByteaOptions bytea_options_ = {});

    String getName() const override { return "PostgreSQL"; }

    ~PostgreSQLSource() override;

protected:
    PostgreSQLSource(
        std::shared_ptr<T> tx_,
        const std::string & query_str_,
        SharedHeader sample_block,
        UInt64 max_block_size_,
        bool auto_commit_);

    Status prepare() override;

    Chunk generate() override;

    void onCancel() noexcept override;

    void onStart();

private:
    void init(const Block & sample_block);

    /// Finds the `bytea` columns of the result.
    void prepareBytea();

    void finalize(pg_cancel * cancel, pqxx::stream_from * stream_to_close) noexcept;

    const UInt64 max_block_size;
    bool auto_commit = true;
    ExternalResultDescription description;
    const String structure_hint;
    const PostgreSQLByteaOptions bytea_options;
    /// Empty if there is nothing to decode.
    VectorWithMemoryTracking<bool> bytea_columns;
    String decoded_bytea;

    std::atomic<bool> started{false};
    /// Asks the read to stop. A signal only: it never takes the teardown from whoever owes it.
    std::atomic<bool> stop_requested{false};
    /// Claimed once by whoever tears the connection down: prepare() on an uncancelled finish, else
    /// the destructor. onCancel()'s interrupt does not claim it - it cannot close the stream.
    std::atomic<bool> finalized{false};
    /// Claimed by whichever comes first, the clean finish in prepare() or the interrupt in onCancel().
    std::atomic<bool> teardown_started{false};

    /// tx, stream, cancel_handle and interrupt_fd are written only by the pipeline thread; this
    /// publishes cancel_handle and interrupt_fd to onCancel().
    std::mutex tx_mutex;
    /// Our own duplicate of the connection's socket. The client library may close its own on a failed read.
    int interrupt_fd = -1;
    /// Built by the thread that runs the read. Sending it reads only this copy, so onCancel() may.
    std::unique_ptr<pg_cancel, PostgreSQLCancelDeleter> cancel_handle;

    postgres::ConnectionHolderPtr connection_holder;

    UnorderedMapWithMemoryTracking<size_t, PostgreSQLArrayInfo> array_info;

protected:
    String query_str;
    /// tx and stream must be destroyed before connection_holder.
    std::shared_ptr<T> tx;
    std::unique_ptr<pqxx::stream_from> stream;
};


/// Passes transaction object into PostgreSQLSource and does not close transaction after read is finished.
template <typename T>
class PostgreSQLTransactionSource final : public PostgreSQLSource<T>
{
public:
    using Base = PostgreSQLSource<T>;

    PostgreSQLTransactionSource(
        std::shared_ptr<T> tx_,
        const std::string & query_str_,
        SharedHeader sample_block_,
        const UInt64 max_block_size_)
        : PostgreSQLSource<T>(tx_, query_str_, std::move(sample_block_), max_block_size_, false) {}
};

}

#endif
