#pragma once

#include <Core/Oracle/ConnectionPool.h>
#include <Core/Oracle/TypeConversion.h>
#include <Processors/ISource.h>

#include <mutex>

namespace DB
{

/// Executes a query on an Oracle server and reads its result.
class OracleSource final : public ISource, private Oracle::IRowReceiver
{
public:
    OracleSource(
        Oracle::ConnectionPool::EntryPtr connection_,
        const String & query_,
        SharedHeader sample_block,
        UInt64 max_block_size_,
        UInt64 fetch_size_);

    String getName() const override { return "Oracle"; }

protected:
    Chunk generate() override;
    void onCancel() noexcept override;

private:
    void onValue(size_t column, std::string_view value) override;
    void onNull(size_t column) override;
    void onRepeatedValue(size_t column) override;
    void onRowEnd() override;

    void start();

    /// Runs a call of the server so that it can be interrupted by `onCancel`.
    /// Returns false if the query is cancelled instead.
    template <typename Call>
    bool runCancellable(Call && call);

    Oracle::ConnectionPool::EntryPtr connection;
    const String query;
    const UInt64 max_block_size;
    const UInt64 fetch_size;

    /// How to read the values of every column, and whether it is `Nullable`.
    VectorWithMemoryTracking<Oracle::ValueReader> readers;
    VectorWithMemoryTracking<UInt8> nullable;

    /// The types of the columns that the values are read into: the types of the header without `LowCardinality`.
    /// The values are appended to full columns, and a `LowCardinality` column is made of them when a block is complete.
    VectorWithMemoryTracking<DataTypePtr> read_types;

    bool started = false;
    bool all_rows_read = false;

    /// The block that is being filled.
    MutableColumns columns;
    size_t num_rows = 0;

    /// The last row of the previous block: the server does not repeat the values that are the same as in the previous row.
    MutableColumns previous_row;

    std::mutex cancel_mutex;
    bool cancelled = false;
    bool call_in_progress = false;
};

}
