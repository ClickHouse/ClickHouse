#pragma once

#include <Processors/ISimpleTransform.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>

#include <functional>


namespace DB
{

/// The number of rows affected by each command of a mutation stage, at the 1-based index of the command.
/// The index 0 counts the rows not affected by any command. It is not thread-safe: a part is mutated in one stream.
class AffectedRowsCounter
{
public:
    explicit AffectedRowsCounter(size_t num_commands);

    [[nodiscard]] size_t getNumCommands() const { return num_commands; }

    /// Adds the counts of one transform to the totals.
    void add(const VectorWithMemoryTracking<UInt64> & affected_rows);

    /// Returns the totals, indexed by the 1-based index of the command (see above).
    [[nodiscard]] VectorWithMemoryTracking<UInt64> get() const;

private:
    const size_t num_commands;

    VectorWithMemoryTracking<UInt64> rows_by_command_index;
};

using AffectedRowsCounterPtr = std::shared_ptr<AffectedRowsCounter>;

/// Adds the rows of each chunk to `AffectedRowsCounter` by the value of the command index column.
/// It does not change the chunks.
class CountAffectedRowsTransform : public ISimpleTransform
{
public:
    CountAffectedRowsTransform(
        const SharedHeader & header_,
        const String & command_index_column_name,
        AffectedRowsCounterPtr counter_);

    String getName() const override { return "CountAffectedRowsTransform"; }

protected:
    void transform(Chunk & chunk) override;

    void onFinish() override;

private:
    /// Counts the rows of a full index column, chosen for the type of the column.
    std::function<void(const IColumn & column, VectorWithMemoryTracking<UInt64> & rows_by_command_index)> count_rows;

    const size_t command_index_column_position;
    VectorWithMemoryTracking<UInt64> rows_by_command_index;
    AffectedRowsCounterPtr counter;
};

}
