#pragma once
#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/IJoin.h>

namespace DB
{

class HashJoinResult
{
public:
    struct JoinResultBlock
    {
        Chunk chunk;
        /// Pointer to next block to process, if any.
        /// Should be used once we got last result and is_last is true.
        ScatteredBlock * next_block = nullptr;
        bool is_last = true;
    };

    struct Properties
    {
        const JoinParameters & parameters;
        /// The header of the left block.
        const Block & left_header;
        const Block & required_right_keys;
        /// The position in a left block of the left key that has the values of each column of `required_right_keys`.
        const VectorWithMemoryTracking<size_t> & required_right_keys_sources;
        /// The column of `required_right_keys` that is the `ASOF` key. The matched rows have it already.
        std::optional<size_t> required_asof_key;
        /// The columns of a left block that the result has.
        const VectorWithMemoryTracking<bool> & is_left_column_of_result;

        size_t max_joined_block_rows = 0;
        size_t max_joined_block_bytes = 0;

        size_t avg_joined_bytes_per_row = 0;
        /// The dictionary values of `LowCardinality` right columns, not in `avg_joined_bytes_per_row`: a chunk copies at
        /// most `joined_dictionary_bytes` of them, and at most `joined_dictionary_bytes_per_row` per row.
        size_t joined_dictionary_bytes = 0;
        size_t joined_dictionary_bytes_per_row = 0;
        size_t avg_left_bytes_per_row = 0;

        bool need_filter = false;
        bool is_join_get = false;

        bool joined_block_split_single_row = false;

        bool enable_lazy_columns_replication = false;
        bool enable_lazy_columns_indexing = false;
    };

    HashJoinResult(
        LazyOutput && lazy_output_,
        MutableColumns columns_,
        IColumn::Offsets offsets_,
        IColumn::Filter filter_,
        IColumn::Offsets && matched_rows_,
        std::optional<size_t> matched_right_rows_,
        ScatteredBlock && block_,
        Properties properties_);

    JoinResultBlock next();

    void setNextBlock(ScatteredBlock && block);

    static size_t getAvgBytesPerRow(const Chunk & chunk);

    /// Right table rows matched while producing the result, see `IJoinResult::getMatchedRightRows`.
    [[nodiscard]] std::optional<size_t> getMatchedRightRows() const { return matched_right_rows; }

    ~HashJoinResult();
private:
    const LazyOutput lazy_output;
    const Properties properties;

    std::optional<ScatteredBlock> scattered_block;
    /// Next unprocessed block
    std::optional<ScatteredBlock> next_scattered_block;

    MutableColumns columns;
    IColumn::Offsets offsets;
    IColumn::Filter filter;
    IColumn::Offsets matched_rows;

    size_t next_row = 0;
    size_t next_row_ref = 0;
    size_t num_joined_rows = 0;
    size_t copied_right_keys_bytes_per_row = 0;
    std::optional<size_t> matched_right_rows;

    struct GenerateCurrentRowState
    {
        Chunk chunk;
        size_t rows_to_reserve;
        size_t row_ref_begin;
        size_t row_ref_end;
        MutableColumns columns;

        IColumn::Offsets offsets;
        IColumn::Filter filter;

        bool is_last;

        /// If non-zero, limits the number of rows outputted from the block.
        size_t state_row_limit;
        /// If non-zero, limits the number of bytes outputted from the block.
        /// Works only when state_row_limit is also non-zero.
        size_t state_bytes_limit;

        /// Rows already outputted from the block, which are skipped on next call to generateChunk.
        size_t state_row_offset = 0;
    };

    /// HashJoinResult iterates over rows from the left side.
    /// This state is used to generate blocks for a single row from the left side.
    /// When limiting the number of rows in a block, if there are many matches for a single key,
    /// the current progress is saved here to continue from this state on the next call to next().
    std::optional<GenerateCurrentRowState> current_row_state;

    static Chunk generateChunk(std::optional<GenerateCurrentRowState> & state, const LazyOutput & lazy_output, const Properties & properties);
};

}
