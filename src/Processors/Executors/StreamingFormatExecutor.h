#pragma once

#include <Processors/Formats/IInputFormat.h>
#include <Processors/ISimpleTransform.h>
#include <IO/EmptyReadBuffer.h>

#include <optional>

namespace DB
{

using SimpleTransformPtr = std::shared_ptr<ISimpleTransform>;

bool isMemoryAllocationError(const Exception & e);

/// Receives format and allows to execute
/// it multiple times for streaming processing of data.
class StreamingFormatExecutor
{
public:
    /// Callback is called, when exception is thrown in `execute` method.
    /// It provides currently accumulated columns to make a rollback, for example,
    /// and exception to rethrow it or add context to it.
    /// Should return number of new rows, which are added in callback
    /// to result columns in comparison to previous call of `execute`.
    using ErrorCallback = std::function<size_t(const MutableColumns &, const ColumnCheckpoints &, Exception &)>;

    /// Optional predicate polled once per chunk inside `execute`. When it returns true the
    /// execution is aborted with QUERY_WAS_CANCELLED (rethrown past `on_error`, not treated as a
    /// per-input parse error). Lets manually-driven callers honor query cancellation, which the
    /// pipeline executor would otherwise provide.
    using CancelCallback = std::function<bool()>;

    /// A format that does not support `resetParser` is created anew for each input.
    using FormatCreator = std::function<InputFormatPtr()>;
    using TransformCreator = std::function<SimpleTransformPtr(IInputFormat &)>;

    StreamingFormatExecutor(
        const Block & header_,
        FormatCreator create_format_,
        ErrorCallback on_error_ = [](const MutableColumns &, const ColumnCheckpoints &, Exception & e) -> size_t { throw std::move(e); },
        size_t total_bytes_ = 0,
        size_t total_chunks_ = 0,
        TransformCreator create_adding_defaults_transform_ = {},
        CancelCallback is_cancelled_ = {});

    /// Reads one input from the provided read buffer. Returns numbers of new read rows.
    size_t execute(ReadBuffer & buffer, size_t num_bytes = 0);

    /// Inserts into result columns already preprocessed chunk.
    size_t insertChunk(Chunk chunk, size_t num_bytes = 0);

    /// Releases currently accumulated columns.
    MutableColumns getResultColumns();

    /// The size in bytes of the chunks inserted by the last call of `execute`, as they were parsed, before they were
    /// appended to the accumulated columns.
    [[nodiscard]] size_t getLastExecuteBytes() const { return last_execute_bytes; }

    /// Removes from the accumulated columns the rows added by the last call of `execute`.
    void rollbackLastExecute();

    /// Sets query parameters for input format if applicable.
    void setQueryParameters(const NameToNameMap & parameters);

    /// Number of rows that the format skipped because of `input_format_allow_errors_num` /
    /// `input_format_allow_errors_ratio` during the last successful `execute` call.
    size_t getLastNumSkippedRowsWithErrors() const { return last_num_skipped_rows_with_errors; }

private:
    size_t execute(size_t num_bytes);
    void createFormat();
    void resetParser();
    void preallocateResultColumns(size_t num_bytes, const Chunk & chunk);

    const Block header;
    const FormatCreator create_format;
    const ErrorCallback on_error;
    const TransformCreator create_adding_defaults_transform;
    const CancelCallback is_cancelled;

    InputFormatPtr format;
    SimpleTransformPtr adding_defaults_transform;
    std::optional<InputPort> port;

    MutableColumns result_columns;
    ColumnCheckpoints checkpoints;

    size_t total_bytes;
    size_t total_chunks;
    bool try_preallocate = true;
    size_t last_execute_bytes = 0;
    size_t last_num_skipped_rows_with_errors = 0;
};

}
