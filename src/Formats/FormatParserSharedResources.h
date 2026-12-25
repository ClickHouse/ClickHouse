#pragma once

#include <Common/threadPoolCallbackRunner.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

struct Settings;

struct FormatParserSharedResources;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;

class DefaultExpressionsSets;
using DefaultExpressionsSetsPtr = std::shared_ptr<DefaultExpressionsSets>;

/// When reading many files in one query, e.g. `SELECT ... FROM file('part{00..99}.parquet')`,
/// we want the file readers to share some resource limits, e.g. number of threads.
/// This struct is shared among such group of readers (IInputFormat instances).
///
/// All nontrivial parts of this struct are lazily initialized by the IInputFormat implementation,
/// because most implementations don't use most of this struct.
struct FormatParserSharedResources
{
    size_t max_parsing_threads = 0;
    const size_t max_io_threads = 0;

    std::atomic<size_t> num_streams{0};
    ThreadPoolCallbackRunnerFast parsing_runner;
    ThreadPoolCallbackRunnerFast io_runner;

    /// IInputFormat implementation may put arbitrary state here.
    std::shared_ptr<void> opaque;

    /// The sets of the column defaults that read a table (`x IN table`), shared by the `AddingDefaultsTransform`
    /// of every reader of the query, so that each set is built once per query, from one snapshot of its table,
    /// rather than once per file or stream. Replaced by the sets shared with the other reading steps of a logical read,
    /// see `SourceStepWithFilterBase::setDefaultExpressionsSets`, before the readers are created.
    DefaultExpressionsSetsPtr default_expressions_sets;

    FormatParserSharedResources(const Settings & settings, size_t num_streams_);

    /// Parsing happens in the threads that read from the formats, without a thread pool.
    /// `num_streams` is the number of formats reading at the same time, they share the memory limits.
    static FormatParserSharedResourcesPtr singleThreaded(const Settings & settings, size_t num_streams_ = 1);

    /// Parse in the threads that read from the formats, as `singleThreaded`. Call before any format initializes the runners.
    void parseInReadingThreads();

    void finishStream();

    size_t getParsingThreadsPerReader() const;
    size_t getIOThreadsPerReader() const;

    /// Initializes the runners. Readers of different formats can share one instance (the data
    /// files of an Iceberg snapshot need not all be in the same format), so whichever reader comes
    /// first initializes them, and every format must work with the runners another one set up.
    void initOnce(std::function<void()> f);

    /// Initializes `opaque`. Kept apart from `initOnce`, so that a reader of another format that
    /// came first and initialized only the runners does not leave `opaque` empty.
    void initOpaqueOnce(std::function<void()> f);

private:
    static void callOnce(std::once_flag & flag, std::exception_ptr & exception, const std::function<void()> & f);

    /// For lazily initializing the fields above.
    std::once_flag init_flag;
    std::exception_ptr init_exception;
    std::once_flag opaque_init_flag;
    std::exception_ptr opaque_init_exception;
};
}
