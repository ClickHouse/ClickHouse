#pragma once

#include <IO/WriteBufferFromFile.h>
#include <Interpreters/Context_fwd.h>

#include <Core/Block.h>

#include <mutex>


namespace DB
{

class IOutputFormat;
using OutputFormatPtr = std::shared_ptr<IOutputFormat>;

class InputFormatErrorsLogger
{
public:
    struct ErrorEntry
    {
        time_t time;
        size_t offset;
        String reason;
        String raw_data;
    };

    explicit InputFormatErrorsLogger(const ContextPtr & context_);

    virtual ~InputFormatErrorsLogger();

    virtual void logError(ErrorEntry entry);
    void logErrorImpl(ErrorEntry entry);
    void writeErrors();

private:
    /// The file is created on the first error, so that parsing without errors leaves no file.
    void openErrorsFile();

    ContextPtr context;
    Block header;

    String output_format;
    String errors_file_path;
    std::shared_ptr<WriteBufferFromFile> write_buf;
    OutputFormatPtr writer;

    String database;
    String table;

    MutableColumns errors_columns;
    size_t max_block_size;
};

using InputFormatErrorsLoggerPtr = std::shared_ptr<InputFormatErrorsLogger>;

class ParallelInputFormatErrorsLogger : public InputFormatErrorsLogger
{
public:
    explicit ParallelInputFormatErrorsLogger(const ContextPtr & context) : InputFormatErrorsLogger(context) { }

    ~ParallelInputFormatErrorsLogger() override;

    void logError(ErrorEntry entry) override;

private:
    std::mutex write_mutex;
};

}
