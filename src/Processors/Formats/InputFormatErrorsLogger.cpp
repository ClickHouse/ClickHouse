#include <base/pathToString.h>
#include <Processors/Formats/InputFormatErrorsLogger.h>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Processors/Port.h>
#include <Disks/IDisk.h>
#include <Disks/IVolume.h>
#include <Interpreters/Context.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/filesystemHelpers.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Storages/StorageFile.h>


namespace DB
{
namespace Setting
{
    extern const SettingsString errors_output_format;
    extern const SettingsString input_format_record_errors_file_path;
    extern const SettingsNonZeroUInt64 max_block_size;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int DATABASE_ACCESS_DENIED;
}

namespace
{
    const String DEFAULT_OUTPUT_FORMAT = "CSV";
}

InputFormatErrorsLogger::InputFormatErrorsLogger(const ContextPtr & context) : max_block_size(context->getSettingsRef()[Setting::max_block_size])
{
    String output_format = context->getSettingsRef()[Setting::errors_output_format];
    if (!FormatFactory::instance().isOutputFormat(output_format))
        output_format = DEFAULT_OUTPUT_FORMAT;
    if (context->hasInsertionTable())
        table = context->getInsertionTable().getTableName();
    if (context->getInsertionTable().hasDatabase())
        database = context->getInsertionTable().getDatabaseName();

    String path_in_setting = context->getSettingsRef()[Setting::input_format_record_errors_file_path];

    if (context->getApplicationType() == Context::ApplicationType::SERVER)
    {
        StorageFile::checkAccessForWritingFiles(context);

        /// `WriteBufferFromFile` requires a local-filesystem destination, but
        /// `user_files_policy` may resolve `user_files_path` to a non-local disk
        /// root (e.g. `s3_plain`) whose `getPath()` is a virtual marker. Reject
        /// up front instead of failing later with an opaque I/O error.
        if (auto user_files_volume = context->getUserFilesVolume())
        {
            for (const auto & disk : user_files_volume->getDisks())
            {
                if (!isPlainLocalDisk(*disk))
                    throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED,
                                    "input_format_record_errors_file_path is not supported "
                                    "with non-plain-local `user_files_policy` disks (disk `{}` is not a plain local filesystem disk)",
                                    disk->getName());
            }
        }
        const auto user_files_path = context->getUserFilesPath();
        errors_file_path = pathToGenericString(pathFromString(user_files_path) / pathFromString(path_in_setting));

        /// A context without a user has full access, so nothing could authorize writing this file.
        if (!context->getUserID())
            throw Exception(ErrorCodes::ACCESS_DENIED,
                            "Cannot record input format errors into `{}` (input_format_record_errors_file_path): "
                            "it can be done only on behalf of a user, and this data is read without one, as by streaming "
                            "engines consuming in the background, by the sources of dictionaries and by queries replayed "
                            "by ON CLUSTER",
                            errors_file_path);
    }
    else
    {
        errors_file_path = path_in_setting;
    }

    /// Check every candidate name before probing whether it exists. `fs::exists` follows symlinks,
    /// so probing a name that resolves outside the user files directory would reveal whether the
    /// target exists. The last checked name is also the name that is actually opened.
    auto check_errors_file_path = [&]
    {
        if (context->getApplicationType() == Context::ApplicationType::SERVER && !context->isUserFilesPath(errors_file_path))
            throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED,
                            "Cannot log errors in path `{}`, because it is not inside user files path",
                            errors_file_path);
    };

    check_errors_file_path();
    /// Through `pathFromString`: the narrow `fs::path` constructor decodes through the active code
    /// page on Windows, so it would probe another name than the one `WriteBufferFromFile` opens - and
    /// truncate an existing log instead of writing next to it.
    while (fs::exists(pathFromString(errors_file_path)))
    {
        errors_file_path += "_new";
        check_errors_file_path();
    }

    write_buf = std::make_shared<WriteBufferFromFile>(errors_file_path);

    header = Block{
        {make_intrusive<DataTypeDateTime>(), "time"},
        {make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "database"},
        {make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "table"},
        {make_intrusive<DataTypeUInt32>(), "offset"},
        {make_intrusive<DataTypeString>(), "reason"},
        {make_intrusive<DataTypeString>(), "raw_data"}};
    errors_columns = header.cloneEmptyColumns();

    writer = context->getOutputFormat(output_format, *write_buf, header);
}


InputFormatErrorsLogger::~InputFormatErrorsLogger()
{
    try
    {
        if (!errors_columns[0]->empty())
            writeErrors();
        writer->finalize();
        writer->flush();
        write_buf->finalize();
    }
    catch (...)
    {
        tryLogCurrentException("InputFormatErrorsLogger");
    }
}

void InputFormatErrorsLogger::logErrorImpl(ErrorEntry entry)
{
    errors_columns[0]->insert(entry.time);
    database.empty() ? errors_columns[1]->insertDefault() : errors_columns[1]->insert(database);
    table.empty() ? errors_columns[2]->insertDefault() : errors_columns[2]->insert(table);
    errors_columns[3]->insert(entry.offset);
    errors_columns[4]->insert(entry.reason);
    errors_columns[5]->insert(entry.raw_data);

    if (errors_columns[0]->size() >= max_block_size)
        writeErrors();
}

void InputFormatErrorsLogger::writeErrors()
{
    auto block = header.cloneEmpty();
    block.setColumns(std::move(errors_columns));
    writer->write(block);
    errors_columns = header.cloneEmptyColumns();
}

void InputFormatErrorsLogger::logError(ErrorEntry entry)
{
    logErrorImpl(std::move(entry));
}

ParallelInputFormatErrorsLogger::~ParallelInputFormatErrorsLogger() = default;

void ParallelInputFormatErrorsLogger::logError(ErrorEntry entry)
{
    std::lock_guard lock(write_mutex);
    logErrorImpl(entry);
}

}
