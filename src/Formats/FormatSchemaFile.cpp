#include <Formats/FormatSchemaFile.h>

namespace DB
{

std::optional<FormatSchemaFile> FormatSchemaFile::stat(const String & path)
{
    std::error_code error;
    std::filesystem::directory_entry entry(path, error);
    if (error || !entry.is_regular_file(error))
        return {};

    auto modification_time = entry.last_write_time(error);
    if (error)
        return {};
    auto size = entry.file_size(error);
    if (error)
        return {};
    return FormatSchemaFile{.path = path, .modification_time = modification_time, .size = size};
}

}
