#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PrefixPath.h>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr const char * FILES_HEADER = "files: ";
constexpr const char * KEPT_FILES_HEADER = "kept: ";

void writeFileList(
    const char * header, const DirectoryRemoteInfo & directory, const std::unordered_map<std::string, FileRemoteInfo> & files_to_write, WriteBuffer & out)
{
    /// Sorted to make the contents deterministic.
    std::vector<std::pair<std::string_view, const FileRemoteInfo *>> files;
    files.reserve(files_to_write.size());
    for (const auto & [name, info] : files_to_write)
        files.emplace_back(name, &info);
    std::ranges::sort(files, {}, &std::pair<std::string_view, const FileRemoteInfo *>::first);

    writeString(header, out);
    writeIntText(files.size(), out);
    writeChar('\n', out);

    for (const auto & [name, info] : files)
    {
        writeEscapedString(name, out);
        writeChar('\t', out);
        writeEscapedString(getBlobKey(directory, std::string(name), *info), out);
        writeChar('\t', out);
        writeIntText(info->bytes_size, out);
        writeChar('\n', out);
    }
}

void readFileList(const char * header, const std::string & logical_path, std::vector<PrefixPathContents::File> & files, ReadBuffer & in)
{
    assertString(header, in);
    size_t files_count = 0;
    readIntText(files_count, in);
    assertChar('\n', in);

    files.reserve(files_count);
    for (size_t i = 0; i < files_count; ++i)
    {
        PrefixPathContents::File file;
        readEscapedString(file.name, in);
        assertChar('\t', in);
        readEscapedString(file.blob_key, in);
        assertChar('\t', in);
        readIntText(file.bytes_size, in);
        assertChar('\n', in);

        if (file.name.empty() || file.blob_key.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Empty file name or blob key in the file list of the directory '{}'", logical_path);

        files.push_back(std::move(file));
    }
}

}

std::string serializePrefixPath(
    const std::string & logical_path, const DirectoryRemoteInfo & directory, const std::unordered_map<std::string, FileRemoteInfo> & kept_files)
{
    if (!directory.has_explicit_file_list)
    {
        if (!kept_files.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The directory '{}' has no list of files to tell the kept files from", logical_path);
        return logical_path;
    }

    WriteBufferFromOwnString out;
    writeString(logical_path, out);
    writeChar('\n', out);
    writeFileList(FILES_HEADER, directory, directory.files, out);
    if (!kept_files.empty())
        writeFileList(KEPT_FILES_HEADER, directory, kept_files, out);

    return out.str();
}

PrefixPathContents parsePrefixPath(std::string_view contents)
{
    PrefixPathContents result;
    ReadBufferFromString in(contents);

    readStringUntilNewlineInto(result.logical_path, in);
    if (in.eof())
        return result;

    assertChar('\n', in);
    result.has_explicit_file_list = true;

    readFileList(FILES_HEADER, result.logical_path, result.files, in);
    if (!in.eof())
        readFileList(KEPT_FILES_HEADER, result.logical_path, result.kept_files, in);

    if (!in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected data after the file list of the directory '{}'", result.logical_path);

    return result;
}

}
