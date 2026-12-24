#include <Storages/KDB/KDBFiles.h>

#include <Storages/KDB/KDBFile.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>
#include <IO/PlatformFileIO.h>

#include <base/pathToString.h>

#include <filesystem>

#include <fcntl.h>
#include <unistd.h>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
}

namespace KDB
{

namespace
{

/// Opening a FIFO waits for the other side unless `O_NONBLOCK` is told. Windows has neither of them in a file system.
#if defined(OS_WINDOWS)
constexpr int open_without_waiting = 0;
#else
constexpr int open_without_waiting = O_NONBLOCK;
#endif

/// A file of the local file system. It is read through its descriptor, at the places that are asked for:
/// a file that is cut while it is read ends the query with an exception, which a mapped file would not do.
class LocalFile final : public IReadableFile
{
public:
    explicit LocalFile(const String & path_) : path(path_)
    {
        fd = platformOpenFile(path, O_RDONLY | O_CLOEXEC | open_without_waiting);
        if (fd < 0)
            ErrnoException::throwFromPath(
                errno == ENOENT ? ErrorCodes::FILE_DOESNT_EXIST : ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open file {}", path);

        try
        {
            file_size = getSizeOfRegularFile(fd, path);
        }
        catch (...)
        {
            [[maybe_unused]] int res = ::close(fd);
            throw;
        }
    }

    ~LocalFile() override
    {
        [[maybe_unused]] int res = ::close(fd);
    }

    LocalFile(const LocalFile &) = delete;
    LocalFile & operator=(const LocalFile &) = delete;

    [[nodiscard]] UInt64 size() const override { return file_size; }

    void read(UInt64 offset, char * to, size_t size) override
    {
        readFileExact(fd, path, offset, to, size);
    }

    void refreshSize() override
    {
        file_size = getSizeOfRegularFile(fd, path);
    }

private:
    String path;
    int fd = -1;
    UInt64 file_size = 0;
};

class LocalFiles final : public IFiles
{
public:
    [[nodiscard]] std::unique_ptr<IReadableFile> open(const String & path) const override
    {
        return std::make_unique<LocalFile>(path);
    }

    [[nodiscard]] bool isFile(const String & path) const override
    {
        std::error_code ec;
        return fs::is_regular_file(pathFromString(path), ec);
    }

    [[nodiscard]] bool exists(const String & path) const override
    {
        return fs::exists(pathFromString(path));
    }

    [[nodiscard]] Strings listDirectories(const String & path) const override
    {
        Strings res;
        std::error_code ec;
        for (const auto & entry : fs::directory_iterator(pathFromString(path)))
        {
            if (entry.is_directory(ec))
                res.push_back(pathToString(entry.path().filename()));
        }
        return res;
    }

    [[nodiscard]] String getVersionOfFile(const String & path) const override
    {
        PlatformFileVersion version;
        if (0 != platformFileVersion(path, version) || !version.is_regular_file || !isFileCacheVersionTokenSettled(version.mtime_sec))
            return {};
        return computeFileCacheVersionToken(version);
    }

    [[nodiscard]] bool isLocal() const override { return true; }
};

class NoFiles final : public IFiles
{
public:
    [[nodiscard]] std::unique_ptr<IReadableFile> open(const String & path) const override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The file {} is in a place whose files are not looked at", path);
    }

    [[nodiscard]] bool isFile(const String &) const override { return false; }
    [[nodiscard]] bool exists(const String &) const override { return false; }
    [[nodiscard]] Strings listDirectories(const String &) const override { return {}; }
    [[nodiscard]] bool isLocal() const override { return false; }
};

}

const FilesPtr & getLocalFiles()
{
    static const FilesPtr files = std::make_shared<const LocalFiles>();
    return files;
}

const FilesPtr & getNoFiles()
{
    static const FilesPtr files = std::make_shared<const NoFiles>();
    return files;
}

bool isURL(std::string_view path)
{
    size_t pos = path.find("://");
    if (pos == std::string_view::npos || pos == 0)
        return false;
    /// A scheme is letters, digits, `+`, `-` and `.`, and its first character is a letter.
    for (size_t i = 0; i < pos; ++i)
    {
        char c = path[i];
        bool is_letter = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
        bool is_other = (c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.';
        if (!is_letter && (i == 0 || !is_other))
            return false;
    }
    return true;
}

String joinPath(const String & directory, std::string_view name)
{
    if (isURL(directory))
    {
        String res = directory;
        if (!res.ends_with('/'))
            res += '/';
        res += name;
        return res;
    }
    return pathToString(pathFromString(directory) / pathFromString(name));
}

}

}
