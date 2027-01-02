#include <Disks/IDisk.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadPipeline.h>

#include <algorithm>
#include <bit>
#include <filesystem>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int FILE_DOESNT_EXIST;
    extern const int CORRUPTED_DATA;
}

PackedFilesReader::PackedFilesReader(
    const DiskPtr & disk, const String & data_file_name, const ReadSettings & read_settings)
    : index(readIndex(*disk->readFile(data_file_name, read_settings.adjustBufferSize(4096))))
{
}

PackedFilesReader::PackedFilesReader(PackedFilesIO::Index index_)
    : index(std::move(index_))
{
}


/// File names from the index are used verbatim to build paths inside the part directory
/// (e.g. members written separately are copied to disk when the part is cloned), so they must not escape it.
static void assertFileNameIsRelativeAndContained(const String & file_name)
{
    if (file_name.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Empty file name in packed archive index");

    /// A NUL byte would be kept inside a single path component here, but the local disk layer
    /// passes the joined path to C APIs which truncate at the first NUL, hiding the rest of the name.
    if (file_name.contains('\0'))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "File name '{}' in packed archive index contains a NUL byte", file_name);

    const std::filesystem::path path(file_name);
    if (path.is_absolute())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Absolute file name '{}' in packed archive index", file_name);

    for (const auto & component : path)
    {
        if (component == "." || component == "..")
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "File name '{}' in packed archive index contains '{}' path component", file_name, component.string());
    }
}

PackedFilesIO::Index PackedFilesReader::readIndex(ReadBuffer & in)
{
    UInt8 version = 0;
    readBinaryLittleEndian(version, in);

    if (version > PackedFilesIO::MAX_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Unknown format ({}) of packed data", std::to_string(version));

    PackedFilesIO::Index index;
    UInt64 num_files = 0;
    readBinaryLittleEndian(num_files, in);

    /// Old s390x parts stored the entire directory in native order, with no change of version.
    /// For a non-empty directory of up to `UINT32_MAX` files the two encodings are disjoint.
    auto byte_order = std::endian::little;
    if constexpr (std::endian::native == std::endian::big)
    {
        if (num_files && std::byteswap(num_files) <= std::numeric_limits<UInt32>::max())
        {
            num_files = std::byteswap(num_files);
            byte_order = std::endian::big;
        }
    }

    for (size_t i = 0; i < num_files; ++i)
    {
        String file_name;
        PackedFilesIO::FileOffset offset{};

        readStringBinary(file_name, in);
        readBinaryEndian(offset.offset, in, byte_order);
        readBinaryEndian(offset.size, in, byte_order);
        if (version >= PackedFilesIO::VERSION_WITH_UNCOMPRESSED_SIZE)
            readBinaryEndian(offset.uncompressed_size, in, byte_order);

        assertFileNameIsRelativeAndContained(file_name);

        if (!index.emplace(file_name, offset).second)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Duplicated file: {}", file_name);
    }
    return index;
}

bool PackedFilesReader::exists(const std::string & file_name) const
{
    return index.contains(file_name);
}

size_t PackedFilesReader::getFileSize(const String & file_name) const
{
    if (auto it = index.find(file_name); it != index.end())
        return it->second.size;

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", file_name);
}

std::optional<UInt64> PackedFilesReader::getFileUncompressedSize(const String & file_name) const
{
    auto it = index.find(file_name);
    if (it == index.end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", file_name);

    /// 0 means not recorded (v0).
    if (it->second.uncompressed_size == 0)
        return {};
    return it->second.uncompressed_size;
}

PackedFilesIO::FileOffset PackedFilesReader::getFileOffsetAndSize(const String & file_name) const
{
    if (auto it = index.find(file_name); it != index.end())
        return it->second;

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", file_name);
}

Names PackedFilesReader::getFileNames() const
{
    Names res;
    for (const auto & [name, _] : index)
        res.emplace_back(name);
    return res;
}

ReadSettings PackedFilesReader::disableDirectIOAndMmap(ReadSettings settings)
{
    settings.local_fs_settings.direct_io_threshold = 0;
    if (settings.local_fs_settings.method == LocalFSReadMethod::mmap)
        settings.local_fs_settings.method = LocalFSReadMethod::pread;
    return settings;
}

static ReadSettings patchSettings(ReadSettings settings, size_t file_size)
{
    settings = PackedFilesReader::disableDirectIOAndMmap(settings);

    /// The buffers for reading a separate file are not larger than the file. Here the file on disk is the whole
    /// archive, so bound them by the size of the file inside it: nothing is read past its end anyway, see
    /// `ReadBufferFromFileView`. It matters with the filesystem cache, where the buffer may grow up to
    /// `large_buffer_size`: otherwise every stream of a data part in packed storage takes a buffer of the full
    /// size and one more for the prefetch, however small its file is.
    settings = settings.adjustBufferSize(file_size);
    settings.remote_fs_settings.large_buffer_size
        = std::min(std::max<size_t>(1, file_size), settings.remote_fs_settings.large_buffer_size);

    return settings;
}

StoredObjects PackedFilesReader::getKnownObjects(const IDisk & disk, const String & path) const
{
    /// Without random blob paths a rewrite can put other content under the same blob path.
    if (!remember_location.load(std::memory_order_acquire) || !disk.areBlobPathsRandom())
        return {};

    /// Held during the lookup: the streams of a part are opened in parallel, and they must not do one lookup each.
    std::lock_guard lock(location_mutex);
    if (!location || location->disk_name != disk.getName() || location->path != path)
        location.emplace(disk.getName(), path, disk.getStorageObjects(path));
    return location->objects;
}

std::unique_ptr<ReadBufferFromFileBase> PackedFilesReader::readFile(
    const DiskPtr & disk,
    const String & data_file_name,
    const String & file_name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint) const
{
    auto it = index.find(file_name);
    if (it == index.end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "File {} does not exist", file_name);

    const auto offset = it->second.offset;
    const auto size = it->second.size;

    /// ReadBufferFromFileView doesn't support reading with mmap and direct io methods, because
    /// they require special alignment which cannot be achieved while reading archive file.
    /// So just disable them.
    ReadPipeline pipeline;
    if (auto objects = getKnownObjects(*disk, data_file_name); !objects.empty())
        disk->prepareReadFromObjects(data_file_name, objects, patchSettings(settings, size), read_hint, pipeline);
    else
        disk->prepareRead(data_file_name, patchSettings(settings, size), read_hint, pipeline);
    /// The view sets no cache bounds: the cache aligns the reads of the file as for any file, so that it also caches the
    /// small files next to it in the archive for their reads.
    pipeline.boundEncryptionHeaderRead();
    return viewMember(pipeline.build(), file_name, offset, size);
}

std::unique_ptr<ReadBufferFromFileBase> PackedFilesReader::viewMember(
    std::unique_ptr<ReadBufferFromFileBase> archive_buffer, const String & member_name, size_t offset, size_t size)
{
    return std::make_unique<ReadBufferFromFileView>(std::move(archive_buffer), member_name, offset, offset + size);
}

}
