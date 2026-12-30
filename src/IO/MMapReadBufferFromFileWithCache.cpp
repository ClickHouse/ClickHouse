#include <IO/MMapReadBufferFromFileWithCache.h>
#include <IO/OpenedFile.h>
#include <IO/PlatformFileIO.h>
#include <Common/ErrnoException.h>
#include <Common/filesystemHelpers.h>
#include <base/getPageSize.h>
#include <fcntl.h>

#include <fmt/format.h>


namespace ProfileEvents
{
    extern const Event MMappedFileCacheHits;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_SEEK_THROUGH_FILE;
}


void MMapReadBufferFromFileWithCache::init()
{
    size_t length = mapped->getLength();
    size_t page_size = static_cast<size_t>(::getPageSize());
    bool has_padding = (length % page_size) > 0 && (length % page_size) <= (page_size - (PADDING_FOR_SIMD - 1));
    if (has_padding)
        setAssumePadded(mapped->getData(), length, 0);
    else
        BufferBase::set(mapped->getData(), length, 0);
    ReadBufferFromFileBase::file_size = length;
}


/// The cache can hold a mapping of another file with the same path and size, so the key has the version of the file.
static UInt128 mmapKey(const std::string & file_name, const PlatformFileVersion & version)
{
    return MMappedFileCache::hash(fmt::format("{}:{}", file_name, computeFileCacheVersionToken(version)), 0);
}

void MMapReadBufferFromFileWithCache::map(MMappedFileCache & cache, const OpenedFile & file)
{
    const std::string file_name = file.getFileName();
    PlatformFileVersion version;
    if (0 != platformFileVersionOfDescriptor(file.getFD(), version))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, file_name, "Cannot fstat file {}", file_name);
    mapped = cache.getOrSet(mmapKey(file_name, version), [&] { return std::make_shared<MMappedFile>(file); });
}

MMapReadBufferFromFileWithCache::MMapReadBufferFromFileWithCache(MMappedFileCache & cache, const OpenedFile & file)
{
    map(cache, file);
    init();
}

MMapReadBufferFromFileWithCache::MMapReadBufferFromFileWithCache(MMappedFileCache & cache, const std::string & file_name)
{
    PlatformFileVersion version;
    if (0 == platformFileVersion(file_name, version))
        mapped = cache.get(mmapKey(file_name, version));
    if (mapped)
        ProfileEvents::increment(ProfileEvents::MMappedFileCacheHits);
    else
        /// The key comes from the opened file: another file can take the path after `stat`.
        map(cache, OpenedFile(file_name, O_RDONLY | O_CLOEXEC));
    init();
}


std::string MMapReadBufferFromFileWithCache::getFileName() const
{
    return mapped->getFileName();
}

off_t MMapReadBufferFromFileWithCache::getPosition()
{
    return count();
}

off_t MMapReadBufferFromFileWithCache::seek(off_t offset, int whence)
{
    off_t new_pos = 0;
    if (whence == SEEK_SET)
        new_pos = offset;
    else if (whence == SEEK_CUR)
        new_pos = count() + offset;
    else
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "MMapReadBufferFromFileWithCache::seek expects SEEK_SET or SEEK_CUR as whence");

    setWorkingBufferFromInternal();
    if (new_pos < 0 || new_pos > off_t(working_buffer.size()))
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE,
            "Cannot seek through file {} because seek position ({}) is out of bounds [0, {}]",
            getFileName(), new_pos, working_buffer.size());

    position() = working_buffer.begin() + new_pos;
    return new_pos;
}

}
