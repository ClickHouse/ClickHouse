#include <gtest/gtest.h>

#if defined(OS_LINUX)

#include <filesystem>
#include <fcntl.h>
#include <unistd.h>

#include <Common/ErrnoException.h>
#include <IO/MMappedFile.h>

using namespace DB;

namespace
{

/// The size of this file is not zero, but it cannot be mapped into memory.
const std::string unmappable_file = "/sys/devices/system/cpu/online";

size_t countOpenDescriptors()
{
    size_t count = 0;
    for (const auto & entry : std::filesystem::directory_iterator("/proc/self/fd"))
    {
        std::error_code ec;
        count += std::filesystem::read_symlink(entry.path(), ec) == unmappable_file;
    }
    return count;
}

}

TEST(MMappedFile, ClosesFileWhenMappingFails)
{
    EXPECT_THROW(MMappedFile(unmappable_file, 0), ErrnoException);
    EXPECT_THROW(MMappedFile(unmappable_file, 0, 1), ErrnoException);
    EXPECT_EQ(countOpenDescriptors(), 0);
}

TEST(MMappedFile, NothingToUnmapWhenMappingFails)
{
    int fd = ::open(unmappable_file.c_str(), O_RDONLY | O_CLOEXEC);
    ASSERT_NE(fd, -1);
    {
        MMappedFileDescriptor mapped;
        EXPECT_THROW(mapped.set(fd, 0, 1), ErrnoException);
        /// The destructor unmaps `getLength()` bytes.
        EXPECT_EQ(mapped.getLength(), 0);
    }
    EXPECT_EQ(::close(fd), 0);
}

#endif
