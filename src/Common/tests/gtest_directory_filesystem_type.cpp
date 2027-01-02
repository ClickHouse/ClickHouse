#include <gtest/gtest.h>

#include <Common/filesystemHelpers.h>

#include <filesystem>
#include <fstream>
#include <string>

#include <unistd.h> /// for ::getpid

namespace fs = std::filesystem;

#if defined(OS_LINUX)

/// A mount point with a space or a backslash is escaped in the mount table (`\040`, `\134`). The child
/// mount below must be matched through its decoded path rather than skipped, or the parent's type wins.
TEST(DirectoryFilesystemType, EscapedChildMountOverDifferentlyTypedParent)
{
    const fs::path root = fs::canonical(fs::temp_directory_path())
        / ("directory_filesystem_type_" + std::to_string(::getpid()));
    fs::create_directories(root / "data disk" / "sub");
    fs::create_directories(root / "back\\slash");
    fs::create_directories(root / "plain");

    const fs::path mounts_path = root / "mounts";
    {
        std::ofstream mounts(mounts_path);
        mounts << "rootfs / xfs rw 0 0\n"
               << "/dev/a " << root.string() << "/data\\040disk ext4 rw 0 0\n"
               << "/dev/b " << root.string() << "/back\\134slash overlay rw 0 0\n";
    }

    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "data disk").string(), mounts_path.string()), "ext4");
    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "data disk" / "sub").string(), mounts_path.string()), "ext4");
    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "back\\slash").string(), mounts_path.string()), "overlay");
    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "plain").string(), mounts_path.string()), "xfs");

    fs::remove_all(root);
}

/// A covering mount whose options exceed the old 4096-byte buffer must still be parsed, so its
/// filesystem type wins the selection. Previously such an entry was refused, and an overlay or ext4
/// child mounted over an xfs root was misclassified as that xfs root.
TEST(DirectoryFilesystemType, LongCoveringMountParticipatesInSelection)
{
    const fs::path root = fs::canonical(fs::temp_directory_path())
        / ("directory_filesystem_type_long_" + std::to_string(::getpid()));
    fs::create_directories(root / "overlaydir");
    fs::create_directories(root / "ext4dir");
    fs::create_directories(root / "plain");

    const fs::path mounts_path = root / "mounts";
    {
        std::ofstream mounts(mounts_path);
        std::string long_options = "rw,lowerdir=";
        for (int i = 0; i < 80; ++i)
            long_options += "/var/lib/docker/overlay2/0123456789abcdef0123456789abcdef/diff:";
        ASSERT_GT(long_options.size(), 4096u);
        mounts << "rootfs / xfs rw 0 0\n"
               << "overlay " << root.string() << "/overlaydir overlay " << long_options << " 0 0\n"
               << "/dev/ext4 " << root.string() << "/ext4dir ext4 " << long_options << " 0 0\n";
    }

    /// Both long child mounts cover their directory and must win over the xfs root instead of being
    /// skipped, and a directory covered only by the root still falls back to the root's type.
    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "overlaydir").string(), mounts_path.string()), "overlay");
    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "ext4dir").string(), mounts_path.string()), "ext4");
    EXPECT_EQ(DB::getDirectoryFilesystemType((root / "plain").string(), mounts_path.string()), "xfs");

    fs::remove_all(root);
}

#endif
