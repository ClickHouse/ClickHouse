#include <gtest/gtest.h>

#include <Common/filesystemHelpers.h>

#include <filesystem>
#include <fstream>
#include <string>

#include <unistd.h> /// for ::getpid

namespace fs = std::filesystem;

#if !defined(OS_WINDOWS)

/// `readMountTableEntry` replaced the fixed-buffer `getmntent_r`, which refused any entry that did
/// not fit its 4096-byte buffer (musl reported ERANGE after consuming the line). The parser must
/// return such long entries, keep reaching the entries after them, decode field escapes, and skip
/// blank, comment and malformed lines.
TEST(MountTableEntry, ParsesLongEntriesDecodesEscapesAndSkipsJunk)
{
    const fs::path root = fs::canonical(fs::temp_directory_path())
        / ("mount_table_entry_" + std::to_string(::getpid()));
    fs::create_directories(root);

    const fs::path mounts_path = root / "mounts";
    {
        std::ofstream mounts(mounts_path);
        std::string long_options = "rw,lowerdir=";
        for (int i = 0; i < 80; ++i)
            long_options += "/var/lib/docker/overlay2/0123456789abcdef0123456789abcdef/diff:";
        ASSERT_GT(long_options.size(), 4096u);
        mounts << "# a comment\n"
               << "\n"
               << "overlay /data overlay " << long_options << " 0 0\n"
               << "/dev/a " << root.string() << "/data\\040disk ext4 rw 0 0\n"
               << "malformed line\n"
               << "rootfs / xfs rw 0 0\n";
    }

    FILE * opened_file = std::fopen(mounts_path.string().c_str(), "r");
    ASSERT_NE(opened_file, nullptr);
    std::unique_ptr<FILE, int (*)(FILE *)> mounts_file(opened_file, std::fclose);

    std::string device;
    std::string mount_point;
    std::string fs_type;

    /// The long entry (options over 4096 bytes) must be returned, not refused.
    ASSERT_TRUE(DB::readMountTableEntry(mounts_file.get(), device, mount_point, fs_type));
    EXPECT_EQ(device, "overlay");
    EXPECT_EQ(mount_point, "/data");
    EXPECT_EQ(fs_type, "overlay");

    /// The entry after it is still reached, with the `\040` escape decoded to a space.
    ASSERT_TRUE(DB::readMountTableEntry(mounts_file.get(), device, mount_point, fs_type));
    EXPECT_EQ(device, "/dev/a");
    EXPECT_EQ(mount_point, root.string() + "/data disk");
    EXPECT_EQ(fs_type, "ext4");

    /// The comment, blank and malformed lines are skipped; the final entry is returned.
    ASSERT_TRUE(DB::readMountTableEntry(mounts_file.get(), device, mount_point, fs_type));
    EXPECT_EQ(device, "rootfs");
    EXPECT_EQ(mount_point, "/");
    EXPECT_EQ(fs_type, "xfs");

    EXPECT_FALSE(DB::readMountTableEntry(mounts_file.get(), device, mount_point, fs_type));

    fs::remove_all(root);
}

#endif
