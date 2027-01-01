#include <gtest/gtest.h>

#include <map>
#include <string>

#include <Backups/BackupCoordinationFileInfos.h>
#include <Backups/BackupFileInfo.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

BackupFileInfo makeInfo(const String & name, UInt64 size, UInt128 checksum, UInt64 base_size = 0, UInt128 base_checksum = 0)
{
    BackupFileInfo info;
    info.file_name = name;
    info.size = size;
    info.checksum = checksum;
    info.base_size = base_size;
    info.base_checksum = base_checksum;
    return info;
}

BackupFileInfo makeReference(const String & name, const String & target)
{
    BackupFileInfo info;
    info.file_name = name;
    info.setReferenceTarget(target);
    return info;
}

BackupCoordinationFileInfos::Config dedupConfig(BackupDataFileNameGeneratorType generator)
{
    return BackupCoordinationFileInfos::Config{/* plain_backup= */ false, generator, /* data_file_name_prefix_length= */ 0};
}

/// The files of two hosts, each added out of name order. `data_file_index` is a position in the list of the files of
/// all hosts sorted by name, so the letter that starts a name is its expected position: "a" is 0, "b" is 1, and so on.
void addFileInfos(BackupCoordinationFileInfos & coordination)
{
    coordination.addFileInfos(
        {
            makeInfo("k_dup_other_base", 100, 11, /* base_size= */ 70, /* base_checksum= */ 71),
            makeInfo("h_rep_after_whole_from_base", 60, 61),
            makeReference("e_ref_before_target", "g_target"),
            makeInfo("d_whole_from_base", 50, 51, /* base_size= */ 50, /* base_checksum= */ 51),
            makeInfo("a_rep_partial_base", 100, 11, /* base_size= */ 40, /* base_checksum= */ 41),
        },
        "host1");
    coordination.addFileInfos(
        {
            makeInfo("j_same_size_other_checksum", 100, 12),
            makeReference("i_ref_after_target", "b_dup_without_base"),
            makeInfo("g_target", 80, 81),
            makeInfo("f_whole_from_base_first", 60, 61, /* base_size= */ 60, /* base_checksum= */ 61),
            makeInfo("c_empty", 0, 0),
            makeInfo("b_dup_without_base", 100, 11),
        },
        "host2");
}

/// A file shares the data file of its `representative`, which names it: by the file name or by the checksum.
/// No representative means no data file.
struct ExpectedDataFile
{
    size_t data_file_index;
    String representative;
    UInt128 representative_checksum;
    UInt64 base_size;
    UInt128 base_checksum;
};

constexpr size_t no_data_file = static_cast<size_t>(-1);

const std::map<String, ExpectedDataFile> expected_data_files = {
    {"a_rep_partial_base", {0, "a_rep_partial_base", 11, 40, 41}},
    /// A duplicate takes the base of the representative, the first file with this size and checksum.
    {"b_dup_without_base", {0, "a_rep_partial_base", 11, 40, 41}},
    {"c_empty", {no_data_file, "", 0, 0, 0}},
    {"d_whole_from_base", {no_data_file, "", 0, 50, 51}},
    {"e_ref_before_target", {6, "g_target", 81, 0, 0}},
    {"f_whole_from_base_first", {no_data_file, "", 0, 60, 61}},
    {"g_target", {6, "g_target", 81, 0, 0}},
    /// The same size and checksum as `f_whole_from_base_first`, which has no data file, so it is the representative.
    {"h_rep_after_whole_from_base", {7, "h_rep_after_whole_from_base", 61, 0, 0}},
    {"i_ref_after_target", {0, "a_rep_partial_base", 11, 40, 41}},
    /// The same size as `a_rep_partial_base` and a different checksum.
    {"j_same_size_other_checksum", {9, "j_same_size_other_checksum", 12, 0, 0}},
    {"k_dup_other_base", {0, "a_rep_partial_base", 11, 40, 41}},
};

/// The data files of `a_rep_partial_base`, `g_target`, `h_rep_after_whole_from_base` and `j_same_size_other_checksum`,
/// without the parts taken from the base backup.
constexpr size_t expected_num_entries = 4;
constexpr UInt64 expected_size_of_entries = (100 - 40) + 80 + 60 + 100;

String expectedDataFileName(BackupDataFileNameGeneratorType generator, const ExpectedDataFile & expected)
{
    if (expected.representative.empty())
        return "";
    if (generator == BackupDataFileNameGeneratorType::FirstFileName)
        return expected.representative;
    return getHexUIntLowercase(expected.representative_checksum);
}

void expectPrepared(const BackupCoordinationFileInfos & coordination, BackupDataFileNameGeneratorType generator)
{
    std::map<String, BackupFileInfo> prepared;
    for (const auto * host : {"host1", "host2"})
        for (const auto & info : coordination.getFileInfos(host))
            prepared.emplace(info.file_name, info);

    ASSERT_EQ(prepared.size(), expected_data_files.size());
    for (const auto & [file_name, expected] : expected_data_files)
    {
        SCOPED_TRACE(file_name);
        const auto & info = prepared.at(file_name);
        EXPECT_EQ(info.data_file_index, expected.data_file_index);
        EXPECT_EQ(info.data_file_name, expectedDataFileName(generator, expected));
        EXPECT_EQ(info.base_size, expected.base_size);
        EXPECT_EQ(info.base_checksum, expected.base_checksum);
    }
    EXPECT_EQ(coordination.getNumEntries(), expected_num_entries);
    EXPECT_EQ(coordination.getSizeOfEntries(), expected_size_of_entries);
}

}

/// Pins how `prepare` deduplicates the files of a non-plain backup without packs: which data file each file gets and
/// with which base. `data_file_index` is the key of `startWritingFile`, which no SQL query shows.
TEST(BackupCoordinationFileInfosPrepare, DeduplicatesByFirstFileWithSizeAndChecksum)
{
    for (const auto generator : {BackupDataFileNameGeneratorType::FirstFileName, BackupDataFileNameGeneratorType::Checksum})
    {
        SCOPED_TRACE(generator == BackupDataFileNameGeneratorType::FirstFileName ? "first_file_name" : "checksum");
        BackupCoordinationFileInfos coordination(dedupConfig(generator));
        addFileInfos(coordination);
        expectPrepared(coordination, generator);
    }
}

/// The cleanup after a failed backup reads the file infos through the same coordination, which runs `prepare` again.
/// So `prepare` that failed on the memory limit must give the same result on the next call.
TEST(BackupCoordinationFileInfosPrepare, PrepareAgainAfterMemoryLimitExceeded)
{
    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;

    BackupCoordinationFileInfos coordination(dedupConfig(BackupDataFileNameGeneratorType::FirstFileName));
    addFileInfos(coordination);

    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_thread_hard_limit = thread_tracker.getHardLimit();
    const Int64 saved_total_hard_limit = total_memory_tracker.getHardLimit();

    auto lift_limits = [&]
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
    };
    SCOPE_EXIT_SAFE(lift_limits());

    /// Make every allocation reach the trackers, with limits of one byte. `min_allocation_size_to_throw_on_memory_limit`
    /// keeps its default, so allocations of `std::` containers are counted but not refused, and the first allocation of
    /// a `*WithMemoryTracking` container fails.
    ASSERT_EQ(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow(), 0u);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    total_memory_tracker.resetCounters();
    thread_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1);
    thread_tracker.setHardLimit(1);

    bool thrown = false;
    int code = 0;
    try
    {
        coordination.getNumEntries();
    }
    catch (const Exception & e)
    {
        thrown = true;
        code = e.code();
    }

    /// Lift the limits before anything else, the assertions allocate.
    lift_limits();

    ASSERT_TRUE(thrown) << "prepare was expected to fail under the memory limit";
    EXPECT_EQ(code, ErrorCodes::MEMORY_LIMIT_EXCEEDED);

    expectPrepared(coordination, BackupDataFileNameGeneratorType::FirstFileName);
}
