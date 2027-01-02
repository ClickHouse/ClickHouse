#include <gtest/gtest.h>

#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DiskSet/RunMerge.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/Exception.h>

#include <filesystem>
#include <memory>
#include <numeric>
#include <span>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int CORRUPTED_DATA;
}

namespace
{

/// Returns the code of the exception that `f` throws, or 0 if it throws none.
template <typename F>
int errorCode(F && f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

struct TemporaryFiles
{
    TemporaryFiles()
        : disk(createDisk("temporary_data"))
        , scope(std::make_shared<TemporaryDataOnDiskScope>(
              TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("temporary", disk)))
    {
    }

    ~TemporaryFiles()
    {
        scope.reset();
        destroyDisk(disk);
    }

    void truncate(const TemporaryDataBuffer & file, size_t size) const
    {
        const auto name = std::filesystem::path(file.describeFilePath()).filename();
        std::filesystem::resize_file(std::filesystem::path(disk->getPath()) / name, size);
    }

    DiskPtr disk;
    TemporaryDataOnDiskScopePtr scope;
};

String readAll(TemporaryDataBuffer & file)
{
    String data;
    auto in = file.read();
    readStringUntilEOF(data, *in);
    return data;
}

}

TEST(TemporaryDataOnDisk, ShortFile)
{
    TemporaryFiles files;
    const String half(100000, 'x');

    TemporaryDataBuffer file(files.scope);
    writeString(half, file);
    const size_t second_half_position = file.startNewBlock();
    writeString(half, file);
    file.finishWriting();
    EXPECT_EQ(readAll(file), half + half);

    files.truncate(file, second_half_position);
    EXPECT_EQ(errorCode([&] { readAll(file); }), ErrorCodes::CORRUPTED_DATA);

    files.truncate(file, 0);
    EXPECT_EQ(errorCode([&] { readAll(file); }), ErrorCodes::CORRUPTED_DATA);

    TemporaryDataBuffer empty_file(files.scope);
    EXPECT_EQ(readAll(empty_file), "");
}

TEST(DiskSetRunMerge, ShortRunFile)
{
    using Run = DiskSetRunMerge::Run<UInt64>;
    TemporaryFiles files;

    TemporaryDataBuffer even_keys(files.scope);
    TemporaryDataBuffer odd_keys(files.scope);
    for (UInt64 key = 0; key < 1000; ++key)
        writePODBinary(key, key % 2 ? odd_keys : even_keys);
    even_keys.finishWriting();
    odd_keys.finishWriting();

    const std::vector<Run> runs{Run::inFile(even_keys, 0, 998), Run::inFile(odd_keys, 1, 999)};
    const auto merge_runs = [&]
    {
        std::vector<UInt64> merged;
        DiskSetRunMerge::merge(
            DiskSetRunMerge::makeChains<UInt64>(runs),
            /*batch_size=*/100,
            [&](std::span<const UInt64> batch)
            {
                merged.insert(merged.end(), batch.begin(), batch.end());
                return true;
            });
        return merged;
    };

    std::vector<UInt64> all_keys(1000);
    std::iota(all_keys.begin(), all_keys.end(), 0);
    EXPECT_EQ(merge_runs(), all_keys);

    files.truncate(odd_keys, 0);
    EXPECT_EQ(errorCode(merge_runs), ErrorCodes::CORRUPTED_DATA);
}
