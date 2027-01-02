#include "config.h"

#include <gtest/gtest.h>
#include <AggregateFunctions/AggregateFunctionGroupBitmapData.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/ProtocolDefines.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/StorageObjectStorageStableTaskDistributor.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Processors/Formats/IInputFormat.h>

#include <future>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int UNKNOWN_PROTOCOL;
}

namespace
{
    class TestIterator : public IObjectIterator
    {
    public:
        explicit TestIterator(const std::vector<std::string> & paths)
        {
            for (const auto & path : paths)
                objects.push_back(std::make_shared<ObjectInfo>(path));
        }
        explicit TestIterator(const std::vector<RelativePathWithMetadata> & paths)
        {
            for (const auto & path : paths)
                objects.push_back(std::make_shared<ObjectInfo>(path));
        }
        explicit TestIterator(const ObjectInfos & objects_) : objects(objects_.begin(), objects_.end()) {}
        ~TestIterator() override = default;
        ObjectInfoPtr next(size_t) override
        {
            std::lock_guard lock(mutex);
            if (objects.empty())
                return nullptr;
            auto res = objects.front();
            objects.pop_front();
            return res;
        }
        size_t estimatedKeysCount() override
        {
            std::lock_guard lock(mutex);
            return objects.size();
        }
    private:
        std::mutex mutex;
        std::list<ObjectInfoPtr> objects;
    };

    class IteratorBlockingAtEnd : public IObjectIterator
    {
    public:
        IteratorBlockingAtEnd(std::shared_ptr<IObjectIterator> iterator_, std::shared_future<void> released_)
            : iterator(std::move(iterator_)), released(std::move(released_))
        {
        }
        ObjectInfoPtr next(size_t id) override
        {
            if (auto object = iterator->next(id))
                return object;
            released.wait();
            return nullptr;
        }
        size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }
    private:
        const std::shared_ptr<IObjectIterator> iterator;
        const std::shared_future<void> released;
    };

    // Make path like '/path/file0'
    std::string makePath(size_t file_num)
    {
        const std::string common_path = "/path/file";
        return common_path + std::to_string(file_num);
    }

    std::shared_ptr<IObjectIterator> makeIterator()
    {
        std::vector<std::string> paths;
        for (size_t i = 0; i < 10; ++i)
            paths.emplace_back(makePath(i));

        return std::make_shared<TestIterator>(paths);
    }

    // Get next N objects for replica replica_id
    bool extractNForReplica(StorageObjectStorageStableTaskDistributor & distributor, std::vector<std::string> & paths, size_t replica_id, size_t n)
    {
        for (size_t i = 0; i < n; ++i)
        {
            ObjectInfoPtr object = distributor.getNextTask(replica_id);
            if (!object)
                return false;
            auto path = object->getPath();
            paths.emplace_back(path);
        }
        return true;
    }

    bool extractNForReplica(
        StorageObjectStorageStableTaskDistributor & distributor,
        std::vector<std::optional<size_t>> & read_source_indices,
        size_t replica_id,
        size_t n)
    {
        for (size_t i = 0; i < n; ++i)
        {
            ObjectInfoPtr object = distributor.getNextTask(replica_id);
            if (!object)
                return false;
            read_source_indices.emplace_back(object->relative_path_with_metadata.read_source_index);
        }
        return true;
    }

    class TestFileBucketInfo : public FileBucketInfo
    {
    public:
        explicit TestFileBucketInfo(size_t bucket_) : bucket(bucket_) {}
        void serialize(WriteBuffer &, size_t) const override {}
        void deserialize(ReadBuffer &, size_t) override {}
        [[nodiscard]] String getIdentifier() const override { return "_bucket_" + std::to_string(bucket); }
        [[nodiscard]] String getFormatName() const override { return "Test"; }
        [[nodiscard]] std::shared_ptr<FileBucketInfo> filterByMatchingRowGroups(const RowGroupIndices &) const override { return nullptr; }
    private:
        size_t bucket;
    };

    std::shared_ptr<IObjectIterator> makeIteratorWithBuckets(size_t buckets_per_file)
    {
        ObjectInfos objects;
        for (size_t i = 0; i < 10; ++i)
        {
            for (size_t bucket = 0; bucket < buckets_per_file; ++bucket)
            {
                auto object = std::make_shared<ObjectInfo>(makePath(i));
                object->file_bucket_info = std::make_shared<TestFileBucketInfo>(bucket);
                objects.push_back(object);
            }
        }
        return std::make_shared<TestIterator>(objects);
    }

    std::map<std::string, size_t> countPaths(const std::vector<std::string> & paths)
    {
        std::map<std::string, size_t> result;
        for (const auto & path : paths)
            ++result[path];
        return result;
    }

    std::map<std::string, size_t> expectedCounts(const std::vector<size_t> & file_nums, size_t count)
    {
        std::map<std::string, size_t> result;
        for (size_t file_num : file_nums)
            result[makePath(file_num)] = count;
        return result;
    }

    // Head of the list must contains all paths for files with numbers from file_nums
    bool checkHead(const std::vector<std::string> & paths, std::vector<size_t> file_nums)
    {
        if (paths.size() < file_nums.size())
            return false;

        // Order is unspecified
        std::set<std::string> response_paths;
        std::set<std::string> expected_paths;
        for (size_t i = 0; i < file_nums.size(); ++i)
        {
            response_paths.insert(paths[i]);
            expected_paths.insert(makePath(file_nums[i]));
        }

        return std::equal(response_paths.begin(), response_paths.end(), expected_paths.begin());
    }
}

/*
For specific paths '/path/file0'..'/path/file9'and nodes 'replica0'..'replicaN'
the replica priorities for the paths are the follows:
/path/file0 - 1,0,2,3
/path/file1 - 2,0,3,1
/path/file2 - 1,2,3,0
/path/file3 - 3,1,2,0
/path/file4 - 1,3,2,0
/path/file5 - 2,0,3,1
/path/file6 - 0,2,1,3
/path/file7 - 2,3,1,0
/path/file8 - 2,1,3,0
/path/file9 - 3,0,2,1
In all tests this order is checked.
*/

TEST(RendezvousHashing, SingleNode)
{
    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 10));
        ASSERT_TRUE(checkHead(paths, {6}));
    }

    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 1, 10));
        ASSERT_TRUE(checkHead(paths, {0, 2, 4}));
    }

    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 2, 10));
        ASSERT_TRUE(checkHead(paths, {1, 5, 7, 8}));
    }

    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 3, 10));
        ASSERT_TRUE(checkHead(paths, {3, 9}));
    }
}

TEST(RendezvousHashing, MultipleNodes)
{
    auto iterator = makeIterator();
    std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 1));
        ASSERT_TRUE(checkHead(paths, {6}));
    }

    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 1, 3));
        ASSERT_TRUE(checkHead(paths, {0, 2, 4}));
    }

    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 2, 4));
        ASSERT_TRUE(checkHead(paths, {1, 5, 7, 8}));
    }

    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 3, 2));
        ASSERT_TRUE(checkHead(paths, {3, 9}));
    }
}

TEST(RendezvousHashing, BucketsOfFileGoToSameReplica)
{
    const size_t buckets_per_file = 3;
    auto iterator = makeIteratorWithBuckets(buckets_per_file);
    std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    const std::vector<std::vector<size_t>> files_of_replicas = {{6}, {0, 2, 4}, {1, 5, 7, 8}, {3, 9}};
    for (size_t replica = 0; replica < files_of_replicas.size(); ++replica)
    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, replica, files_of_replicas[replica].size() * buckets_per_file));
        ASSERT_EQ(countPaths(paths), expectedCounts(files_of_replicas[replica], buckets_per_file));
    }
}

TEST(RendezvousHashing, SingleNodeReducedCluster)
{
    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica2", "replica1"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 10));
        ASSERT_TRUE(checkHead(paths, {1, 5, 6, 7, 8, 9}));
    }

    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica2", "replica1"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 1, 10));
        ASSERT_TRUE(checkHead(paths, {0, 2, 3, 4}));
    }
}

TEST(RendezvousHashing, MultipleNodesReducedCluster)
{
    auto iterator = makeIterator();
    std::vector<std::string> replicas = {"replica2", "replica1"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 6));
        ASSERT_TRUE(checkHead(paths, {1, 5, 6, 7, 8, 9}));
    }

    {
        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 1, 4));
        ASSERT_TRUE(checkHead(paths, {0, 2, 3, 4}));
    }
}

TEST(RendezvousHashing, MultipleNodesReducedClusterOneByOne)
{
    auto iterator = makeIterator();
    std::vector<std::string> replicas = {"replica2", "replica1"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    std::vector<std::string> paths0;
    std::vector<std::string> paths1;

    // replica2 has high priority for 6 of 10 files
    // replica1 has high priority for 4 of 10 files
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths1, 1, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths1, 1, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths1, 1, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths1, 1, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 1));

    ASSERT_TRUE(checkHead(paths0, {1, 5, 6, 7, 8, 9}));
    ASSERT_TRUE(checkHead(paths1, {0, 2, 3, 4}));
}

TEST(RendezvousHashing, DoesNotDeduplicateSamePathFromDifferentReadSources)
{
    const auto path = makePath(0);
    std::vector<RelativePathWithMetadata> paths;
    paths.emplace_back(path, 0);
    paths.emplace_back(path, 1);

    auto iterator = std::make_shared<TestIterator>(paths);
    std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    std::vector<std::optional<size_t>> read_source_indices;
    ASSERT_TRUE(extractNForReplica(distributor, read_source_indices, 0, 2));

    std::set<size_t> actual;
    for (const auto & read_source_index : read_source_indices)
    {
        ASSERT_TRUE(read_source_index.has_value());
        actual.insert(*read_source_index);
    }

    ASSERT_EQ(actual, (std::set<size_t>{0, 1}));
}

TEST(RendezvousHashing, WaitsForOwnerBeforeTakingItsFiles)
{
    auto iterator = makeIterator();
    std::vector<std::string> replicas = {"replica2", "replica1"};
    const auto wait_for_owner = std::chrono::milliseconds(200);
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false, wait_for_owner);

    std::vector<std::string> paths;
    ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 6));
    ASSERT_TRUE(checkHead(paths, {1, 5, 6, 7, 8, 9}));

    const auto start = std::chrono::steady_clock::now();
    std::vector<std::string> stolen_paths;
    ASSERT_TRUE(extractNForReplica(distributor, stolen_paths, 0, 4));
    ASSERT_GE(std::chrono::steady_clock::now() - start, wait_for_owner);
    ASSERT_TRUE(checkHead(stolen_paths, {0, 2, 3, 4}));
    ASSERT_EQ(distributor.getNextTask(0), nullptr);
}

TEST(RendezvousHashing, GivesQueuedFilesWhileIteratorIsBlocked)
{
    std::promise<void> release;
    auto iterator = std::make_shared<IteratorBlockingAtEnd>(makeIterator(), release.get_future().share());
    std::vector<std::string> replicas = {"replica2", "replica1"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    std::vector<std::string> paths;
    ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 6));
    ASSERT_TRUE(checkHead(paths, {1, 5, 6, 7, 8, 9}));

    auto blocked = std::async(std::launch::async, [&distributor] { return distributor.getNextTask(0); });
    const auto blocked_status = blocked.wait_for(std::chrono::milliseconds(100));

    auto queued = std::async(std::launch::async, [&distributor] { return distributor.getNextTask(1); });
    const auto queued_status = queued.wait_for(std::chrono::seconds(30));
    release.set_value();

    ASSERT_EQ(blocked_status, std::future_status::timeout);
    ASSERT_EQ(queued_status, std::future_status::ready);
    ASSERT_NE(queued.get(), nullptr);
    ASSERT_NE(blocked.get(), nullptr);
}

TEST(RendezvousHashing, DoesNotWaitForConnectedOwner)
{
    auto iterator = makeIterator();
    std::vector<std::string> replicas = {"replica2", "replica1"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false, std::chrono::hours(1));

    std::vector<std::string> paths1;
    ASSERT_TRUE(extractNForReplica(distributor, paths1, 1, 1));

    std::vector<std::string> paths0;
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 9));
    paths0.insert(paths0.end(), paths1.begin(), paths1.end());
    ASSERT_TRUE(checkHead(paths0, {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
}

TEST(RendezvousHashing, WaitsForOwnerWithHugeWait)
{
    /// The largest value of the setting, and the largest one whose conversion to nanoseconds fits but whose
    /// addition to `now()` does not.
    for (const auto wait_for_owner :
         {std::chrono::milliseconds(std::numeric_limits<Int64>::max() / 1000),
          std::chrono::milliseconds(std::numeric_limits<Int64>::max() / 1'000'000)})
    {
        auto iterator = makeIterator();
        std::vector<std::string> replicas = {"replica2", "replica1"};
        StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false, wait_for_owner);

        std::vector<std::string> paths;
        ASSERT_TRUE(extractNForReplica(distributor, paths, 0, 6));
        ASSERT_TRUE(checkHead(paths, {1, 5, 6, 7, 8, 9}));

        /// Replica 0 has no files left: it waits for replica 1 instead of taking its files.
        auto stolen = std::async(std::launch::async, [&distributor] { return distributor.getNextTask(0); });
        ASSERT_EQ(stolen.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);

        /// Replica 1 asks for a task, which ends the wait.
        ASSERT_NE(distributor.getNextTask(1), nullptr);
        ASSERT_NE(stolen.get(), nullptr);
    }
}

TEST(RendezvousHashing, TakesFilesOfReplicaWithMostRemainingBytes)
{
    std::vector<RelativePathWithMetadata> paths;
    for (size_t i = 0; i < 10; ++i)
    {
        ObjectMetadata metadata;
        metadata.size_bytes = (i == 1 || i == 5 || i == 7 || i == 8) ? 100 : 1;
        paths.emplace_back(makePath(i), metadata);
    }

    auto iterator = std::make_shared<TestIterator>(paths);
    std::vector<std::string> replicas = {"replica0", "replica1", "replica2"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    std::vector<std::string> paths1;
    ASSERT_TRUE(extractNForReplica(distributor, paths1, 1, 1));
    ASSERT_TRUE(checkHead(paths1, {0}));

    std::vector<std::string> paths2;
    ASSERT_TRUE(extractNForReplica(distributor, paths2, 2, 1));
    ASSERT_TRUE(checkHead(paths2, {1}));

    std::vector<std::string> paths0;
    ASSERT_TRUE(extractNForReplica(distributor, paths0, 0, 2));
    ASSERT_TRUE(checkHead(paths0, {6, 9}));

    std::vector<std::string> stolen_paths;
    ASSERT_TRUE(extractNForReplica(distributor, stolen_paths, 0, 3));
    ASSERT_TRUE(checkHead(stolen_paths, {5, 7, 8}));
}

namespace
{
    /// Files of 'replica0'..'replica3' (see the table above): 0 - {6}, 1 - {0, 2, 4}, 2 - {1, 5, 7, 8}, 3 - {3, 9}.
    /// After every replica has asked for one task and replica 0 has asked for two, the queued files are:
    /// 1 - {2, 4}, 2 - {5, 7, 8}, 3 - {9}.
    StorageObjectStorageStableTaskDistributor makeDistributorWithQueuedFiles(size_t bytes_of_replica1, size_t bytes_of_replica2, size_t bytes_of_replica3)
    {
        std::vector<RelativePathWithMetadata> paths;
        for (size_t i = 0; i < 10; ++i)
        {
            ObjectMetadata metadata;
            if (i == 2 || i == 4)
                metadata.size_bytes = bytes_of_replica1 / 2;
            else if (i == 5 || i == 7 || i == 8)
                metadata.size_bytes = bytes_of_replica2 / 3;
            else if (i == 9)
                metadata.size_bytes = bytes_of_replica3;
            else
                metadata.size_bytes = 1;
            paths.emplace_back(makePath(i), metadata);
        }

        auto iterator = std::make_shared<TestIterator>(paths);
        std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
        return StorageObjectStorageStableTaskDistributor(iterator, std::move(replicas), false);
    }

    void takeFirstTasks(StorageObjectStorageStableTaskDistributor & distributor)
    {
        std::vector<std::string> paths;
        EXPECT_TRUE(extractNForReplica(distributor, paths, 1, 1));
        EXPECT_TRUE(extractNForReplica(distributor, paths, 2, 1));
        EXPECT_TRUE(extractNForReplica(distributor, paths, 3, 1));
        EXPECT_TRUE(extractNForReplica(distributor, paths, 0, 1));
        EXPECT_TRUE(checkHead(paths, {0, 1, 3, 6}));
    }
}

TEST(RendezvousHashing, DoesNotTakeFilesOfConnectedReplicasWithBalancedWork)
{
    auto distributor = makeDistributorWithQueuedFiles(600, 600, 600);
    takeFirstTasks(distributor);

    /// Replica 0 has no files left, and the other replicas have the same amount of work,
    /// so replica 0 doesn't take their files, and they remain in the caches of their replicas.
    ASSERT_EQ(distributor.getNextTask(0), nullptr);

    /// The other replicas take their files in turns.
    std::vector<std::string> paths;
    ASSERT_TRUE(extractNForReplica(distributor, paths, 1, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths, 2, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths, 3, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths, 1, 1));
    ASSERT_TRUE(extractNForReplica(distributor, paths, 2, 2));
    ASSERT_TRUE(checkHead(paths, {2, 4, 5, 7, 8, 9}));

    for (size_t replica = 0; replica < 4; ++replica)
        ASSERT_EQ(distributor.getNextTask(replica), nullptr);
}

TEST(RendezvousHashing, TakesFilesOfConnectedReplicaWithMuchMoreWork)
{
    auto distributor = makeDistributorWithQueuedFiles(600, 30000, 600);
    takeFirstTasks(distributor);

    /// Replica 2 has much more work left than the others, so replica 0 takes its files.
    std::vector<std::string> stolen_paths;
    ASSERT_TRUE(extractNForReplica(distributor, stolen_paths, 0, 3));
    ASSERT_TRUE(checkHead(stolen_paths, {5, 7, 8}));
}

TEST(RendezvousHashing, DoesNotDeduplicateRepeatedArchiveEntryName)
{
    auto make_object = [](const std::string & path, std::optional<size_t> archive_entry_index)
    {
        auto object = std::make_shared<ObjectInfo>(path);
        object->archive_entry_index = archive_entry_index;
        return object;
    };

    /// Neither `archive.zip::a` nor `#1#archive.zip::a` is assigned to replica 0, so objects with the
    /// same identifier would be queued together and only one of them would be handed out.
    ObjectInfos objects{
        make_object("archive.zip::a", std::nullopt),
        make_object("archive.zip::a", 1),
        make_object("#1#archive.zip::a", std::nullopt)};

    auto iterator = std::make_shared<TestIterator>(objects);
    std::vector<std::string> replicas = {"replica0", "replica1", "replica2", "replica3"};
    StorageObjectStorageStableTaskDistributor distributor(iterator, std::move(replicas), false);

    std::set<std::pair<std::string, std::optional<size_t>>> actual;
    while (auto object = distributor.getNextTask(0))
        actual.emplace(object->getPath(), object->archive_entry_index);

    ASSERT_EQ(
        actual,
        (std::set<std::pair<std::string, std::optional<size_t>>>{
            {"archive.zip::a", std::nullopt}, {"archive.zip::a", 1}, {"#1#archive.zip::a", std::nullopt}}));
}

TEST(RelativePathWithMetadata, FileNameKeepsObjectKeyByDefault)
{
    RelativePathWithMetadata object_path("dir/part?.parquet#fragment");
    ASSERT_EQ(object_path.getFileName(), "part?.parquet#fragment");

    RelativePathWithMetadata web_path("dir/part.tsv.gz?download=1#fragment");
    web_path.derive_file_name_from_url_path = true;
    ASSERT_EQ(web_path.getFileName(), "part.tsv.gz");
}

TEST(ObjectInfo, IdentifierWithoutFileBucketInfoKeepsReadSourceIndex)
{
    ObjectInfo object_info(RelativePathWithMetadata("dir/file.parquet", 7));
    ASSERT_EQ(object_info.getIdentifier(/*include_file_bucket_info=*/ false), "7:dir/file.parquet");
}

TEST(ObjectInfo, KnownObjectSize)
{
    EXPECT_EQ(getKnownObjectSize(ObjectInfoWithFileSizeHint(RelativePathWithMetadata("a"), 42)), 42);
    EXPECT_EQ(getKnownObjectSize(ObjectInfo("a")), std::nullopt);

    ObjectMetadata listed;
    listed.size_bytes = 7;
    EXPECT_EQ(getKnownObjectSize(ObjectInfo(RelativePathWithMetadata("a", listed))), 7);

    ObjectMetadata listed_empty;
    EXPECT_EQ(getKnownObjectSize(ObjectInfo(RelativePathWithMetadata("a", listed_empty))), 0);

    /// The placeholder of a skipped metadata request.
    ObjectMetadata placeholder;
    placeholder.is_fetched = false;
    EXPECT_EQ(getKnownObjectSize(ObjectInfo(RelativePathWithMetadata("a", placeholder))), std::nullopt);

    ObjectMetadata unknown_size;
    unknown_size.size_bytes = 7;
    unknown_size.is_size_known = false;
    EXPECT_EQ(getKnownObjectSize(ObjectInfo(RelativePathWithMetadata("a", unknown_size))), std::nullopt);
}

TEST(ClusterFunctionReadTaskResponse, PreservesReadSourceIndex)
{
    ClusterFunctionReadTaskResponse response;
    response.path = "/path/file";
    response.read_source_index = 42;

    String serialized;
    WriteBufferFromString out(serialized);
    response.serialize(out, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
    out.finalize();

    ReadBufferFromString in(serialized);
    ClusterFunctionReadTaskResponse deserialized;
    deserialized.deserialize(in, Context::getGlobalContextInstance());

    auto object_info = deserialized.getObjectInfo();
    ASSERT_TRUE(object_info->relative_path_with_metadata.read_source_index.has_value());
    ASSERT_EQ(*object_info->relative_path_with_metadata.read_source_index, 42);
}

TEST(ClusterFunctionReadTaskResponse, ArchiveEntryIndexNeedsProtocolVersion)
{
    ClusterFunctionReadTaskResponse response;
    response.path = "archive.zip::a";
    response.archive_entry_index = 7;

    {
        String serialized;
        WriteBufferFromString out(serialized);
        response.serialize(out, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
        out.finalize();

        ReadBufferFromString in(serialized);
        ClusterFunctionReadTaskResponse deserialized;
        deserialized.deserialize(in, Context::getGlobalContextInstance());

        auto object_info = deserialized.getObjectInfo();
        ASSERT_EQ(object_info->archive_entry_index, std::optional<size_t>(7));
    }

    {
        String serialized;
        WriteBufferFromString out(serialized);
        std::optional<int> error_code;
        try
        {
            response.serialize(out, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_DELETION_VECTORS);
        }
        catch (const Exception & e)
        {
            error_code = e.code();
        }
        out.finalize();
        ASSERT_EQ(error_code, std::optional<int>(ErrorCodes::UNKNOWN_PROTOCOL));
    }

    response.archive_entry_index.reset();
    {
        String serialized;
        WriteBufferFromString out(serialized);
        response.serialize(out, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_DELETION_VECTORS);
        out.finalize();

        ReadBufferFromString in(serialized);
        ClusterFunctionReadTaskResponse deserialized;
        deserialized.deserialize(in, Context::getGlobalContextInstance());
        ASSERT_EQ(deserialized.getObjectInfo()->getPath(), "archive.zip::a");
        ASSERT_FALSE(deserialized.getObjectInfo()->archive_entry_index.has_value());
    }
}

TEST(ClusterFunctionReadTaskResponse, FileBucketsAreReadAsTheyArrive)
{
    tryRegisterFormats();

    std::vector<String> formats;
#if USE_PARQUET
    formats.push_back("Parquet");
#endif
#if USE_VORTEX
    formats.push_back("Vortex");
#endif

    for (const auto & format : formats)
    {
        auto buckets = FormatFactory::instance().getFileBucketInfo(format);

        ReadBufferFromString two_buckets(std::string_view("\x02\x05\x07"));
        buckets->deserialize(two_buckets, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO);
        EXPECT_EQ(buckets->getIdentifier(), "_5_7") << format;

        /// Declares 0x14f3ffffffffffff buckets, which no allocation can hold, and ends before the first one.
        ReadBufferFromString no_buckets(std::string_view("\xff\xff\xff\xff\xff\xff\xff\xf9\x14"));
        std::optional<int> error_code;
        try
        {
            buckets->deserialize(no_buckets, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO);
        }
        catch (const Exception & e)
        {
            error_code = e.code();
        }
        EXPECT_EQ(error_code, std::optional<int>(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF)) << format;
    }
}

TEST(ClusterFunctionReadTaskResponse, ExcludedRowsNeedProtocolVersion)
{
    ClusterFunctionReadTaskResponse response;
    response.path = "table/part.parquet";
    response.data_lake_metadata.excluded_rows = std::make_shared<DataLakeObjectMetadata::ExcludedRows>();
    response.data_lake_metadata.excluded_rows->add(7);

    auto serialization_error_code = [&response](size_t worker_protocol_version)
    {
        String serialized;
        WriteBufferFromString out(serialized);
        std::optional<int> error_code;
        try
        {
            response.serialize(out, worker_protocol_version);
        }
        catch (const Exception & e)
        {
            error_code = e.code();
        }
        out.finalize();
        return error_code;
    };

    {
        String serialized;
        WriteBufferFromString out(serialized);
        response.serialize(out, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_EXCLUDED_ROWS);
        out.finalize();

        ReadBufferFromString in(serialized);
        ClusterFunctionReadTaskResponse deserialized;
        deserialized.deserialize(in, Context::getGlobalContextInstance());

        auto object_info = deserialized.getObjectInfo();
        ASSERT_EQ(object_info->data_lake_metadata->excluded_rows->size(), 1);
        ASSERT_TRUE(object_info->data_lake_metadata->excluded_rows->rb_contains(7));
    }

    ASSERT_EQ(
        serialization_error_code(DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO),
        std::optional<int>(ErrorCodes::UNKNOWN_PROTOCOL));
    ASSERT_EQ(
        serialization_error_code(DBMS_CLUSTER_INITIAL_PROCESSING_PROTOCOL_VERSION),
        std::optional<int>(ErrorCodes::UNKNOWN_PROTOCOL));

    response.data_lake_metadata.excluded_rows = std::make_shared<DataLakeObjectMetadata::ExcludedRows>();
    ASSERT_EQ(serialization_error_code(DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO), std::nullopt);

    response.data_lake_metadata.excluded_rows.reset();
    ASSERT_EQ(serialization_error_code(DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKETS_INFO), std::nullopt);
}
