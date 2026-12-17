#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/KeeperPathOwner.h>
#include <Common/ZooKeeper/ZooKeeper.h>

namespace DB
{

class StorageReplicatedMergeTree;

// Attach table to the existing data.
// Initialize the table by creating all the necessary nodes and do the required checks.
// Initialization is repeated if an operation fails because of a ZK request or connection loss.
class ReplicatedMergeTreeAttachThread
{
public:
    explicit ReplicatedMergeTreeAttachThread(StorageReplicatedMergeTree & storage_);

    ~ReplicatedMergeTreeAttachThread();

    void start();

    void shutdown();

    void waitFirstTry() { first_try_done.wait(false); }

    void setSkipSanityChecks(bool skip_sanity_checks_);

    /// The table that a full-syntax ATTACH was checked for, see `KeeperPathOwner.h`. What is read from the path
    /// is used only if the table at the path is still this one: it could be dropped after the check,
    /// and another table could be created at the same path.
    void setTableInKeeper(const KeeperPathObject & table_in_keeper_) { table_in_keeper = table_in_keeper_; }

    static void checkHasReplicaMetadataInZooKeeper(const zkutil::ZooKeeperPtr & zookeeper, const String & replica_path);

private:
    StorageReplicatedMergeTree & storage;
    BackgroundSchedulePoolTaskHolder task;

    std::string log_name;
    LoggerPtr log;

    std::atomic<bool> first_try_done{false};

    std::atomic<bool> shutdown_called{false};

    UInt64 retry_period;

    bool skip_sanity_checks{false};

    KeeperPathObject table_in_keeper;

    void run();
    void runImpl();
    void runImplForTableAtPath(const zkutil::ZooKeeperPtr & zookeeper);

    void finalizeInitialization();
};

}
