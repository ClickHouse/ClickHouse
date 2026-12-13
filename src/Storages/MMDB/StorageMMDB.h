#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Storages/IStorage.h>
#include <Storages/MMDB/MMDBGeneration.h>
#include <Storages/MMDB/MMDBSettings.h>
#include <Common/MultiVersion.h>

namespace DB
{
class StorageMMDB final : public IStorage, public WithContext
{
public:
    StorageMMDB(
        const StorageID & table_id,
        std::unique_ptr<MMDBSource> source_,
        std::unique_ptr<MMDBSettings> settings_,
        const ColumnsDescription & columns,
        const ConstraintsDescription & constraints,
        const String & comment,
        const ASTPtr & primary_key,
        ContextPtr context_);
    ~StorageMMDB() override;

    String getName() const override { return "MMDB"; }
    bool supportsSubcolumns() const override { return true; }
    bool supportsTruncate() const override { return false; }

    void startup() override;
    void shutdown(bool is_drop) override;
    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata, ContextPtr) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr query_context,
        QueryProcessingStage::Enum,
        size_t max_block_size,
        size_t num_streams) override;

private:
    void refresh();

    std::unique_ptr<MMDBSource> source;
    std::unique_ptr<MMDBSettings> settings;
    MultiVersion<MMDBGeneration> generation;
    UInt64 refresh_interval_ms;
    BackgroundSchedulePoolTaskHolder refresh_task;
    LoggerPtr log;
};
}
