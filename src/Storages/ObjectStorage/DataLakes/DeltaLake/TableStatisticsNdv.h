#pragma once

#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <Columns/IColumn_fwd.h>
#include <Core/Block.h>
#include <Core/Types.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Logger.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ITableSnapshot.h>

#include <map>
#include <memory>
#include <optional>
#include <string_view>

#include "delta_kernel_ffi.hpp"

namespace DeltaLake
{

class ColumnSketches;

inline constexpr auto TABLE_STATISTICS_DOMAIN = "clickhouse.tableStatistics";

bool shouldWriteDeltaLakeTableStatisticsNdv(const DB::ContextPtr & context);

class TableStatisticsNdvWriter
{
public:
    /// Never throws: returns `nullptr` if the statistics cannot be written.
    static std::unique_ptr<TableStatisticsNdvWriter> create(
        ::SharedSnapshot * snapshot,
        ::SharedExternEngine * engine,
        const DB::Block & header,
        String data_path,
        DB::ObjectStoragePtr object_storage,
        DB::ContextPtr context);

    ~TableStatisticsNdvWriter();

    void update(const DB::Columns & columns);

    [[nodiscard]] const DB::Block & getHeader() const { return header; }

    std::optional<String> write();

    void onCommitFailed() noexcept;

    void onCommitted() noexcept;

private:
    static std::unique_ptr<TableStatisticsNdvWriter> createImpl(
        ::SharedSnapshot * snapshot,
        ::SharedExternEngine * engine,
        const DB::Block & header,
        String data_path,
        DB::ObjectStoragePtr object_storage,
        DB::ContextPtr context);

    struct Parent
    {
        bool has_rows = false;
        String statistics_file;
        std::map<String, Int32> field_ids;
    };

    TableStatisticsNdvWriter(
        size_t snapshot_version_,
        Parent parent_,
        String previous_statistics_file_,
        const DB::Block & header_,
        String data_path_,
        DB::ObjectStoragePtr object_storage_,
        DB::ContextPtr context_);

    [[nodiscard]] std::map<String, String> readParentSketches() const;
    void removeFile(std::string_view statistics_file) const noexcept;

    const size_t snapshot_version;
    const Parent parent;
    const String previous_statistics_file;
    const DB::Block header;
    const String data_path;
    const DB::ObjectStoragePtr object_storage;
    const DB::ContextPtr context;
    const LoggerPtr log;

    std::unique_ptr<ColumnSketches> sketches;
    String written_file;
};

std::optional<TableStatisticsNdv> readTableStatistics(::SharedSnapshot * snapshot, ::SharedExternEngine * engine, const LoggerPtr & log);

}

#endif
