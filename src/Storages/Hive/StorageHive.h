#pragma once

#include "config.h"

#if USE_HIVE

#include <Poco/URI.h>
#include <ThriftHiveMetastore.h>

#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>
#include <Storages/Hive/HiveCommon.h>
#include <Storages/Hive/HiveFile.h>

namespace DB
{

struct HiveSettings;
/**
 * This class represents table engine for external hdfs files.
 * Read method is supported for now.
 */
class StorageHive final : public IStorage, WithContext
{
public:
    friend class StorageHiveSource;

    StorageHive(
        const String & hive_metastore_url_,
        const String & hive_database_,
        const String & hive_table_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment_,
        const ASTPtr & partition_by_ast_,
        std::unique_ptr<HiveSettings> storage_settings_,
        bool use_query_settings_for_partition_values_,
        ContextPtr context_);

    String getName() const override { return "Hive"; }

    bool isExternalDatabase() const override { return true; }

    bool supportsSubcolumns() const override { return true; }
    /// Like `File` and `URL`, the requested names go straight to the Parquet/ORC reader, which cannot
    /// serve synthesised subcolumns such as `.null`/`.size0`/`.keys` as standalone inputs. The reader
    /// also binds flattened names up to case (`input_format_parquet_case_insensitive_column_matching`),
    /// so a physical `M.keys` column would shadow a rewritten `m.keys`. Only the tuple element rewrite
    /// is allowed; its guard in `FunctionToSubcolumnsPass` handles the case-insensitive collision.
    bool supportsOptimizationToSubcolumns() const override { return false; }
    bool supportsOptimizationToTupleElementSubcolumns() const override { return true; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo &,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr /*context*/, bool async_insert) override;

    bool supportsSubsetOfColumns() const;

    std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr context_) const override;
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;

protected:
    friend class ReadFromHive;

private:
    using FileFormat = IHiveFile::FileFormat;
    using FileInfo = HiveMetastoreClient::FileInfo;
    using HiveTableMetadataPtr = HiveMetastoreClient::HiveTableMetadataPtr;

    enum class PruneLevel : uint8_t
    {
        None = 0, /// Do not prune
        Partition = 1,
        File = 2,
        Split = 3,
        Max = Split,
    };

    static String pruneLevelToString(PruneLevel level)
    {
        return String(magic_enum::enum_name(level));
    }

    static ASTPtr extractKeyExpressionList(const ASTPtr & node);

    static std::vector<FileInfo> listDirectory(const String & path, const HiveTableMetadataPtr & hive_table_metadata, const HDFS::ClientPtr & hdfs_client);

    void initMinMaxIndexExpression();

    HiveFilesWithSkipSplits collectHiveFiles(
        size_t max_threads,
        const ActionsDAG * filter_actions_dag,
        const HiveTableMetadataPtr & hive_table_metadata,
        const HDFS::ClientPtr & hdfs_client,
        const ContextPtr & context_,
        PruneLevel prune_level = PruneLevel::Max) const;

    HiveFilesWithSkipSplits collectHiveFilesFromPartition(
        const Apache::Hadoop::Hive::Partition & partition,
        const ActionsDAG * filter_actions_dag,
        const HiveTableMetadataPtr & hive_table_metadata,
        const HDFS::ClientPtr & hdfs_client,
        const ContextPtr & context_,
        PruneLevel prune_level = PruneLevel::Max) const;

    HiveFileWithSkipSplits getHiveFileIfNeeded(
        const FileInfo & file_info,
        const FieldVector & fields,
        const ActionsDAG * filter_actions_dag,
        const HiveTableMetadataPtr & hive_table_metadata,
        const ContextPtr & context_,
        PruneLevel prune_level = PruneLevel::Max) const;

    void lazyInitialize();

    std::optional<UInt64>
    totalRowsImpl(const Settings & settings, const ActionsDAG * filter_actions_dag, ContextPtr context_, PruneLevel prune_level) const;

    String hive_metastore_url;

    /// Hive database and table
    String hive_database;
    String hive_table;

    mutable std::mutex init_mutex;
    bool has_initialized = false;

    /// Hive table meta
    std::vector<Apache::Hadoop::Hive::FieldSchema> table_schema;
    Names text_input_field_names; /// Defines schema of hive file, only used when text input format is TEXT

    String hdfs_namenode_url;

    String format_name;
    String compression_method;

    const ASTPtr partition_by_ast;
    NamesAndTypesList partition_name_types;
    Names partition_names;
    DataTypes partition_types;
    ExpressionActionsPtr partition_key_expr;
    ExpressionActionsPtr partition_minmax_idx_expr;

    NamesAndTypesList hivefile_name_types;
    ExpressionActionsPtr hivefile_minmax_idx_expr;

    std::shared_ptr<HiveSettings> storage_settings;

    /// Queries to a persistent table must not read different values from one partition because of their settings.
    const bool use_query_settings_for_partition_values;

    LoggerPtr log = getLogger("StorageHive");
};

}

#endif
