#include <Access/ContextAccess.h>
#include <Access/Common/AccessFlags.h>
#include <Interpreters/Context.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <IO/Archives/ArchiveUtils.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/StorageFileCluster.h>
#include <Storages/IStorage.h>
#include <Storages/StorageFile.h>
#include <Storages/extractTableFunctionFromSelectQuery.h>
#include <Storages/VirtualColumnUtils.h>
#include <TableFunctions/TableFunctionFileCluster.h>

#include <memory>
#include <Storages/HivePartitioningUtils.h>
#include <Core/Settings.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool use_hive_partitioning;
    extern const SettingsString rename_files_after_processing;
}

StorageFileCluster::StorageFileCluster(
    const ContextPtr & context,
    const String & cluster_name_,
    const String & filename_,
    const String & format_name_,
    const String & compression_method,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_)
    : IStorageCluster(cluster_name_, table_id_, getLogger("StorageFileCluster (" + table_id_.getFullTableName() + ")"))
    , filename(filename_)
    , format_name(format_name_)
{
    StorageInMemoryMetadata storage_metadata;

    /// Parsed as the workers parse it, so a task names an archive exactly when they read one.
    auto file_source = StorageFile::FileSource::parse(filename_, context);
    paths = std::move(file_source.paths);
    archive_info = std::move(file_source.archive_info);

    if (columns_.empty())
    {
        ColumnsDescription columns;
        if (format_name == "auto")
            std::tie(columns, format_name) = StorageFile::getTableStructureAndFormatFromFile(paths, compression_method, std::nullopt, context, archive_info);
        else
            columns = StorageFile::getTableStructureFromFile(format_name, paths, compression_method, std::nullopt, context, archive_info);

        storage_metadata.setColumns(columns);
    }
    else
    {
        if (format_name == "auto")
            format_name = StorageFile::getTableStructureAndFormatFromFile(
                paths, compression_method, std::nullopt, context, archive_info, /*structure_is_required=*/false).second;
        storage_metadata.setColumns(columns_);
    }

    auto & storage_columns = storage_metadata.columns;

    /// Not grabbing the file_columns because it is not necessary to do it here.
    std::tie(hive_partition_columns_to_read_from_file_path, std::ignore) = HivePartitioningUtils::setupHivePartitioningForFileURLLikeStorage(
        storage_columns,
        paths.empty() ? "" : paths.front(),
        columns_.empty(),
        std::nullopt,
        context);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setVirtuals(VirtualColumnUtils::getVirtualsForFileLikeStorage(storage_metadata.columns, context));
    setInMemoryMetadata(storage_metadata);
}

namespace
{

/// The workers rename the files they read, so the user who asks for it must be allowed to write here,
/// on the node it authenticated to: without a cluster secret a secondary query is authorized as the
/// cluster's configured user, not as the user who issued this query.
void checkWriteAccessIfFilesAreRenamed(const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::rename_files_after_processing].value.empty())
        StorageFile::checkAccessForWritingFiles(context);
}

}

void StorageFileCluster::updateBeforeRead(const ContextPtr & context)
{
    checkWriteAccessIfFilesAreRenamed(context);
}

void StorageFileCluster::updateQueryToSendIfNeeded(
    DB::ASTPtr & query,
    const StorageSnapshotPtr & storage_snapshot,
    const DB::ContextPtr & context,
    const String & target_cluster_name,
    bool add_structure_and_format)
{
    auto * table_function = extractTableFunctionFromSelectQuery(query);
    if (!table_function)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected SELECT query from table function fileCluster, got '{}'", query->formatForErrorMessage());

    if (add_structure_and_format)
        TableFunctionFileCluster::updateStructureAndFormatArgumentsIfNeeded(
            table_function,
            getStructureToSend(storage_snapshot->metadata->getColumns(), context->getInsertionTableColumnsDescription().get()),
            format_name,
            context
        );

    /// `fileCluster` has no plain counterpart that `parallel_replicas_for_cluster_engines` could convert, so
    /// the function is always already the `*Cluster` variant and carries a cluster name the user wrote.
    /// Replace it with the cluster whose nodes will actually run the query - the two differ when the
    /// destination drives the fan-out (`INSERT INTO <Distributed table> SELECT`), and those nodes reject a
    /// name their own `remote_servers` does not define even though they take their share of the work from
    /// the initiator rather than dispatching by it.
    const auto * expression_list = table_function->arguments->as<ASTExpressionList>();
    if (!expression_list || expression_list->children.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected SELECT query from table function fileCluster, got '{}'", query->formatForErrorMessage());
    if (!target_cluster_name.empty())
        table_function->mutableChild(table_function->arguments).children.front() = make_intrusive<ASTLiteral>(target_cluster_name);

    /// A node must read the archive syntax as the initiator does or refuse the query: the nodes check a value of
    /// the `SETTINGS` clause against their constraints, while they clamp the settings packet quietly.
    if (!splitToArchivePathAndPathInArchive(filename).first.empty())
    {
        auto & select = IAST::mutateInPlace(query).as<ASTSelectQuery &>();
        ASTPtr settings_ast = select.settings();
        if (!settings_ast)
        {
            auto new_settings_ast = make_intrusive<ASTSetQuery>();
            new_settings_ast->is_standalone = false;
            settings_ast = std::move(new_settings_ast);
        }
        auto & settings = IAST::mutateInPlace(settings_ast).as<ASTSetQuery &>();
        /// Any other value or reset of it in the same clause would give the node another value.
        std::erase(settings.default_settings, "allow_archive_path_syntax");
        std::erase_if(settings.changes, [](const SettingChange & change) { return change.name == "allow_archive_path_syntax"; });
        settings.changes.emplace_back("allow_archive_path_syntax", Field(archive_info.has_value()));
        select.setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings_ast));
    }
}

RemoteQueryExecutor::Extension StorageFileCluster::getTaskIteratorExtension(
    const ActionsDAG::Node * predicate, const ActionsDAG * /* filter */, const ContextPtr & context, ClusterPtr, StorageMetadataPtr metadata) const
{
    /// A distributed `INSERT ... SELECT` hands the workers their tasks from here without going
    /// through `IStorageCluster::read`, so this is the one place every path shares.
    checkWriteAccessIfFilesAreRenamed(context);
    checkWriteAccessIfErrorsAreRecorded(context);

    /// A task is a whole archive: the worker reads the entries of it that match the path.
    auto iterator = std::make_shared<StorageFileSource::FilesIterator>(
        paths,
        archive_info,
        predicate,
        metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader).getNamesAndTypesList(),
        hive_partition_columns_to_read_from_file_path,
        context,
        /* distributed_processing = */ false,
        archive_info && archive_info->isSingleFileRead() ? archive_info->path_in_archive : String{});
    auto next_callback = [iter = std::move(iterator)](size_t, const std::atomic_bool &) mutable -> ClusterFunctionReadTaskResponsePtr
    {
        auto file = iter->next();
        if (file.empty())
            return std::make_shared<ClusterFunctionReadTaskResponse>();
        return std::make_shared<ClusterFunctionReadTaskResponse>(std::move(file));
    };
    auto callback = std::make_shared<TaskIterator>(std::move(next_callback));
    return RemoteQueryExecutor::Extension{.task_iterator = std::move(callback)};
}

}
