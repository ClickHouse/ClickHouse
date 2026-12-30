#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/StorageObjectStorageDefinitions.h>
#include <Storages/VirtualColumnUtils.h>
#include <TableFunctions/ITableFunction.h>

#include "config.h"


namespace DB
{

class Context;
class StorageS3Configuration;
class StorageAzureConfiguration;
class StorageHDFSConfiguration;
class StorageSFTPConfiguration;
class StorageLocalConfiguration;
struct S3StorageSettings;
struct AzureStorageSettings;
struct HDFSStorageSettings;

template <typename Definition, typename Configuration, bool is_data_lake = false>
class TableFunctionObjectStorage : public ITableFunction
{
public:
    static constexpr auto name = Definition::name;
    using Settings = typename std::conditional_t<
        is_data_lake,
        DataLakeStorageSettings,
        StorageObjectStorageSettings>;

    String getName() const override { return name; }

    String getUsedNamedCollectionName() const override { return configuration ? configuration->named_collection_name : String{}; }

    bool hasStaticStructure() const override { return configuration->structure != "auto"; }

    bool needStructureHint() const override { return configuration->structure == "auto"; }

    void setStructureHint(const ColumnsDescription & structure_hint_) override { structure_hint = structure_hint_; }

    bool supportsReadingSubsetOfColumns(const ContextPtr & context) override
    {
        return configuration->format != "auto" && FormatFactory::instance().checkIfFormatSupportsSubsetOfColumns(configuration->format, context);
    }

    NameSet getVirtualsToCheckBeforeUsingStructureHint() const override
    {
        return VirtualColumnUtils::getVirtualNamesForFileLikeStorage();
    }

    void validateUserColumnUUIDClauses(const ContextPtr & context) const override
    {
        if (configuration && configuration->structure != "auto")
            validateColumnUUIDClausesInStructure(configuration->structure, context);
    }

    std::optional<StructureForColumnUUIDReset> getStructureForColumnUUIDReset() const override
    {
        if (configuration && !configuration->structure.empty() && configuration->structure != "auto")
            return StructureForColumnUUIDReset{configuration->structure, structure_argument_index};
        return std::nullopt;
    }

    virtual void parseArgumentsImpl(ASTs & args, const ContextPtr & context)
    {
        auto configuration_to_initialize = getConfiguration(context);
        configuration_to_initialize->arguments_from_stored_definition = arguments_from_stored_definition;
        StorageObjectStorageConfiguration::initialize(*configuration_to_initialize, args, context, true, nullptr, loading_mode);
    }

    static void updateStructureAndFormatArgumentsIfNeeded(
      ASTs & args,
      const String & structure,
      const String & format,
      const ContextPtr & context)
    {
        if constexpr (is_data_lake)
        {
            Configuration configuration(createEmptySettings());
            if (configuration.format == "auto")
                configuration.format = "Parquet"; /// Default format of data lakes.

            configuration.addStructureAndFormatToArgsIfNeeded(args, structure, format, context, /*with_structure=*/true);
        }
        else
            Configuration().addStructureAndFormatToArgsIfNeeded(args, structure, format, context, /*with_structure=*/true);
    }

    void setLoadingStrictnessLevel(LoadingStrictnessLevel mode) override { loading_mode = mode; }

protected:
    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return Definition::storage_engine_name; }
    String getFunctionURI() const override { return configuration->getRawURI(); }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    ObjectStoragePtr getObjectStorage(const ContextPtr & context, bool create_readonly) const;
    StorageObjectStorageConfigurationPtr getConfiguration(ContextPtr context) const;

    void checkPathsIfSourceGrantFiltered(const ContextPtr & context, bool is_insert_query) const;

    /// Removes an argument from the positional origin mapping when it is stripped before parsing.
    void eraseParseArgument(ASTs & args, size_t index);

    static std::shared_ptr<Settings> createEmptySettings();

    mutable StorageObjectStorageConfigurationPtr configuration;
    /// Whether `checkPathsIfSourceGrantFiltered` decided for an insert, once it decided.
    mutable std::optional<bool> paths_checked_for_insert;
    mutable ObjectStoragePtr object_storage;
    mutable bool object_storage_is_readonly = false;
    ColumnsDescription structure_hint;
    std::shared_ptr<Settings> settings;
    /// Maps positions in the parser argument list to positions in the AST table function arguments.
    VectorWithMemoryTracking<size_t> parse_argument_origins;
    /// Position of the resolved structure argument in the AST table function arguments.
    std::optional<size_t> structure_argument_index;
    LoadingStrictnessLevel loading_mode = LoadingStrictnessLevel::CREATE;

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;
};

#if USE_AWS_S3
using TableFunctionS3 = TableFunctionObjectStorage<S3Definition, StorageS3Configuration>;
#endif

#if USE_AZURE_BLOB_STORAGE
using TableFunctionAzureBlob = TableFunctionObjectStorage<AzureDefinition, StorageAzureConfiguration>;
#endif

#if USE_HDFS
using TableFunctionHDFS = TableFunctionObjectStorage<HDFSDefinition, StorageHDFSConfiguration>;
#endif

#if USE_SSH
using TableFunctionSFTP = TableFunctionObjectStorage<SFTPDefinition, StorageSFTPConfiguration>;
#endif


#if USE_AVRO
#    if USE_AWS_S3
using TableFunctionIceberg = TableFunctionObjectStorage<IcebergDefinition, StorageS3IcebergConfiguration, true>;
using TableFunctionIcebergS3 = TableFunctionObjectStorage<IcebergS3Definition, StorageS3IcebergConfiguration, true>;
#    endif
#    if USE_AZURE_BLOB_STORAGE
using TableFunctionIcebergAzure = TableFunctionObjectStorage<IcebergAzureDefinition, StorageAzureIcebergConfiguration, true>;
#    endif
#    if USE_HDFS
using TableFunctionIcebergHDFS = TableFunctionObjectStorage<IcebergHDFSDefinition, StorageHDFSIcebergConfiguration, true>;
#    endif
using TableFunctionIcebergLocal = TableFunctionObjectStorage<IcebergLocalDefinition, StorageLocalIcebergConfiguration, true>;
#endif
#if USE_AVRO
#    if USE_AWS_S3
using TableFunctionPaimon = TableFunctionObjectStorage<PaimonDefinition, StorageS3PaimonConfiguration, true>;
using TableFunctionPaimonS3 = TableFunctionObjectStorage<PaimonS3Definition, StorageS3PaimonConfiguration, true>;
#    endif
#    if USE_AZURE_BLOB_STORAGE
using TableFunctionPaimonAzure = TableFunctionObjectStorage<PaimonAzureDefinition, StorageAzurePaimonConfiguration, true>;
#    endif
#    if USE_HDFS
using TableFunctionPaimonHDFS = TableFunctionObjectStorage<PaimonHDFSDefinition, StorageHDFSPaimonConfiguration, true>;
#    endif
using TableFunctionPaimonLocal = TableFunctionObjectStorage<PaimonLocalDefinition, StorageLocalPaimonConfiguration, true>;
#endif
#if USE_PARQUET && USE_DELTA_KERNEL_RS
#if USE_AWS_S3
using TableFunctionDeltaLake = TableFunctionObjectStorage<DeltaLakeDefinition, StorageS3DeltaLakeConfiguration, true>;
using TableFunctionDeltaLakeS3 = TableFunctionObjectStorage<DeltaLakeS3Definition, StorageS3DeltaLakeConfiguration, true>;
#endif
#if USE_AZURE_BLOB_STORAGE
using TableFunctionDeltaLakeAzure = TableFunctionObjectStorage<DeltaLakeAzureDefinition, StorageAzureDeltaLakeConfiguration, true>;
#endif
// New alias for local Delta Lake table function
using TableFunctionDeltaLakeLocal = TableFunctionObjectStorage<DeltaLakeLocalDefinition, StorageLocalDeltaLakeConfiguration, true>;
#endif
#if USE_AWS_S3
using TableFunctionHudi = TableFunctionObjectStorage<HudiDefinition, StorageS3HudiConfiguration, true>;
#endif
}
