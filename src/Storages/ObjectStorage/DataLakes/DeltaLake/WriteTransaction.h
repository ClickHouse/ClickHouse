#pragma once
#include "config.h"

#if USE_DELTA_KERNEL_RS
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelPointerWrapper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableStatisticsNdv.h>
#include <unordered_set>
#include "delta_kernel_ffi.hpp"

namespace DeltaLake
{

class WriteTransaction
{
public:
    WriteTransaction(
        DeltaLake::KernelHelperPtr kernel_helper_,
        DB::NamesAndTypesList table_schema_,
        std::unordered_set<String> table_timestamp_ntz_paths_);

    [[nodiscard]] const std::string & getDataPath() const;

    /// Create a transaction for the target table using the schema passed at construction; see the
    /// implementation for how partitioned vs unpartitioned tables derive the write context.
    void create(const DB::Names & partition_columns);

    /// Create a brand-new Delta table by writing the initial commit. Throws if `_delta_log` already has commits.
    void createTable();

    struct CommitFile
    {
        std::string file_name;
        size_t size_bytes;
        size_t size_rows;
        DB::Map paritition_values;
    };

    /// Commit written files to DeltaLake. `object_storage` holds the table; it is read only after a
    /// commit error, to tell whether the commit took effect.
    void commit(const std::vector<CommitFile> & files, const DB::IObjectStorage & object_storage);

    /// True after a failed kernel commit call when it cannot be told whether the log entry exists,
    /// so the files it listed must not be deleted.
    [[nodiscard]] bool isCommitOutcomeUnknown() const { return commit_outcome_unknown; }

    void createStatisticsWriter(const DB::Block & header, DB::ObjectStoragePtr object_storage, DB::ContextPtr context);
    [[nodiscard]] TableStatisticsNdvWriter * getStatisticsWriter() const { return statistics_writer.get(); }

    /// Validate if schema is consistent with the write schema of the transaction.
    void validateSchema(const DB::Block & header) const;

    /// The Delta table's write schema (authoritative types and nullability, one entry per
    /// column). Nullable Delta columns are wrapped in `DataTypeNullable`.
    [[nodiscard]] const DB::NamesAndTypesList & getWriteSchema() const;

    [[nodiscard]] const std::unordered_set<String> & getTimestampNtzPaths() const;

private:
    using KernelSnapshot = DeltaLake::KernelPointerWrapper<::SharedSnapshot, ::free_snapshot>;
    using KernelTransaction = DeltaLake::KernelPointerWrapper<::ExclusiveUpdateTableTransaction, ::free_update_table_txn>;
    using KernelExternEngine = DeltaLake::KernelPointerWrapper<::SharedExternEngine, ::free_engine>;
    using KernelWriteContext = DeltaLake::KernelPointerWrapper<::SharedWriteContext, ::free_write_context>;
    using KernelEngineData = DeltaLake::KernelPointerWrapper<::ExclusiveEngineData, ::free_engine_data>;

    const DeltaLake::KernelHelperPtr kernel_helper;
    /// Table logical schema, provided at construction. Used to create the table and, for partitioned
    /// tables, as the write schema (the kernel exposes no partitioned write context via FFI).
    const DB::NamesAndTypesList table_schema;
    const std::unordered_set<String> table_timestamp_ntz_paths;
    const LoggerPtr log;
    std::string path_prefix;

    KernelExternEngine engine;
    /// The credentials fingerprint of `kernel_helper` when `engine` was built.
    DB::UInt128 engine_credentials_fingerprint{};
    KernelSnapshot snapshot;
    KernelTransaction transaction;
    KernelWriteContext unpartitioned_write_context;
    DB::NamesAndTypesList write_schema;
    std::unordered_set<String> write_timestamp_ntz_paths;
    std::unique_ptr<TableStatisticsNdvWriter> statistics_writer;
    /// The version that the commit creates.
    UInt64 commit_version = 0;
    bool commit_outcome_unknown = false;

    void assertTransactionCreated() const;
    void commitImpl(
        const std::vector<CommitFile> & files,
        const std::optional<String> & statistics_configuration,
        const DB::IObjectStorage & object_storage);

    /// Writes a checkpoint when `version` is a multiple of the table's `delta.checkpointInterval`. Never throws.
    void writeCheckpointIfDue(::ExclusiveCommittedTransaction * committed, UInt64 version) const;
};

using WriteTransactionPtr = std::shared_ptr<WriteTransaction>;

}

#endif
