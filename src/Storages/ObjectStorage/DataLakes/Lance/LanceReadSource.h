#pragma once

#include "config.h"

#if USE_LANCE

#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Processors/ISource.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceScanDescription.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceWrapper.h>
#include <Common/StopToken.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <atomic>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>

namespace DB::Lance
{

/// Per-read cancellation scope. Query cancellation propagates into this scope,
/// while stopping one read never cancels sibling reads in the same query.
class ReadCancellation final
{
public:
    explicit ReadCancellation(const ContextPtr & context);

    [[nodiscard]] const CancelHandlePtr & handle() const { return cancel_handle; }
    void requestCancel() noexcept;

private:
    CancelHandlePtr cancel_handle;
    std::unique_ptr<StopCallback> query_cancel_callback;
};

using ReadCancellationPtr = std::shared_ptr<ReadCancellation>;

class BatchProvider
{
public:
    virtual ~BatchProvider() = default;

    virtual std::optional<Scan::Batch> nextBatch() = 0;
    virtual void releaseBatch(UInt64 bytes) noexcept = 0;
    virtual void requestCancel() noexcept = 0;
    [[nodiscard]] virtual const ArrowSchemaPtr & schema() const = 0;
    [[nodiscard]] virtual Scan::Stats stats() const noexcept = 0;
};

class ScanCoordinator final : public std::enable_shared_from_this<ScanCoordinator>
{
public:
    enum class State : UInt8
    {
        Running,
        Ended,
        Failed,
        Cancelled,
        Closed,
    };

    class Batch
    {
    public:
        Batch(const Batch &) = delete;
        Batch & operator=(const Batch &) = delete;
        Batch(Batch && other) noexcept;
        Batch & operator=(Batch && other) noexcept;
        ~Batch();

        [[nodiscard]] ExportedBatch & recordBatch() { return record_batch; }
        [[nodiscard]] const ExportedBatch & recordBatch() const { return record_batch; }
        [[nodiscard]] UInt64 rows() const { return batch_rows; }
        [[nodiscard]] UInt64 bytes() const { return batch_bytes; }

    private:
        friend class ScanCoordinator;
        Batch(
            std::shared_ptr<ScanCoordinator> coordinator_, ExportedBatch record_batch_, UInt64 rows_, UInt64 bytes_);
        void release() noexcept;

        std::shared_ptr<ScanCoordinator> coordinator;
        ExportedBatch record_batch;
        UInt64 batch_rows = 0;
        UInt64 batch_bytes = 0;
    };

    static std::shared_ptr<ScanCoordinator>
    create(DatasetHandle dataset, ScanDescription scan_description, ReadCancellationPtr cancellation);
    static std::shared_ptr<ScanCoordinator> createWithProvider(
        std::unique_ptr<BatchProvider> provider,
        bool use_s3,
        std::optional<UInt64> row_limit = std::nullopt,
        ReadCancellationPtr cancellation = {});

    ~ScanCoordinator();

    std::optional<Batch> nextBatch();
    void cancel() noexcept;
    State state() const;
    const ArrowSchemaPtr & schema() const { return provider->schema(); }
    bool usesS3() const { return use_s3; }

private:
    ScanCoordinator(
        std::unique_ptr<BatchProvider> provider_, bool use_s3_, std::optional<UInt64> row_limit, ReadCancellationPtr cancellation_);

    UInt64 claimRows(UInt64 rows);
    void finishAtLimit() noexcept;
    void releaseBatch(UInt64 bytes) noexcept;
    void accountStatsOnce() noexcept;
    void refreshCurrentMetrics() noexcept;
    void clearCurrentMetrics() noexcept;

    ReadCancellationPtr cancellation;
    const bool use_s3;
    std::unique_ptr<BatchProvider> provider;
    const bool has_row_limit;
    std::atomic<UInt64> remaining_rows;
    mutable std::mutex state_mutex;
    State current_state = State::Running;
    std::exception_ptr first_exception;
    /// The producer finished normally. Unlike the stop at the limit or a cancellation, the rows of a batch
    /// that a consumer failed to take after that are still needed, so its failure must be propagated.
    bool reached_end_of_data = false;
    std::atomic_bool stats_accounted = false;
    std::mutex current_metrics_mutex;
    Scan::Stats reported_current_metrics;
};

/// A column of a ClickHouse header that is read from a top-level column of a `Lance` dataset: the
/// column itself or one of its subcolumns, such as `t.x` of a tuple or `a.size0` of an array.
struct ColumnInDataset
{
    String name_in_storage;
    DataTypePtr type_in_storage;
    /// Empty for the whole column.
    String subcolumn_name;

    [[nodiscard]] DataTypePtr getType() const;
};

/// Finds the column among the top-level `columns` of a dataset that `name` refers to.
std::optional<ColumnInDataset> tryResolveColumnInDataset(const String & name, const NamesAndTypesList & columns);

struct ReadVirtualValues
{
    String path;
    StorageID storage_id = StorageID::createEmpty();
    std::optional<UInt64> snapshot_version;
};

class BatchSource final : public ISource
{
public:
    BatchSource(
        const Block & output_header,
        Block physical_header_,
        std::shared_ptr<ScanCoordinator> coordinator_,
        NamesAndTypesList requested_virtual_columns_,
        ReadVirtualValues virtual_values_,
        ContextPtr context_,
        FormatSettings format_settings_);

    String getName() const override { return "LanceBatchSource"; }
    Chunk generate() override;

protected:
    void onCancel() noexcept override;

private:
    struct OutputColumn
    {
        size_t physical_position = 0;
        /// Empty for the whole column.
        String subcolumn_name;
    };

    /// The physical columns of the output header, taken from the columns of `physical_header`.
    std::vector<OutputColumn> output_columns;
    Block physical_header;
    std::shared_ptr<ScanCoordinator> coordinator;
    NamesAndTypesList requested_virtual_columns;
    ReadVirtualValues virtual_values;
    ContextPtr context;
    FormatSettings format_settings;
    bool is_finished = false;
    bool reported_active = false;
    /// The types of `physical_header` keyed by the fields of the scan schema, bound when the first batch is read.
    std::optional<UnorderedMapWithMemoryTracking<String, DataTypePtr>> requested_types;
};

class CountSource final : public ISource
{
public:
    class Provider
    {
    public:
        virtual ~Provider() = default;
        virtual std::optional<size_t> countRows() = 0;
        virtual void requestCancel() noexcept = 0;
    };

    CountSource(
        const Block & output_header_,
        DatasetHandle dataset_,
        ScanDescription scan_,
        ReadCancellationPtr cancellation_,
        NamesAndTypesList requested_virtual_columns_,
        ReadVirtualValues virtual_values_,
        ContextPtr context_,
        std::optional<FormatSettings> format_settings_);

    CountSource(
        const Block & output_header_,
        std::unique_ptr<Provider> provider_,
        size_t max_block_size_,
        NamesAndTypesList requested_virtual_columns_ = {},
        ReadVirtualValues virtual_values_ = {},
        ContextPtr context_ = nullptr,
        std::optional<FormatSettings> format_settings_ = std::nullopt);

    String getName() const override { return "LanceCountSource"; }
    Chunk generate() override;

protected:
    void onCancel() noexcept override;

private:
    std::unique_ptr<Provider> provider;
    size_t max_block_size;
    Block physical_header;
    NamesAndTypesList requested_virtual_columns;
    ReadVirtualValues virtual_values;
    ContextPtr context;
    std::optional<FormatSettings> format_settings;
    std::optional<size_t> rows_remaining;
    bool is_finished = false;
};
}

#endif
