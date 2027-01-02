#pragma once

#include <Core/Block.h>
#include <Core/DistributedExecutionFormats.h>
#include <IO/Progress.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Processors/QueryPlan/WorkerPayload.h>

#include <cstddef>
#include <memory>


namespace DB
{

struct Settings;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;
struct ITemporaryFileLookup;
using TemporaryFileLookupPtr = std::shared_ptr<ITemporaryFileLookup>;
using BlockMarshallingCallback = std::function<Block(const Block & block)>;
struct IParameterLookup;
using ParameterLookupPtr = std::shared_ptr<IParameterLookup>;
struct IExchangeLookup;
using ExchangeLookupPtr = std::shared_ptr<IExchangeLookup>;
class IQuerySnapshotParticipant;
using QuerySnapshotParticipantPtr = std::shared_ptr<IQuerySnapshotParticipant>;
class IQueryConditionCacheSink;
using QueryConditionCacheSinkPtr = std::shared_ptr<IQueryConditionCacheSink>;

class CommonBufferLookup;
using CommonBufferLookupPtr = std::shared_ptr<CommonBufferLookup>;

[[noreturn]] void throwMissingDistributedPlanTaskLookup();

/// A lookup that only the pipeline of a task of a distributed query plan has. The steps that use it can also
/// be in a query plan from a client, so using a missing lookup throws instead of dereferencing null.
template <typename Lookup>
class CheckedLookupPtr
{
public:
    CheckedLookupPtr() = default;
    template <typename T>
    CheckedLookupPtr(std::shared_ptr<T> ptr_) : ptr(std::move(ptr_)) {} /// NOLINT(google-explicit-constructor)

    explicit operator bool() const { return ptr != nullptr; }

    Lookup * operator->() const
    {
        if (!ptr)
            throwMissingDistributedPlanTaskLookup();
        return ptr.get();
    }

private:
    std::shared_ptr<Lookup> ptr;
};

struct BuildQueryPipelineSettings
{
    explicit BuildQueryPipelineSettings(ContextPtr from);

    bool enable_multiple_filters_transforms_for_and_chain;
    bool allow_preliminary_distinct_abandoning;
    bool optimize_uniq_exact_radix_partitioning;
    /// Set by `EXPLAIN ESTIMATE`: the reading steps also calculate the estimates that only it shows, such as the bytes to read.
    bool collect_read_estimates = false;

    ExpressionActionsSettings actions_settings;
    QueryStatusPtr process_list_element;
    TemporaryDataOnDiskScopePtr temp_data_on_disk;
    ProgressCallback progress_callback;
    TemporaryFileLookupPtr temporary_file_lookup;
    BlockMarshallingCallback block_marshalling_callback;
    QuerySnapshotParticipantPtr query_snapshot_participant;
    CheckedLookupPtr<IParameterLookup> parameter_lookup;
    CheckedLookupPtr<IExchangeLookup> exchange_lookup;
    /// The formats of the data a distributed plan task exchanges, those of the version its initiator sent; the newest outside a task.
    DistributedExecutionFormatsVersion distributed_execution_formats = DistributedExecutionFormatsVersion{};
    /// The data that the tasks of this stage share on this worker (`IWorkerPayloadBuilder`). Null outside a distributed task.
    WorkerPayloadsPtr worker_payloads;
    QueryConditionCacheSinkPtr query_condition_cache_sink; /// Set on stateless workers (a delta).
    /// The buffers that one step of the plan fills and another step of the plan reads.
    CommonBufferLookupPtr common_buffer_lookup;

    size_t max_threads;
    size_t aggregation_memory_efficient_merge_threads;
    size_t min_outstreams_per_resize_after_split;
    size_t max_streams_for_union_step;
    double max_streams_for_union_step_to_max_threads_ratio;
    size_t max_block_size;

    const ExpressionActionsSettings & getActionsSettings() const { return actions_settings; }

    /// Whether a memory scheduler can ask the processors of the query to spill: the query runs under a workload
    /// memory reservation, and it has temporary storage.
    [[nodiscard]] bool isSchedulerSpillingEnabled() const;
};

}
