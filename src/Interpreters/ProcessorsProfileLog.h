#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Storages/ColumnsDescription.h>
#include <Interpreters/SystemLog.h>
#include <Core/NamesAndAliases.h>
#include <Processors/IProcessor_fwd.h>

namespace DB
{

struct ProcessorsProfileLogInfo;

}


namespace DB
{

class QueryPipeline;

struct ProcessorProfileLogElement
{
    time_t event_time{};
    Decimal64 event_time_microseconds{};

    UInt64 id{};
    VectorWithMemoryTracking<UInt64> parent_ids;

    UInt64 plan_step{};
    UInt64 plan_group{};
    String plan_step_name;
    String plan_step_description;

    String initial_query_id;
    String query_id;
    String processor_name;
    String processor_uniq_id;
    String step_uniq_id;

    /// Milliseconds spend in IProcessor::work()
    UInt64 elapsed_us{};
    /// IProcessor::NeedData
    UInt64 input_wait_elapsed_us{};
    /// IProcessor::PortFull
    UInt64 output_wait_elapsed_us{};

    size_t input_rows{};
    size_t input_bytes{};
    size_t output_rows{};
    size_t output_bytes{};

    /// Set if the query failed with an exception.
    Int32 exception_code{};
    String exception;

    static std::string name() { return "ProcessorsProfileLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases() { return {}; }
    void appendToBlock(MutableColumns & columns) const;
};

class ProcessorsProfileLog : public SystemLog<ProcessorProfileLogElement>
{
public:
    using SystemLog<ProcessorProfileLogElement>::SystemLog;

    static const char * getDefaultTTL() { return "event_date + INTERVAL 30 DAY DELETE"; }
};

/// Writes the pipeline dump to the test-level log; the dump is built only if that message is written.
void logProcessorsPipeline(const ContextPtr & context, const Processors & processors);

/// Logs the profiles of every processor that `pipeline` ran (see
/// `QueryPipeline::getProcessorsProfileLogInfo`) and dumps the pipeline (see `logProcessorsPipeline`).
void logProcessorProfile(ContextPtr context, const QueryPipeline & pipeline, Int32 exception_code = 0, const String & exception = {});
void logProcessorProfile(
    ContextPtr context,
    const VectorWithMemoryTracking<ProcessorsProfileLogInfo> & profile_infos,
    Int32 exception_code = 0,
    const String & exception = {});

}
