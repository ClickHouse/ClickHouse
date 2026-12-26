#pragma once

#include <Core/InsertProfileEventsSource.h>
#include <IO/Progress.h>
#include <Processors/Transforms/ExceptionKeepingTransform.h>
#include <Access/EnabledQuota.h>

#include <optional>


namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class ThreadStatus;

/// Proxy class which counts number of written block, rows, bytes
class CountingTransform final : public ExceptionKeepingTransform
{
public:
    explicit CountingTransform(
        SharedHeader header,
        std::optional<InsertSource> source_,
        std::shared_ptr<const EnabledQuota> quota_ = nullptr,
        UInt64 normalized_query_hash_ = 0)
        : ExceptionKeepingTransform(header, header)
        , source(source_)
        , quota(std::move(quota_))
        , normalized_query_hash(normalized_query_hash_) {}

    String getName() const override { return "CountingTransform"; }

    void setProgressCallback(const ProgressCallback & callback)
    {
        progress_callback = callback;
    }

    void setProcessListElement(QueryStatusPtr elem)
    {
        process_elem = elem;
    }

    /// The quota of the context is accounted by the caller (see `Context::setQuotaAccountedByCaller`), so there
    /// is no `quota` to charge: what is written is added to the counters of the query for the caller instead.
    void setQuotaAccountedByCaller(bool value)
    {
        quota_accounted_by_caller = value;
    }

    void onConsume(Chunk chunk) override;
    GenerateResult onGenerate() override
    {
        GenerateResult res;
        res.chunk = std::move(cur_chunk);
        return res;
    }

protected:
    ProgressCallback progress_callback;
    QueryStatusPtr process_elem;
    std::optional<InsertSource> source;

    /// Quota is used to limit amount of written bytes.
    std::shared_ptr<const EnabledQuota> quota;
    UInt64 normalized_query_hash = 0;
    bool quota_accounted_by_caller = false;
    Chunk cur_chunk;
};

}
