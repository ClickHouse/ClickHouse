#pragma once

#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;
class QueryPlan;

/// Create source from prepared pipe.
class ReadFromPreparedSource : public ISourceStep
{
public:
    explicit ReadFromPreparedSource(Pipe pipe_);

    [[nodiscard]] String getName() const override { return "ReadFromPreparedSource"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

protected:
    Pipe pipe;
};

class ReadFromStorageStep final : public ReadFromPreparedSource
{
public:
    ReadFromStorageStep(Pipe pipe_, StoragePtr storage_, ContextPtr context_, const SelectQueryInfo & query_info_);

    [[nodiscard]] String getName() const override { return "ReadFromStorage"; }

    [[nodiscard]] const StoragePtr & getStorage() const { return storage; }
    [[nodiscard]] const ContextPtr & getContext() const { return context; }
    [[nodiscard]] const SelectQueryInfo & getQueryInfo() const { return query_info; }

    void serialize(Serialization & ctx) const override;
    /// serialize is implemented only for StorageSystemOne.
    [[nodiscard]] bool isSerializable() const override;

    /// Implemented only for StorageSystemOne, whose single row is made again: the pipe can be read only once.
    [[nodiscard]] QueryPlanStepPtr clone() const override;

    static std::unique_ptr<IQueryPlanStep> deserialize(Deserialization & ctx);

private:
    StoragePtr storage;

    ContextPtr context;
    SelectQueryInfo query_info;
};

/// Adds a step that reads no rows from a source with `source_header`,
/// with the row level filter and the `PREWHERE` of `query_info` applied to it.
void addEmptySourceToQueryPlan(QueryPlan & query_plan, const Block & source_header, const SelectQueryInfo & query_info);

/// Throws INCORRECT_DATA unless `header` is a single UInt8 column, the only column a `system.one` source produces.
void checkSystemOneHeader(const Block & header, std::string_view step_name);

}
