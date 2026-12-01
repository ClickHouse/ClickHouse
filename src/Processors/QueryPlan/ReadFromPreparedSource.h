#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;

/// Create source from prepared pipe.
class ReadFromPreparedSource : public ISourceStep
{
public:
    explicit ReadFromPreparedSource(Pipe pipe_);

    [[nodiscard]] String getName() const override { return "ReadFromPreparedSource"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    /// The table the prepared data was computed from without reading it, such as a trivial count or
    /// the aggregates of a projection taken from the metadata of the parts, and the context it was
    /// resolved in, which knows a temporary table by the name it was given.
    void setSourceTable(StorageID source_table_, ContextPtr source_context_)
    {
        source_table = std::move(source_table_);
        source_context = std::move(source_context_);
    }
    [[nodiscard]] const std::optional<StorageID> & getSourceTable() const { return source_table; }
    [[nodiscard]] const ContextPtr & getSourceContext() const { return source_context; }

protected:
    Pipe pipe;
    std::optional<StorageID> source_table;
    ContextPtr source_context;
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

    static std::unique_ptr<IQueryPlanStep> deserialize(Deserialization & ctx);

private:
    StoragePtr storage;

    ContextPtr context;
    SelectQueryInfo query_info;
};

}
