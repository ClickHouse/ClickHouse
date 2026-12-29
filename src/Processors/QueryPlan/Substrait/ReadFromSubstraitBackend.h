#pragma once

#include "config.h"

#if USE_SUBSTRAIT

#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <substrait/plan.pb.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class StorageFile;

/// Stands in the query plan for a subtree that runs in a backend process.
/// At execution it sends the subtree as a Substrait plan to the backend over HTTP and returns the rows of the Arrow stream it gets back.
class ReadFromSubstraitBackend final : public ISourceStep
{
public:
    using Files = VectorWithMemoryTracking<std::shared_ptr<const StorageFile>>;

    ReadFromSubstraitBackend(SharedHeader output_header_, substrait::Plan plan_, String backend_url_, ContextPtr context_, Files files_);

    String getName() const override { return "ReadFromSubstraitBackend"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    QueryPlanStepPtr clone() const override;

private:
    substrait::Plan plan;
    String backend_url;
    ContextPtr context;
    Files files;
};

}

#endif
