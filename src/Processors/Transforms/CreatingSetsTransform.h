#pragma once

#include <QueryPipeline/SizeLimits.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/IAccumulatingTransform.h>
#include <QueryPipeline/Chain.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/SetSpillable.h>
#include <Common/Logger.h>

#include <Poco/Logger.h>

namespace DB
{

class QueryStatus;
struct Progress;
using ProgressCallback = std::function<void(const Progress & progress)>;

class PushingPipelineExecutor;
class SetBuildState;

/// This processor creates set during execution.
/// Don't return any data. Sets are created when Finish status is returned.
/// In general, several work() methods need to be called to finish.
/// Independent processors is created for each subquery.
///
/// It fills the set alone, and the external table of the set when it has one. A set that an adaptive build
/// can build (see `IAdaptiveSetBuilder`) is built by the `AdaptiveCreatingSetsTransform` of each stream
/// instead.
class CreatingSetsTransform final : public IAccumulatingTransform
{
public:
    CreatingSetsTransform(
        SharedHeader in_header_,
        SharedHeader out_header_,
        SetAndKeyPtr set_and_key_,
        SizeLimits network_transfer_limits_,
        PreparedSetsCachePtr prepared_sets_cache_,
        SetSpillSettings spill_settings_,
        bool recoverable_build_ = false);

    ~CreatingSetsTransform() override;

    String getName() const override { return "CreatingSetsTransform"; }
    std::span<ISpillable * const> getSpillables() override { return set_spillables.get(); }

    Status prepare() override;
    void work() override;
    void consume(Chunk chunk) override;
    Chunk generate() override;

private:
    SetAndKeyPtr set_and_key;
    std::unique_ptr<SetBuildState> build_state;
    SetSpillables set_spillables;

    QueryPipeline table_out;
    std::unique_ptr<PushingPipelineExecutor> executor;

    bool done_with_set = true;
    bool done_with_table = true;

    SizeLimits network_transfer_limits;

    size_t rows_to_transfer = 0;
    size_t bytes_to_transfer = 0;

    using Logger = Poco::Logger;
    LoggerPtr log = getLogger("CreatingSetsTransform");

    bool is_initialized = false;

    void init();
    void startSubquery();
};

}
