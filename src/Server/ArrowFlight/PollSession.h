#pragma once

#include "config.h"

#if USE_ARROWFLIGHT

#include <Server/ArrowFlight/commandSelector.h>

#include <Interpreters/Context_fwd.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/BlockIO.h>


#include <optional>


namespace DB
{

class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;

namespace ArrowFlight
{

/// Keeps a query context and a pipeline executor for PollFlightInfo.
class PollSession
{
public:
    PollSession(
        ContextPtr query_context_,
        ThreadGroupPtr thread_group_,
        BlockIO && block_io_,
        SchemaModifier schema_modifier = nullptr,
        BlockModifier block_modifier_ = nullptr);

    ~PollSession();

    ContextPtr queryContext();

    ThreadGroupPtr getThreadGroup() const;
    /// The schema of the query, serialized as Arrow Flight does.
    const String & getSchema() const;
    bool getNextBlock(Block & block);
    void onFinish();
    void onException();
    void onCancelOrConnectionLoss();

private:
    ContextPtr query_context;
    ThreadGroupPtr thread_group;
    BlockIO block_io;
    /// Reset before every `block_io.on*()` call: those release the table locks, which its processors must not outlive.
    std::optional<PullingPipelineExecutor> executor;
    String schema;
    BlockModifier block_modifier;
};

}
}

#endif
