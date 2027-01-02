#pragma once

#include <Processors/IProcessor.h>

#include <Interpreters/Context_fwd.h>

#include <Core/Defines.h>

#include <memory>

namespace DB::Runtime::Bench
{

struct Load
{
    size_t chunks = 150;
    size_t rows_per_chunk = DEFAULT_BLOCK_SIZE;
};

std::shared_ptr<Processors> chain(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> fanOut(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> fanIn(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> hub(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> fanInMerge(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> manySources(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> delayed(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> fanInAggregate(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> aggregate(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> manyPartsInOrder(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> earlyStop(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> deepChain(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> hashJoin(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> fullSort(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> unevenStreams(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> repartition(ContextPtr context, size_t streams, Load load);
std::shared_ptr<Processors> externalLimitBy(ContextPtr context, size_t streams, Load load);

}
