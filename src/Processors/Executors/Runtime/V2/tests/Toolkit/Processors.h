#pragma once

#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>

namespace DB::Runtime::V2
{

SharedHeader makeHeader();
Chunk makeChunk(UInt64 value);

ProcessorPtr makeSource(UInt64 first_value, size_t count, std::function<void(size_t)> before_chunk = {});
ProcessorPtr makeTransform(std::function<void(Chunk &)> transform_chunk = {});
ProcessorPtr makeSink(std::function<void(UInt64)> on_chunk = {});
VectorWithMemoryTracking<UInt64> received(const IProcessor & sink);

}
