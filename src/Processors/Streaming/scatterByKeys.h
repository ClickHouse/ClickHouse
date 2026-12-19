#pragma once

#include <Core/Names.h>

namespace DB
{

class QueryPipelineBuilder;

/// Splits the rows of all streams into partitions by the hash of the keys. Watermarks will be calibrated inside each partition stream.
void scatterByKeys(QueryPipelineBuilder & pipeline, const Names & keys, size_t partitions);

}
