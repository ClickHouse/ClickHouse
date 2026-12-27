#pragma once

#include <cstddef>

namespace DB
{

class QueryPipelineBuilder;

/// Unites all streams into num_output_streams streams that carry the minimum watermark of the inputs.
void calibrateStream(QueryPipelineBuilder & pipeline, size_t num_output_streams);

}
