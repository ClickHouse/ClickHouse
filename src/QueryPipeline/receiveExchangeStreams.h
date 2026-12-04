#pragma once

#include <base/types.h>
#include <Core/Block_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

struct ExchangeStreamId;

}


namespace DB
{

class QueryPipelineBuilder;
struct BuildQueryPipelineSettings;

/// Builds the receiving side of an exchange: one source per stream of `stream_ids` and, for an
/// exchange kind whose sources hand out packets, a deserializer behind every source. With
/// `spread_over_max_threads` the packets are first spread over `max_threads` streams, so the
/// deserialization and the steps after it run on all threads. A receive whose consumer depends on
/// the streams of the sources, on their order or on their one-to-one mapping, passes false and gets
/// one stream per source. Every source gets `advisory` (see `IExchangeLookup::createSource`); only a
/// runtime filter receive passes true.
QueryPipelineBuilder receiveExchangeStreams(
    const SharedHeader & output_header,
    const String & exchange_id,
    const VectorWithMemoryTracking<ExchangeStreamId> & stream_ids,
    const BuildQueryPipelineSettings & settings,
    bool spread_over_max_threads,
    bool advisory);

}
