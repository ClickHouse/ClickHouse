#include <Processors/Streaming/scatterByKeys.h>
#include <Processors/Port.h>
#include <Processors/Streaming/Watermarks/CalibrateWatermarksProcessor.h>
#include <Processors/Transforms/ScatterByPartitionTransform.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Core/ColumnNumbers.h>

#include <Common/VectorWithMemoryTracking.h>

#include <ranges>

namespace DB
{

namespace
{

using PartitionPorts = VectorWithMemoryTracking<OutputPort *>;
using ScatteredStreams = VectorWithMemoryTracking<PartitionPorts>;

ColumnNumbers findKeyPositions(const Block & header, const Names & keys)
{
    return keys
        | std::views::transform([&](const String & key) { return header.getPositionByName(key); })
        | std::ranges::to<ColumnNumbers>();
}

PartitionPorts scatterStream(OutputPort & stream, const ColumnNumbers & key_positions, size_t partitions, Processors & processors)
{
    auto scatter = std::make_shared<ScatterByPartitionTransform>(stream.getSharedHeader(), partitions, key_positions);
    connect(stream, scatter->getInputs().front());

    auto partition_ports = scatter->getOutputs()
        | std::views::transform([](OutputPort & port) { return &port; })
        | std::ranges::to<PartitionPorts>();

    processors.push_back(std::move(scatter));
    return partition_ports;
}

ScatteredStreams scatterStreams(const OutputPortRawPtrs & streams, const ColumnNumbers & key_positions, size_t partitions, Processors & processors)
{
    ScatteredStreams scattered_streams;

    for (auto * stream : streams)
        scattered_streams.push_back(scatterStream(*stream, key_positions, partitions, processors));

    return scattered_streams;
}

void calibratePartition(const ScatteredStreams & scattered_streams, size_t partition, Processors & processors)
{
    const auto & header = scattered_streams.front()[partition]->getSharedHeader();
    auto calibrator = std::make_shared<CalibrateWatermarksProcessor>(header, scattered_streams.size(), /*num_outputs=*/1, Field{});

    auto input = calibrator->getInputs().begin();
    for (const auto & partition_ports : scattered_streams)
    {
        connect(*partition_ports[partition], *input);
        ++input;
    }

    processors.push_back(std::move(calibrator));
}

void calibratePartitions(const ScatteredStreams & scattered_streams, size_t partitions, Processors & processors)
{
    if (scattered_streams.size() == 1)
        return;

    for (size_t partition = 0; partition < partitions; ++partition)
        calibratePartition(scattered_streams, partition, processors);
}

void calibrateIntoOneStream(QueryPipelineBuilder & pipeline)
{
    const size_t num_streams = pipeline.getNumStreams();
    if (num_streams == 1)
        return;

    pipeline.addTransform(std::make_shared<CalibrateWatermarksProcessor>(pipeline.getSharedHeader(), num_streams, /*num_outputs=*/1, Field{}));
}

void scatterIntoPartitions(QueryPipelineBuilder & pipeline, const Names & keys, size_t partitions)
{
    const auto key_positions = findKeyPositions(pipeline.getHeader(), keys);

    pipeline.transform([&](const OutputPortRawPtrs & streams)
    {
        Processors processors;

        const auto scattered_streams = scatterStreams(streams, key_positions, partitions, processors);
        calibratePartitions(scattered_streams, partitions, processors);

        return processors;
    });
}

}

void scatterByKeys(QueryPipelineBuilder & pipeline, const Names & keys, size_t partitions)
{
    if (partitions == 1)
        calibrateIntoOneStream(pipeline);
    else
        scatterIntoPartitions(pipeline, keys, partitions);
}

}
