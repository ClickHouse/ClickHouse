#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/HashTable/Hash.h>
#include <Common/tests/gtest_global_context.h>
#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/ShuffleSendStep.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <map>

using namespace DB;

namespace
{

constexpr size_t NUM_BUCKETS = 8;
constexpr size_t NUM_KEYS = 1000;

using BucketOfKey = std::map<UInt64, size_t>;

/// Writes down the bucket of every key that it gets. The pipeline has one thread, so the sinks can share the map.
class BucketSink : public ISink
{
public:
    BucketSink(SharedHeader header, size_t bucket_, BucketOfKey & bucket_of_key_)
        : ISink(std::move(header)), bucket(bucket_), bucket_of_key(bucket_of_key_)
    {
    }

    String getName() const override { return "BucketSink"; }

protected:
    void consume(Chunk chunk) override
    {
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
            bucket_of_key[chunk.getColumns().front()->getUInt(row)] = bucket;
    }

private:
    const size_t bucket;
    BucketOfKey & bucket_of_key;
};

struct BucketExchangeLookup : public IExchangeLookup
{
    std::shared_ptr<ISink> createSink(SharedHeader input_header, const ExchangeStreamId & stream_id, bool /*advisory*/) override
    {
        return std::make_shared<BucketSink>(std::move(input_header), std::stoul(stream_id.destination_bucket), bucket_of_key);
    }

    std::shared_ptr<ISource> createSource(SharedHeader, const ExchangeStreamId &, bool, bool) override { return nullptr; }

    BucketOfKey bucket_of_key;
};

struct FirstBucketParameter : public IParameterLookup
{
    [[nodiscard]] Field getParameter(const String & /*name*/) const override { return String("0"); }
};

/// Sends a step to a worker with a plan of version `plan_version`, runs the step there and returns the bucket of every key.
BucketOfKey bucketsOnWorker(UInt64 plan_version)
{
    QueryPlanStepRegistry registry;
    QueryPlanStepRegistry::registerPlanSteps(registry);
    const UInt64 step_version = registry.versionToWrite("ShuffleSend", plan_version);

    auto column = ColumnUInt64::create();
    for (UInt64 key = 0; key < NUM_KEYS; ++key)
        column->insertValue(key);
    const auto type = DB::make_intrusive<DataTypeUInt64>();
    const auto header = std::make_shared<const Block>(Block{ColumnWithTypeAndName(type->createColumn(), type, "k")});

    WriteBufferFromOwnString out;
    SerializedSetsRegistry serialized_sets;
    IQueryPlanStep::Serialization serialization(out, serialized_sets, QueryPlanSerializationVersion(plan_version), step_version);
    ShuffleSendStep(header, "exchange", {"k"}, NUM_BUCKETS).serialize(serialization);

    ReadBufferFromString in(out.str());
    DeserializedSetsRegistry deserialized_sets;
    const QueryPlanSerializationSettings step_settings;
    const SharedHeaders input_headers{header};
    const ContextPtr context = getContext().context;
    IQueryPlanStep::Deserialization deserialization(
        in, deserialized_sets, context, input_headers, header, step_settings, QueryPlanSerializationVersion(plan_version), step_version);
    const auto step = registry.createStep("ShuffleSend", deserialization);
    EXPECT_TRUE(in.eof());

    auto exchange_lookup = std::make_shared<BucketExchangeLookup>();
    BuildQueryPipelineSettings settings(context);
    settings.exchange_lookup = exchange_lookup;
    settings.parameter_lookup = std::make_shared<FirstBucketParameter>();

    QueryPipelineBuilders builders;
    builders.push_back(std::make_unique<QueryPipelineBuilder>());
    builders.back()->init(Pipe(std::make_shared<SourceFromSingleChunk>(header, Chunk(Columns{std::move(column)}, NUM_KEYS))));
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*step->updatePipeline(std::move(builders), settings)));
    pipeline.setNumThreads(1);
    CompletedPipelineExecutor(pipeline).execute();
    return exchange_lookup->bucket_of_key;
}

/// The bucket of every key by its column hash, which `mix` changes before the choice of the bucket.
template <typename Mix>
BucketOfKey expectedBuckets(Mix && mix)
{
    BucketOfKey result;
    for (UInt64 key = 0; key < NUM_KEYS; ++key)
    {
        const UInt32 hash = combineWeakHash32(static_cast<UInt32>(intHashCRC32(key)), WEAK_HASH32_INITIAL_VALUE);
        result[key] = (static_cast<UInt64>(static_cast<UInt32>(mix(hash))) * NUM_BUCKETS) >> 32;
    }
    return result;
}

}

/// An initiator of release 26.12 can have workers of its own release, which do not mix the hash, and newer ones. Both must send
/// equal keys to the same bucket, otherwise a `GROUP BY` or a `JOIN` after the shuffle would give wrong results.
TEST(ShuffleSendStepSerialization, PlanVersionSelectsTheHash)
{
    const auto without_mix = expectedBuckets([](UInt32 hash) { return hash; });
    const auto with_mix = expectedBuckets([](UInt32 hash) { return intHash64(hash); });
    ASSERT_NE(without_mix, with_mix);

    EXPECT_EQ(bucketsOnWorker(DBMS_MIN_SUPPORTED_QUERY_PLAN_SERIALIZATION_VERSION), without_mix);
    EXPECT_EQ(bucketsOnWorker(23), without_mix);
    EXPECT_EQ(bucketsOnWorker(DBMS_QUERY_PLAN_SERIALIZATION_VERSION), with_mix);
}
