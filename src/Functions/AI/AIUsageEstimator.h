#pragma once

#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Field.h>
#include <Core/Names.h>
#include <Functions/FunctionBaseAI.h>

#include <functional>
#include <mutex>
#include <optional>

namespace DB
{

class IQueryTreeNode;
class IStorage;

/// Shared across the pipeline of one `EXPLAIN AI`.
class AIUsageEstimator
{
public:
    struct Call
    {
        String model;
        UInt64 instruction_bytes = 0;
        std::optional<UInt64> response_bytes;
        bool grows_with_input = false;
        UInt64 max_output_tokens = 0;
        UInt64 inputs_per_request = 1;
        UInt64 wave_size = 0;
        UInt64 dimensions = 0;
        AICallResultCachePtr result_cache;
        std::optional<Float64> input_price = {};
        std::optional<Float64> output_price = {};
    };

    /// Keep the mean as a ratio so we only round once, after multiplying by the estimated calls.
    struct OutputLength
    {
        UInt64 tokens = 0;
        UInt64 calls = 1;
        UInt64 history_samples = 0;
    };

    AIUsageEstimator(UInt64 bytes_per_token_, UInt64 output_tokens_)
        : bytes_per_token(bytes_per_token_), output{output_tokens_} {}

    struct Input
    {
        UInt128 key{};
        UInt64 bytes = 0;
        size_t row = 0;
    };
    using Inputs = VectorWithMemoryTracking<Input>;
    void analyze(const IQueryTreeNode & root, const Settings & settings, const std::function<OutputLength()> & read_history,
        const IStorage * view = nullptr);
    void add(const IFunctionAI & function, const FunctionBaseAI::AINamedCollectionConfig & collection,
        SipHash prefix, const Call & call, const Inputs & inputs);

    /// One estimate per call, ordered by function and model.
    static Block getSampleBlock();
    void insertEstimates(const Settings & settings, MutableColumns & columns);

private:
    /// Keep the last resize below the sampling threshold at 2x instead of 4x.
    struct Grower : HashTableGrowerWithPrecalculation<>
    {
        void increaseSize() { increaseSizeDegree(1); }
    };

    struct Totals
    {
        UInt64 inputs = 0;
        UInt64 requests = 0;
        UInt64 input_tokens = 0;
        UInt64 output_tokens = 0;
        UInt64 batch_bytes = 0;
        UInt64 batch_inputs = 0;
    };

    struct Counter
    {
        Call call;
        String function;
        Totals all;
        Totals sent;
        UInt64 unique_inputs = 0;
        UInt64 cached_inputs = 0;
        UInt64 evictions = 0;
        /// A scalar subquery can contribute to this row before dependency analysis runs.
        UnorderedSetWithMemoryTracking<const IFunctionAI *> functions;

        /// Only keys first seen in a different report row need a second set.
        HashSet<UInt128, UInt128TrivialHash, Grower> shared_inputs;
    };

    /// A request prefix can serve several functions or collections with different prices.
    struct RequestGroup
    {
        std::mutex mutex;
        MapWithMemoryTracking<UInt128, Counter> counters;
        UInt64 cache_clock = 0;
        UInt64 unique_weight = 0;
        UInt64 written_bytes = 0;
        UInt64 cached_inputs = 0;
        UInt64 cached_weight = 0;

        struct Entry
        {
            const Counter * owner = nullptr;
            UInt64 last_seen = 0;
        };

        HashMap<UInt128, Entry, UInt128TrivialHash, Grower> entries;
        UInt8 skip_degree = 0;

        void halveSample();
    };

    struct ViewDependencies
    {
        NameSet columns;
        bool rows = false;
    };

    const UInt64 bytes_per_token;
    std::mutex mutex;
    OutputLength output TSA_GUARDED_BY(mutex);
    size_t ai_calls TSA_GUARDED_BY(mutex) = 0;
    UnorderedMapWithMemoryTracking<const IStorage *, ViewDependencies> views TSA_GUARDED_BY(mutex);
    UnorderedSetWithMemoryTracking<const IFunctionAI *> dependent_functions TSA_GUARDED_BY(mutex);
    MapWithMemoryTracking<UInt128, RequestGroup> groups TSA_GUARDED_BY(mutex);
};

}
