#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/TypeId.h>
#include <Core/Types.h>
#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <mutex>


namespace DB
{

/// A graph that Tensor Engine has loaded with its weights.
class TensorModel;

/// The weights of a model. Immutable. Those in the cache belong to the server, not to the query that read them.
struct TensorWeights
{
    struct Weight
    {
        TypeIndex element_type = TypeIndex::Nothing;
        /// The elements are in `columns`. Their shape is declared in the graph.
        const char * data = nullptr;
        size_t byte_len = 0;
    };

    /// In the order of the shared inputs of the graph.
    VectorWithMemoryTracking<Weight> weights;
    Columns columns;
    size_t allocated_bytes = 0;

    /// The model that used the weights last, if Tensor Engine computes on a GPU: the copy of the weights in the memory of the GPU
    /// exists as long as the model. The model refers to the weights, so it is declared after them.
    struct LastModel
    {
        std::mutex mutex;
        /// For a loop, followed by what identifies its constants.
        String graph TSA_GUARDED_BY(mutex);
        std::shared_ptr<const TensorModel> model TSA_GUARDED_BY(mutex);
    };
    std::unique_ptr<LastModel> last_model = std::make_unique<LastModel>();
};

using TensorWeightsPtr = std::shared_ptr<TensorWeights>;

struct TensorWeightCacheWeightFunction
{
    size_t operator()(const TensorWeights & weights) const { return sizeof(TensorWeights) + weights.allocated_bytes; }
};

/// Tensors of scalar subqueries by the version of the table they were read from. A query holds the weights it uses,
/// so an eviction, as well as a change of the table, does not affect the queries that have already started.
class TensorWeightCache : public CacheBase<UInt128, TensorWeights, UInt128TrivialHash, TensorWeightCacheWeightFunction>
{
public:
    explicit TensorWeightCache(size_t max_size_in_bytes);

    /// The entry with this column, if a scalar subquery got it from the cache and the cache or a query still has the entry.
    TensorWeightsPtr tryGetScalar(const IColumn & column) const;

    void addScalar(const TensorWeightsPtr & weights);

private:
    mutable std::mutex scalars_mutex;
    /// A column cannot be freed, and its address reused, before the entry is.
    UnorderedMapWithMemoryTracking<const IColumn *, std::weak_ptr<TensorWeights>> scalars TSA_GUARDED_BY(scalars_mutex);
};

using TensorWeightCachePtr = std::shared_ptr<TensorWeightCache>;

}
