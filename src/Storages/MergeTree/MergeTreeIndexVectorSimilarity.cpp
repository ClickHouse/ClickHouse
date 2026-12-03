#include <Storages/MergeTree/MergeTreeIndexVectorSimilarity.h>

#if USE_USEARCH

#include <usearch/index_plugins.hpp>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Common/BitHelpers.h>
#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <Common/formatReadable.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Field.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/castColumn.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <atomic>
#include <cmath>
#include <condition_variable>
#include <mutex>
#include <numeric>
#include <ranges>
#include <string_view>

#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event USearchAddCount;
    extern const Event USearchAddVisitedMembers;
    extern const Event USearchAddComputedDistances;
    extern const Event USearchSearchCount;
    extern const Event USearchSearchVisitedMembers;
    extern const Event USearchSearchComputedDistances;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 hnsw_candidate_list_size_for_search;
    extern const SettingsFloat vector_search_index_fetch_multiplier;
    extern const SettingsUInt64 max_limit_for_vector_search_queries;
    extern const SettingsBool vector_search_with_rescoring;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_build_vector_similarity_index_thread_pool_size;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool vector_similarity_index_deterministic_build;
}

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int FORMAT_VERSION_TOO_OLD;
    extern const int ILLEGAL_COLUMN;
    extern const int INCORRECT_DATA;
    extern const int INCORRECT_NUMBER_OF_COLUMNS;
    extern const int INCORRECT_QUERY;
    extern const int INVALID_SETTING_VALUE;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The only indexing method currently supported by USearch
[[clang::no_destroy]] const std::set<String> methods = {"hnsw"};

/// Maps from user-facing name to internal name
[[clang::no_destroy]] const std::unordered_map<String, unum::usearch::metric_kind_t> distanceFunctionToMetricKind = {
    {"L2Distance", unum::usearch::metric_kind_t::l2sq_k},
    {"cosineDistance", unum::usearch::metric_kind_t::cos_k},
    {"dotProduct", unum::usearch::metric_kind_t::ip_k}};

/// Maps from user-facing name to internal name
[[clang::no_destroy]] const std::unordered_map<String, unum::usearch::scalar_kind_t> quantizationToScalarKind = {
    {"f64", unum::usearch::scalar_kind_t::f64_k},
    {"f32", unum::usearch::scalar_kind_t::f32_k},
    {"f16", unum::usearch::scalar_kind_t::f16_k},
    {"bf16", unum::usearch::scalar_kind_t::bf16_k},
    {"i8", unum::usearch::scalar_kind_t::i8_k},
    {"b1", unum::usearch::scalar_kind_t::b1x8_k}};
/// Usearch provides more quantizations but ^^ above ones seem the only ones comprehensively supported across all distance functions.

/// Limits as in Lucene.
constexpr UInt64 max_hnsw_max_connections_per_layer = 512;
constexpr UInt64 max_hnsw_candidate_list_size_for_construction = 3200;

template<typename T>
concept is_set = std::same_as<T, std::set<typename T::key_type, typename T::key_compare, typename T::allocator_type>>;

template<typename T>
concept is_unordered_map = std::same_as<T, std::unordered_map<typename T::key_type, typename T::mapped_type, typename T::hasher, typename T::key_equal, typename T::allocator_type>>;

template <typename T>
String joinByComma(const T & t)
{
    if constexpr (is_set<T>)
    {
        return fmt::format("{}", fmt::join(t, ", "));
    }
    else if constexpr (is_unordered_map<T>)
    {
        auto keys = std::views::keys(t);
        return fmt::format("{}", fmt::join(keys, ", "));
    }
    std::unreachable();
}

}

USearchIndexWithSerialization::USearchIndexWithSerialization(
    size_t dimensions,
    unum::usearch::metric_kind_t metric_kind,
    unum::usearch::scalar_kind_t scalar_kind,
    UsearchHnswParams usearch_hnsw_params)
{
    USearchIndex::metric_t metric(dimensions, metric_kind, scalar_kind);

    unum::usearch::index_dense_config_t config(usearch_hnsw_params.connectivity, usearch_hnsw_params.expansion_add, default_expansion_search);
    config.enable_key_lookups = false; /// we don't do row-to-vector lookups

    auto result = USearchIndex::make(metric, config);
    if (!result)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Could not create vector similarity index. Error: {}", result.error.release());
    swap(result.index);
}

void USearchIndexWithSerialization::serialize(WriteBuffer & ostr) const
{
    auto callback = [&ostr](void * from, size_t n)
    {
        /// USearch may call callback from noexcept function
        try
        {
            ostr.write(reinterpret_cast<const char *>(from), n);
            return true;
        }
        catch (...)
        {
            tryLogCurrentException("VectorSimilarityIndex", "An error while serializing USearch index");
            return false;
        }
    };

    if (auto result = Base::save_to_stream(callback); !result)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Could not save vector similarity index. Error: {}", result.error.release());
}

void USearchIndexWithSerialization::deserialize(ReadBuffer & istr)
{
    auto callback = [&istr](void * from, size_t n)
    {
        /// USearch may call callback from noexcept function
        try
        {
            istr.readStrict(reinterpret_cast<char *>(from), n);
            return true;
        }
        catch (...)
        {
            tryLogCurrentException("VectorSimilarityIndex", "An error while deserializing USearch index");
            return false;
        }
    };

    if (auto result = Base::load_from_stream(callback); !result)
        /// See the comment in MergeTreeIndexGranuleVectorSimilarity::deserializeBinary why we throw here
        throw Exception(ErrorCodes::INCORRECT_DATA, "Could not load vector similarity index. Please drop the index and create it again. Error: {}", result.error.release());

    /// USearch pre-allocates internal data structures for at most N threads. This makes the implicit assumption that the caller (this
    /// class) uses at most this number of threads. The problem here is that there is no such guarantee in ClickHouse because of potential
    /// oversubscription. Therefore, set N as 2 * the available cores - that should be pretty safe. In the unlikely case there are still
    /// more threads at runtime than this limit, we patched usearch to return an error.
    try_reserve(unum::usearch::index_limits_t(limits().members, 2 * getNumberOfCPUCoresToUse()));
}

USearchIndexWithSerialization::Statistics USearchIndexWithSerialization::getStatistics() const
{
    USearchIndex::stats_t global_stats = Base::stats();

    Statistics statistics = {
        .max_level = max_level(),
        .connectivity = connectivity(),
        .size = size(),
        .capacity = capacity(),
        .memory_usage = memory_usage(),
        .bytes_per_vector = bytes_per_vector(),
        .scalar_words = scalar_words(),
        .nodes = global_stats.nodes,
        .edges = global_stats.edges,
        .max_edges = global_stats.max_edges,
        .level_stats = {}};

    for (size_t i = 0; i < statistics.max_level; ++i)
        statistics.level_stats.push_back(Base::stats(i));

    return statistics;
}

String USearchIndexWithSerialization::Statistics::toString() const
{
    return fmt::format("max_level = {}, connectivity = {}, size = {}, capacity = {}, memory_usage = {}, bytes_per_vector = {}, scalar_words = {}, nodes = {}, edges = {}, max_edges = {}",
            max_level, connectivity, size, capacity, ReadableSize(memory_usage), bytes_per_vector, scalar_words, nodes, edges, max_edges);

}

size_t USearchIndexWithSerialization::memoryUsageBytes() const
{
    /// Memory consumption is extremely high, asked in Discord: https://discord.com/channels/1063947616615923875/1064496121520590878/1309266814299144223
    return Base::memory_usage();
}

MergeTreeIndexGranuleVectorSimilarity::MergeTreeIndexGranuleVectorSimilarity(
    const String & index_name_,
    unum::usearch::metric_kind_t metric_kind_,
    unum::usearch::scalar_kind_t scalar_kind_,
    UsearchHnswParams usearch_hnsw_params_)
    : MergeTreeIndexGranuleVectorSimilarity(index_name_, metric_kind_, scalar_kind_, usearch_hnsw_params_, nullptr)
{
}

MergeTreeIndexGranuleVectorSimilarity::MergeTreeIndexGranuleVectorSimilarity(
    const String & index_name_,
    unum::usearch::metric_kind_t metric_kind_,
    unum::usearch::scalar_kind_t scalar_kind_,
    UsearchHnswParams usearch_hnsw_params_,
    USearchIndexWithSerializationPtr index_)
    : index_name(index_name_)
    , metric_kind(metric_kind_)
    , scalar_kind(scalar_kind_)
    , usearch_hnsw_params(usearch_hnsw_params_)
    , index(std::move(index_))
{
}

void MergeTreeIndexGranuleVectorSimilarity::serializeBinary(WriteBuffer & ostr) const
{
    LOG_TRACE(logger, "Start writing vector similarity index");

    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty vector similarity index {}", backQuote(index_name));

    writeIntBinary(FILE_FORMAT_VERSION, ostr);

    /// Number of dimensions is required in the index constructor,
    /// so it must be written and read separately from the other part
    writeIntBinary(static_cast<UInt64>(index->dimensions()), ostr);

    index->serialize(ostr);

    auto statistics = index->getStatistics();
    LOG_TRACE(logger, "Wrote vector similarity index: {}", statistics.toString());
}

void MergeTreeIndexGranuleVectorSimilarity::deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion /*version*/)
{
    LOG_TRACE(logger, "Start loading vector similarity index");

    UInt64 file_version = 0;
    readIntBinary(file_version, istr);
    if (file_version != FILE_FORMAT_VERSION)
        throw Exception(
            ErrorCodes::FORMAT_VERSION_TOO_OLD,
            "Vector similarity index could not be loaded because its version is too old (current version: {}, persisted version: {}). Please drop the index and create it again.",
            FILE_FORMAT_VERSION, file_version);
        /// More fancy error handling would be: Set a flag on the index that it failed to load. During usage return all granules, i.e.
        /// behave as if the index does not exist. Since format changes are expected to happen only rarely and it is "only" an index, keep it simple for now.

    UInt64 dimensions = 0;
    readIntBinary(dimensions, istr);

    index = std::make_shared<USearchIndexWithSerialization>(dimensions, metric_kind, scalar_kind, usearch_hnsw_params);
    index->deserialize(istr);
    auto statistics = index->getStatistics();

    LOG_TRACE(logger, "Loaded vector similarity index: {}", statistics.toString());
}

MergeTreeIndexAggregatorVectorSimilarity::MergeTreeIndexAggregatorVectorSimilarity(
    const String & index_name_,
    const Block & index_sample_block_,
    UInt64 dimensions_,
    unum::usearch::metric_kind_t metric_kind_,
    unum::usearch::scalar_kind_t scalar_kind_,
    UsearchHnswParams usearch_hnsw_params_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
    , dimensions(dimensions_)
    , metric_kind(metric_kind_)
    , scalar_kind(scalar_kind_)
    , usearch_hnsw_params(usearch_hnsw_params_)
{
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorVectorSimilarity::getGranuleAndReset()
{
    addPendingVectors(/*all*/ true);

    auto granule = std::make_shared<MergeTreeIndexGranuleVectorSimilarity>(index_name, metric_kind, scalar_kind, usearch_hnsw_params, index);
    index = nullptr;
    return granule;
}

namespace
{

/// Check a few things to prevent undefined behavior further down in Usearch
/// - No vector element is +inf, -inf or nan.
/// - In the case of i8 quantization (which is obscure): additionally, the squared vector magnitude must be non-zero and finite.
template <typename T>
void checkVectorIsSane(
    const T * vector,
    size_t dimension,
    unum::usearch::scalar_kind_t scalar_kind,
    int error_code,
    std::string_view context)
{
    double magnitude_squared = 0.0;
    for (size_t i = 0; i != dimension; ++i)
    {
        T casted = static_cast<T>(vector[i]);
        if constexpr (std::is_same_v<T, BFloat16>)
        {
            if (!casted.isFinite())
                throw Exception(error_code,
                    "Vector for vector similarity index ({}) must not contain non-finite values (NaN or Inf)", context);
        }
        else
        {
            if (!std::isfinite(casted))
                throw Exception(error_code,
                    "Vector for vector similarity index ({}) must not contain non-finite values (NaN or Inf)", context);
        }

        if (scalar_kind == unum::usearch::scalar_kind_t::i8_k)
        {
            double v = static_cast<double>(vector[i]);
            magnitude_squared += v * v;
        }
    }

    if (scalar_kind == unum::usearch::scalar_kind_t::i8_k && (magnitude_squared == 0.0 || !std::isfinite(magnitude_squared)))
        throw Exception(error_code,
            "Zero-magnitude or non-finite vectors for vector similarity index ({}) are not supported with `i8` quantization", context);
}

template <typename Column>
void updateImpl(const ColumnArray * column_array, const ColumnArray::Offsets & column_array_offsets, USearchIndexWithSerializationPtr & index, size_t dimensions, [[maybe_unused]] unum::usearch::scalar_kind_t scalar_kind, size_t rows)
{
    const auto & column_array_data = column_array->getData();
    const auto & column_array_data_float = typeid_cast<const Column &>(column_array_data);
    const auto & column_array_data_float_data = column_array_data_float.getData();

    /// Check all sizes are the same
    for (size_t row = 0; row < rows - 1; ++row)
        if (column_array_offsets[row + 1] - column_array_offsets[row] != dimensions)
            throw Exception(ErrorCodes::INCORRECT_DATA, "All arrays in column with vector similarity index must have equal length");

    /// Reserving space is mandatory
    size_t max_thread_pool_size = Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::max_build_vector_similarity_index_thread_pool_size];
    if (max_thread_pool_size == 0)
        max_thread_pool_size = getNumberOfCPUCoresToUse();
    unum::usearch::index_limits_t limits(roundUpToPowerOfTwoOrZero(index->size() + rows), max_thread_pool_size);
    index->reserve(limits);

    /// Vector index creation is slooooow. Add the new rows in parallel. The threadpool is global to avoid oversubscription when multiple
    /// indexes are build simultaneously (e.g. multiple merges run at the same time).
    auto & thread_pool = Context::getGlobalContextInstance()->getBuildVectorSimilarityIndexThreadPool();

    /// The lambda must be declared before the runner so that during stack unwinding
    /// the runner is destroyed first (waits for all tasks) and the lambda is destroyed second.
    auto add_vector_to_index = [&](USearchIndex::vector_key_t key, size_t row)
    {
        /// USearch internally does not check for cancellation, and a single `add` call can take a very long time
        /// under sanitizers. Without this check, KILL QUERY or cancelling a merge cannot stop the index building.
        CurrentThread::checkIfNotCancelled();

        const typename Column::ValueType & value = column_array_data_float_data[column_array_offsets[static_cast<ssize_t>(row) - 1]];

        checkVectorIsSane(&value, dimensions, scalar_kind, ErrorCodes::INCORRECT_DATA, "indexed vector");

        unum::usearch::index_dense_t::add_result_t result;

        /// Note: add is thread-safe
        if constexpr (std::is_same_v<Column, ColumnBFloat16>)
        {
            /// bf16 was standardized with C++23 but libcxx does not support it yet.
            /// As a result, ClickHouse and usearch each emulate bf16 and we need to implement some ugly special handling for bf16 below.
            result = index->add(key, reinterpret_cast<const unum::usearch::bf16_bits_t *>(&value.raw()));
        }
        else
        {
            static_assert(std::is_same_v<Column, ColumnFloat32> || std::is_same_v<Column, ColumnFloat64>);
            result = index->add(key, &value);
        }

        if (!result)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Could not add data to vector similarity index. Error: {}", result.error.release());

        ProfileEvents::increment(ProfileEvents::USearchAddCount);
        ProfileEvents::increment(ProfileEvents::USearchAddVisitedMembers, result.visited_members);
        ProfileEvents::increment(ProfileEvents::USearchAddComputedDistances, result.computed_distances);
    };


    size_t index_size = index->size();

    /// Stop waiting at the first error (e.g. cancellation) instead of waiting for every queued row: the pool is shared with
    /// other index builds, so the rest of our rows may sit behind a lot of their work. The runner's destructor drops them.
    std::mutex mutex;
    std::condition_variable finished_or_failed;
    size_t remaining_rows = rows;
    std::exception_ptr first_exception;
    std::atomic<bool> failed = false;
    auto add_row = [&](USearchIndex::vector_key_t key, size_t row)
    {
        if (failed)
            return;
        try
        {
            add_vector_to_index(key, row);
        }
        catch (...)
        {
            std::lock_guard lock(mutex);
            if (!first_exception)
                first_exception = std::current_exception();
            failed = true;
            finished_or_failed.notify_all();
            return;
        }
        std::lock_guard lock(mutex);
        if (--remaining_rows == 0)
            finished_or_failed.notify_all();
    };

    ThreadPoolCallbackRunnerLocal<void> runner(thread_pool, ThreadName::MERGETREE_VECTOR_SIM_INDEX);
    /// Enqueueing can block on a full pool queue for a long time, so it must stop on an error too
    for (size_t row = 0; row < rows && !failed; ++row)
    {
        auto key = static_cast<USearchIndex::vector_key_t>(index_size + row);
        /// Passing add_row by reference is safe because it outlives the runner
        runner.enqueueAndKeepTrack([&add_row, key, row] { add_row(key, row); });
    }

    {
        std::unique_lock lock(mutex);
        finished_or_failed.wait(lock, [&] { return remaining_rows == 0 || first_exception; });
        if (first_exception)
            std::rethrow_exception(first_exception);
    }
    runner.waitForAllToFinishAndRethrowFirstError();
}

size_t getBuildThreads()
{
    size_t threads = Context::getGlobalContextInstance()->getServerSettings()[ServerSetting::max_build_vector_similarity_index_thread_pool_size];
    return threads ? threads : getNumberOfCPUCoresToUse();
}

/// Runs the tasks of one phase of `add_batch_deterministic` on the thread pool for building vector similarity indexes.
/// USearch calls `fixed` from `noexcept` code, so an exception is stored, and `rethrowIfFailed` must be called after USearch returns.
class USearchBatchExecutor
{
public:
    USearchBatchExecutor(ThreadPool & pool_, size_t threads_)
        : pool(pool_)
        , threads(threads_)
    {
    }

    size_t size() const noexcept { return threads; }

    /// Calls function(thread, task) for every task, where `thread` < `size` and no two concurrent calls get the same `thread`.
    template <typename Function>
    void fixed(size_t tasks, Function && function) noexcept
    {
        if (exception)
            return;
        try
        {
            std::atomic<size_t> next_task = 0;
            /// Declared before the runner, so that the runner waits for the jobs before these are destroyed.
            auto work = [&next_task, &function, tasks](size_t thread)
            {
                for (size_t task = next_task.fetch_add(1); task < tasks; task = next_task.fetch_add(1))
                    function(thread, task);
            };
            ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGETREE_VECTOR_SIM_INDEX);
            for (size_t thread = 0; thread < std::min(threads, tasks); ++thread)
                runner.enqueueAndKeepTrack([&work, thread] { work(thread); });
            runner.waitForAllToFinishAndRethrowFirstError();
        }
        catch (...)
        {
            exception = std::current_exception();
        }
    }

    void rethrowIfFailed() const
    {
        if (exception)
            std::rethrow_exception(exception);
    }

private:
    ThreadPool & pool;
    const size_t threads;
    std::exception_ptr exception;
};

/// Adds the vectors in batches of `deterministic_batch_size`, see `index_gt::add_batch_deterministic` in USearch.
/// The index then depends only on the vectors, not on the threads, nor on how the rows of the part are split into blocks.
/// Returns how many vectors were added: if not `all`, the vectors which do not fill a batch are left for the next call.
template <typename Value>
size_t addVectorsDeterministic(USearchIndexWithSerialization & index, const Value * vectors, size_t rows, size_t dimensions, bool all)
{
    const size_t threads = getBuildThreads();
    USearchBatchExecutor executor(Context::getGlobalContextInstance()->getBuildVectorSimilarityIndexThreadPool(), threads);
    VectorWithMemoryTracking<USearchIndex::vector_key_t> keys;

    size_t added = 0;
    while (added < rows)
    {
        size_t batch = index.deterministic_batch_size();
        if (rows - added < batch)
        {
            if (!all)
                break;
            batch = rows - added;
        }

        /// USearch does not check for cancellation, so check it between batches.
        CurrentThread::checkIfNotCancelled();

        if (index.size() + batch > index.capacity() || index.limits().threads() < threads)
        {
            unum::usearch::index_limits_t limits(roundUpToPowerOfTwoOrZero(std::max(index.size() + batch, index.capacity())), threads);
            if (!index.try_reserve(limits))
                throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Could not reserve memory for vector similarity index");
        }

        keys.resize(batch);
        std::iota(keys.begin(), keys.end(), static_cast<USearchIndex::vector_key_t>(index.size()));

        const Value * batch_vectors = vectors + added * dimensions;
        unum::usearch::index_dense_t::add_result_t result;
        if constexpr (std::is_same_v<Value, BFloat16>)
            result = index.add_batch_deterministic(keys.data(), reinterpret_cast<const unum::usearch::bf16_bits_t *>(batch_vectors), batch, executor);
        else
            result = index.add_batch_deterministic(keys.data(), batch_vectors, batch, executor);

        executor.rethrowIfFailed();
        if (!result)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Could not add data to vector similarity index. Error: {}", result.error.release());

        ProfileEvents::increment(ProfileEvents::USearchAddCount, batch);
        ProfileEvents::increment(ProfileEvents::USearchAddVisitedMembers, result.visited_members);
        ProfileEvents::increment(ProfileEvents::USearchAddComputedDistances, result.computed_distances);

        added += batch;
    }
    return added;
}

/// Adds the full batches of the rows, and keeps the rest in `pending_vectors` for the next block or `getGranuleAndReset`.
template <typename Column>
void updateDeterministic(
    MergeTreeIndexAggregatorVectorSimilarity & aggregator, const ColumnArray * column_array, const ColumnArray::Offsets & column_array_offsets, size_t rows)
{
    using Value = typename Column::ValueType;
    const auto & column_array_data = typeid_cast<const Column &>(column_array->getData()).getData();
    const size_t dimensions = aggregator.dimensions;

    for (size_t row = 0; row < rows; ++row)
    {
        const size_t row_begin = column_array_offsets[static_cast<ssize_t>(row) - 1];
        if (column_array_offsets[row] - row_begin != dimensions)
            throw Exception(ErrorCodes::INCORRECT_DATA, "All arrays in column with vector similarity index must have equal length");
        checkVectorIsSane(&column_array_data[row_begin], dimensions, aggregator.scalar_kind, ErrorCodes::INCORRECT_DATA, "indexed vector");
    }

    const Value * vectors = &column_array_data[column_array_offsets[-1]];
    const size_t bytes_per_row = dimensions * sizeof(Value);
    aggregator.pending_type = TypeToTypeIndex<Value>;

    if (aggregator.pending_rows == 0)
    {
        /// Add directly from the column, and buffer only what does not fill a batch.
        size_t added = addVectorsDeterministic(*aggregator.index, vectors, rows, dimensions, /*all*/ false);
        const char * rest = reinterpret_cast<const char *>(vectors + added * dimensions);
        aggregator.pending_vectors.insert(rest, rest + (rows - added) * bytes_per_row);
        aggregator.pending_rows = rows - added;
    }
    else
    {
        const char * begin = reinterpret_cast<const char *>(vectors);
        aggregator.pending_vectors.insert(begin, begin + rows * bytes_per_row);
        aggregator.pending_rows += rows;
        aggregator.addPendingVectors(/*all*/ false);
    }
}

}

void MergeTreeIndexAggregatorVectorSimilarity::addPendingVectors(bool all)
{
    if (pending_rows == 0)
        return;

    const char * data = pending_vectors.data();
    size_t added;
    switch (pending_type)
    {
        case TypeIndex::Float32:
            added = addVectorsDeterministic(*index, reinterpret_cast<const Float32 *>(data), pending_rows, dimensions, all);
            break;
        case TypeIndex::Float64:
            added = addVectorsDeterministic(*index, reinterpret_cast<const Float64 *>(data), pending_rows, dimensions, all);
            break;
        case TypeIndex::BFloat16:
            added = addVectorsDeterministic(*index, reinterpret_cast<const BFloat16 *>(data), pending_rows, dimensions, all);
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of pending vectors in vector similarity index");
    }

    const size_t bytes_per_row = pending_vectors.size() / pending_rows;
    pending_vectors.erase(pending_vectors.begin(), pending_vectors.begin() + added * bytes_per_row);
    pending_rows -= added;
}

void MergeTreeIndexAggregatorVectorSimilarity::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The provided position is not less than the number of block rows. Position: {}, Block rows: {}.",
            *pos, block.rows());

    size_t rows_read = std::min(limit, block.rows() - *pos);

    if (rows_read == 0)
        return;

    if (rows_read > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Index granularity is too big: more than {} rows per index granule.", std::numeric_limits<UInt32>::max());

    if (index_sample_block.columns() > 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected that index is build over a single column");

    const auto & index_column_name = index_sample_block.getByPosition(0).name;

    const auto & index_column = block.getByName(index_column_name).column;
    ColumnPtr column_cut = index_column->cut(*pos, rows_read);

    const auto * column_array = typeid_cast<const ColumnArray *>(column_cut.get());
    if (!column_array)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected Array(Float32|Float64|BFloat16) column");

    if (column_array->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Array is unexpectedly empty");

    const size_t rows = column_array->size();

    const auto & column_array_offsets = column_array->getOffsets();
    const size_t dimensions_inserted = column_array_offsets[0];

    if (dimensions != dimensions_inserted)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Array values in column with vector similarity index have {} elements, expects {} elements", dimensions_inserted, dimensions);

    if (!index)
        index = std::make_shared<USearchIndexWithSerialization>(dimensions, metric_kind, scalar_kind, usearch_hnsw_params);

    /// We use Usearch's index_dense_t as index type which supports only 4 bio entries according to https://github.com/unum-cloud/usearch/tree/main/cpp
    if (index->size() + rows > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Size of vector similarity index would exceed 4 billion entries");

    const auto * data_type_array = typeid_cast<const DataTypeArray *>(block.getByName(index_column_name).type.get());
    if (!data_type_array)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected data type Array(Float32|Float64|BFloat16)");

    const TypeIndex nested_type_index = data_type_array->getNestedType()->getTypeId();
    WhichDataType which(nested_type_index);

    if (usearch_hnsw_params.deterministic_build)
    {
        if (which.isFloat32())
            updateDeterministic<ColumnFloat32>(*this, column_array, column_array_offsets, rows);
        else if (which.isFloat64())
            updateDeterministic<ColumnFloat64>(*this, column_array, column_array_offsets, rows);
        else if (which.isBFloat16())
            updateDeterministic<ColumnBFloat16>(*this, column_array, column_array_offsets, rows);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected data type Array(Float*)");

        *pos += rows_read;
        return;
    }

    if (which.isFloat32())
        updateImpl<ColumnFloat32>(column_array, column_array_offsets, index, dimensions, scalar_kind, rows);
    else if (which.isFloat64())
        updateImpl<ColumnFloat64>(column_array, column_array_offsets, index, dimensions, scalar_kind, rows);
    else if (which.isBFloat16())
        updateImpl<ColumnBFloat16>(column_array, column_array_offsets, index, dimensions, scalar_kind, rows);
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected data type Array(Float*)");


    *pos += rows_read;
}

MergeTreeIndexConditionVectorSimilarity::MergeTreeIndexConditionVectorSimilarity(
    const std::optional<VectorSearchParameters> & parameters_,
    const String & index_column_,
    unum::usearch::metric_kind_t metric_kind_,
    ContextPtr context)
    : parameters(parameters_)
    , index_column(index_column_)
    , metric_kind(metric_kind_)
    , expansion_search(context->getSettingsRef()[Setting::hnsw_candidate_list_size_for_search])
    , index_fetch_multiplier(context->getSettingsRef()[Setting::vector_search_index_fetch_multiplier])
    , max_limit(context->getSettingsRef()[Setting::max_limit_for_vector_search_queries])
    , is_rescoring(context->getSettingsRef()[Setting::vector_search_with_rescoring])
{
    static constexpr auto MIN_INDEX_FETCH_MULTIPLIER = 1.0f;
    static constexpr auto MAX_INDEX_FETCH_MULTIPLIER = 1000.0f;

    if (expansion_search == 0)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting 'hnsw_candidate_list_size_for_search' must not be 0");

    if (!std::isfinite(index_fetch_multiplier)
        || index_fetch_multiplier < MIN_INDEX_FETCH_MULTIPLIER || index_fetch_multiplier > MAX_INDEX_FETCH_MULTIPLIER
        || (parameters && !std::isfinite(static_cast<double>(index_fetch_multiplier) * static_cast<double>(parameters->limit))))
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting 'vector_search_index_fetch_multiplier' must be greater or equal to {} and less or equal to {}", MIN_INDEX_FETCH_MULTIPLIER, MAX_INDEX_FETCH_MULTIPLIER);
}

bool MergeTreeIndexConditionVectorSimilarity::mayBeTrueOnGranule(MergeTreeIndexGranulePtr, const UpdatePartialDisjunctionResultFn & /*update_partial_disjunction_result_fn*/) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "mayBeTrueOnGranule is not supported for vector similarity indexes");
}

bool MergeTreeIndexConditionVectorSimilarity::alwaysUnknownOrTrue() const
{
    if (!parameters)
        return true;

    /// The vector similarity index was build on a specific column.
    /// It can only be used if the ORDER BY clause in the SELECT query is against the same column.
    if (parameters->column != index_column)
        return true;

    /// The vector similarity index was build for a specific distance function.
    /// It can only be used if the ORDER BY clause in the SELECT query uses the same distance function.
    if ((parameters->distance_function == "L2Distance" && metric_kind != unum::usearch::metric_kind_t::l2sq_k)
        || (parameters->distance_function == "cosineDistance" && metric_kind != unum::usearch::metric_kind_t::cos_k && metric_kind != unum::usearch::metric_kind_t::hamming_k)
        || (parameters->distance_function == "dotProduct" && metric_kind != unum::usearch::metric_kind_t::ip_k))
            return true;

    return false;
}

NearestNeighbours MergeTreeIndexConditionVectorSimilarity::calculateApproximateNearestNeighbors(MergeTreeIndexGranulePtr granule_) const
{
    if (!parameters)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected vector_search_parameters to be set");

    const auto granule = std::dynamic_pointer_cast<MergeTreeIndexGranuleVectorSimilarity>(granule_);
    if (granule == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Granule has the wrong type");

    const USearchIndexWithSerializationPtr index = granule->index;

    if (parameters->reference_vector.size() != index->dimensions())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "The dimension of the reference vector in the query ({}) does not match the dimension in the index ({})",
            parameters->reference_vector.size(), index->dimensions());

    checkVectorIsSane(
        parameters->reference_vector.data(), parameters->reference_vector.size(),
        granule->scalar_kind, ErrorCodes::INCORRECT_QUERY, "reference vector in the SELECT query");

    /// An index holds at most UInt32 max entries.
    if (parameters->limit > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The LIMIT of a vector search ({}) exceeds the maximum number of entries in a vector similarity index ({}). "
            "Use a smaller LIMIT, or a lower 'max_limit_for_vector_search_queries' so that the query does not use the index",
            parameters->limit, std::numeric_limits<UInt32>::max());

    size_t limit = parameters->limit;
    if (parameters->additional_filters_present || is_rescoring)
    {
        /// Additional filters mean post-filtering which means that matches may be removed. To compensate, allow to fetch more rows by a factor.
        /// Similarly, if rescoring is on, fetch more neighbours from the index and pass them for the final re-ranking by ORDER BY ... LIMIT.
        /// The product is compared with the cap while it is still a double: a LIMIT close to the maximum of UInt64 multiplied by the
        /// factor exceeds the range of size_t, and the conversion of such a value is undefined behavior.
        const double scaled_limit = static_cast<double>(limit) * static_cast<double>(index_fetch_multiplier);
        limit = (scaled_limit >= static_cast<double>(max_limit)) ? max_limit : static_cast<size_t>(scaled_limit);
    }

    /// We want to run the search with the user-provided value for setting hnsw_candidate_list_size_for_search (aka. expansion_search).
    /// The way to do this in USearch is to call index_dense_gt::change_expansion_search. Unfortunately, this introduces a need to
    /// synchronize index access, see https://github.com/unum-cloud/usearch/issues/500. As a workaround, we extended USearch' search method
    /// to accept a custom expansion_add setting. The config value is only used on the fly, i.e. not persisted in the index.
    /// Values above the index size cannot change the result, they would only size the candidate buffers of the search.
    const size_t max_neighbours = index->size();
    auto search_result = index->search(parameters->reference_vector.data(), std::min(limit, max_neighbours),
        USearchIndex::any_thread(), false, std::min(expansion_search, max_neighbours));
    if (!search_result)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Could not search in vector similarity index. Error: {}", search_result.error.release());

    NearestNeighbours result;
    result.rows.resize(search_result.size());
    if (parameters->return_distances)
    {
        result.distances = std::vector<float>(search_result.size());
        search_result.dump_to(result.rows.data(), result.distances.value().data());
    }
    else
    {
        search_result.dump_to(result.rows.data());
    }

    ProfileEvents::increment(ProfileEvents::USearchSearchCount);
    ProfileEvents::increment(ProfileEvents::USearchSearchVisitedMembers, search_result.visited_members);
    ProfileEvents::increment(ProfileEvents::USearchSearchComputedDistances, search_result.computed_distances);

    return result;
}

MergeTreeIndexVectorSimilarity::MergeTreeIndexVectorSimilarity(
    StorageMetadataPtr metadata_snapshot_,
    const IndexDescription & index_,
    UInt64 dimensions_,
    unum::usearch::metric_kind_t metric_kind_,
    unum::usearch::scalar_kind_t scalar_kind_,
    UsearchHnswParams usearch_hnsw_params_)
    : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
    , dimensions(dimensions_)
    , metric_kind(metric_kind_)
    , scalar_kind(scalar_kind_)
    , usearch_hnsw_params(usearch_hnsw_params_)
{
}

MergeTreeIndexGranulePtr MergeTreeIndexVectorSimilarity::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleVectorSimilarity>(index.name, metric_kind, scalar_kind, usearch_hnsw_params);
}

MergeTreeIndexAggregatorPtr MergeTreeIndexVectorSimilarity::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorVectorSimilarity>(index.name, index.sample_block, dimensions, metric_kind, scalar_kind, usearch_hnsw_params);
}

MergeTreeIndexConditionPtr MergeTreeIndexVectorSimilarity::createIndexCondition(const ActionsDAG::Node * /*predicate*/, ContextPtr /*context*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function not supported for vector similarity index");
}

MergeTreeIndexConditionPtr MergeTreeIndexVectorSimilarity::createIndexCondition(const ActionsDAG::Node * /*predicate*/, ContextPtr context, const std::optional<VectorSearchParameters> & parameters) const
{
    const String & index_column = index.column_names[0];
    return std::make_shared<MergeTreeIndexConditionVectorSimilarity>(parameters, index_column, metric_kind, context);
}

MergeTreeIndexPtr vectorSimilarityIndexCreator(StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings)
{
    FieldVector args = getFieldsFromIndexArgumentsAST(index.arguments);
    UInt64 dimensions = args[2].safeGet<UInt64>();

    /// Default parameters:
    unum::usearch::metric_kind_t metric_kind = distanceFunctionToMetricKind.at(args[1].safeGet<String>());
    unum::usearch::scalar_kind_t scalar_kind = unum::usearch::scalar_kind_t::bf16_k;
    UsearchHnswParams usearch_hnsw_params;

    /// Optional parameters:
    const bool has_six_args = (args.size() == 6);
    if (has_six_args)
    {
        scalar_kind = quantizationToScalarKind.at(args[3].safeGet<String>());
        usearch_hnsw_params = {.connectivity  = args[4].safeGet<UInt64>(),
                               .expansion_add = args[5].safeGet<UInt64>()};

        /// Special handling for binary quantization:
        if (scalar_kind == unum::usearch::scalar_kind_t::b1x8_k)
            metric_kind = unum::usearch::metric_kind_t::hamming_k;
    }

    usearch_hnsw_params.deterministic_build = settings[MergeTreeSetting::vector_similarity_index_deterministic_build];

    return std::make_shared<MergeTreeIndexVectorSimilarity>(std::move(metadata_snapshot), index, dimensions, metric_kind, scalar_kind, usearch_hnsw_params);
}

void vectorSimilarityIndexValidator(const IndexDescription & index, bool /*is_stored_definition*/, const MergeTreeSettings & /*settings*/)
{
    FieldVector args = getFieldsFromIndexArgumentsAST(index.arguments);
    const bool has_three_args = (args.size() == 3);
    const bool has_six_args = (args.size() == 6);

    /// Check number and type of arguments
    if (!has_three_args && !has_six_args)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Vector similarity index must have three or six arguments");
    if (args[0].getType() != Field::Types::String)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "First argument of vector similarity index (method) must be of type String");
    if (args[1].getType() != Field::Types::String)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Second argument of vector similarity index (metric) must be of type String");
    if (args[2].getType() != Field::Types::UInt64)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Third argument of vector similarity index (dimensions) must be of type UInt64");
    if (has_six_args)
    {
        if (args[3].getType() != Field::Types::String)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Fourth argument of vector similarity index (quantization) must be of type String");
        if (args[4].getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Fifth argument of vector similarity index (hnsw_max_connections_per_layer) must be of type UInt64");
        if (args[5].getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Sixth argument of vector similarity index (hnsw_candidate_list_size_for_construction) must be of type UInt64");
    }

    /// Check that passed arguments are supported
    if (!methods.contains(args[0].safeGet<String>()))
        throw Exception(ErrorCodes::INCORRECT_DATA, "First argument (method) of vector similarity index is not supported. Supported methods are: {}", joinByComma(methods));
    if (!distanceFunctionToMetricKind.contains(args[1].safeGet<String>()))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Second argument (distance function) of vector similarity index is not supported. Supported distance function are: {}", joinByComma(distanceFunctionToMetricKind));
    if (args[2].safeGet<UInt64>() == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Third argument (dimensions) of vector similarity index must be > 0");
    if (has_six_args)
    {
        if (!quantizationToScalarKind.contains(args[3].safeGet<String>()))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Fourth argument (quantization) of vector similarity index is not supported. Supported quantizations are: {}", joinByComma(quantizationToScalarKind));

        /// More checks for binary quantization
        if (quantizationToScalarKind.at(args[3].safeGet<String>()) == unum::usearch::scalar_kind_t::b1x8_k)
        {
            if (distanceFunctionToMetricKind.at(args[1].safeGet<String>()) != unum::usearch::metric_kind_t::cos_k)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Binary quantization in vector similarity index can only be used with the cosine distance as distance function");
            if (args[2].safeGet<UInt64>() % 8 != 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Binary quantization in vector similarity index requires that the dimension is a multiple of 8");
        }

        /// Call Usearch's own parameter validation method for HNSW-specific parameters
        UInt64 connectivity = args[4].safeGet<UInt64>();
        UInt64 expansion_add = args[5].safeGet<UInt64>();
        UInt64 expansion_search = default_expansion_search;
        unum::usearch::index_dense_config_t config(connectivity, expansion_add, expansion_search);
        if (auto error = config.validate(); error)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid parameters passed to vector similarity index. Error: {}", error.release());

        if (connectivity > max_hnsw_max_connections_per_layer)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Fifth argument (hnsw_max_connections_per_layer) of vector similarity index must not be greater than {}", max_hnsw_max_connections_per_layer);
        if (expansion_add > max_hnsw_candidate_list_size_for_construction)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Sixth argument (hnsw_candidate_list_size_for_construction) of vector similarity index must not be greater than {}", max_hnsw_candidate_list_size_for_construction);
    }

    /// Check that the index is created on a single column
    if (index.column_names.size() != 1 || index.data_types.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_NUMBER_OF_COLUMNS, "Vector similarity index must be created on a single column");

    /// Check that the data type is Array(Float32|Float64|BFloat16)
    DataTypePtr data_type = index.sample_block.getDataTypes()[0];
    const auto * data_type_array = typeid_cast<const DataTypeArray *>(data_type.get());
    if (!data_type_array)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Vector similarity index can only be created on columns of type Array(Float32|Float64|BFloat16)");
    TypeIndex nested_type_index = data_type_array->getNestedType()->getTypeId();
    WhichDataType which(nested_type_index);
    if (!which.isNativeFloat() && !which.isBFloat16())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Vector similarity index can only be created on columns of type Array(Float32|Float64|BFloat16)");
}

}

#endif
