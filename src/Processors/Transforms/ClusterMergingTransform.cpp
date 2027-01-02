#include <Processors/Transforms/ClusterMergingTransform.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>
#include <Common/Arena.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/iota.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <Processors/Port.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <Core/AccurateComparison.h>


#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <numbers>
#include <numeric>
#include <span>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Direct `static_cast<Int64>` on out-of-range `Float64` is UB; this guards it.
Int64 safeFloorToInt64(Float64 v)
{
    if (!std::isfinite(v))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER: cluster key is not finite (value = {})", v);

    Int64 result = 0;
    if (!accurate::convertNumeric<Float64, Int64, /*strict=*/false>(std::floor(v), result))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER: cluster key produces an out-of-range bucket id "
            "(value = {}); use a larger distance or a narrower key type", v);
    return result;
}

/// `floor(value / step)` is only a reliable integer bucket/cell index while the quotient
/// stays inside Float64's exact-integer range. Past `2^53` the quotient's ULP exceeds 1,
/// so two keys farther apart than the distance can round to the same bucket / cell and be
/// merged unconditionally (Phase A merges same-bucket rows without a distance check). Reject
/// such inputs instead of silently misclustering, mirroring the range guard in `readClusterValues`.
void checkBucketQuotientPrecision(Float64 max_abs_value, Float64 step)
{
    constexpr Float64 FLOAT64_EXACT_INT_LIMIT = static_cast<Float64>(UInt64{1} << 53);
    if (step > 0 && max_abs_value / step >= FLOAT64_EXACT_INT_LIMIT)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER: the cluster-key magnitude is too large relative to the "
            "distance; the bucket/cell index floor(key / step) would exceed the Float64 exact-integer "
            "limit (2^53) and could merge keys that are farther apart than the distance. "
            "Use a larger distance or a narrower cluster-key range.");
}

struct BucketState
{
    /// Row that accumulates the bucket's merged aggregate state. It is kept equal to the row
    /// with the smallest cluster key in the bucket, so the emitted cluster representative (key
    /// and any order-sensitive aggregate such as `any`) is deterministic regardless of input
    /// (Aggregator hash-table) order. When a smaller key arrives, the running state is folded
    /// into the new row and `leader_row_index` is repointed at it.
    size_t leader_row_index;
    Int64 bucket_id;
    Float64 min_cluster_key;
    Float64 max_cluster_key;
    bool alive = true;
};

/// The aggregate states are the columns of the input named as the aggregates in `states_header`,
/// which has the keys first and then the aggregates.
ColumnsMask makeAggregatesMask(const Block & header, const Aggregator::Params & params)
{
    ColumnsMask mask(header.columns());
    for (size_t i = params.keys_size; i < params.states_header.columns(); ++i)
        mask[header.getPositionByName(params.states_header.getByPosition(i).name)] = true;
    return mask;
}

void mergeAggregateStates(
    MutableColumns & merged_columns,
    const ColumnsMask & aggregates_mask,
    size_t dst,
    size_t src)
{
    for (size_t col_idx = 0; col_idx < merged_columns.size(); ++col_idx)
    {
        if (!aggregates_mask[col_idx])
            continue;

        auto * agg_col = typeid_cast<ColumnAggregateFunction *>(merged_columns[col_idx].get());
        if (!agg_col)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ColumnAggregateFunction");

        auto & data = agg_col->getData();
        const auto & func = agg_col->getAggregateFunction();

        /// A zero-size-state aggregate (e.g. `AggregateFunctionNothing`, produced by `min(NULL)`,
        /// `max(NULL)`, `any(NULL)` and friends) has nothing to accumulate, so merging is a no-op.
        /// It also cannot be given distinct per-row states: a zero-byte arena allocation does not
        /// advance the arena, so every row's state pointer aliases the same address (which
        /// `ensureAggregateStateOwnership` cannot de-alias either). Skip it, both because the merge
        /// is unnecessary and because `IAggregateFunction::merge` asserts the source and destination
        /// states do not alias.
        if (func->sizeOfData() == 0)
            continue;

        /// `groupArray`-family aggregates allocate during `merge`; passing nullptr would
        /// dereference null on reallocation. The arena is owned by `agg_col`.
        func->merge(data[dst], data[src], &agg_col->createOrGetArena());
    }
}

/// The transform folds aggregate states together in place (`func->merge(data[dst], data[src])`).
/// `ColumnAggregateFunction` state ownership cannot be shared per individual row (only for the
/// whole column), and right after `merged_columns` is assembled two rows may even alias the same
/// state pointer, which trips the `place != rhs` assertion in `IAggregateFunction::merge`. Take
/// unique ownership of every state up front so in-place merges are safe and self-merge is impossible.
void ensureAggregateStateOwnership(
    MutableColumns & merged_columns,
    const ColumnsMask & aggregates_mask)
{
    for (size_t col_idx = 0; col_idx < merged_columns.size(); ++col_idx)
    {
        if (!aggregates_mask[col_idx])
            continue;

        auto * agg_col = typeid_cast<ColumnAggregateFunction *>(merged_columns[col_idx].get());
        if (!agg_col)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ColumnAggregateFunction");

        agg_col->ensureOwnership();
    }
}

/// Exact identity of the ordinary (non-cluster) `GROUP BY` keys of every row.
/// Upstream `Aggregator` distinguishes groups by the exact (serialized) key values, while
/// `IColumn::compareAt` is not an equality test for every type: it treats all aggregate function
/// states as equal (also inside `Variant` and `Dynamic`), and it treats distinct NaN payloads and
/// `-0.0` / `+0.0` as equal. Two rows may only be merged when their ordinary keys are exactly the
/// same, so equality and hashing use the serialized keys. Ordering uses `compareAt` first (to keep
/// the natural order of the ordinary keys) and the serialized keys as a tie-breaker, so rows with
/// the same identity stay adjacent after sorting.
class OrdinaryKeysIdentity
{
public:
    OrdinaryKeysIdentity(const MutableColumns & columns_, VectorWithMemoryTracking<size_t> positions_, size_t rows)
        : columns(columns_), positions(std::move(positions_))
    {
        if (positions.empty())
            return;

        keys.resize(rows);
        for (size_t row = 0; row < rows; ++row)
        {
            const char * begin = nullptr;
            size_t size = 0;
            for (size_t pos : positions)
                size += columns[pos]->serializeValueIntoArena(row, arena, begin, nullptr).size();
            keys[row] = std::string_view(begin, size);
        }
    }

    [[nodiscard]] bool equals(size_t a, size_t b) const
    {
        return positions.empty() || keys[a] == keys[b];
    }

    void updateHash(size_t row, SipHash & hash) const
    {
        if (positions.empty())
            return;
        hash.update(keys[row].size());
        hash.update(keys[row].data(), keys[row].size());
    }

    [[nodiscard]] int compare(size_t a, size_t b) const
    {
        for (size_t pos : positions)
        {
            int cmp = columns[pos]->compareAt(a, b, *columns[pos], 1);
            if (cmp != 0)
                return cmp;
        }
        if (positions.empty())
            return 0;
        return keys[a].compare(keys[b]);
    }

private:
    const MutableColumns & columns;
    const VectorWithMemoryTracking<size_t> positions;
    Arena arena;
    VectorWithMemoryTracking<std::string_view> keys;
};

UInt64 computeBucketHash(
    const OrdinaryKeysIdentity & ordinary_keys,
    size_t row,
    Int64 bucket_id)
{
    SipHash hash;
    ordinary_keys.updateHash(row, hash);
    hash.update(bucket_id);
    return hash.get64();
}

constexpr bool USE_BUCKET_OPTIMIZATION = true;

/// `getFloat64` loses precision past 2^53 for `UInt64`/`Int64`/`DateTime64`/`Time64`,
/// which can split numerically-adjacent values into different buckets. Translate by
/// the column minimum so values fit Float64's 53-bit integer-exact range; throw if
/// the post-translation range still exceeds 2^53.
/// A cluster key declared as `LowCardinality(T)` keeps its wrapper through aggregation, but
/// every value reader below dispatches on the physical type (`ColumnVector`, `ColumnDecimal`,
/// contiguous string data). Materialize the key column once and read it through the unwrapped
/// type; the merged output columns keep their original `LowCardinality` form, so the result
/// type of the query is unaffected.
struct ClusterKeyView
{
    /// Keeps the materialized column alive when the key was `LowCardinality`.
    ColumnPtr materialized;
    const IColumn * column = nullptr;
    DataTypePtr type;
};

ClusterKeyView makeClusterKeyView(const IColumn & column, const DataTypePtr & type)
{
    if (!type->lowCardinality())
        return {nullptr, &column, type};

    ClusterKeyView view;
    view.materialized = column.convertToFullColumnIfLowCardinality();
    view.column = view.materialized.get();
    view.type = removeLowCardinality(type);
    return view;
}

/// `to - from` for `from <= to`, computed without signed or unsigned overflow:
/// the distance between two `Int64` values always fits `UInt64`.
UInt64 int64Distance(Int64 from, Int64 to)
{
    if (from >= 0 || to < 0)
        return static_cast<UInt64>(to - from);
    /// `from < 0 <= to`: add the magnitude of `from`, which is at most 2^63.
    return static_cast<UInt64>(to) + (~static_cast<UInt64>(from) + 1);
}

void readClusterValues(
    const IColumn & col,
    const DataTypePtr & type,
    size_t total_rows,
    VectorWithMemoryTracking<Float64> & out)
{
    out.resize(total_rows);

    if (total_rows == 0)
        return;

    WhichDataType which(type);

    auto throw_range = [&](UInt64 range)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER: 64-bit integer cluster-key value range ({}) "
            "exceeds Float64 exact-integer limit (2^53). Use a narrower key type or "
            "pre-normalize the values.",
            range);
    };

    constexpr UInt64 FLOAT64_EXACT_INT_LIMIT = UInt64{1} << 53;

    if (which.isUInt64())
    {
        const auto & data = assert_cast<const ColumnVector<UInt64> &>(col).getData();
        UInt64 min_val = data[0];
        UInt64 max_val = data[0];
        for (size_t i = 1; i < total_rows; ++i)
        {
            min_val = std::min(min_val, data[i]);
            max_val = std::max(max_val, data[i]);
        }
        UInt64 range = max_val - min_val;
        if (range >= FLOAT64_EXACT_INT_LIMIT)
            throw_range(range);
        for (size_t i = 0; i < total_rows; ++i)
            out[i] = static_cast<Float64>(data[i] - min_val);
        return;
    }

    if (which.isInt64())
    {
        const auto & data = assert_cast<const ColumnVector<Int64> &>(col).getData();
        Int64 min_val = data[0];
        Int64 max_val = data[0];
        for (size_t i = 1; i < total_rows; ++i)
        {
            min_val = std::min(min_val, data[i]);
            max_val = std::max(max_val, data[i]);
        }
        UInt64 range = int64Distance(min_val, max_val);
        if (range >= FLOAT64_EXACT_INT_LIMIT)
            throw_range(range);
        for (size_t i = 0; i < total_rows; ++i)
            out[i] = static_cast<Float64>(int64Distance(min_val, data[i]));
        return;
    }

    /// `DateTime64` / `Time64` are `Decimal64`-backed by an `Int64` tick count;
    /// `WITH CLUSTER d` is interpreted as `d` native ticks for these types (one microsecond
    /// for `DateTime64(6)`), unlike `now64(6) + 1`, which adds one second.
    auto translate_decimal64_backed = [&](const auto & data)
    {
        Int64 min_val = data[0].value;
        Int64 max_val = data[0].value;
        for (size_t i = 1; i < total_rows; ++i)
        {
            min_val = std::min(min_val, data[i].value);
            max_val = std::max(max_val, data[i].value);
        }
        UInt64 range = int64Distance(min_val, max_val);
        if (range >= FLOAT64_EXACT_INT_LIMIT)
            throw_range(range);
        for (size_t i = 0; i < total_rows; ++i)
            out[i] = static_cast<Float64>(int64Distance(min_val, data[i].value));
    };

    if (which.isDateTime64())
    {
        translate_decimal64_backed(assert_cast<const ColumnDecimal<DateTime64> &>(col).getData());
        return;
    }

    if (which.isTime64())
    {
        translate_decimal64_backed(assert_cast<const ColumnDecimal<Time64> &>(col).getData());
        return;
    }

    /// `+ 0.0` canonicalizes `-0.0` → `+0.0` so numerically equal values share a value.
    for (size_t i = 0; i < total_rows; ++i)
        out[i] = col.getFloat64(i) + 0.0;
}

/// Fill `out` with a collision-free `Int64` bucket key per row for the `distance == 0`
/// exact-match path. Unlike `readClusterValues`, this never routes wide 64-bit keys through
/// `Float64` and never applies the `2^53` range guard: at distance 0 no arithmetic is
/// performed, so keys only ever need to be compared for exact equality, and the guard (which
/// exists because `Float64` cannot represent a wide 64-bit range exactly) would otherwise
/// reject perfectly valid exact-match queries with `BAD_ARGUMENTS`.
/// `UInt64` / `Int64` / `DateTime64` / `Time64` keep their exact 64-bit representation, `Float32` /
/// `BFloat16` keep their own bits (with `-0.0` canonicalized); every other supported type (narrow
/// integers, `Date` / `Date32`, `DateTime`, `Time`, and `Float64`)
/// fits `Float64`'s exact-integer range, so a canonicalized (`+ 0.0`, which merges `-0.0` and
/// `+0.0` into one cluster) bit-cast is exact for them. A column has a single type per query,
/// so these key spaces never overlap.
void readExactBucketKeys(
    const IColumn & col,
    const DataTypePtr & type,
    size_t total_rows,
    VectorWithMemoryTracking<Int64> & out)
{
    out.resize(total_rows);

    if (total_rows == 0)
        return;

    WhichDataType which(type);
    static_assert(sizeof(Int64) == sizeof(Float64));

    if (which.isUInt64())
    {
        const auto & data = assert_cast<const ColumnVector<UInt64> &>(col).getData();
        for (size_t i = 0; i < total_rows; ++i)
        {
            Int64 key = 0;
            std::memcpy(&key, &data[i], sizeof(Int64));
            out[i] = key;
        }
        return;
    }

    if (which.isInt64())
    {
        const auto & data = assert_cast<const ColumnVector<Int64> &>(col).getData();
        for (size_t i = 0; i < total_rows; ++i)
            out[i] = data[i];
        return;
    }

    if (which.isDateTime64())
    {
        const auto & data = assert_cast<const ColumnDecimal<DateTime64> &>(col).getData();
        for (size_t i = 0; i < total_rows; ++i)
            out[i] = data[i].value;
        return;
    }

    if (which.isTime64())
    {
        const auto & data = assert_cast<const ColumnDecimal<Time64> &>(col).getData();
        for (size_t i = 0; i < total_rows; ++i)
            out[i] = data[i].value;
        return;
    }

    /// `Float32` and `BFloat16` keep their own bits: converting them to `Float64` quiets a signaling NaN,
    /// which would merge it with the quiet NaN of the same payload, while the exact `GROUP BY` keeps
    /// them apart. Only `-0.0` is canonicalized to `+0.0`.
    auto read_narrow_float_bits = [&]<typename Bits>(const auto & data)
    {
        using T = std::decay_t<decltype(data[0])>;
        static_assert(sizeof(T) == sizeof(Bits));
        for (size_t i = 0; i < total_rows; ++i)
        {
            T v = data[i];
            if (v == T(0))
                v = T(0);
            Bits bits = 0;
            std::memcpy(&bits, &v, sizeof(Bits));
            out[i] = bits;
        }
    };

    if (which.isFloat32())
    {
        read_narrow_float_bits.template operator()<UInt32>(assert_cast<const ColumnVector<Float32> &>(col).getData());
        return;
    }

    if (which.isBFloat16())
    {
        read_narrow_float_bits.template operator()<UInt16>(assert_cast<const ColumnVector<BFloat16> &>(col).getData());
        return;
    }

    /// Remaining supported types fit Float64's exact-integer range; canonicalize `-0.0`.
    /// Compare with zero instead of adding `0.0`: the addition quiets a signaling NaN and could
    /// merge it with the quiet NaN that has the same payload.
    for (size_t i = 0; i < total_rows; ++i)
    {
        Float64 v = col.getFloat64(i);
        if (v == 0.0)
            v = 0.0;
        Int64 key = 0;
        std::memcpy(&key, &v, sizeof(Int64));
        out[i] = key;
    }
}

/// `-0.0` and `+0.0` are distinct exact groups whose keys compare equal, so the cluster
/// representative chosen among them would depend on the input order. Prefer `+0.0`, so the emitted
/// key does not depend on the order of the groups. Whether row `a` should replace row `b` as the
/// representative when their keys compare equal.
bool isPreferredOnEqualClusterKey(const IColumn & col, const DataTypePtr & type, size_t a, size_t b)
{
    if (!WhichDataType(type).isFloat())
        return false;
    return !std::signbit(col.getFloat64(a)) && std::signbit(col.getFloat64(b));
}

}

ClusterMergingTransform::ClusterMergingTransform(
    SharedHeader header_,
    AggregatingTransformParamsPtr params_,
    Names cluster_key_names_,
    Float64 cluster_distance_,
    size_t dimensions_)
    : IAccumulatingTransform(header_, std::make_shared<const Block>(params_->getHeader()))
    , params(std::move(params_))
    , cluster_key_names(std::move(cluster_key_names_))
    , cluster_distance(cluster_distance_)
    , dimensions(dimensions_)
    , aggregates_mask(makeAggregatesMask(input.getHeader(), params->params))
{
    if (dimensions != 1 && dimensions != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ClusterMergingTransform supports only 1 or 2 dimensions, got {}", dimensions);
    if (cluster_key_names.size() != dimensions)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "ClusterMergingTransform expects {} key names for {}D, got {}",
            dimensions, dimensions, cluster_key_names.size());
    if (!std::isfinite(cluster_distance) || cluster_distance < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER distance must be a non-negative finite number, got {}",
            cluster_distance);
}

void ClusterMergingTransform::consume(Chunk chunk)
{
    consumed_chunks.emplace_back(std::move(chunk));
}

Chunk ClusterMergingTransform::generate()
{
    if (generated)
        return {};

    generated = true;

    if (consumed_chunks.empty())
        return {};

    if (dimensions == 2)
        return generate2D();

    const auto & header = input.getHeader();
    size_t cluster_key_pos = header.getPositionByName(cluster_key_names[0]);
    if (isStringOrFixedString(removeLowCardinality(header.getByPosition(cluster_key_pos).type)))
        return generateString();

    return generate1D();
}

Chunk ClusterMergingTransform::generate1D()
{
    const auto & header = input.getHeader();
    size_t num_columns = header.columns();

    MutableColumns merged_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        merged_columns[i] = header.getByPosition(i).column->cloneEmpty();

    size_t total_rows = 0;
    for (auto & chunk : consumed_chunks)
    {
        auto chunk_columns = chunk.detachColumns();
        for (size_t i = 0; i < num_columns; ++i)
            merged_columns[i]->insertRangeFrom(*chunk_columns[i], 0, chunk_columns[i]->size());
        total_rows += chunk_columns[0]->size();
    }
    consumed_chunks.clear();

    if (total_rows == 0)
        return {};

    ensureAggregateStateOwnership(merged_columns, aggregates_mask);

    size_t cluster_key_pos = header.getPositionByName(cluster_key_names[0]);

    VectorWithMemoryTracking<size_t> non_cluster_key_positions;
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (!aggregates_mask[i] && i != cluster_key_pos)
            non_cluster_key_positions.push_back(i);
    }
    const OrdinaryKeysIdentity ordinary_keys(merged_columns, std::move(non_cluster_key_positions), total_rows);

    if constexpr (!USE_BUCKET_OPTIMIZATION)
    {
        /// Reference O(n log n) sort-merge implementation, kept around for benchmarks.
        VectorWithMemoryTracking<size_t> row_order(total_rows);
        iota(row_order.data(), row_order.size(), size_t{0});

        std::sort(row_order.begin(), row_order.end(), [&](size_t a, size_t b)
        {
            int cmp = ordinary_keys.compare(a, b);
            if (cmp != 0)
                return cmp < 0;
            return merged_columns[cluster_key_pos]->compareAt(a, b, *merged_columns[cluster_key_pos], 1) < 0;
        });

        VectorWithMemoryTracking<bool> alive(total_rows, true);
        VectorWithMemoryTracking<Float64> max_cluster(total_rows);
        for (size_t i = 0; i < total_rows; ++i)
            max_cluster[i] = merged_columns[cluster_key_pos]->getFloat64(row_order[i]);

        for (size_t i = 1; i < total_rows; ++i)
        {
            size_t prev = i - 1;
            while (prev < total_rows && !alive[prev])
            {
                if (prev == 0) break;
                --prev;
            }
            if (prev >= total_rows || !alive[prev])
                continue;

            size_t prev_row = row_order[prev];
            size_t curr_row = row_order[i];

            if (!ordinary_keys.equals(prev_row, curr_row))
                continue;

            Float64 curr_val = merged_columns[cluster_key_pos]->getFloat64(curr_row);
            if (curr_val - max_cluster[prev] <= cluster_distance)
            {
                mergeAggregateStates(merged_columns, aggregates_mask, prev_row, curr_row);
                max_cluster[prev] = std::max(max_cluster[prev], curr_val);
                alive[i] = false;
            }
        }

        size_t result_rows = 0;
        for (bool a : alive)
            if (a) ++result_rows;

        MutableColumns result_columns(num_columns);
        for (size_t i = 0; i < num_columns; ++i)
            result_columns[i] = merged_columns[i]->cloneEmpty();

        for (size_t i = 0; i < total_rows; ++i)
        {
            if (alive[i])
            {
                for (size_t col_idx = 0; col_idx < num_columns; ++col_idx)
                    result_columns[col_idx]->insertFrom(*merged_columns[col_idx], row_order[i]);
            }
        }

        Chunk result(std::move(result_columns), result_rows);
        finalizeChunk(result, aggregates_mask, output.getHeader());
        return result;
    }

    /// Phase A: bucket each row by `floor(cluster_key / distance)`. Rows sharing a bucket
    /// are unconditionally within `distance` of each other.
    VectorWithMemoryTracking<BucketState> buckets;
    /// On a hash hit we still verify `bucket_id` and the non-cluster key values before
    /// merging — guards against SipHash collisions.
    UnorderedMapWithMemoryTracking<UInt64, InlinedVectorWithMemoryTracking<size_t, 1>> bucket_map;

    /// At `distance > 0` we bucket by `floor(cluster_key / distance)`, which needs the keys in
    /// Float64's exact-integer range (hence the translation and the `2^53` guards). At
    /// `distance == 0` we bucket by exact equality only, so we read collision-free integer keys
    /// directly and skip the Float64 translation entirely — otherwise wide 64-bit keys would be
    /// wrongly rejected with `BAD_ARGUMENTS` even though no arithmetic is needed.
    VectorWithMemoryTracking<Float64> cluster_vals;
    VectorWithMemoryTracking<Int64> exact_bucket_ids;
    const auto key_view = makeClusterKeyView(*merged_columns[cluster_key_pos],
                                             header.getByPosition(cluster_key_pos).type);
    if (cluster_distance > 0)
    {
        readClusterValues(*key_view.column, key_view.type, total_rows, cluster_vals);
        Float64 max_abs = 0;
        for (size_t i = 0; i < total_rows; ++i)
            max_abs = std::max(max_abs, std::fabs(cluster_vals[i]));
        checkBucketQuotientPrecision(max_abs, cluster_distance);
    }
    else
        readExactBucketKeys(*key_view.column, key_view.type, total_rows, exact_bucket_ids);

    for (size_t i = 0; i < total_rows; ++i)
    {
        Int64 bucket_id = 0;
        /// `min/max_cluster_key` bound each bucket for the `distance > 0` cross-bucket range
        /// check. At `distance == 0` every row in a bucket shares an identical key, so the
        /// bounds are unused (Phase B is skipped), and the leader changes only between signed zeros.
        Float64 cluster_val = 0.0;
        if (cluster_distance > 0)
        {
            cluster_val = cluster_vals[i];
            bucket_id = safeFloorToInt64(cluster_val / cluster_distance);
        }
        else
            bucket_id = exact_bucket_ids[i];

        UInt64 hash = computeBucketHash(ordinary_keys, i, bucket_id);

        auto & candidates = bucket_map[hash];
        size_t found = std::numeric_limits<size_t>::max();
        for (size_t cand : candidates)
        {
            const auto & cand_bucket = buckets[cand];
            if (cand_bucket.bucket_id != bucket_id)
                continue;
            if (ordinary_keys.equals(cand_bucket.leader_row_index, i))
            {
                found = cand;
                break;
            }
        }

        if (found != std::numeric_limits<size_t>::max())
        {
            auto & bucket = buckets[found];
            if (cluster_val < bucket.min_cluster_key
                || (cluster_val == bucket.min_cluster_key
                    && isPreferredOnEqualClusterKey(*key_view.column, key_view.type, i, bucket.leader_row_index)))
            {
                /// New minimum key: row `i` becomes the accumulator and absorbs the running state.
                mergeAggregateStates(merged_columns, aggregates_mask, i, bucket.leader_row_index);
                bucket.leader_row_index = i;
                bucket.min_cluster_key = cluster_val;
            }
            else
            {
                mergeAggregateStates(merged_columns, aggregates_mask, bucket.leader_row_index, i);
            }
            bucket.max_cluster_key = std::max(bucket.max_cluster_key, cluster_val);
        }
        else
        {
            size_t idx = buckets.size();
            buckets.push_back({i, bucket_id, cluster_val, cluster_val, true});
            candidates.push_back(idx);
        }
    }

    /// Phase B: sort buckets by `(non_cluster_keys, bucket_id)`, then merge adjacent
    /// buckets whose `[min, max]` ranges are within `cluster_distance`.
    VectorWithMemoryTracking<size_t> bucket_order(buckets.size());
    iota(bucket_order.data(), bucket_order.size(), size_t{0});

    std::sort(bucket_order.begin(), bucket_order.end(), [&](size_t a, size_t b)
    {
        size_t row_a = buckets[a].leader_row_index;
        size_t row_b = buckets[b].leader_row_index;

        int cmp = ordinary_keys.compare(row_a, row_b);
        if (cmp != 0)
            return cmp < 0;
        return buckets[a].bucket_id < buckets[b].bucket_id;
    });

    /// `distance == 0` already merged identical values in Phase A; no cross-bucket pass.
    if (cluster_distance > 0)
    {
        /// `prev_idx` is the last surviving bucket: every bucket either folds into it and dies,
        /// or survives and becomes the new `prev_idx`, so the pass stays linear.
        size_t prev_idx = bucket_order.empty() ? 0 : bucket_order[0];
        for (size_t i = 1; i < bucket_order.size(); ++i)
        {
            size_t curr_idx = bucket_order[i];
            auto & curr = buckets[curr_idx];
            auto & prev = buckets[prev_idx];

            bool same_non_cluster = ordinary_keys.equals(prev.leader_row_index, curr.leader_row_index);

            /// Compare the gap rather than `prev.max_cluster_key + cluster_distance`: the sum can
            /// round up onto `curr.min_cluster_key` and merge keys farther apart than the distance.
            if (same_non_cluster && curr.min_cluster_key - prev.max_cluster_key <= cluster_distance)
            {
                /// `bucket_order` is sorted by `bucket_id`, so `prev` holds the smaller keys and
                /// its accumulator already carries the cluster minimum; fold `curr` into it.
                mergeAggregateStates(merged_columns, aggregates_mask, prev.leader_row_index, curr.leader_row_index);
                prev.max_cluster_key = std::max(prev.max_cluster_key, curr.max_cluster_key);
                curr.alive = false;
            }
            else
                prev_idx = curr_idx;
        }
    }

    size_t result_rows = 0;
    for (auto & bucket : buckets)
        if (bucket.alive)
            ++result_rows;

    MutableColumns result_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        result_columns[i] = merged_columns[i]->cloneEmpty();

    for (size_t idx : bucket_order)
    {
        if (buckets[idx].alive)
        {
            /// The accumulator row holds the merged state and is the cluster's min-key row,
            /// so the whole representative row is emitted from it.
            for (size_t col_idx = 0; col_idx < num_columns; ++col_idx)
                result_columns[col_idx]->insertFrom(*merged_columns[col_idx], buckets[idx].leader_row_index);
        }
    }

    Chunk result(std::move(result_columns), result_rows);
    finalizeChunk(result, aggregates_mask, output.getHeader());
    return result;
}

namespace
{

/// Union-find with path compression + union-by-size.
struct DisjointSetUnion
{
    VectorWithMemoryTracking<size_t> parent;
    VectorWithMemoryTracking<size_t> size;

    explicit DisjointSetUnion(size_t n) : parent(n), size(n, 1)
    {
        iota(parent.data(), parent.size(), size_t{0});
    }

    size_t find(size_t x)
    {
        while (parent[x] != x)
        {
            parent[x] = parent[parent[x]];
            x = parent[x];
        }
        return x;
    }

    void unite(size_t a, size_t b)
    {
        a = find(a);
        b = find(b);
        if (a == b)
            return;
        if (size[a] < size[b])
            std::swap(a, b);
        parent[b] = a;
        size[a] += size[b];
    }
};

/// Whether the byte-level Levenshtein distance between `a` and `b` is at most `max_edits`.
/// Only the diagonal band of width `2 * max_edits + 1` of the dynamic-programming matrix can
/// hold values within the bound, so a comparison costs `O(min(|a|, |b|) * max_edits)` instead of
/// `O(|a| * |b|)`, and it stops as soon as a whole row exceeds the bound. `processor` is polled
/// once per row so that cancelling the query interrupts even a single long comparison.
bool isWithinEditDistance(std::string_view a, std::string_view b, size_t max_edits, const IProcessor & processor)
{
    if (a.size() < b.size())
        std::swap(a, b);
    const size_t m = a.size();
    const size_t n = b.size();
    if (m - n > max_edits)
        return false;
    if (max_edits >= m)
        return true;

    /// Values above `max_edits` are saturated to `inf`, which marks cells outside the band too.
    const size_t inf = max_edits + 1;
    VectorWithMemoryTracking<size_t> prev(n + 1);
    VectorWithMemoryTracking<size_t> curr(n + 1);
    for (size_t j = 0; j <= n; ++j)
        prev[j] = std::min(j, inf);

    for (size_t i = 1; i <= m; ++i)
    {
        if (processor.isCancelled())
            return false;

        const size_t lo = i > max_edits ? i - max_edits : 1;
        const size_t hi = std::min(n, i + max_edits);
        if (lo > hi)
            return false;

        curr[lo - 1] = lo == 1 ? std::min(i, inf) : inf;
        size_t row_min = curr[lo - 1];
        for (size_t j = lo; j <= hi; ++j)
        {
            const size_t substitution = prev[j - 1] + (a[i - 1] != b[j - 1]);
            const size_t value = std::min({substitution, curr[j - 1] + 1, prev[j] + 1, inf});
            curr[j] = value;
            row_min = std::min(row_min, value);
        }
        /// The next row reads `prev[hi + 1]`, which lies outside this row's band.
        if (hi < n)
            curr[hi + 1] = inf;

        if (row_min > max_edits)
            return false;
        std::swap(prev, curr);
    }
    return prev[n] <= max_edits;
}

struct CellState
{
    size_t leader_row_index;
    Int64 cx;
    Int64 cy;
    VectorWithMemoryTracking<size_t> row_indices;
    Float64 min_x;
    Float64 max_x;
    Float64 min_y;
    Float64 max_y;
};

UInt64 computeCellHash(
    const OrdinaryKeysIdentity & ordinary_keys,
    size_t row,
    Int64 cx,
    Int64 cy)
{
    SipHash hash;
    ordinary_keys.updateHash(row, hash);
    hash.update(cx);
    hash.update(cy);
    return hash.get64();
}

}

Chunk ClusterMergingTransform::generate2D()
{
    const auto & header = input.getHeader();
    size_t num_columns = header.columns();

    MutableColumns merged_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        merged_columns[i] = header.getByPosition(i).column->cloneEmpty();

    size_t total_rows = 0;
    for (auto & chunk : consumed_chunks)
    {
        auto chunk_columns = chunk.detachColumns();
        for (size_t i = 0; i < num_columns; ++i)
            merged_columns[i]->insertRangeFrom(*chunk_columns[i], 0, chunk_columns[i]->size());
        total_rows += chunk_columns[0]->size();
    }
    consumed_chunks.clear();

    if (total_rows == 0)
        return {};

    ensureAggregateStateOwnership(merged_columns, aggregates_mask);

    /// The analyzer flattens the tuple `(x, y)` into two scalar aggregation keys upstream.
    size_t x_pos = header.getPositionByName(cluster_key_names[0]);
    size_t y_pos = header.getPositionByName(cluster_key_names[1]);

    const IColumn & x_col = *merged_columns[x_pos];
    const IColumn & y_col = *merged_columns[y_pos];

    VectorWithMemoryTracking<size_t> non_cluster_key_positions;
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (!aggregates_mask[i] && i != x_pos && i != y_pos)
            non_cluster_key_positions.push_back(i);
    }
    const OrdinaryKeysIdentity ordinary_keys(merged_columns, std::move(non_cluster_key_positions), total_rows);

    const Float64 d = cluster_distance;
    const Float64 a = d / std::numbers::sqrt2;   /// Cell side; cell diagonal == d.

    /// Phase A: bucket each row into a cell of side `a`. Two rows in the same cell are
    /// unconditionally within `d` of each other (the cell diagonal equals `d`).
    VectorWithMemoryTracking<CellState> cells;
    /// On a hash hit we still verify `(cx, cy)` and the non-cluster keys — guards SipHash collisions.
    UnorderedMapWithMemoryTracking<UInt64, InlinedVectorWithMemoryTracking<size_t, 1>> cell_map;

    auto lookup_cell = [&](Int64 cx, Int64 cy, size_t probe_row, UInt64 h) -> size_t
    {
        auto it = cell_map.find(h);
        if (it == cell_map.end())
            return std::numeric_limits<size_t>::max();
        for (size_t cand : it->second)
        {
            const auto & cell = cells[cand];
            if (cell.cx != cx || cell.cy != cy)
                continue;
            if (ordinary_keys.equals(cell.leader_row_index, probe_row))
                return cand;
        }
        return std::numeric_limits<size_t>::max();
    };

    /// As in `generate1D`, the Float64 coordinates (and their range guard) are only needed for
    /// the `d > 0` cell arithmetic. At `d == 0` we bucket by exact per-axis equality, so we read
    /// collision-free integer keys directly and skip the lossy Float64 translation.
    VectorWithMemoryTracking<Float64> x_vals;
    VectorWithMemoryTracking<Float64> y_vals;
    VectorWithMemoryTracking<Int64> x_exact;
    VectorWithMemoryTracking<Int64> y_exact;
    const auto x_view = makeClusterKeyView(x_col, header.getByPosition(x_pos).type);
    const auto y_view = makeClusterKeyView(y_col, header.getByPosition(y_pos).type);
    if (d > 0)
    {
        readClusterValues(*x_view.column, x_view.type, total_rows, x_vals);
        readClusterValues(*y_view.column, y_view.type, total_rows, y_vals);

        /// The cell index is `floor(coord / a)`, so guard the coordinate/cell-side ratio.
        Float64 max_abs_coord = 0;
        for (size_t i = 0; i < total_rows; ++i)
        {
            max_abs_coord = std::max(max_abs_coord, std::fabs(x_vals[i]));
            max_abs_coord = std::max(max_abs_coord, std::fabs(y_vals[i]));
        }
        checkBucketQuotientPrecision(max_abs_coord, a);
    }
    else
    {
        readExactBucketKeys(*x_view.column, x_view.type, total_rows, x_exact);
        readExactBucketKeys(*y_view.column, y_view.type, total_rows, y_exact);
    }

    for (size_t i = 0; i < total_rows; ++i)
    {
        Int64 cx = 0;
        Int64 cy = 0;
        /// `min/max_[xy]` bound each cell for the `d > 0` neighbor search; at `d == 0` every row
        /// in a cell shares its exact coordinates, so the bounds are unused (Phase B is skipped)
        /// and the leader stays the first row seen.
        Float64 xv = 0.0;
        Float64 yv = 0.0;
        if (d > 0)
        {
            xv = x_vals[i];
            yv = y_vals[i];
            cx = safeFloorToInt64(xv / a);
            cy = safeFloorToInt64(yv / a);
        }
        else
        {
            cx = x_exact[i];
            cy = y_exact[i];
        }

        UInt64 h = computeCellHash(ordinary_keys, i, cx, cy);

        size_t found = lookup_cell(cx, cy, i, h);
        if (found != std::numeric_limits<size_t>::max())
        {
            auto & cell = cells[found];
            /// Aggregate states are merged later, into each component's deterministic
            /// representative row; here we only record cell membership and bounds.
            cell.row_indices.push_back(i);
            cell.min_x = std::min(cell.min_x, xv);
            cell.max_x = std::max(cell.max_x, xv);
            cell.min_y = std::min(cell.min_y, yv);
            cell.max_y = std::max(cell.max_y, yv);
        }
        else
        {
            size_t idx = cells.size();
            cells.push_back({i, cx, cy, {i}, xv, xv, yv, yv});
            cell_map[h].push_back(idx);
        }
    }

    /// --- Phase B: Adjacency graph over cells (O(b) probes * neighbor cell size) ---
    /// For each cell, probe 12 "forward" neighbors in the 5x5 neighborhood
    /// (|dx|,|dy| <= 2, lexicographically greater than (0,0)). For each
    /// matching neighbor cell, brute-force check if any pair of points
    /// is within distance d; if yes, unite them in DSU.

    static constexpr std::array<std::pair<int, int>, 12> forward_offsets = {{
        {0, 1}, {0, 2},
        {1, -2}, {1, -1}, {1, 0}, {1, 1}, {1, 2},
        {2, -2}, {2, -1}, {2, 0}, {2, 1}, {2, 2},
    }};

    DisjointSetUnion dsu(cells.size());

    /// Phase B: for each cell, probe forward neighbors in a 5x5 window and unite cells
    /// holding rows within `d`. For `d == 0` Phase A's exact per-axis keys are the
    /// final answer; skip cross-cell merging entirely.
    for (size_t ci = 0; d > 0 && ci < cells.size(); ++ci)
    {
        if (isCancelled())
            return {};

        const auto & A = cells[ci];
        size_t leader_A = A.leader_row_index;

        for (auto [dx, dy] : forward_offsets)
        {
            /// `safeFloorToInt64` lets `A.cx`/`A.cy` reach `INT64_MIN..INT64_MAX`,
            /// so a raw add can overflow (UB).
            Int64 ncx = 0;
            Int64 ncy = 0;
            if (__builtin_add_overflow(A.cx, static_cast<Int64>(dx), &ncx)
                || __builtin_add_overflow(A.cy, static_cast<Int64>(dy), &ncy))
                continue;

            UInt64 h = computeCellHash(ordinary_keys, leader_A, ncx, ncy);
            size_t cj = lookup_cell(ncx, ncy, leader_A, h);
            if (cj == std::numeric_limits<size_t>::max())
                continue;
            if (cj == ci)
                continue;
            const auto & B = cells[cj];

            /// Axis-aligned BB early reject — no pair across cells can satisfy `d`.
            /// Reject per-axis first, then confirm with `std::hypot`: `gap * gap`
            /// can overflow to `+inf` for valid finite coordinates with a large `d`
            /// (e.g. `d = 1e300`), and a squared comparison would then turn
            /// `inf <= inf` into a false connection.
            Float64 gap_x = std::max({0.0, A.min_x - B.max_x, B.min_x - A.max_x});
            Float64 gap_y = std::max({0.0, A.min_y - B.max_y, B.min_y - A.max_y});
            if (gap_x > d || gap_y > d || std::hypot(gap_x, gap_y) > d)
                continue;

            bool connected = false;
            for (size_t ra : A.row_indices)
            {
                /// A dense pair of cells makes this check quadratic in the cell size.
                if (isCancelled())
                    return {};

                Float64 ax = x_vals[ra];
                Float64 ay = y_vals[ra];
                for (size_t rb : B.row_indices)
                {
                    Float64 dxv = ax - x_vals[rb];
                    Float64 dyv = ay - y_vals[rb];
                    /// Overflow-safe Euclidean test: reject per-axis first, then use
                    /// `std::hypot`, which computes the distance without the
                    /// `dxv * dxv` overflow to `+inf` that would merge points farther
                    /// apart than `d` (e.g. `(0, 0)` and `(2e300, 0)` with `d = 1e300`).
                    if (std::abs(dxv) <= d && std::abs(dyv) <= d && std::hypot(dxv, dyv) <= d)
                    {
                        connected = true;
                        break;
                    }
                }
                if (connected)
                    break;
            }

            if (connected)
                dsu.unite(ci, cj);
        }
    }

    /// Phase C: pick a deterministic representative per DSU component — the row with the
    /// lexicographically smallest `(x, y)` key — then merge every other row of the component
    /// into it. Choosing the representative before merging (rather than the first-seen cell
    /// leader) makes both the emitted key and order-sensitive aggregates such as `any`
    /// independent of input (Aggregator hash-table) order. `component_rep_row` is indexed by
    /// cell; only entries for root cells are read.
    VectorWithMemoryTracking<bool> is_root(cells.size(), false);
    for (size_t ci = 0; ci < cells.size(); ++ci)
        if (dsu.find(ci) == ci)
            is_root[ci] = true;

    VectorWithMemoryTracking<size_t> component_rep_row(cells.size());
    for (size_t ci = 0; ci < cells.size(); ++ci)
        component_rep_row[ci] = cells[ci].leader_row_index;

    for (size_t ci = 0; ci < cells.size(); ++ci)
    {
        size_t root = dsu.find(ci);
        for (size_t r : cells[ci].row_indices)
        {
            size_t & rep = component_rep_row[root];
            int cmp_x = x_col.compareAt(r, rep, x_col, 1);
            if (cmp_x < 0)
            {
                rep = r;
                continue;
            }
            if (cmp_x > 0)
                continue;
            int cmp_y = y_col.compareAt(r, rep, y_col, 1);
            if (cmp_y < 0)
            {
                rep = r;
                continue;
            }
            if (cmp_y > 0)
                continue;
            /// Equal keys differ only by signed zeros: break the tie the same way as in `generate1D`.
            if (isPreferredOnEqualClusterKey(*x_view.column, x_view.type, r, rep)
                || (!isPreferredOnEqualClusterKey(*x_view.column, x_view.type, rep, r)
                    && isPreferredOnEqualClusterKey(*y_view.column, y_view.type, r, rep)))
                rep = r;
        }
    }

    for (size_t ci = 0; ci < cells.size(); ++ci)
    {
        size_t rep = component_rep_row[dsu.find(ci)];
        for (size_t r : cells[ci].row_indices)
            if (r != rep)
                mergeAggregateStates(merged_columns, aggregates_mask, rep, r);
    }

    size_t result_rows = 0;
    for (bool r : is_root)
        if (r)
            ++result_rows;

    MutableColumns result_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        result_columns[i] = merged_columns[i]->cloneEmpty();

    for (size_t ci = 0; ci < cells.size(); ++ci)
    {
        if (!is_root[ci])
            continue;
        size_t rep_row = component_rep_row[ci];
        for (size_t col_idx = 0; col_idx < num_columns; ++col_idx)
            result_columns[col_idx]->insertFrom(*merged_columns[col_idx], rep_row);
    }

    Chunk result(std::move(result_columns), result_rows);
    finalizeChunk(result, aggregates_mask, output.getHeader());
    return result;
}

Chunk ClusterMergingTransform::generateString()
{
    const auto & header = input.getHeader();
    size_t num_columns = header.columns();

    MutableColumns merged_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        merged_columns[i] = header.getByPosition(i).column->cloneEmpty();

    size_t total_rows = 0;
    for (auto & chunk : consumed_chunks)
    {
        auto chunk_columns = chunk.detachColumns();
        for (size_t i = 0; i < num_columns; ++i)
            merged_columns[i]->insertRangeFrom(*chunk_columns[i], 0, chunk_columns[i]->size());
        total_rows += chunk_columns[0]->size();
    }
    consumed_chunks.clear();

    if (total_rows == 0)
        return {};

    ensureAggregateStateOwnership(merged_columns, aggregates_mask);

    size_t cluster_key_pos = header.getPositionByName(cluster_key_names[0]);
    const auto key_view = makeClusterKeyView(*merged_columns[cluster_key_pos],
                                             header.getByPosition(cluster_key_pos).type);
    const IColumn & key_col = *key_view.column;

    VectorWithMemoryTracking<size_t> non_cluster_key_positions;
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (!aggregates_mask[i] && i != cluster_key_pos)
            non_cluster_key_positions.push_back(i);
    }
    const OrdinaryKeysIdentity ordinary_keys(merged_columns, std::move(non_cluster_key_positions), total_rows);

    /// Distance for String keys is a non-negative integer Levenshtein bound.
    if (!std::isfinite(cluster_distance))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER on String: distance must be finite, got {}", cluster_distance);

    size_t max_edits = 0;
    if (!accurate::convertNumeric<Float64, size_t, /*strict=*/true>(cluster_distance, max_edits))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "GROUP BY ... WITH CLUSTER on String: distance must be a non-negative integer, got {}",
            cluster_distance);

    /// `max_edits == 0`: upstream `Aggregator` already merged exact matches.
    if (max_edits == 0)
    {
        MutableColumns result_columns(num_columns);
        for (size_t i = 0; i < num_columns; ++i)
            result_columns[i] = merged_columns[i]->cloneEmpty();
        for (size_t i = 0; i < total_rows; ++i)
            for (size_t col_idx = 0; col_idx < num_columns; ++col_idx)
                result_columns[col_idx]->insertFrom(*merged_columns[col_idx], i);
        Chunk result(std::move(result_columns), total_rows);
        finalizeChunk(result, aggregates_mask, output.getHeader());
        return result;
    }

    VectorWithMemoryTracking<std::string_view> strings;
    strings.reserve(total_rows);
    for (size_t i = 0; i < total_rows; ++i)
        strings.emplace_back(key_col.getDataAt(i));

    DisjointSetUnion dsu(total_rows);

    /// Length filter → non-cluster keys → same-component skip → byte-level Levenshtein.
    auto verify_pair = [&](size_t i, size_t j) -> void
    {
        const auto & si = strings[i];
        const auto & sj = strings[j];

        const size_t len_diff = (si.size() > sj.size()) ? (si.size() - sj.size()) : (sj.size() - si.size());
        if (len_diff > max_edits)
            return;

        if (!ordinary_keys.equals(i, j))
            return;

        if (dsu.find(i) == dsu.find(j))
            return;

        if (isWithinEditDistance(si, sj, max_edits, *this))
            dsu.unite(i, j);
    };

    /// Q-gram filter: for two strings within edit distance d, the number of
    /// shared q-grams is at least `max(|a|, |b|) - q + 1 - q*d` (Ukkonen, 1992).
    /// Below 10k rows the naive O(N²) sweep beats building the inverted index.

    constexpr size_t Q = 3;
    constexpr size_t QGRAM_THRESHOLD = 10000;

    if (total_rows < QGRAM_THRESHOLD)
    {
        for (size_t i = 0; i < total_rows; ++i)
        {
            if (isCancelled())
                return {};
            for (size_t j = i + 1; j < total_rows; ++j)
                verify_pair(i, j);
        }
    }
    else
    {
        /// Pack 3 bytes into a UInt32 — covers the full 24-bit q-gram space.
        auto pack_qgram = [](const char * p) -> UInt32
        {
            return (static_cast<UInt32>(static_cast<uint8_t>(p[0])) << 16)
                 | (static_cast<UInt32>(static_cast<uint8_t>(p[1])) << 8)
                 |  static_cast<UInt32>(static_cast<uint8_t>(p[2]));
        };

        /// The Ukkonen bound counts shared q-grams as a multiset, so a posting stores how many
        /// times its row contains the q-gram, and a probe adds the smaller of the two counts.
        /// One posting per distinct q-gram of a row keeps a repeated q-gram from turning the probe
        /// quadratic in the number of its occurrences.
        /// `small_rows` tracks rows where the bound collapses to zero — these need a
        /// pairwise fallback because pairs may share zero q-grams yet still merge.
        struct QGramPosting
        {
            size_t row;
            size_t count;
        };
        UnorderedMapWithMemoryTracking<UInt32, VectorWithMemoryTracking<QGramPosting>> index;

        /// Fills `distinct_qgrams` with the distinct q-grams of `str` and their occurrence counts.
        VectorWithMemoryTracking<UInt32> qgrams_scratch;
        VectorWithMemoryTracking<std::pair<UInt32, size_t>> distinct_qgrams;
        auto collect_distinct_qgrams = [&](std::string_view str)
        {
            qgrams_scratch.clear();
            distinct_qgrams.clear();
            const size_t qgrams = str.size() - Q + 1;
            for (size_t k = 0; k < qgrams; ++k)
                qgrams_scratch.push_back(pack_qgram(str.data() + k));
            std::sort(qgrams_scratch.begin(), qgrams_scratch.end());
            for (UInt32 qgram : qgrams_scratch)
            {
                if (!distinct_qgrams.empty() && distinct_qgrams.back().first == qgram)
                    ++distinct_qgrams.back().second;
                else
                    distinct_qgrams.emplace_back(qgram, 1);
            }
        };

        VectorWithMemoryTracking<size_t> short_rows;
        VectorWithMemoryTracking<size_t> small_rows;
        /// `Q * max_edits` saturated to `size_t` max — silent overflow would turn the
        /// filter into a false-negative source on pathological `max_edits` inputs.
        const size_t small_qgrams_bound =
            std::min(max_edits, std::numeric_limits<size_t>::max() / Q) * Q;
        for (size_t i = 0; i < total_rows; ++i)
        {
            const auto & s = strings[i];
            if (s.size() < Q)
            {
                short_rows.push_back(i);
                continue;
            }
            const size_t qgrams = s.size() - Q + 1;
            collect_distinct_qgrams(s);
            for (const auto & [qgram, count] : distinct_qgrams)
                index[qgram].push_back({i, count});
            if (qgrams <= small_qgrams_bound)
                small_rows.push_back(i);
        }

        /// `counter[j]` is reset via the per-i `dirty` list so the clear is O(touched).
        VectorWithMemoryTracking<size_t> counter(total_rows, 0);
        VectorWithMemoryTracking<size_t> dirty;
        /// A posting list of a frequent q-gram can be as long as the total number of q-grams, and
        /// one row may traverse it many times, so cancellation is polled inside the traversal too.
        constexpr size_t CANCELLATION_CHECK_PERIOD = 65536;
        size_t probes_since_cancellation_check = 0;

        for (size_t i = 0; i < total_rows; ++i)
        {
            if (isCancelled())
                return {};

            const auto & si = strings[i];

            if (si.size() < Q)
            {
                for (size_t j = i + 1; j < total_rows; ++j)
                    verify_pair(i, j);
                continue;
            }

            const size_t qgrams_i = si.size() - Q + 1;
            collect_distinct_qgrams(si);
            for (const auto & [qgram, count_i] : distinct_qgrams)
            {
                auto it = index.find(qgram);
                if (it == index.end())
                    continue;
                for (const auto & [j, count_j] : it->second)
                {
                    ++probes_since_cancellation_check;
                    if (probes_since_cancellation_check == CANCELLATION_CHECK_PERIOD)
                    {
                        probes_since_cancellation_check = 0;
                        if (isCancelled())
                            return {};
                    }
                    if (j <= i)
                        continue;
                    if (counter[j] == 0)
                        dirty.push_back(j);
                    counter[j] += std::min(count_i, count_j);
                }
            }

            /// Counter reset is deferred so the small_rows pass below can use
            /// `counter[j] > 0` to skip already-handled pairs.
            for (size_t j : dirty)
            {
                const auto & sj = strings[j];
                const size_t qgrams_j = sj.size() - Q + 1;
                const size_t max_qg = std::max(qgrams_i, qgrams_j);
                const size_t threshold = (max_qg > small_qgrams_bound) ? (max_qg - small_qgrams_bound) : 0;
                if (counter[j] >= threshold)
                    verify_pair(i, j);
            }

            /// Short rows aren't in the index — pair them in directly.
            for (size_t j : short_rows)
                if (j > i)
                    verify_pair(i, j);

            /// When `qgrams_i <= Q * max_edits` the Ukkonen bound is non-informative
            /// for `(i, small_rows[j > i])` pairs; verify them even without a shared q-gram.
            if (qgrams_i <= small_qgrams_bound)
            {
                for (size_t j : small_rows)
                    if (j > i && counter[j] == 0)
                        verify_pair(i, j);
            }

            for (size_t j : dirty)
                counter[j] = 0;
            dirty.clear();
        }
    }

    /// Pick a deterministic representative per DSU component — the lexicographically smallest
    /// key — then merge every other row of the component into it. Choosing the representative
    /// before merging (rather than the first-seen DSU root) makes both the emitted key and
    /// order-sensitive aggregates such as `any` independent of input (Aggregator hash-table)
    /// order. `component_rep_row` is indexed by row; only roots are read.
    VectorWithMemoryTracking<size_t> component_rep_row(total_rows);
    iota(component_rep_row.data(), component_rep_row.size(), size_t{0});

    for (size_t i = 0; i < total_rows; ++i)
    {
        size_t root = dsu.find(i);
        if (strings[i] < strings[component_rep_row[root]])
            component_rep_row[root] = i;
    }

    VectorWithMemoryTracking<bool> is_rep(total_rows, false);
    for (size_t i = 0; i < total_rows; ++i)
        is_rep[component_rep_row[dsu.find(i)]] = true;

    for (size_t i = 0; i < total_rows; ++i)
    {
        size_t rep = component_rep_row[dsu.find(i)];
        if (i != rep)
            mergeAggregateStates(merged_columns, aggregates_mask, rep, i);
    }

    size_t result_rows = 0;
    for (bool r : is_rep)
        if (r)
            ++result_rows;

    MutableColumns result_columns(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
        result_columns[i] = merged_columns[i]->cloneEmpty();

    for (size_t i = 0; i < total_rows; ++i)
    {
        if (!is_rep[i])
            continue;
        for (size_t col_idx = 0; col_idx < num_columns; ++col_idx)
            result_columns[col_idx]->insertFrom(*merged_columns[col_idx], i);
    }

    Chunk result(std::move(result_columns), result_rows);
    finalizeChunk(result, aggregates_mask, output.getHeader());
    return result;
}

}
