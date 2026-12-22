#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsExternalDictionaries.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Functions/FunctionHelpers.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/castColumn.h>
#include <Dictionaries/IDictionary.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/StorageDictionary.h>
#include <Storages/MergeTree/IvfOrganization.h>
#include <Common/assert_cast.h>
#include <Common/TargetSpecific.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <memory>
#include <mutex>
#include <span>
#include <tuple>
#include <utility>
#include <variant>

/// assignCentroid(vec, centroids) -> UInt32 cluster id: the index of the nearest (L2) centroid to vec.
///
/// The second argument is a CONSTANT and may be either:
///   * Array(Array(Float32)) - the centroids inline. The returned id is the position in this array
///     (matching the usual arrayJoin(hierarchicalKMeans(...)) + rowNumberInAllBlocks() convention).
///   * String - the name of a Dictionary holding columns (cid UInt*, vec Array(Float32)). The centroids
///     are read once and cached (per dictionary version); the returned id is the dictionary's cid.
///     With columns `level` and `parent` as well, the search is two-level, see `HierarchicalCentroids`.
///
/// Both forms share one kernel. The centroids are materialized into column-major tiles ONCE per call
/// (from the const value, or from the cached dictionary read), then every row in the block is scored against
/// all centroids via the reformulation argmin_c ||x - c||^2 = argmin_c(||c||^2 - 2 x.c).

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

/// Named (not anonymous) so the TargetSpecific::* namespaces the macro generates cannot collide with
/// identically named kernels from another translation unit.
namespace AssignCentroidImpl
{
namespace
{

/// The register-blocking shape of `scoreTile`. 6 x 16 accumulators fill 12 of the 16 AVX2 vector registers
/// and leave the rest for operands, so the accumulators stay in registers rather than in L1, where each
/// multiply-add would cost a load and a store.
constexpr size_t ROW_BLOCK = 6;
constexpr size_t COL_BLOCK = 16;

DECLARE_X86_64_MULTITARGET_CODE(

/// Pass the dot products of each row with each block of COL_BLOCK centroids of one tile, or the squared L2 distances
/// with `squared_distances`, to `on_block(row, sums, block_start)`.
///
/// Rows are handled ROW_BLOCK at a time rather than one at a time: scoring a single row re-reads the whole
/// tile, which is bandwidth-bound at realistic sizes, while a block of rows reuses each tile value
/// ROW_BLOCK times. Measured 3.5x at 32768 centroids of dimension 768. The blocking shape follows
/// Goto & van de Geijn, "Anatomy of High-Performance Matrix Multiplication", ACM TOMS 34(3), 2008.
template <bool squared_distances, typename OnBlock>
void scoreTileBlocks(
    const Float32 * __restrict vec_data, size_t num_rows, size_t dim,
    const Float32 * __restrict tile_centroids, size_t width, OnBlock && on_block)
{
    size_t row = 0;
    for (; row + ROW_BLOCK <= num_rows; row += ROW_BLOCK) /// ROW_BLOCK incoming vectors at a time
    {
        for (size_t block_start = 0; block_start < width; block_start += COL_BLOCK) /// COL_BLOCK centroids at a time
        {
            Float32 sums[ROW_BLOCK][COL_BLOCK] = {};

            for (size_t coord = 0; coord < dim; ++coord) /// one per dimension
            {
                const Float32 * __restrict column = tile_centroids + coord * width + block_start;
                for (size_t block_row = 0; block_row < ROW_BLOCK; ++block_row)
                {
                    const Float32 coord_value = vec_data[(row + block_row) * dim + coord];
                    for (size_t col = 0; col < COL_BLOCK; ++col)
                    {
                        if constexpr (squared_distances)
                            sums[block_row][col] += (coord_value - column[col]) * (coord_value - column[col]);
                        else
                            sums[block_row][col] += coord_value * column[col];
                    }
                }
            }

            for (size_t block_row = 0; block_row < ROW_BLOCK; ++block_row)
                on_block(row + block_row, sums[block_row], block_start);
        }
    }

    /// Tail rows that do not fill a whole block.
    for (; row < num_rows; ++row)
    {
        for (size_t block_start = 0; block_start < width; block_start += COL_BLOCK)
        {
            Float32 sums[COL_BLOCK] = {};

            for (size_t coord = 0; coord < dim; ++coord)
            {
                const Float32 coord_value = vec_data[row * dim + coord];
                const Float32 * __restrict column = tile_centroids + coord * width + block_start;
                for (size_t col = 0; col < COL_BLOCK; ++col)
                {
                    if constexpr (squared_distances)
                        sums[col] += (coord_value - column[col]) * (coord_value - column[col]);
                    else
                        sums[col] += coord_value * column[col];
                }
            }

            on_block(row, sums, block_start);
        }
    }
}

/// Score every row against one tile of centroids, keeping the running best score and id per row.
void scoreTile(
    const Float32 * __restrict vec_data, size_t num_rows, size_t dim,
    const Float32 * __restrict tile_centroids, const Float32 * __restrict tile_sq_norms, const UInt32 * __restrict tile_ids,
    size_t width, Float32 * __restrict best_score, UInt32 * __restrict result_ids)
{
    scoreTileBlocks</*squared_distances=*/false>(vec_data, num_rows, dim, tile_centroids, width,
        [&](size_t row, const Float32 * __restrict dots, size_t block_start)
        {
            Float32 best = best_score[row];
            UInt32 best_id = result_ids[row];
            for (size_t col = 0; col < COL_BLOCK; ++col)
            {
                const Float32 score = tile_sq_norms[block_start + col] - 2.0f * dots[col];
                const UInt32 id = tile_ids[block_start + col];
                if (score < best || (score == best && id < best_id))
                {
                    best = score;
                    best_id = id;
                }
            }
            best_score[row] = best;
            result_ids[row] = best_id;
        });
}

/// Store the squared L2 distance of row `r` to centroid `c` of the tile in `scores[r * stride + c]`, summed from
/// squared differences: `||c||^2 - 2 x.c` cancels when the distances are small next to the norms.
void scoreTileAll(
    const Float32 * __restrict vec_data, size_t num_rows, size_t dim,
    const Float32 * __restrict tile_centroids, size_t width, Float32 * __restrict scores, size_t stride)
{
    scoreTileBlocks</*squared_distances=*/true>(vec_data, num_rows, dim, tile_centroids, width,
        [&](size_t row, const Float32 * __restrict distances, size_t block_start)
        {
            std::copy_n(distances, COL_BLOCK, scores + row * stride + block_start);
        });
}

) // DECLARE_X86_64_MULTITARGET_CODE

/// Runtime dispatch to the widest ISA the CPU supports. Where multitarget code is off (ARM, or
/// ENABLE_MULTITARGET_CODE=OFF) only Default exists, hence the plain loops above that auto-vectorize.
/// SIMD only, deliberately: executeImpl already runs on one pipeline thread per block, so threading here
/// would only oversubscribe.
void scoreTile(
    const Float32 * vec_data, size_t num_rows, size_t dim,
    const Float32 * tile_centroids, const Float32 * tile_sq_norms, const UInt32 * tile_ids,
    size_t width, Float32 * best_score, UInt32 * result_ids)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
    {
        TargetSpecific::x86_64_v4::scoreTile(vec_data, num_rows, dim, tile_centroids, tile_sq_norms, tile_ids, width, best_score, result_ids);
        return;
    }
    if (isArchSupported(TargetArch::x86_64_v3))
    {
        TargetSpecific::x86_64_v3::scoreTile(vec_data, num_rows, dim, tile_centroids, tile_sq_norms, tile_ids, width, best_score, result_ids);
        return;
    }
#endif
    TargetSpecific::Default::scoreTile(vec_data, num_rows, dim, tile_centroids, tile_sq_norms, tile_ids, width, best_score, result_ids);
}

void scoreTileAll(
    const Float32 * vec_data, size_t num_rows, size_t dim,
    const Float32 * tile_centroids, size_t width, Float32 * scores, size_t stride)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
    {
        TargetSpecific::x86_64_v4::scoreTileAll(vec_data, num_rows, dim, tile_centroids, width, scores, stride);
        return;
    }
    if (isArchSupported(TargetArch::x86_64_v3))
    {
        TargetSpecific::x86_64_v3::scoreTileAll(vec_data, num_rows, dim, tile_centroids, width, scores, stride);
        return;
    }
#endif
    TargetSpecific::Default::scoreTileAll(vec_data, num_rows, dim, tile_centroids, width, scores, stride);
}

}
}

namespace
{

/// The largest coordinate the Float32 scoring math can still handle. Squares are summed in Float32, so a
/// finite but huge coordinate overflows to infinity, the score becomes NaN, no comparison against the
/// running best is true, and the row silently takes the fallback id. `sqrt(FLT_MAX / (4 * dim))` keeps the
/// sum of squares and the dot product finite. At dim = 768 that is ~3.3e17, far above any real embedding.
Float32 coordinateLimit(size_t dim)
{
    return static_cast<Float32>(
        std::sqrt(static_cast<double>(std::numeric_limits<Float32>::max()) / (4.0 * static_cast<double>(dim))));
}

size_t roundUpToColBlock(size_t n)
{
    constexpr size_t col_block = AssignCentroidImpl::COL_BLOCK;
    return (n + col_block - 1) / col_block * col_block;
}

/// Centroids + squared norms + the id to return per centroid, stored in the tiles the kernel reads.
struct CentroidMatrix
{
    size_t num_centroids = 0;
    size_t dim = 0;
    size_t tile_width = 0;

    /// Tile `t` holds centroids [t * tile_width, min(num_centroids, (t + 1) * tile_width)) column-major from
    /// `tiles[t * tile_width * dim]`, its width rounded up to a whole COL_BLOCK with zero centroids.
    VectorWithMemoryTracking<Float32> tiles;

    VectorWithMemoryTracking<Float32> centroid_sq_norms;   /// the squared norm of each centroid, +inf for padding
    VectorWithMemoryTracking<UInt32> ids;                  /// the id to return when that centroid is nearest

    [[nodiscard]] size_t paddedSize() const { return roundUpToColBlock(num_centroids); }

    [[nodiscard]] size_t tilePaddedWidth(size_t tile_start) const { return roundUpToColBlock(std::min(tile_width, num_centroids - tile_start)); }

    /// Pack the centroids into the layout the kernel reads. `centroids[i]` points at the `dim_` coordinates of
    /// centroid i, `id_values` gives the id per centroid, or null to use 0..num_centroids-1. Runs once per block
    /// for the inline form, and once per dictionary version for the dictionary form - never per row.
    ///
    /// For three centroids [1,2], [3,4], [5,6] of dimension 2, one tile padded to 16 columns:
    ///
    ///     tiles             = [1, 3, 5, 0 x 13,  2, 4, 6, 0 x 13]   coordinate 0 of every centroid, then coordinate 1
    ///     centroid_sq_norms = [5, 25, 61, inf x 13]                 1*1+2*2, 3*3+4*4, 5*5+6*6
    ///     ids               = [0, 1, 2, 0 x 13]                     or the dictionary cids when id_values is given
    void build(std::span<const Float32 * const> centroids, size_t dim_, const UInt32 * id_values)
    {
        num_centroids = centroids.size();
        dim = dim_;
        if (num_centroids == 0 || dim == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "assignCentroid: centroid matrix is empty (num_centroids = {}, dim = {})", num_centroids, dim);

        /// A tile is sized to stay in L2. At 32768 centroids of dimension 768 the whole matrix is 100 MB, and every
        /// input vector has to be compared against all of it. Sweeping all 100 MB once per vector reads from DRAM
        /// throughout. Taking a tile at a time and scoring every row against it keeps the centroids in cache instead.
        /// (This tile is about L2; ROW_BLOCK and COL_BLOCK in `scoreTile` are about registers.)
        ///
        /// For dimension 768: 512 KB / (768 * 4 B) = 170, rounded down to a multiple of COL_BLOCK -> 160.
        static constexpr size_t L2_TILE_BYTES = 512 * 1024;
        constexpr size_t col_block = AssignCentroidImpl::COL_BLOCK;
        tile_width = std::clamp<size_t>((L2_TILE_BYTES / (dim * sizeof(Float32))) / col_block * col_block, col_block, 1024);

        tiles.assign(paddedSize() * dim, 0.0f);
        centroid_sq_norms.assign(paddedSize(), std::numeric_limits<Float32>::infinity());
        ids.assign(paddedSize(), 0);
        const Float32 limit = coordinateLimit(dim);
        for (size_t centroid_index = 0; centroid_index < num_centroids; ++centroid_index)
        {
            const size_t tile_start = centroid_index / tile_width * tile_width;
            const size_t padded = tilePaddedWidth(tile_start);
            Float32 * tile = tiles.data() + tile_start * dim;
            const size_t column = centroid_index - tile_start;

            const Float32 * centroid = centroids[centroid_index];
            const UInt32 centroid_id = id_values ? id_values[centroid_index] : static_cast<UInt32>(centroid_index);
            double sq_norm = 0;
            for (size_t coord = 0; coord < dim; ++coord)
            {
                /// A centroid the kernel cannot score is silently unreachable rather than an error, so both
                /// checks belong here. Free: this loop already reads every coordinate to build the norm.
                if (!std::isfinite(centroid[coord]))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "assignCentroid: centroid {} must not contain non-finite values (NaN or Inf)", centroid_id);
                if (std::abs(centroid[coord]) > limit)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "assignCentroid: centroid {} has coordinate {}, above the largest magnitude the "
                        "Float32 scoring math can represent for dimension {} ({})", centroid_id, centroid[coord], dim, limit);
                tile[coord * padded + column] = centroid[coord];
                sq_norm += static_cast<double>(centroid[coord]) * static_cast<double>(centroid[coord]);
            }
            centroid_sq_norms[centroid_index] = static_cast<Float32>(sq_norm);
            ids[centroid_index] = centroid_id;
        }
    }

    /// Validate a block in ClickHouse's array layout. For three rows [[1,2], [3,4,5], [6]]:
    ///     vec_data = [1, 2, 3, 4, 5, 6]   every row's floats, concatenated
    ///     offsets  = [2, 5, 6]            where each row ends, exclusive
    static void checkInput(const Float32 * vec_data, ColumnArray::OffsetsView offsets, size_t num_rows, size_t dim)
    {
        for (size_t row = 0; row < num_rows; ++row) /// checked up front: the scoring loop assumes dense rows
        {
            size_t start = row ? offsets[static_cast<ssize_t>(row) - 1] : 0;
            size_t length = offsets[row] - start;
            if (length != dim)
                throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                    "assignCentroid: input vector has {} dimensions but centroids have {}", length, dim);
        }

        /// A NaN probe never beats the running best, so it would fall through to the `ids[0]` fallback and
        /// return a plausible-looking id instead of failing. The check above established that the rows are
        /// dense, so the payload is exactly `num_rows * dim` floats and can be swept linearly.
        const Float32 limit = coordinateLimit(dim);
        for (size_t i = 0; i < num_rows * dim; ++i)
        {
            if (!std::isfinite(vec_data[i]))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "assignCentroid: input vector must not contain non-finite values (NaN or Inf)");
            if (std::abs(vec_data[i]) > limit)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "assignCentroid: input coordinate {} is above the largest magnitude the Float32 scoring "
                    "math can represent for dimension {} ({})", vec_data[i], dim, limit);
        }
    }

    /// Score dense rows against every centroid; `best_score` and `result_ids` carry the running winner across calls.
    void scoreRows(const Float32 * vec_data, size_t num_rows, Float32 * best_score, UInt32 * result_ids) const
    {
        for (size_t tile_start = 0; tile_start < num_centroids; tile_start += tile_width)
            AssignCentroidImpl::scoreTile(
                vec_data, num_rows, dim, tiles.data() + tile_start * dim, centroid_sq_norms.data() + tile_start,
                ids.data() + tile_start, tilePaddedWidth(tile_start), best_score, result_ids);
    }

    /// Store the squared distance of row `r` to centroid `c` in `scores[r * stride + c]`, for every `c` < `paddedSize()`.
    void scoreAll(const Float32 * vec_data, size_t num_rows, Float32 * scores, size_t stride) const
    {
        for (size_t tile_start = 0; tile_start < num_centroids; tile_start += tile_width)
            AssignCentroidImpl::scoreTileAll(
                vec_data, num_rows, dim, tiles.data() + tile_start * dim, tilePaddedWidth(tile_start), scores + tile_start, stride);
    }

    /// Assign every vector in a block to its nearest centroid id, writing into `result_ids` (already sized).
    void assignBlock(const Float32 * vec_data, ColumnArray::OffsetsView offsets, size_t num_rows, PaddedPODArray<UInt32> & result_ids) const
    {
        /// Both builders reject an empty or zero-dimension centroid set, so reaching here with either at
        /// zero is a bug, not bad input.
        if (num_centroids == 0 || dim == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "assignCentroid: centroid matrix is empty (num_centroids = {}, dim = {})", num_centroids, dim);

        checkInput(vec_data, offsets, num_rows, dim);

        VectorWithMemoryTracking<Float32> best_score(num_rows, std::numeric_limits<Float32>::max());
        for (size_t row = 0; row < num_rows; ++row)
            result_ids[row] = ids[0];

        scoreRows(vec_data, num_rows, best_score.data(), result_ids.data());
    }
};

/// Leaves grouped by coarse centroid. The result is the nearest leaf in the clusters of the COARSE_PROBES nearest coarse centroids.
struct HierarchicalCentroids
{
    static constexpr size_t COARSE_PROBES = 16;
    static constexpr size_t SCORE_BUFFER_BYTES = 8 * 1024 * 1024;

    size_t dim = 0;
    CentroidMatrix coarse;                               /// scored by position (= index into clusters); ids are the coarse cids, used only in errors
    VectorWithMemoryTracking<CentroidMatrix> clusters;   /// the leaves of each coarse centroid, ids are leaf cids

    void assignBlock(const Float32 * vec_data, ColumnArray::OffsetsView offsets, size_t num_rows, PaddedPODArray<UInt32> & result_ids) const
    {
        CentroidMatrix::checkInput(vec_data, offsets, num_rows, dim);

        VectorWithMemoryTracking<Float32> best_score(num_rows, std::numeric_limits<Float32>::max());
        for (size_t row = 0; row < num_rows; ++row)
            result_ids[row] = clusters[0].ids[0];

        const size_t num_clusters = clusters.size();
        if (num_clusters <= COARSE_PROBES)
        {
            for (const auto & cluster : clusters)
                cluster.scoreRows(vec_data, num_rows, best_score.data(), result_ids.data());
            return;
        }

        /// The probes of every row of the block come first, so that each cluster is then scanned once per block.
        VectorWithMemoryTracking<UInt32> probes(num_rows * COARSE_PROBES);
        VectorWithMemoryTracking<size_t> cluster_begin(num_clusters + 1, 0);
        {
            const size_t stride = coarse.paddedSize();
            const size_t chunk_rows = std::clamp<size_t>(SCORE_BUFFER_BYTES / (stride * sizeof(Float32)), 1, num_rows);
            VectorWithMemoryTracking<Float32> scores(chunk_rows * stride);
            VectorWithMemoryTracking<UInt32> order(num_clusters);

            for (size_t chunk_start = 0; chunk_start < num_rows; chunk_start += chunk_rows)
            {
                const size_t rows = std::min(chunk_rows, num_rows - chunk_start);
                coarse.scoreAll(vec_data + chunk_start * dim, rows, scores.data(), stride);

                /// The probes of a row are the COARSE_PROBES smallest under (score, position), so ties go to the lower coarse cid.
                for (size_t row = 0; row < rows; ++row)
                {
                    const Float32 * row_scores = scores.data() + row * stride;
                    iota(order.data(), order.size(), UInt32{0});
                    std::nth_element(order.begin(), order.begin() + COARSE_PROBES, order.end(),
                        [row_scores](UInt32 a, UInt32 b) { return row_scores[a] < row_scores[b] || (row_scores[a] == row_scores[b] && a < b); });
                    std::copy_n(order.begin(), COARSE_PROBES, probes.begin() + (chunk_start + row) * COARSE_PROBES);
                    for (size_t probe = 0; probe < COARSE_PROBES; ++probe)
                        ++cluster_begin[order[probe] + 1];
                }
            }
        }

        /// Group the rows by probed cluster (a counting sort).
        size_t max_count = 0;
        for (size_t cluster = 0; cluster < num_clusters; ++cluster)
        {
            max_count = std::max(max_count, cluster_begin[cluster + 1]);
            cluster_begin[cluster + 1] += cluster_begin[cluster];
        }
        VectorWithMemoryTracking<size_t> cluster_cursor(cluster_begin.begin(), cluster_begin.end() - 1);
        VectorWithMemoryTracking<UInt32> cluster_rows(num_rows * COARSE_PROBES);
        for (size_t row = 0; row < num_rows; ++row)
            for (size_t probe = 0; probe < COARSE_PROBES; ++probe)
                cluster_rows[cluster_cursor[probes[row * COARSE_PROBES + probe]]++] = static_cast<UInt32>(row);

        VectorWithMemoryTracking<Float32> gathered_vecs(max_count * dim);
        VectorWithMemoryTracking<Float32> gathered_best(max_count);
        VectorWithMemoryTracking<UInt32> gathered_ids(max_count);
        for (size_t cluster = 0; cluster < num_clusters; ++cluster)
        {
            const size_t begin = cluster_begin[cluster];
            const size_t count = cluster_begin[cluster + 1] - begin;
            if (count == 0)
                continue;

            for (size_t i = 0; i < count; ++i)
            {
                const size_t row = cluster_rows[begin + i];
                std::copy_n(vec_data + row * dim, dim, gathered_vecs.data() + i * dim);
                gathered_best[i] = best_score[row];
                gathered_ids[i] = result_ids[row];
            }
            clusters[cluster].scoreRows(gathered_vecs.data(), count, gathered_best.data(), gathered_ids.data());
            for (size_t i = 0; i < count; ++i)
            {
                const size_t row = cluster_rows[begin + i];
                best_score[row] = gathered_best[i];
                result_ids[row] = gathered_ids[i];
            }
        }
    }
};

using Centroids = std::variant<std::shared_ptr<const CentroidMatrix>, std::shared_ptr<const HierarchicalCentroids>>;

/// The cluster ids for `__ivfAssign`, by the position of the centroid in the matrices: there the kernels
/// return positions, which are mapped to the `UInt64` ids.
using ClusterIds = std::shared_ptr<const VectorWithMemoryTracking<UInt64>>;

/// Builds the centroids from the rows returned by `pull` (cid, vec, and level, parent with `two_level`), described by `source` in
/// messages. For `__ivfAssign` (`ivf`), the ids in the matrices are the positions of the centroids, and the cluster ids are returned
/// separately.
template <bool ivf, typename Pull>
std::pair<Centroids, ClusterIds> buildCentroids(Pull && pull, bool two_level, const String & source)
{
    static constexpr auto name = ivf ? "__ivfAssign" : "assignCentroid";

    /// One entry per row, pointing into the `vec` column of its block, so each vector is copied
    /// only once, from the block straight into the tiles. `parent` is 0 except for leaves.
    struct IndexEntry
    {
        UInt64 level;
        UInt64 parent;
        UInt64 cid;
        const Float32 * vec;
        size_t size;
    };
    VectorWithMemoryTracking<IndexEntry> entries;
    VectorWithMemoryTracking<ColumnPtr> vec_columns; /// keeps the data `entries` points at alive
    Block block;
    while (pull(block))
    {
        /// `getUInt` accepts any arithmetic column, so a `Float64` or `Int64` key would be silently cast
        /// and we would hand back an id the source never stored. Check the type, not just the range.
        auto get_uint_column = [&](const String & column) -> const IColumn &
        {
            const auto & with_type = block.getByName(column);
            if (!WhichDataType(with_type.type).isNativeUInt())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "{}: attribute `{}` of {} must be an unsigned integer, got {}",
                    name, column, source, with_type.type->getName());
            return *with_type.column;
        };
        const IColumn & cid_col = get_uint_column("cid");
        const IColumn * level_col = two_level ? &get_uint_column("level") : nullptr;
        const IColumn * parent_col = two_level ? &get_uint_column("parent") : nullptr;
        const auto & vec_col = block.getByName("vec");

        /// The type is only known here (the source is named at runtime), and the kernel below reads
        /// the nested column as ColumnFloat32, so reject anything else instead of reinterpreting the payload.
        const auto * vec_type = typeid_cast<const DataTypeArray *>(vec_col.type.get());
        if (!vec_type || !WhichDataType(vec_type->getNestedType()).isFloat32())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "{}: attribute `vec` of {} must be Array(Float32), got {}",
                name, source, vec_col.type->getName());

        const auto & vec_arr = assert_cast<const ColumnArray &>(*vec_col.column);
        const auto & vec_vals = assert_cast<const ColumnFloat32 &>(vec_arr.getData()).getData();
        const auto & vec_off = vec_arr.getOffsets();
        vec_columns.push_back(vec_col.column);
        for (size_t row = 0; row < cid_col.size(); ++row)
        {
            size_t start = row ? vec_off[row - 1] : 0;
            const UInt64 level = level_col ? level_col->getUInt(row) : 0;
            entries.push_back({
                level,
                (level == 0 && parent_col) ? parent_col->getUInt(row) : 0,
                cid_col.getUInt(row),
                vec_vals.data() + start,
                vec_off[row] - start});
        }
    }

    if (entries.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: {} produced no centroids", name, source);

    /// Leaves first, ordered by (parent, cid), so each cluster is one run; then the coarse centroids, ordered by cid.
    std::ranges::sort(entries, {}, [](const IndexEntry & entry) { return std::tie(entry.level, entry.parent, entry.cid); });

    const size_t dim = entries[0].size;
    if (dim == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: {} has zero-dimension centroids", name, source);

    VectorWithMemoryTracking<const Float32 *> vecs(entries.size());
    VectorWithMemoryTracking<UInt32> ids(entries.size());
    std::shared_ptr<VectorWithMemoryTracking<UInt64>> cluster_ids;
    if constexpr (ivf)
    {
        if (entries.size() > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: {} has more than {} centroids",
                name, source, std::numeric_limits<UInt32>::max());
        cluster_ids = std::make_shared<VectorWithMemoryTracking<UInt64>>(entries.size());
    }
    for (size_t i = 0; i < entries.size(); ++i)
    {
        const auto & entry = entries[i];
        if (entry.size != dim)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "{}: {} centroid {} has {} dimensions, expected {}",
                name, source, entry.cid, entry.size, dim);

        /// The result type is exactly UInt32 - reject anything greater
        if (!ivf && entry.cid > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{}: {} has cid {} which exceeds the UInt32 range of the result",
                name, source, entry.cid);

        if (entry.level > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{}: {} centroid {} has level {}, only levels 0 (leaf) and 1 (coarse) are supported",
                name, source, entry.cid, entry.level);

        vecs[i] = entry.vec;
        if constexpr (ivf)
        {
            ids[i] = static_cast<UInt32>(i);
            (*cluster_ids)[i] = entry.cid;
        }
        else
            ids[i] = static_cast<UInt32>(entry.cid);
    }

    auto build_matrix = [&](size_t begin, size_t end)
    {
        CentroidMatrix matrix;
        matrix.build(std::span<const Float32 * const>(vecs.data() + begin, end - begin), dim, ids.data() + begin);
        return matrix;
    };

    Centroids result;
    if (!two_level)
    {
        result = std::make_shared<const CentroidMatrix>(build_matrix(0, entries.size()));
    }
    else
    {
        const auto num_leaves = static_cast<size_t>(
            std::ranges::partition_point(entries, [](const IndexEntry & entry) { return entry.level == 0; }) - entries.begin());
        if (num_leaves == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: {} has no level 0 (leaf) centroids", name, source);
        for (size_t i = num_leaves + 1; i < entries.size(); ++i)
            if (entries[i].cid == entries[i - 1].cid)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{}: {} has more than one level 1 centroid with cid {}", name, source, entries[i].cid);

        /// A coarse centroid without leaves (k-means can leave one) is dropped, so every probe opens a cluster.
        auto hierarchical = std::make_shared<HierarchicalCentroids>();
        hierarchical->dim = dim;
        VectorWithMemoryTracking<const Float32 *> coarse_vecs;
        VectorWithMemoryTracking<UInt32> coarse_ids;
        size_t coarse_pos = num_leaves;
        for (size_t begin = 0, end = 0; begin < num_leaves; begin = end)
        {
            const UInt64 parent = entries[begin].parent;
            while (end < num_leaves && entries[end].parent == parent)
                ++end;
            while (coarse_pos < entries.size() && entries[coarse_pos].cid < parent)
                ++coarse_pos;
            if (coarse_pos == entries.size() || entries[coarse_pos].cid != parent)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{}: {} leaf centroid {} has parent {}, which is not the cid of a level 1 centroid",
                    name, source, entries[begin].cid, parent);
            coarse_vecs.push_back(vecs[coarse_pos]);
            coarse_ids.push_back(ids[coarse_pos]);
            hierarchical->clusters.push_back(build_matrix(begin, end));
        }
        hierarchical->coarse.build(coarse_vecs, dim, coarse_ids.data());
        result = std::move(hierarchical);
    }

    return {result, cluster_ids};
}

class FunctionAssignCentroid : public IFunction
{
public:
    static constexpr auto name = "assignCentroid";

    explicit FunctionAssignCentroid(ContextPtr context_) : dict_helper(std::move(context_)) {}
    static FunctionPtr create(ContextPtr context_) { return std::make_shared<FunctionAssignCentroid>(context_); }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 2; }
    bool isDeterministic() const override { return false; } /// dictionary form depends on external, mutable state
    bool isSuitableForConstantFolding() const override { return false; }
    /// Only kicks in when every argument is constant, and `getArgumentsThatAreAlwaysConstant` keeps the
    /// centroids a `ColumnConst` even then, which is what the matrix builder expects.
    bool useDefaultImplementationForConstants() const override { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    /// The second argument holds the centroids when it is an array, otherwise it names a dictionary.
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() != 2 || isArray(arguments[1].type))
            return;

        /// The framework requires a constant name only at execution, where the default of another column can stand for it.
        if (!arguments[1].column || !isColumnConst(*arguments[1].column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "The name of a dictionary in function {} must be a constant string", getName());

        dict_helper.checkDictionaryAccess(arguments, 1);
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires 2 arguments: assignCentroid(vec, centroids | dict_name)", name);

        const auto * vec_type = typeid_cast<const DataTypeArray *>(arguments[0].type.get());
        if (!vec_type || !isVectorElementType(vec_type->getNestedType()))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument of {} must be an array of Float32, Float64, BFloat16, Int8 or UInt8", name);

        if (!isCentroidsArray(arguments[1].type) && !isString(arguments[1].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Second argument of {} must be a constant array of arrays of Float32, Float64, BFloat16, Int8 or UInt8 "
                "(the centroids) or a constant String (a dictionary name)", name);

        /// Needs recorded use here, while the query is analyzed. Qualifying the name records without loading anything.
        /// Inspected on plans with make_distributed_plan=1 to evaluate dictionary use
        if (const auto * dict_name_col = checkAndGetColumnConst<ColumnString>(arguments[1].column.get()))
        {
            const auto & context = dict_helper.getContext();
            [[maybe_unused]] const auto qualified_table_name = context->getExternalDictionariesLoader().qualifyDictionaryNameWithDatabase(dict_name_col->getValue<String>(), context);
        }

        return make_intrusive<DataTypeUInt32>();
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        /// A distributed initiator can see zero rows with no local copy of the dictionary, so resolving one
        /// here would throw where an empty column is the answer.
        if (input_rows_count == 0)
            return ColumnUInt32::create();

        /// Shared, not owned: the dictionary form hands back the cached centroids, which another thread may
        /// swap, so the refcount is what keeps these alive for the duration of the call.
        Centroids centroids;
        if (isString(arguments[1].type))
        {
            /// Constness is enforced by the framework, see `getArgumentsThatAreAlwaysConstant`.
            centroids = getDictionaryCentroids(assert_cast<const ColumnConst &>(*arguments[1].column).getValue<String>());
        }
        else
        {
            centroids = buildConstMatrix(arguments[1]);
        }

        ColumnPtr vec_full = toFloat32Array(arguments[0]);
        const auto & vec = assert_cast<const ColumnArray &>(*vec_full);
        const auto & vec_data = assert_cast<const ColumnFloat32 &>(vec.getData()).getData();
        const auto & vec_offsets = vec.getOffsets();

        auto result = ColumnUInt32::create(input_rows_count);
        auto & res = result->getData();
        std::visit([&](const auto & impl) { impl->assignBlock(vec_data.data(), vec_offsets, input_rows_count, res); }, centroids);
        return result;
    }

private:
    /// The kernels read Float32. Any other accepted element type is converted once here rather than rejected, so
    /// `assignCentroid([1.0, 2.0], ...)` works with plain array literals, which are Array(Float64).
    static ColumnPtr toFloat32Array(const ColumnWithTypeAndName & arg)
    {
        static const DataTypePtr target = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>());
        ColumnWithTypeAndName full{arg.column->convertToFullColumnIfConst(), arg.type, arg.name};
        if (target->equals(*arg.type))
            return full.column;
        return castColumn(full, target);
    }

    mutable FunctionDictHelper dict_helper;
    mutable std::mutex cache_mutex;
    /// A `weak_ptr`, not a raw pointer: expression actions can outlive a query, and comparing raw addresses
    /// is unsafe across a reload - the old dictionary can be destroyed and a later one allocated at the same
    /// address, which would hand back a matrix built from the previous version. A `weak_ptr` expires with the
    /// object it pointed at, so a reused address can never look like a hit. It also does not keep the old
    /// dictionary alive, which a `shared_ptr` here would.
    mutable std::weak_ptr<const IDictionary> cached_dict;
    mutable Centroids cached_centroids;

    static bool isVectorElementType(const DataTypePtr & type) { return isFloat(type) || isInt8(type) || isUInt8(type); }

    static bool isCentroidsArray(const DataTypePtr & type)
    {
        const auto * outer = typeid_cast<const DataTypeArray *>(type.get());
        if (!outer)
            return false;
        const auto * inner = typeid_cast<const DataTypeArray *>(outer->getNestedType().get());
        return inner && isVectorElementType(inner->getNestedType());
    }

    /// Build the matrix from a constant Array(Array(Float32)) argument. Ids are the array positions (0..k-1).
    static std::shared_ptr<const CentroidMatrix> buildConstMatrix(const ColumnWithTypeAndName & arg)
    {
        const auto & col_const = assert_cast<const ColumnConst &>(*arg.column);

        /// Convert to Array(Array(Float32)) first, so a Float64 or BFloat16 literal is accepted. The data
        /// column behind the constant carries `arg.type` itself, not its nested type.
        static const DataTypePtr target
            = make_intrusive<DataTypeArray>(make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>()));
        ColumnPtr casted = col_const.getDataColumnPtr();
        if (!target->equals(*arg.type))
            casted = castColumn({casted, arg.type, arg.name}, target);

        const auto & outer_array = assert_cast<const ColumnArray &>(*casted);                    /// one row = the num_centroids centroids
        const auto & inner_array = assert_cast<const ColumnArray &>(outer_array.getData());            /// num_centroids inner_array arrays
        const auto & values = assert_cast<const ColumnFloat32 &>(inner_array.getData()).getData();

        size_t num_centroids = outer_array.getOffsets()[0];
        if (num_centroids == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "assignCentroid: centroids array is empty");

        size_t dim = inner_array.getOffsets()[0];
        if (dim == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "assignCentroid: centroids have zero dimension");

        VectorWithMemoryTracking<const Float32 *> centroid_data(num_centroids);
        for (size_t centroid_index = 0; centroid_index < num_centroids; ++centroid_index)
        {
            size_t start = centroid_index ? inner_array.getOffsets()[static_cast<ssize_t>(centroid_index) - 1] : 0;
            size_t length = inner_array.getOffsets()[centroid_index] - start;
            if (length != dim)
                throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                    "assignCentroid: centroid {} has {} dimensions, expected {}", centroid_index, length, dim);
            centroid_data[centroid_index] = values.data() + start;
        }

        auto matrix = std::make_shared<CentroidMatrix>();
        matrix->build(centroid_data, dim, /*id_values=*/nullptr);
        return matrix;
    }

    /// Read the named dictionary once (cid, vec, and level, parent when present), cached until the dictionary reloads.
    Centroids getDictionaryCentroids(const String & dict_name) const
    {
        auto dictionary = dict_helper.getDictionary(dict_name);

        /// The lock is held across the read-and-build, not just the lookup.
        std::lock_guard lock(cache_mutex);

        if (cached_dict.lock() == dictionary)
            return cached_centroids;

        const auto dictionary_columns = StorageDictionary::getNamesAndTypes(dictionary->getStructure(), /*validate_id_type=*/false);
        const bool has_level = dictionary_columns.contains("level");
        const bool has_parent = dictionary_columns.contains("parent");
        if (has_level != has_parent)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "assignCentroid: dictionary {} has a `{}` column but no `{}` column, a two-level dictionary needs both",
                dict_name, has_level ? "level" : "parent", has_level ? "parent" : "level");
        const bool two_level = has_level;

        Names columns{"cid", "vec"};
        if (two_level)
            columns.insert(columns.end(), {"level", "parent"});

        /// Full-read the dictionary (same mechanism the dictionary() table function uses).
        QueryPipeline pipeline(dictionary->read(columns, /*max_block_size=*/65536, /*num_streams=*/1));
        PullingPipelineExecutor executor(pipeline);

        auto result = buildCentroids</*ivf=*/ false>(
            [&](Block & block) { return executor.pull(block); }, two_level, "dictionary " + dict_name).first;

        cached_centroids = result;
        cached_dict = dictionary;
        return result;
    }
};

/// The centroids of a `ClusteredVectorMergeTree` table in memory (see `getIvfCentroids`).
struct IvfCentroids : public IIvfCentroids
{
    Centroids centroids;
    /// The cluster id of each centroid, by its position in the matrices of `centroids`.
    ClusterIds cluster_ids;
    bool cosine = false;
};

std::shared_ptr<const IvfCentroids> getIvfCentroidsOfTable(const String & table_uuid, const ContextPtr & context, bool for_insert)
{
    const auto centroids = getIvfCentroids(table_uuid, context, for_insert,
        [](const Block & rows, const IvfOrganization & organization, const String & source) -> std::shared_ptr<const IIvfCentroids>
        {
            auto result = std::make_shared<IvfCentroids>();
            bool pulled = false;
            auto pull = [&](Block & block)
            {
                if (pulled || rows.rows() == 0)
                    return false;
                block = rows;
                pulled = true;
                return true;
            };
            std::tie(result->centroids, result->cluster_ids)
                = buildCentroids</*ivf=*/ true>(pull, rows.has("level"), "centroids table " + source);
            result->cosine = organization.distance_function == "cosineDistance";
            return result;
        });
    return std::static_pointer_cast<const IvfCentroids>(centroids);
}

/// The vectors of a column `Array(Float32|Float64|BFloat16|Int8|UInt8)`, converted to `Array(Float32)` for the kernels.
ColumnPtr toFloat32Array(const ColumnWithTypeAndName & arg)
{
    static const DataTypePtr target = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>());
    ColumnWithTypeAndName full{arg.column->convertToFullColumnIfConst(), arg.type, arg.name};
    if (target->equals(*arg.type))
        return full.column;
    return castColumn(full, target);
}

/// The vectors of a column `Array(<integer or float>)` scaled to unit length in `Float64` and converted to `Array(Float32)`. The cosine
/// distance does not depend on the norm of a vector, but in `Float32` a vector of a norm far from that of the centroids loses its
/// direction (e.g. it rounds to zero), or the differences between the centroids in the reconstruction of the cosine distance from the
/// squared L2 distance. A zero vector stays zero.
ColumnPtr toNormalizedFloat32Array(const ColumnWithTypeAndName & arg)
{
    static const DataTypePtr float64_array = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat64>());
    const ColumnPtr full = castColumn({arg.column->convertToFullColumnIfConst(), arg.type, arg.name}, float64_array);
    const auto & array = assert_cast<const ColumnArray &>(*full);
    const auto & values = assert_cast<const ColumnFloat64 &>(array.getData()).getData();
    const auto & offsets = array.getOffsets();

    auto result_values = ColumnFloat32::create(values.size());
    auto & normalized = result_values->getData();
    size_t start = 0;
    for (const auto end : offsets)
    {
        /// The norm is computed with a scale, so that the squares neither overflow nor underflow.
        Float64 max_abs = 0;
        for (size_t i = start; i < end; ++i)
            max_abs = std::max(max_abs, std::abs(values[i]));
        if (max_abs > 0 && std::isfinite(max_abs))
        {
            Float64 scaled_sq_norm = 0;
            for (size_t i = start; i < end; ++i)
                scaled_sq_norm += (values[i] / max_abs) * (values[i] / max_abs);
            const Float64 scaled_norm = std::sqrt(scaled_sq_norm);
            for (size_t i = start; i < end; ++i)
                normalized[i] = static_cast<Float32>(values[i] / max_abs / scaled_norm);
        }
        else
        {
            /// A zero vector, or one with non-finite values, which the check of the input refuses.
            for (size_t i = start; i < end; ++i)
                normalized[i] = static_cast<Float32>(values[i]);
        }
        start = end;
    }
    return ColumnArray::create(std::move(result_values), array.getOffsetsPtr());
}

bool isVectorType(const DataTypePtr & type)
{
    const auto * array = typeid_cast<const DataTypeArray *>(type.get());
    if (!array)
        return false;
    const auto & nested = array->getNestedType();
    return isFloat(nested) || isInt8(nested) || isUInt8(nested);
}

/// The types of a reference vector of a search, as the distance functions accept them: arrays of any integer or float type.
bool isReferenceVectorType(const DataTypePtr & type)
{
    const auto * array = typeid_cast<const DataTypeArray *>(type.get());
    if (!array)
        return false;
    const auto & nested = array->getNestedType();
    return isFloat(nested) || isNativeInteger(nested);
}

/// `__ivfAssign(vec, table_uuid)`: the cluster of each vector in the `ClusteredVectorMergeTree` table with this UUID, i.e. its
/// nearest centroid, as `assignCentroid` (including the two-level search) with cluster ids of the whole `UInt64` range.
class FunctionIvfAssign : public IFunction
{
public:
    static constexpr auto name = "__ivfAssign";

    explicit FunctionIvfAssign(ContextPtr context_) : context(std::move(context_)) {}
    static FunctionPtr create(ContextPtr context_) { return std::make_shared<FunctionIvfAssign>(context_); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isDeterministic() const override { return false; } /// the centroids of the table change
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!isVectorType(arguments[0].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument of {} must be an array of Float32, Float64, BFloat16, Int8 or UInt8", name);
        if (!isString(arguments[1].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Second argument of {} must be a constant String (the UUID of a ClusteredVectorMergeTree table)", name);
        return make_intrusive<DataTypeUInt64>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return ColumnUInt64::create();

        const auto table = getIvfCentroidsOfTable(
            assert_cast<const ColumnConst &>(*arguments[1].column).getValue<String>(), context, /*for_insert=*/ true);

        /// A vector of a cosine table is normalized as the reference vector of `__ivfProbe`, so that both agree on its direction.
        ColumnPtr vec_full = table->cosine ? toNormalizedFloat32Array(arguments[0]) : toFloat32Array(arguments[0]);
        const auto & vec = assert_cast<const ColumnArray &>(*vec_full);
        const auto & vec_data = assert_cast<const ColumnFloat32 &>(vec.getData()).getData();

        PaddedPODArray<UInt32> positions(input_rows_count);
        std::visit([&](const auto & impl) { impl->assignBlock(vec_data.data(), vec.getOffsets(), input_rows_count, positions); },
            table->centroids);

        auto result = ColumnUInt64::create(input_rows_count);
        auto & res = result->getData();
        for (size_t row = 0; row < input_rows_count; ++row)
            res[row] = (*table->cluster_ids)[positions[row]];
        return result;
    }

private:
    /// Held, not weak: the expressions of an INSERT (the cluster id column) outlive the context which built them.
    const ContextPtr context;
};

/// `__ivfProbe(vec, table_uuid, nprobe, epsilon)`: the clusters of the `ClusteredVectorMergeTree` table with this UUID which a
/// vector search with the reference vector `vec` reads, nearest first: the `nprobe` clusters whose centroids are nearest to `vec` by
/// the distance function of the table, and with `epsilon` > 0 only those within `(1 + epsilon)` times the distance of the nearest.
/// With a coarse level, the nearest centroids are searched under the coarse centroids nearest to `vec`, so they are approximate.
class FunctionIvfProbe : public IFunction
{
public:
    static constexpr auto name = "__ivfProbe";

    /// The coarse centroids searched: at least HierarchicalCentroids::COARSE_PROBES (as for the assignment of a row), and enough to
    /// hold this many times nprobe leaves on average.
    static constexpr size_t COARSE_LEAVES_PER_PROBE = 4;

    explicit FunctionIvfProbe(ContextPtr context_) : context(std::move(context_)) {}
    static FunctionPtr create(ContextPtr context_) { return std::make_shared<FunctionIvfProbe>(context_); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 4; }
    [[nodiscard]] bool isDeterministic() const override { return false; } /// the centroids of the table change
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2, 3}; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!isReferenceVectorType(arguments[0].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument of {} must be an array of integers or floats", name);
        if (!isString(arguments[1].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Second argument of {} must be a constant String (the UUID of a ClusteredVectorMergeTree table)", name);
        if (!isUInt(arguments[2].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Third argument of {} (nprobe) must be a constant unsigned integer", name);
        if (!isFloat(arguments[3].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Fourth argument of {} (epsilon) must be a constant Float", name);
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto result_ids = ColumnUInt64::create();
        auto result_offsets = ColumnArray::ColumnOffsets::create();
        if (input_rows_count != 0)
        {
            const auto table = getIvfCentroidsOfTable(
                assert_cast<const ColumnConst &>(*arguments[1].column).getValue<String>(), context, /*for_insert=*/ false);
            const UInt64 nprobe = arguments[2].column->getUInt(0);
            const Float64 epsilon = arguments[3].column->getFloat64(0);
            if (!std::isfinite(epsilon) || epsilon < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Fourth argument of {} (epsilon) must be a non-negative number", name);

            ColumnPtr vec_full = table->cosine ? toNormalizedFloat32Array(arguments[0]) : toFloat32Array(arguments[0]);
            const auto & vec = assert_cast<const ColumnArray &>(*vec_full);
            const auto & vec_data = assert_cast<const ColumnFloat32 &>(vec.getData()).getData();
            const auto & offsets = vec.getOffsets();
            const size_t dim = std::visit([](const auto & impl) { return impl->dim; }, table->centroids);
            CentroidMatrix::checkInput(vec_data.data(), offsets, input_rows_count, dim);

            auto & ids = result_ids->getData();
            auto & result_offsets_data = result_offsets->getData();
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                probe(*table, vec_data.data() + row * dim, dim, nprobe, epsilon, ids);
                result_offsets_data.push_back(ids.size());
            }
        }
        return ColumnArray::create(std::move(result_ids), std::move(result_offsets));
    }

private:
    /// A centroid by its distance to the reference vector, and its position in the matrices.
    using Candidate = std::pair<Float64, UInt32>;

    /// The distance of the vector with squared norm `vec_sq_norm` to a centroid with squared norm `centroid_sq_norm`, by the distance
    /// function of the table, from their squared L2 distance.
    static Float64 distance(bool cosine, Float64 sq_l2, Float64 vec_sq_norm, Float64 centroid_sq_norm)
    {
        sq_l2 = std::max(sq_l2, 0.0);
        if (!cosine)
            return std::sqrt(sq_l2);
        const Float64 norms = std::sqrt(vec_sq_norm * centroid_sq_norm);
        if (norms == 0)
            return 1;
        /// Rounding of the squared L2 distance in `Float32` can make it slightly negative for a centroid equal to the vector: the
        /// nearest distance must not be negative, or the bound `(1 + epsilon)` times it excludes the nearest centroid itself.
        return std::max(0.0, 1 - (vec_sq_norm + centroid_sq_norm - sq_l2) / (2 * norms));
    }

    /// Appends the distances of `vec` to every centroid of `matrix`, with `position` (the index into the matrix) or the ids of the
    /// matrix.
    static void appendCandidates(
        const CentroidMatrix & matrix, const Float32 * vec, Float64 vec_sq_norm, bool cosine, bool by_position,
        VectorWithMemoryTracking<Float32> & scores, VectorWithMemoryTracking<Candidate> & candidates)
    {
        scores.resize(matrix.paddedSize());
        matrix.scoreAll(vec, 1, scores.data(), matrix.paddedSize());
        for (size_t i = 0; i < matrix.num_centroids; ++i)
            candidates.emplace_back(
                distance(cosine, static_cast<Float64>(scores[i]), vec_sq_norm, static_cast<Float64>(matrix.centroid_sq_norms[i])), by_position ? static_cast<UInt32>(i) : matrix.ids[i]);
    }

    static void probe(const IvfCentroids & table, const Float32 * vec, size_t dim, UInt64 nprobe, Float64 epsilon, PaddedPODArray<UInt64> & ids)
    {
        Float64 vec_sq_norm = 0;
        for (size_t i = 0; i < dim; ++i)
            vec_sq_norm += static_cast<Float64>(vec[i]) * static_cast<Float64>(vec[i]);

        VectorWithMemoryTracking<Float32> scores;
        VectorWithMemoryTracking<Candidate> candidates;
        const auto & cluster_ids = *table.cluster_ids;
        /// Ties go to the lower cluster id.
        auto nearer = [&](const Candidate & a, const Candidate & b)
        {
            return a.first < b.first || (a.first == b.first && cluster_ids[a.second] < cluster_ids[b.second]);
        };

        if (const auto * matrix = std::get_if<std::shared_ptr<const CentroidMatrix>>(&table.centroids))
        {
            appendCandidates(**matrix, vec, vec_sq_norm, table.cosine, /*by_position=*/ false, scores, candidates);
        }
        else
        {
            const auto & hierarchical = *std::get<std::shared_ptr<const HierarchicalCentroids>>(table.centroids);
            VectorWithMemoryTracking<Candidate> coarse;
            appendCandidates(hierarchical.coarse, vec, vec_sq_norm, table.cosine, /*by_position=*/ true, scores, coarse);

            const size_t num_clusters = hierarchical.clusters.size();
            size_t num_leaves = 0;
            for (const auto & cluster : hierarchical.clusters)
                num_leaves += cluster.num_centroids;
            const Float64 wanted_leaves = static_cast<Float64>(COARSE_LEAVES_PER_PROBE) * static_cast<Float64>(nprobe);
            const auto probes = std::min<size_t>(num_clusters, std::max<size_t>(HierarchicalCentroids::COARSE_PROBES,
                static_cast<size_t>(std::ceil(wanted_leaves * static_cast<Float64>(num_clusters) / static_cast<Float64>(num_leaves)))));

            /// The coarse centroids are compared by position, which orders them by cluster id.
            auto nearer_coarse = [](const Candidate & a, const Candidate & b) { return a < b; };
            std::partial_sort(coarse.begin(), coarse.begin() + probes, coarse.end(), nearer_coarse);
            for (size_t i = 0; i < probes; ++i)
                appendCandidates(hierarchical.clusters[coarse[i].second], vec, vec_sq_norm, table.cosine, /*by_position=*/ false, scores, candidates);
        }

        const auto count = static_cast<size_t>(std::min<UInt64>(nprobe, candidates.size()));
        std::partial_sort(candidates.begin(), candidates.begin() + count, candidates.end(), nearer);
        const Float64 max_distance = epsilon > 0 && count != 0 ? (1 + epsilon) * candidates[0].first : std::numeric_limits<Float64>::infinity();
        for (size_t i = 0; i < count && candidates[i].first <= max_distance; ++i)
            ids.push_back(cluster_ids[candidates[i].second]);
    }

    /// Held, not weak, as in FunctionIvfAssign.
    const ContextPtr context;
};

}

REGISTER_FUNCTION(AssignCentroid)
{
    FunctionDocumentation::Description description =
        "Returns the id of the nearest (L2) centroid to a vector. The centroids are given as a constant "
        "array of arrays, where the id is the 0-based position in that array, or as the name of a "
        "`Dictionary` holding the attributes `cid` and `vec`, where the id is `cid`.\n\n"
        "If the dictionary also has the columns `level` and `parent`, the search is two-level and approximate:\n\n"
        "- Rows with `level` 0 are leaf centroids. Only their ids are returned.\n"
        "- Rows with `level` 1 are coarse centroids. The `parent` of a leaf is the `cid` of its coarse centroid.\n"
        "- The vector is compared with every coarse centroid, then only with the leaves of the 16 nearest ones.\n"
        "- The result is the nearest of those leaves. It is the nearest leaf overall when its coarse centroid is among "
        "the 16, and always when at most 16 coarse centroids have leaves.\n"
        "- Coarse centroids without leaves are ignored.\n\n"
        "Only one of `level` and `parent`, a `level` other than 0 or 1, a leaf whose `parent` is not the `cid` of a "
        "coarse centroid, no leaves, or two coarse centroids with the same `cid` is an error.";
    FunctionDocumentation::Syntax syntax = "assignCentroid(vec, centroids | dict_name)";
    FunctionDocumentation::Arguments arguments = {
        {"vec", "Vector to assign. Its dimension must match the dimension of the centroids. Element types other than "
                "`Float32` are converted to `Float32`, which is what the scoring kernel uses.",
         {"Array(Float32)", "Array(Float64)", "Array(BFloat16)", "Array(Int8)", "Array(UInt8)"}},
        {"centroids", "The centroids to score against, which must be constant. Given as an array of equally sized, "
                      "non-empty arrays with any of the element types accepted for `vec` (not necessarily the same "
                      "one), the id then being the 0-based position in that array; or as the name of a `Dictionary` "
                      "with an attribute `cid` of an unsigned integer type that fits `UInt32` and an attribute `vec` "
                      "of type `Array(Float32)`, the id then being `cid`. Optional columns `level` and `parent` of "
                      "unsigned integer types select the two-level search. The dictionary is read once and cached "
                      "until it reloads.",
         {"Array(Array(Float32))", "Array(Array(Float64))", "Array(Array(BFloat16))", "Array(Array(Int8))",
          "Array(Array(UInt8))", "String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The nearest centroid id.", {"UInt32"}};
    FunctionDocumentation::Examples examples = {
        {"Inline centroids",
         "SELECT assignCentroid([1.0, 2.0]::Array(Float32), [[0.0, 0.0], [1.0, 2.0]]::Array(Array(Float32)))", "1"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::MachineLearning;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionAssignCentroid>(documentation);

    FunctionDocumentation::Description ivf_description =
        "Internal function used by the `ClusteredVectorMergeTree` engine to assign rows to their clusters. Like `assignCentroid` with "
        "the centroids of the table, including the two-level search, with cluster ids of the whole `UInt64` range.";
    FunctionDocumentation::Syntax ivf_syntax = "__ivfAssign(vec, table_uuid)";
    FunctionDocumentation::Arguments ivf_arguments = {
        {"vec", "Vector to assign.", {"Array(Float32)", "Array(Float64)", "Array(BFloat16)", "Array(Int8)", "Array(UInt8)"}},
        {"table_uuid", "UUID of the `ClusteredVectorMergeTree` table.", {"String"}}};
    FunctionDocumentation::ReturnedValue ivf_returned_value = {"The id of the nearest cluster.", {"UInt64"}};
    FunctionDocumentation::IntroducedIn ivf_introduced_in = {26, 12};
    FunctionDocumentation ivf_documentation = {ivf_description, ivf_syntax, ivf_arguments, {}, ivf_returned_value, {}, ivf_introduced_in,
        FunctionDocumentation::Category::Internal};
    factory.registerFunction<FunctionIvfAssign>(ivf_documentation);

    FunctionDocumentation::Description probe_description =
        "Internal function used by the `ClusteredVectorMergeTree` engine to find the clusters which a vector search reads: the "
        "clusters whose centroids are nearest to the reference vector by the distance function of the table, nearest first. With a "
        "coarse level, they are searched under the nearest coarse centroids.";
    FunctionDocumentation::Syntax probe_syntax = "__ivfProbe(vec, table_uuid, nprobe, epsilon)";
    FunctionDocumentation::Arguments probe_arguments = {
        {"vec", "Reference vector.", {"Array(Float32)", "Array(Float64)", "Array(BFloat16)", "Array(Int8)", "Array(UInt8)"}},
        {"table_uuid", "UUID of the `ClusteredVectorMergeTree` table.", {"String"}},
        {"nprobe", "Number of clusters.", {"UInt*"}},
        {"epsilon", "If > 0, only the clusters within `(1 + epsilon)` times the distance of the nearest one.", {"Float*"}}};
    FunctionDocumentation::ReturnedValue probe_returned_value = {"The ids of the nearest clusters.", {"Array(UInt64)"}};
    FunctionDocumentation probe_documentation = {probe_description, probe_syntax, probe_arguments, {}, probe_returned_value, {},
        ivf_introduced_in, FunctionDocumentation::Category::Internal};
    factory.registerFunction<FunctionIvfProbe>(probe_documentation);
}

}
