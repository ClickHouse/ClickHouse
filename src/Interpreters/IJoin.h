#pragma once

#include <memory>
#include <optional>
#include <string>

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Core/Joins.h>
#include <Interpreters/BoundJoinPredicate.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
}

struct JoinParameters;
using JoinParametersPtr = std::shared_ptr<const JoinParameters>;
struct JoinSpec;
class IChunksStream;
using ChunksStreamPtr = std::shared_ptr<IChunksStream>;

class IJoin;
using JoinPtr = std::shared_ptr<IJoin>;

class ISpillable;

enum class JoinPipelineType : uint8_t
{
    /*
     * Right stream processed first, then when join data structures are ready, the left stream is processed using it.
     * The pipeline is not sorted.
     */
    FillRightFirst,

    /*
     * Only the left stream is processed. Right is already filled.
     */
    FilledRight,

    /*
     * The pipeline is created from the left and right streams processed with merging transform.
     * Left and right streams have the same priority and are processed simultaneously.
     * The pipelines are sorted.
     */
    YShaped,
};

class IJoinResult;
using JoinResultPtr = std::unique_ptr<IJoinResult>;

class IJoinResult
{
public:
    virtual ~IJoinResult() = default;

    /// Returns the next part of the result, or nothing when no part is left. A part can have no rows.
    virtual std::optional<Chunk> next() = 0;

    /// Right table rows matched while producing the result. Only meaningful once the result is exhausted.
    /// Empty when the probe never counted matches, so its zero would be structural rather than measured.
    [[nodiscard]] virtual std::optional<size_t> getMatchedRightRows() const { return 0; }

    static JoinResultPtr createFromChunk(Chunk chunk);
};

/// Folds one `getMatchedRightRows()` into a running total. Empty absorbs: a total counts every match
/// only if every part of it did.
inline void addMatchedRightRows(std::optional<size_t> & total, std::optional<size_t> part)
{
    if (!part)
        total.reset();
    else if (total)
        *total += *part;
}

/// Says which build stream a build-side call works for, and whether the join checks the size limits.
///
/// The pipeline fills a join from N concurrent `FillingRightJoinSideTransform`s only when
/// `supportParallelJoin` is true. It gives them the streams 0 to N - 1 (`forStream`), with N at most
/// `getMaxBuildThreads` when that is not zero. Calls with the same stream never overlap. Calls with
/// different streams can, so a join may keep unsynchronized state per stream, indexed by `getStream`.
///
/// A join that inserts into another join passes the context of the stream it works for, or
/// `callerChecksLimits` of it. That covers the caller's own block, every block it converts, replays,
/// re-buckets or drains during the call. It holds even when the join serializes those inserts under
/// a lock of its own.
///
/// `serial` claims that no other insert into the join can overlap this one. Only an owner that fills a
/// join one call at a time uses it. That is a single filler, join by layers, `StorageJoin` (its inserts
/// take the table's write lock), and code that runs while no build stream can run (`onBuildPhaseFinish`,
/// after the build phase, or a spill replay protected from concurrent inserts).
class JoinBuildContext
{
public:
    /// Stream `stream` of the `num_streams` streams that fill one join concurrently.
    static JoinBuildContext forStream(size_t stream, size_t num_streams);

    static JoinBuildContext serial() { return JoinBuildContext(0, 1, /*join_checks_limits_=*/true); }

    /// The same stream, but the join does not check `max_rows_in_join` and `max_bytes_in_join`. For a
    /// caller that checks the limits itself, or that re-inserts blocks the limits already admitted.
    [[nodiscard]] JoinBuildContext callerChecksLimits() const { return JoinBuildContext(stream, num_streams, /*join_checks_limits_=*/false); }

    [[nodiscard]] size_t getStream() const { return stream; }
    /// The number of streams the pipeline started; 1 for `serial`. Wrappers forward it, so it is not the
    /// receiver's real concurrency.
    [[nodiscard]] size_t getNumStreams() const { return num_streams; }
    [[nodiscard]] bool joinChecksLimits() const { return join_checks_limits; }

private:
    JoinBuildContext(UInt32 stream_, UInt32 num_streams_, bool join_checks_limits_)
        : stream(stream_), num_streams(num_streams_), join_checks_limits(join_checks_limits_)
    {
    }

    UInt32 stream;
    UInt32 num_streams;
    bool join_checks_limits;
};

/// A build that a join needs before its next delayed blocks, split into steps so that the streams of the
/// pipeline do it together: a grace hash join loads the right side of a bucket from disk this way.
/// The steps run inside the processors of the pipeline, so the build needs no threads of its own: the
/// executor of the pipeline decides how many threads do the build. See `IJoin::getDelayedBlocksBuild`.
class IDelayedBlocksBuild
{
public:
    virtual ~IDelayedBlocksBuild() = default;

    /// Does one step of the build for `stream`, one of the `num_streams` streams given to `getDelayedBlocksBuild`.
    /// Returns false when no step is left for this stream, while the other streams may still have steps to do.
    /// The calls for different streams can overlap, the calls for one stream cannot.
    virtual bool step(size_t stream) = 0;
};

using DelayedBlocksBuildPtr = std::shared_ptr<IDelayedBlocksBuild>;

class IJoin
{
public:
    virtual ~IJoin() = default;

    [[nodiscard]] virtual std::string getName() const = 0;

    [[nodiscard]] virtual std::string getAlgorithm() const = 0;

    [[nodiscard]] virtual const JoinParameters & getParameters() const = 0;

    /// The columns that the join reads and returns, by position in the headers of its inputs.
    [[nodiscard]] const JoinSpec & getJoinSpec() const;

    /// The `join_any_take_last_row` setting: for `ANY` joins it selects the last matching right-side
    /// row instead of the first one. It is not part of `JoinParameters`, it is baked into the concrete
    /// algorithm, so algorithms that honor it expose it here. Algorithms for which the setting is
    /// meaningless keep the default.
    [[nodiscard]] virtual bool anyTakeLastRow() const { return false; }

    /// Returns true if clone is supported
    [[nodiscard]] virtual bool isCloneSupported() const
    {
        return false;
    }

    /// A new empty join with the same algorithm
    [[nodiscard]] virtual std::shared_ptr<IJoin> clone(JoinParametersPtr parameters_,
        SharedHeader left_sample_block_,
        SharedHeader right_sample_block_) const
    {
        (void)parameters_;
        (void)left_sample_block_;
        (void)right_sample_block_;
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Clone method is not supported for {}", getName());
    }

    /// Whether the join can be executed by shards: as independent joins of the shards of its inputs, each
    /// by its own join made by `cloneForShard` (see `QueryPipelineBuilder::joinPipelinesByShards`).
    /// It is weaker than `isCloneSupported`, which the query plan optimizations ask before they replace
    /// the join of a step with its clone: a join can be made anew for a shard and still not be replaceable.
    [[nodiscard]] virtual bool isCloneForShardSupported() const { return isCloneSupported(); }

    /// A new empty join for one of the shards of this join, which `num_streams` of the `total_streams`
    /// streams of this join build and probe. The joins of the shards run at the same time, so what this
    /// join may use as a whole, such as memory, is divided between them in proportion to their streams.
    [[nodiscard]] virtual std::shared_ptr<IJoin> cloneForShard(
        JoinParametersPtr parameters_,
        SharedHeader left_sample_block_,
        SharedHeader right_sample_block_,
        size_t /*num_streams*/,
        size_t /*total_streams*/) const
    {
        return clone(parameters_, std::move(left_sample_block_), std::move(right_sample_block_));
    }

    /// Adds a chunk of the right input. It has the columns of the right header of the join specification.
    /// `context` says which build stream makes the call and whether the join checks the size limits.
    /// @returns false if the caller should stop adding chunks, for example because a limit was exceeded.
    virtual bool addChunk(Chunk chunk, JoinBuildContext context);

    /// Joins a chunk of the left input with the right side that `addChunk` built. The chunk has the columns of the
    /// left header of the join specification. Could be called from different threads in parallel.
    virtual JoinResultPtr joinChunk(Chunk chunk);

    /// For each column that `joinChunk` returns, the column of the left header or of the right header that it holds.
    [[nodiscard]] virtual VectorWithMemoryTracking<JoinColumnSource> getResultSources() const = 0;

    /// The header of the chunks that `joinChunk` returns: the columns of `getResultSources` in the two headers of
    /// the join specification.
    [[nodiscard]] Block getResultHeader() const;

    /// Keeps the totals of the right input (see WITH TOTALS) to use later. They have the columns of the right header.
    /// A chunk without columns is ignored, so `getTotals` has a value only when the totals have columns.
    /// A right side with totals has one build stream, which sets them once before the build phase finishes, so they need
    /// no lock.
    virtual void setTotals(Chunk chunk);
    [[nodiscard]] virtual const std::optional<Chunk> & getTotals() const { return totals; }
    /// The totals as a block of the right header of the join specification. An empty block without totals.
    [[nodiscard]] Block getTotalsBlock() const;

    /// Number of rows/bytes stored in memory
    [[nodiscard]] virtual size_t getTotalRowCount() const = 0;
    [[nodiscard]] virtual size_t getTotalByteCount() const = 0;
    [[nodiscard]] virtual StepAnalysisReport getAnalysisReport() const = 0;
    virtual ISpillable * getSpillable() { return nullptr; }

    /// Returns true if no data to join with.
    [[nodiscard]] virtual bool alwaysReturnsEmptySet() const = 0;

    /// StorageJoin/Dictionary is already filled. No need to call addChunk.
    /// Different query plan is used for such joins.
    [[nodiscard]] bool isFilled() const { return pipelineType() == JoinPipelineType::FilledRight; }
    [[nodiscard]] virtual JoinPipelineType pipelineType() const { return JoinPipelineType::FillRightFirst; }

    // That can run FillingRightJoinSideTransform parallelly
    [[nodiscard]] virtual bool supportParallelJoin() const { return false; }

    /// Upper bound on the number of build streams. The pipeline reads it only when `supportParallelJoin`
    /// is true and the right side has no totals. Zero leaves the choice to the pipeline.
    [[nodiscard]] virtual size_t getMaxBuildThreads() const { return 0; }

    /// Without `supportParallelJoin`: the pipeline widens a probe side of fewer streams than this; `joinChunk` must allow concurrent calls.
    [[nodiscard]] virtual size_t getProbeStreamsCutoff() const { return 0; }

    /// Peek next stream of delayed joined chunks. They have the columns of `getResultSources`.
    virtual ChunksStreamPtr getDelayedChunks() { return nullptr; }

    /// Asked before each `getDelayedChunks` by a caller that has `num_streams` streams to work with. Returns the
    /// build of the next delayed blocks when these streams can do it together. The caller then calls
    /// `IDelayedBlocksBuild::step` for every stream until each has got false, and asks again: a build can come in
    /// several parts. Returns nullptr when there is nothing to share, and the caller then calls `getDelayedChunks`.
    /// For a caller that does not ask, `getDelayedChunks` does the build that it needs by itself.
    virtual DelayedBlocksBuildPtr getDelayedBlocksBuild(size_t /*num_streams*/) { return nullptr; }

    [[nodiscard]] virtual bool hasDelayedBlocks() const { return false; }
    /// Runtime counterpart of `hasDelayedBlocks`: whether the delayed blocks are processed at all.
    /// Decided at latest in `onBuildPhaseFinish`, after that the returned value should not change.
    [[nodiscard]] virtual bool isDelayedBlocksProcessingEnabled() const { return hasDelayedBlocks(); }

    /// The rows of the right side that no left row matched, with default values in the left columns. The chunks
    /// have the columns of `getResultSources`.
    [[nodiscard]] virtual ChunksStreamPtr getNonJoinedChunks(UInt64 max_block_size) const = 0;

    [[nodiscard]] virtual bool supportParallelNonJoinedBlocksProcessing() const { return false; }
    /// This serves as a runtime check in JoiningTransform to decide whether to utilize the parallel processing of
    /// non-joined blocks. Only relevant for joins that support parallel processing of non-joined blocks.
    /// If the join supports parallel processing, it can still decide during build phase whether to utilize it or not.
    /// The decision should be done at latest in onBuildPhaseFinish, after that the returned value should not change.
    /// This is important for SpillingHashJoin, which can change algorithms runtime, and parallel non-joined blocks
    /// processing depends on the algorithm used.
    [[nodiscard]] virtual bool isParallelNonJoinedProcessingEnabled() const { return supportParallelNonJoinedBlocksProcessing(); }

    /// Get non-joined blocks for a specific stream partition
    /// stream_idx is in [0, num_streams), each stream must produce a disjoint subset of rows
    /// Default: stream 0 returns everything, others return nothing
    [[nodiscard]] virtual ChunksStreamPtr getNonJoinedChunks(UInt64 max_block_size, size_t stream_idx, size_t /*num_streams*/) const
    {
        if (stream_idx != 0)
            return {};
        return getNonJoinedChunks(max_block_size);
    }

    /// Whether the join emits left rows in their original stream order. Read-in-order relies on
    /// this to keep the left sort property, so the default is fail-closed: a join has to opt in.
    [[nodiscard]] virtual bool preservesLeftBlockOrder() const { return false; }

    /// Whether the join can guarantee the left stream order if `keepLeftPipelineInOrder` is
    /// called. Joins that preserve the order only on request override this. The default also
    /// excludes delayed blocks: they interleave with the main output and break the order
    /// unconditionally.
    [[nodiscard]] virtual bool canPreserveLeftBlockOrder() const { return preservesLeftBlockOrder() && !hasDelayedBlocks(); }

    /// Notify the join that the query plan requires the left stream's row order. Must be called
    /// only when `canPreserveLeftBlockOrder` is true.
    virtual void keepLeftPipelineInOrder() {}

    /// Lets `joinChunk` emit the rows of a left chunk out of order. Called while the pipeline is built, for a join that
    /// `keepLeftPipelineInOrder` did not pin.
    virtual void allowLeftRowsReordering() { }

    /// Called after all build streams finish adding the right blocks. When `JoinBuildCoordinatorTransform` runs the build
    /// steps (see `hasBuildSteps`), it is called after the last one. A join can finish its build here: a join with build
    /// steps and one build stream runs its steps itself, and `GraceHashJoin` builds the bucket that it keeps in memory.
    virtual void onBuildPhaseFinish() { }

    /// Called by `JoiningTransform` when every probe stream has consumed its whole left input.
    /// Not called when the probe is cut short (LIMIT, cancellation).
    /// `matched_right_rows` is the number of right table rows matched across every probe stream,
    /// empty if any of them did not count matches.
    virtual void onProbePhaseFinish(std::optional<size_t> /*matched_right_rows*/) { }

    /// Called after `onBuildPhaseFinish` if the join has a post build optimization step.
    [[nodiscard]] virtual bool hasPostBuildPhase() const { return false; }
    virtual void runPostBuildPhase() { }

    /// A join with build steps inserts its stored right blocks on the build streams after the right input ends.
    /// `hasBuildSteps` is read once, when the pipeline is built, and must not change afterwards.
    /// With several build streams, each stream calls `onBuildStreamInputFinished` when its right input
    /// ends. `JoinBuildCoordinatorTransform` calls `beginNextBuildStep` once every stream has returned from
    /// `onBuildStreamInputFinished` and every stream of the previous step has returned from `runBuildStep`. It returns 0 when
    /// the steps are done, else how many streams call `runBuildStep` next. A count above the number of build streams is
    /// clamped to it. Streams `0` to `count - 1` then call `runBuildStep` with their own number, possibly at the same time,
    /// so a step must not wait for another one. `spill` can run during any of these calls.
    /// `onBuildStreamInputFinished` runs in `prepare`, so it may only publish progress.
    virtual void onBuildStreamInputFinished() { }
    [[nodiscard]] virtual bool hasBuildSteps() const { return false; }
    [[nodiscard]] virtual size_t beginNextBuildStep() { return 0; }
    virtual void runBuildStep(size_t /*stream*/) { }
    /// Called once, instead of the next `beginNextBuildStep`, when the build stops early. It can come before the first
    /// `beginNextBuildStep`, while other streams still add right blocks. It waits only for the calls that already run.
    /// A `runBuildStep` of the open step can still start after it and must then return at once, and some streams of that
    /// step never call `runBuildStep`. It is not called on executor cancellation.
    virtual void cancelBuildSteps() { }
    /// Takes over the Bloom filters of the build side's runtime filters, see the protocol at `leaveBloomFiltersToJoin`.
    /// `JoinStep` calls it only for a `joinPipelinesRightLeft` pipeline, where the join sees the whole build side, not for a
    /// sharded or `YShaped` one, after the build pipeline is wired and before its streams read a chunk. A filter the join takes
    /// over, whose exact set overflows, passes every row unless the join replaces it.
    virtual void takeOverJoinBloomFilters() { }

    /// Enables lazy columns indexing optimization on hash join variants
    virtual void setEnableLazyColumnsIndexing(bool /*value*/) { }

protected:
    /// The sources of a result that has every column of the left header and then every column of the right header.
    [[nodiscard]] VectorWithMemoryTracking<JoinColumnSource> getConcatenatedResultSources() const;

    /// A block of the left header or of the right header of the join specification with the columns of `chunk`.
    [[nodiscard]] Block makeLeftBlock(Chunk chunk) const;
    [[nodiscard]] Block makeRightBlock(Chunk chunk) const;

private:
    std::optional<Chunk> totals;
};

class IChunksStream
{
public:
    /// Returns nothing at the end of the stream. A chunk can have no rows.
    std::optional<Chunk> next()
    {
        if (finished)
            return {};

        if (auto res = nextImpl())
            return res;

        finished = true;
        return {};
    }

    virtual ~IChunksStream() = default;

    bool isFinished() const { return finished; }

protected:
    virtual std::optional<Chunk> nextImpl() = 0;

    std::atomic_bool finished{false};

};

}
