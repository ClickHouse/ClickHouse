#pragma once

#include <Common/ProcessorMemoryStats.h>

#include <memory>


namespace DB
{

class Chunk;
class TemporaryDataOnDiskScope;

/// Builds the keys of a `Set` from the chunks of several streams, and gives them to the set as an
/// `AdaptiveSet` (see `createAdaptiveSetBuilder` for the builders). The calls come in this order, from the
/// `AdaptiveCreatingSetsTransform` of each stream:
/// - `consume` and then `finishStream` on each stream that delivers chunks, at the same time as other
///   streams;
/// - `finishInput`, once, after every stream has ended;
/// - for each of the `numBuildStages` stages in turn: `numBuildWorkers` once the stages before have finished,
///   then `buildNext` until it returns false, by that many threads at the same time;
/// - `publish`, once, after the last stage.
/// While the streams deliver, the memory scheduler may call `spill` at any time.
class IAdaptiveSetBuilder
{
public:
    virtual ~IAdaptiveSetBuilder() = default;

    /// Takes a chunk of `stream`, with the columns of the header of the set.
    virtual void consume(size_t stream, Chunk chunk) = 0;
    virtual void finishStream(size_t stream) = 0;
    virtual void finishInput() = 0;

    /// Returns the number of stages of the build, 0 when the keys need none. It is known after `finishInput`.
    [[nodiscard]] virtual size_t numBuildStages() const = 0;

    /// Returns how many threads have work in `stage`; only that many threads call `buildNext`. The caller
    /// asks once the stages before `stage` have finished, because they decide its work.
    [[nodiscard]] virtual size_t numBuildWorkers(size_t stage) const = 0;

    /// Does the next part of the work of `stage` that no thread has taken yet. Returns false when every part
    /// is taken.
    virtual bool buildNext(size_t stage) = 0;

    /// Gives the keys to the set.
    virtual void publish() = 0;

    /// Returns the memory that `spill` can free while the streams deliver, for the memory scheduler. Nothing
    /// is spillable once `finishInput` has started. It may run at the same time as `finishInput`, because the
    /// scheduler asks after every job of a stream, also after the job that ends the stream.
    [[nodiscard]] virtual ProcessorMemoryStats getMemoryStats() const = 0;

    /// Writes the buffered keys of every stream to disk and returns their bytes. May run alongside `consume`.
    /// It spills all of them, because spilling moves the whole build to disk. The caller guarantees that no
    /// `spill` runs during `finishInput` (see `AdaptiveCreatingSetsTransform::finishInput`).
    virtual size_t spill() = 0;
    [[nodiscard]] virtual const TemporaryDataOnDiskScope * getSpillScope() const = 0;
};

using AdaptiveSetBuilderPtr = std::unique_ptr<IAdaptiveSetBuilder>;

}
