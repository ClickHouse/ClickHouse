#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Builders/IAdaptiveSetBuilder.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/Set.h>
#include <Common/Logger.h>
#include <Common/SharedMutex.h>

#include <atomic>
#include <memory>
#include <optional>


namespace DB
{

/// What the builders of `createAdaptiveSetBuilder` share: the set and the encoding of its keys, the end of
/// the input, where a builder chooses the build of the form (`chooseFormBuild`), the stages of that build,
/// and the end of the build. `publish` gives the set the keys of that form or, when no row gave a key, leaves
/// the set its empty table.
class AdaptiveSetBuilderBase : public IAdaptiveSetBuilder
{
public:
    /// Records whether the chunk has rows and passes it to `consumeImpl`. A set whose keys are all skipped
    /// then checks its size limits as a build that received rows does (see `Set::finishWithoutAdaptiveSet`).
    void consume(size_t stream, Chunk chunk) final;
    void finishInput() final;
    [[nodiscard]] size_t numBuildStages() const override;
    [[nodiscard]] size_t numBuildWorkers(size_t stage) const override;
    bool buildNext(size_t stage) override;

    /// Gives the set the keys that the form build finished, and then lets the streams free what they kept
    /// (see `releaseStreams`).
    void publish() final;
    [[nodiscard]] const TemporaryDataOnDiskScope * getSpillScope() const override;

protected:
    /// At most `max_build_workers_` threads do the work of a stage.
    AdaptiveSetBuilderBase(SetPtr set_, FingerprintEncoding encoding_, size_t max_build_workers_);

    /// Takes a chunk of `stream`, as `consume` does. Different streams run it at the same time.
    virtual void consumeImpl(size_t stream, Chunk chunk) = 0;

    /// Returns the build of the form of the keys that the streams gave, or null when it already knows that no
    /// row gave a key. It is called once, from `finishInput`, after `input_finished` is set: no stream is
    /// active then, no spill request finds anything to spill, and no report of the memory reads what the
    /// streams kept (see `memory_report_mutex`), so it may touch every stream.
    [[nodiscard]] virtual std::unique_ptr<IFormBuild> chooseFormBuild() = 0;

    /// Frees what the streams kept. `publish` calls it once the form build, which reads what the streams kept
    /// until it finishes, is gone.
    virtual void releaseStreams() = 0;

    /// Puts the key columns of `columns`, a chunk of the subquery, into `holder` as the set keeps them (see
    /// `Set::prepareKeyColumns`), a single key column as its values without their rows (see
    /// `IColumn::getValuesWithoutPositions`), because the set keeps each key once.
    /// Returns the null map of the rows with a `NULL` key, which `holder` owns, or `std::nullopt`. Different
    /// streams run it at the same time.
    std::optional<NullMapView> prepareChunkKeys(const Columns & columns, SetKeyColumns & holder) const;

    /// Computes the fingerprints of the keys of `columns`, a chunk of the subquery, as `prepareChunkKeys`
    /// prepares them: with `transform_null_in = 0` a row with a `NULL` key is skipped. `repeat_skipping`, the
    /// state of a stream, lets rows that repeat the row before them be skipped (see
    /// `FingerprintEncoding::computeFingerprints`). Different streams run it at the same time.
    [[nodiscard]] ColumnPtr
    computeFingerprints(const Columns & columns, FingerprintEncoding::RepeatSkipping * repeat_skipping = nullptr) const;

    const SetPtr set;

    /// How the keys of the set become fingerprints, which the keys that the build publishes keep.
    const FingerprintEncoding encoding;

    /// Set when `finishInput` starts, under `memory_report_mutex`.
    bool input_finished = false;

    /// `getMemoryStats` holds it shared while it checks `input_finished` and reads what the streams kept, and
    /// `finishInput` holds it exclusively to set the flag. So a report that finds the input unfinished ends
    /// before `chooseFormBuild` takes that over, and every later report finds the input finished.
    mutable SharedMutex memory_report_mutex;

    LoggerPtr log;

private:

    const size_t max_build_workers;

    /// Whether a stream received a chunk with rows.
    std::atomic<bool> received_rows{false};

    /// Chosen by `finishInput`; null when no row gave a key. A build may find that only in its stages (see
    /// `IFormBuild::finish`).
    std::unique_ptr<IFormBuild> form_build;
};

}
