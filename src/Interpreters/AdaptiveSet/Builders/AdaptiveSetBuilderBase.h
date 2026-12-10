#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Builders/IAdaptiveSetBuilder.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/Set.h>
#include <Common/Logger.h>

#include <atomic>
#include <memory>


namespace DB
{

/// What the builders of `createAdaptiveSetBuilder` share: the set and the encoding of its keys, the end of
/// the input, where a builder chooses the build of the form (`chooseFormBuild`), the stages of that build,
/// and the end of the build. `publish` gives the set the keys of that form or, when no row gave a key, leaves
/// the set its empty table.
class AdaptiveSetBuilderBase : public IAdaptiveSetBuilder
{
public:
    void finishInput() final;
    [[nodiscard]] size_t numBuildStages() const override;
    [[nodiscard]] size_t numBuildWorkers(size_t stage) const override;
    bool buildNext(size_t stage) override;
    void publish() override;
    [[nodiscard]] const TemporaryDataOnDiskScope * getSpillScope() const override;

protected:
    /// At most `max_build_workers_` threads do the work of a stage.
    AdaptiveSetBuilderBase(SetPtr set_, FingerprintEncoding encoding_, size_t max_build_workers_);

    /// Returns the build of the form of the keys that the streams gave, or null when no row gave a key. It is
    /// called once, from `finishInput`, after `input_finished` is set: no stream is active then, and no spill
    /// request finds anything to spill, so it may touch every stream.
    [[nodiscard]] virtual std::unique_ptr<IFormBuild> chooseFormBuild() = 0;

    /// Adds `bytes` of key columns that a stream received, and returns the total of all the streams.
    size_t addKeyBytes(size_t bytes) { return total_key_bytes.fetch_add(bytes, std::memory_order_relaxed) + bytes; }

    /// Returns the values that the rows of a single key column hold, as a full column, because the set keeps
    /// each key once and needs no row positions:
    /// - `Sparse`: its non-default values, and the default value when a row holds it;
    /// - `Replicated`: the rows of its nested column that its indexes reference;
    /// - `LowCardinality`: the values of its dictionary that its rows use;
    /// - any other column: the column itself, materialized.
    /// For example, a `Sparse` column of 65,536 rows with 100 non-default values gives at most 101 values.
    static ColumnPtr getSingleKeyColumnValues(const IColumn & column);

    /// Computes the fingerprints of the keys of `columns`, a chunk of the subquery. With
    /// `transform_null_in = 0` a row with a NULL key is skipped. A single key column gives the fingerprints
    /// of the values that `getSingleKeyColumnValues` returns. Different streams run it at the same time.
    [[nodiscard]] ColumnPtr computeFingerprints(const Columns & columns) const;

    const SetPtr set;

    /// How the keys of the set become fingerprints, which the keys that the build publishes keep.
    const FingerprintEncoding encoding;

    /// The bytes of the key columns that the streams received so far.
    std::atomic<size_t> total_key_bytes{0};

    /// Set when `finishInput` starts.
    std::atomic<bool> input_finished{false};

    LoggerPtr log;

private:
    const size_t max_build_workers;

    /// Chosen by `finishInput`; null when no row gave a key. A build may find that only in its stages (see
    /// `IFormBuild::finish`).
    std::unique_ptr<IFormBuild> form_build;
};

}
