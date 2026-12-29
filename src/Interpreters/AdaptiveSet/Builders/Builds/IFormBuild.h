#pragma once

#include <Columns/IColumn_fwd.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>

#include <optional>
#include <string_view>


namespace DB
{

/// The build of the form that holds the keys of an adaptive set, which the builder chooses once the streams
/// have finished (see `IAdaptiveSetBuilder`). Threads share the work of each stage; a form that needs no
/// stage is ready at once.
class IFormBuild
{
public:
    virtual ~IFormBuild() = default;

    [[nodiscard]] virtual size_t numStages() const = 0;

    /// Returns how many threads have work in `stage`.
    [[nodiscard]] virtual size_t numWorkers(size_t stage) const = 0;

    /// Does the next part of the work of `stage` that no thread has taken yet. Returns false when every part
    /// is taken.
    virtual bool buildNext(size_t stage) = 0;

    /// Returns the keys, or nothing when the build found no key. Call it once, after the last stage.
    [[nodiscard]] virtual std::optional<AdaptiveSetKeys> finish() = 0;

    /// Returns the distinct fingerprints if the build collected them, or null. Call it once after `finish`.
    [[nodiscard]] virtual ColumnPtr takeDistinctFingerprints() { return nullptr; }

    /// The name of the form in the log.
    [[nodiscard]] virtual std::string_view name() const = 0;
};

}
