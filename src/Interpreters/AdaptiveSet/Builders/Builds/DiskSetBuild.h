#pragma once

#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/DiskSet/Builder.h>
#include <Interpreters/DiskSet/DiskSet.h>

#include <memory>
#include <string_view>


namespace DB
{

/// The keys of a set that went to disk, while the streams delivered them or in `finishInput`: `builder` has
/// the sorted runs of the streams, and `finish` completes the `DiskSet`. The build has no stage.
class DiskSetBuild final : public IFormBuild
{
public:
    explicit DiskSetBuild(std::unique_ptr<DiskSetBuilder> builder_)
        : builder(std::move(builder_))
    {
    }

    [[nodiscard]] size_t numStages() const override { return 0; }
    [[nodiscard]] size_t numWorkers(size_t /*stage*/) const override { return 0; }
    bool buildNext(size_t /*stage*/) override { return false; }

    std::optional<AdaptiveSetKeys> finish() override { return builder->finish(); }

    [[nodiscard]] std::string_view name() const override { return "a set on disk"; }

private:
    std::unique_ptr<DiskSetBuilder> builder;
};

}
