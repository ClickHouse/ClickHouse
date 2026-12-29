#pragma once

#include <Columns/ColumnVector.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Common/HashTable/FixedHashSet.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <memory>
#include <string_view>


namespace ProfileEvents
{
    extern const Event SetsBuiltInParallel;
}

namespace DB
{

/// Builds the keys of a set whose key is one number of 1 or 2 bytes in one stage with one thread, from the
/// tables of the values that the streams collected (see `ShortKeySetBuilder`): a byte for every value of the
/// key (`FixedHashSet`), which takes 256 bytes for a key of 1 byte and 64 KiB for a key of 2 bytes. The stage
/// ORs the tables of the streams into one and fills the form, a table of the same kind, from the fingerprints
/// that `to_fingerprints(values)` returns for its values. The form takes a byte rather than a bit for every
/// value, because a lookup then loads the byte without shifting and masking a word. When no row gave a key,
/// `finish` returns null.
template <typename Key, typename ToFingerprints>
class ShortKeySetBuild final : public IFormBuild
{
public:
    using Values = FixedHashSet<Key>;

    ShortKeySetBuild(VectorWithMemoryTracking<const Values *> stream_values_, ToFingerprints to_fingerprints_)
        : stream_values(std::move(stream_values_))
        , to_fingerprints(std::move(to_fingerprints_))
    {
    }

    [[nodiscard]] size_t numStages() const override { return 1; }
    [[nodiscard]] size_t numWorkers(size_t /*stage*/) const override { return 1; }

    /// The stage has one part, which fills the whole set.
    bool buildNext(size_t /*stage*/) override
    {
        if (filled)
            return false;
        filled = true;

        Values values;
        values.mergeCells(stream_values);
        if (!values.empty())
        {
            const ColumnPtr fingerprints = to_fingerprints(values);
            const auto & data = assert_cast<const ColumnVector<Key> &>(*fingerprints).getData();
            form = std::make_unique<Form>();
            typename Form::LookupResult it;
            bool inserted = false;
            for (const Key fingerprint : data)
                form->emplace(fingerprint, it, inserted);
        }
        return true;
    }

    std::optional<AdaptiveSetKeys> finish() override
    {
        if (!form)
            return std::nullopt;

        /// The streams that read keys collected their values at the same time.
        if (std::ranges::count_if(stream_values, [](const Values * values) { return values->size() != 0; }) > 1)
            ProfileEvents::increment(ProfileEvents::SetsBuiltInParallel);
        return KeysInMemory(std::move(form));
    }

    [[nodiscard]] std::string_view name() const override { return "a byte for every value"; }

private:
    using Form = FixedHashSet<Key>;

    const VectorWithMemoryTracking<const Values *> stream_values;
    ToFingerprints to_fingerprints;
    bool filled = false;

    /// The keys once the stage has filled them; null when no row gave one.
    std::unique_ptr<Form> form;
};

}
