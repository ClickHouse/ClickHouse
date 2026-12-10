#pragma once

#include <Columns/ColumnVector.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/HashTable/FixedHashSet.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <memory>
#include <span>
#include <string_view>
#include <type_traits>


namespace ProfileEvents
{
    extern const Event SetsBuiltInParallel;
}

namespace DB
{

/// Builds the keys of a set whose key is one number of 1 or 2 bytes in one stage with one thread, from the
/// bitmaps of every value of the type that the streams filled (see `ShortKeySetBuilder`). The stage merges
/// the bitmaps and fills the form from the fingerprints that `to_fingerprints(values)` returns for the values
/// of the merged bitmap: a byte for every value of a key of 1 byte (`FixedHashSet<UInt8>`), a bit for every
/// value of a key of 2 bytes. A bitmap takes at most 8 KiB, so the merge is too small to share between
/// threads. When no row gave a key, `finish` returns null.
template <typename Key, typename ToFingerprints>
class ShortKeySetBuild final : public IFormBuild
{
public:
    ShortKeySetBuild(VectorWithMemoryTracking<const BitmapSet<Key> *> stream_values_, ToFingerprints to_fingerprints_)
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

        BitmapSet<Key> values;
        for (const auto * stream : stream_values)
            values.merge(*stream);
        if (values.size())
        {
            const ColumnPtr fingerprints = to_fingerprints(values);
            const auto & data = assert_cast<const ColumnVector<Key> &>(*fingerprints).getData();
            if constexpr (sizeof(Key) == sizeof(UInt8))
            {
                form = std::make_unique<Form>();
                typename Form::LookupResult it;
                bool inserted = false;
                for (const Key fingerprint : data)
                    form->emplace(fingerprint, it, inserted);
            }
            else
                form = std::make_unique<Form>(std::span<const Key>(data.data(), data.size()));
        }
        return true;
    }

    std::optional<AdaptiveSetKeys> finish() override
    {
        if (!form)
            return std::nullopt;
        /// The streams that read keys filled their bitmaps at the same time.
        if (std::ranges::count_if(stream_values, [](const BitmapSet<Key> * values) { return values->size() != 0; }) > 1)
            ProfileEvents::increment(ProfileEvents::SetsBuiltInParallel);
        return KeysInMemory(std::move(form));
    }

    [[nodiscard]] std::string_view name() const override
    {
        return sizeof(Key) == sizeof(UInt8) ? "a byte for every value" : "a bitmap of every value";
    }

private:
    using Form = std::conditional_t<sizeof(Key) == sizeof(UInt8), FixedHashSet<UInt8>, BitmapSet<Key>>;

    const VectorWithMemoryTracking<const BitmapSet<Key> *> stream_values;
    ToFingerprints to_fingerprints;
    bool filled = false;

    /// The keys once the stage has filled them; null when no row gave one.
    std::unique_ptr<Form> form;
};

}
