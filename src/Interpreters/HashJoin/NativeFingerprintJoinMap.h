#pragma once

#include <Common/HashTable/FingerprintHashTable.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/TwoLevelHashTable.h>

#include <array>
#include <bitset>

template <typename Key, typename Mapped, bool simd, size_t bucket_bits>
struct NativeFingerprintJoinTypes
{
    static_assert(bucket_bits == 0 || bucket_bits == DEFAULT_BITS_FOR_BUCKET);
    using Hash = HashCRC32<Key>;
    using Grower = std::conditional_t<bucket_bits == 0, HashTableGrowerWithPrecalculation<>, TwoLevelHashTableGrower<1>>;
    using Cell = std::conditional_t<std::is_same_v<Mapped, VoidMapped>, HashTableCell<Key, Hash>, HashMapCell<Key, Mapped, Hash>>;
    using Table = std::conditional_t<
        std::is_same_v<Mapped, VoidMapped>,
        HashSetTable<Key, Cell, Hash, Grower, HashTableAllocator>,
        HashMapTable<Key, Cell, Hash, Grower, HashTableAllocator>>;
    /// In a partitioned table the high CRC byte is constant within a bucket.
    using Impl = FingerprintHashTable<Table, simd, HashTableAllocator, 24 - bucket_bits>;
    using Base = TwoLevelHashTable<Key, Cell, Hash, Grower, HashTableAllocator, Impl, bucket_bits>;
};

template <typename Key, typename Mapped, bool simd, size_t bucket_bits = 0>
class NativeFingerprintJoinMap : public NativeFingerprintJoinTypes<Key, Mapped, simd, bucket_bits>::Base
{
    using Types = NativeFingerprintJoinTypes<Key, Mapped, simd, bucket_bits>;
    using Base = typename Types::Base;
    using Table = typename Types::Table;
    using Impl = typename Types::Impl;

    /// The two-level constructor expands all 256 bucket initializers. Emit the cell transfer once.
    static NO_INLINE Impl adoptBucket(Table & table, typename Impl::PreparedIndex && index) noexcept
    {
        return Impl(std::move(table), std::move(index));
    }

    template <typename Source>
    static auto prepareBuckets(Source & source, const std::bitset<Base::NUM_BUCKETS> & selected)
    {
        static_assert(Source::NUM_BUCKETS == Base::NUM_BUCKETS);
        static_assert(std::is_same_v<std::remove_reference_t<decltype(source.impls[0])>, Table>);
        std::array<typename Impl::PreparedIndex, Base::NUM_BUCKETS> indexes;
        for (size_t bucket = 0; bucket < Base::NUM_BUCKETS; ++bucket)
            if (selected[bucket])
                indexes[bucket] = Impl::prepareIndex(source.impls[bucket]);

        /// A late allocation failure leaves every source bucket intact. Moving cells begins only after this loop.
        return [&source, prepared = std::move(indexes)](size_t bucket) mutable noexcept
        {
            if constexpr (Base::NUM_BUCKETS == 1)
                return Impl(std::move(source.impls[bucket]), std::move(prepared[bucket]));
            else
                return adoptBucket(source.impls[bucket], std::move(prepared[bucket]));
        };
    }

public:
    using Base::Base;
    using Base::NUM_BUCKETS;
    static constexpr bool uses_simd = simd;

    NativeFingerprintJoinMap() = default;

    template <typename Source>
    explicit NativeFingerprintJoinMap(Source & source) requires (bucket_bits == 0)
        : NativeFingerprintJoinMap(source, std::bitset<1>{1})
    {
    }

    template <typename Source>
    NativeFingerprintJoinMap(Source & source, const std::bitset<NUM_BUCKETS> & selected)
        : Base(prepareBuckets(source, selected), std::make_index_sequence<NUM_BUCKETS>{})
    {
        /// Preserve the offset numbering used by right-side match flags.
        this->bucket_cells_prefix.swap(source.bucket_cells_prefix);
    }

    /// Disabling the sidecar is terminal. Readers can use the original cells and their original offsets.
    [[nodiscard]] const Table & serialCells() const requires (bucket_bits == 0)
    {
        return this->impls[0];
    }

    [[nodiscard]] bool fingerprintsEnabled(size_t bucket = 0) const
    {
        return this->impls[bucket].fingerprintsEnabled();
    }

    [[nodiscard]] bool disableFingerprints(size_t bucket = 0) const
    {
        return this->impls[bucket].disableFingerprints();
    }

    typename Base::ConstLookupResult findInBase(const Key & key) const
    {
        const size_t hash = this->hash(key);
        const size_t bucket = Base::getBucketFromHash(hash);
        return this->impls[bucket].findInBase(key, hash);
    }

    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        /// Alongside the allocated bytes, each bucket keeps ownership and an atomic pointer for readers.
        return Base::getBufferSizeInBytes() + NUM_BUCKETS * (sizeof(Impl) - sizeof(Table));
    }

    [[nodiscard]] size_t fingerprintBytes() const
    {
        size_t bytes = 0;
        for (const auto & impl : this->impls)
            bytes += impl.fingerprintBytes();
        return bytes;
    }

    template <typename Func>
    void forEachValue(Func && func)
    {
        for (auto & impl : this->impls)
            impl.forEachValue(func);
    }
};
