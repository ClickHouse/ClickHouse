#pragma once

#include <Common/HashTable/SmallTable.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HyperLogLogCounter.h>
#include <Core/Defines.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace details
{

enum class ContainerType : uint8_t
{
    SMALL = 1,
    MEDIUM = 2,
    LARGE = 3
};

}

/** For a small number of keys - an array of fixed size "on the stack".
  * For the average, HashSet is allocated.
  * For large, HyperLogLog is allocated.
  */
template
<
    typename Key,
    typename HashContainer,
    UInt8 small_set_size_max,
    UInt8 medium_set_power2_max,
    UInt8 K,
    typename Hash = IntHash32<Key>,
    typename HashValueType = UInt32,
    typename BiasEstimator = TrivialBiasEstimator,
    HyperLogLogMode mode = HyperLogLogMode::FullFeatured,
    typename DenominatorType = double
>
class CombinedCardinalityEstimator
{
public:
    using Self = CombinedCardinalityEstimator
        <
            Key,
            HashContainer,
            small_set_size_max,
            medium_set_power2_max,
            K,
            Hash,
            HashValueType,
            BiasEstimator,
            mode,
            DenominatorType
        >;

    using value_type = Key;

private:
    using Small = SmallSet<Key, small_set_size_max>;
    using Medium = HashContainer;
    using Large = HyperLogLogCounter<K, Key, Hash, HashValueType, DenominatorType, BiasEstimator, mode>;

public:
    CombinedCardinalityEstimator()
    {
        setContainerType(details::ContainerType::SMALL);
    }

    ~CombinedCardinalityEstimator()
    {
        destroy();
    }

    void ALWAYS_INLINE prefetch(Key value) const
    {
        const auto container_type = getContainerType();
        if (container_type == details::ContainerType::MEDIUM)
            getContainer<Medium>().prefetch(value);
        else if (container_type == details::ContainerType::LARGE)
            getContainer<Large>().prefetch(value);
    }

    void insert(Key value)
    {
        auto container_type = getContainerType();

        if (container_type == details::ContainerType::SMALL)
        {
            if (small.find(value) == small.end())
            {
                if (!small.full())
                    small.insert(value);
                else
                {
                    toMedium();
                    getContainer<Medium>().insert(value);
                }
            }
        }
        else if (container_type == details::ContainerType::MEDIUM)
        {
            /// A full set turns into `HyperLogLogCounter` only on a new value, so a repeated value never
            /// changes the state, and the count stays exact while the set holds every value.
            auto & container = getContainer<Medium>();
            if (container.size() < medium_set_size_max)
                container.insert(value);
            else if (!container.has(value))
            {
                toLarge();
                getContainer<Large>().insert(value);
            }
        }
        else if (container_type == details::ContainerType::LARGE)
            getContainer<Large>().insert(value);
    }

    /// Equivalent to calling insert for each value, but dispatches on the container type
    /// once per batch and runs a loop per container, which also lets the container's insert be inlined.
    void insertMany(const Key * values, size_t n)
    {
        size_t i = 0;
        while (i < n)
        {
            auto container_type = getContainerType();

            if (container_type == details::ContainerType::SMALL)
            {
                for (; i < n; ++i)
                {
                    if (small.find(values[i]) != small.end())
                        continue;

                    if (small.full())
                    {
                        toMedium();
                        break;
                    }

                    small.insert(values[i]);
                }
            }
            else if (container_type == details::ContainerType::MEDIUM)
            {
                auto & container = getContainer<Medium>();

                /// A set that `read` took from a serialized state may hold more than `medium_set_size_max`
                /// values. Such a set has no room, like a full one.
                const size_t room = container.size() < medium_set_size_max ? medium_set_size_max - container.size() : 0;
                size_t max_unique_values = std::min(n - i, room);
                size_t batch_end = i + max_unique_values;

                /// Add up to max_unique_values without checking the size in the loop.
                for (; i < batch_end; ++i)
                {
                    container.insert(values[i]);
                }

                /// A full set turns into `HyperLogLogCounter` only on a new value, as in `insert`.
                for (; i < n; ++i)
                {
                    if (container.size() < medium_set_size_max)
                        container.insert(values[i]);
                    else if (!container.has(values[i]))
                    {
                        toLarge();
                        break;
                    }
                }
            }
            else if (container_type == details::ContainerType::LARGE)
            {
                auto & container = getContainer<Large>();
                for (; i < n; ++i)
                    container.insert(values[i]);
            }
        }
    }

    [[nodiscard]] UInt64 size() const
    {
        auto container_type = getContainerType();

        if (container_type == details::ContainerType::SMALL)
            return small.size();
        if (container_type == details::ContainerType::MEDIUM)
            return getContainer<Medium>().size();
        if (container_type == details::ContainerType::LARGE)
            return getContainer<Large>().size();
        throw Poco::Exception("Internal error", ErrorCodes::LOGICAL_ERROR);
    }

    void merge(const Self & rhs)
    {
        auto container_type = getContainerType();
        auto rhs_container_type = rhs.getContainerType();

        /// When rhs is `HyperLogLogCounter` and we are not, copy it and insert our values into the copy:
        /// copying is much cheaper than walking all buckets of `HyperLogLogCounter` one at a time.
        /// This is common, as merging into an empty state happens in `-Merge`, `AggregatingSortedTransform`
        /// and squashing of aggregate function columns.
        /// The result is the same, because `HyperLogLogCounter` does not depend on the order of insertion.
        /// Medium sets are not copied: a hash table is written in the order of its layout, which depends on
        /// the order of insertion, so a copy would change the bytes of the merged state.
        if (rhs_container_type == details::ContainerType::LARGE && container_type != details::ContainerType::LARGE)
        {
            toLarge(std::make_unique<Large>(rhs.getContainer<Large>()));
            return;
        }

        if (rhs_container_type == details::ContainerType::MEDIUM && container_type == details::ContainerType::SMALL)
            toMedium();

        /// Here our container is not smaller than the one of rhs.
        if (rhs_container_type == details::ContainerType::SMALL)
        {
            for (const auto & x : rhs.small)
                insert(x.getValue());
        }
        else if (rhs_container_type == details::ContainerType::MEDIUM)
            insertFromMedium(rhs.getContainer<Medium>());
        else
            getContainer<Large>().merge(rhs.getContainer<Large>());
    }

    /// You can only call for an empty object.
    void read(DB::ReadBuffer & in)
    {
        UInt8 v = 0;
        readBinary(v, in);
        auto container_type = static_cast<details::ContainerType>(v);

        if (container_type == details::ContainerType::SMALL)
            small.read(in);
        else if (container_type == details::ContainerType::MEDIUM)
            readMedium(in);
        else if (container_type == details::ContainerType::LARGE)
            readLarge(in);
    }

    void write(DB::WriteBuffer & out) const
    {
        auto container_type = getContainerType();
        writeBinary(static_cast<UInt8>(container_type), out);

        if (container_type == details::ContainerType::SMALL)
            small.write(out);
        else if (container_type == details::ContainerType::MEDIUM)
            getContainer<Medium>().write(out);
        else if (container_type == details::ContainerType::LARGE)
            getContainer<Large>().write(out);
    }

private:
    /// Not inlined into `read`, so that reading a small set, which is common, stays cheap.
    void NO_INLINE readMedium(DB::ReadBuffer & in)
    {
        /// `read` allocates the buffer for the size it reads.
        auto tmp_medium = std::make_unique<Medium>(NoInitTag{});
        tmp_medium->read(in);
        toMedium(std::move(tmp_medium));
    }

    void NO_INLINE readLarge(DB::ReadBuffer & in)
    {
        toLarge(Large::createAndRead(in));
    }

    /// Inserts the values of `rhs` in the order of iteration, as `insert` for each value would,
    /// but through `insertMany`, which dispatches on the type of our container once per chunk instead of once per value.
    /// Not inlined into `merge`, so that the chunk on the stack does not make other merges more expensive.
    void NO_INLINE insertFromMedium(const Medium & rhs)
    {
        static constexpr size_t chunk_elements = 4096 / sizeof(Key);
        Key chunk[chunk_elements]; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - filled by the loop below before use
        size_t chunk_size = 0;

        for (const auto & x : rhs)
        {
            chunk[chunk_size] = x.getValue();
            ++chunk_size;
            if (chunk_size == chunk_elements)
            {
                insertMany(chunk, chunk_size);
                chunk_size = 0;
            }
        }

        insertMany(chunk, chunk_size);
    }

    /// Inserts our values into `tmp_medium` (an empty set by default) and switches to it.
    void toMedium(std::unique_ptr<Medium> tmp_medium = std::make_unique<Medium>())
    {
        if (getContainerType() != details::ContainerType::SMALL)
            throw Poco::Exception("Internal error", ErrorCodes::LOGICAL_ERROR);

        for (const auto & x : small)
            tmp_medium->insert(x.getValue());

        medium = tmp_medium.release();
        setContainerType(details::ContainerType::MEDIUM);
    }

    /// Inserts our values into `tmp_large` (an empty counter by default) and switches to it.
    void toLarge(std::unique_ptr<Large> tmp_large = std::make_unique<Large>())
    {
        auto container_type = getContainerType();

        if ((container_type != details::ContainerType::SMALL) && (container_type != details::ContainerType::MEDIUM))
            throw Poco::Exception("Internal error", ErrorCodes::LOGICAL_ERROR);

        if (container_type == details::ContainerType::SMALL)
        {
            for (const auto & x : small)
                tmp_large->insert(x.getValue());
        }
        else if (container_type == details::ContainerType::MEDIUM)
        {
            for (const auto & x : getContainer<Medium>())
                tmp_large->insert(x.getValue());

            destroy();
        }

        large = tmp_large.release();
        setContainerType(details::ContainerType::LARGE);
    }

    void NO_INLINE destroy()
    {
        auto container_type = getContainerType();

        clearContainerType();

        if (container_type == details::ContainerType::MEDIUM)
        {
            delete medium;
            medium = nullptr;
        }
        else if (container_type == details::ContainerType::LARGE)
        {
            delete large;
            large = nullptr;
        }
    }

    template <typename T>
    T & getContainer()
    {
        return *reinterpret_cast<T *>(address & mask);
    }

    template <typename T>
    [[nodiscard]] const T & getContainer() const
    {
        return *reinterpret_cast<T *>(address & mask);
    }

    void setContainerType(details::ContainerType t)
    {
        address &= mask;
        address |= static_cast<UInt8>(t);
    }

    [[nodiscard]] details::ContainerType getContainerType() const
    {
        return static_cast<details::ContainerType>(address & ~mask);
    }

    void clearContainerType()
    {
        address &= mask;
    }

    Small small;
    union
    {
        Medium * medium;
        Large * large;
        UInt64 address = 0;
    };
    static const UInt64 mask = 0xFFFFFFFFFFFFFFFC;
    static const UInt32 medium_set_size_max = 1ULL << medium_set_power2_max;
};

}
