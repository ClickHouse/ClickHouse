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
        {
            for (const auto & x : rhs.getContainer<Medium>())
                insert(x.getValue());
        }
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
        {
            toMedium();
            /// The current writer never keeps more than `medium_set_size_max` elements in the medium set
            /// (it converts to the large container instead), but older servers kept up to four times more
            /// (up to 18.14 the medium set of a default-precision state held 16384 elements for any type,
            /// later 8192 until 2019, while the current limit for `String` is 4096). Such states must stay readable,
            /// so accept up to `4 * medium_set_size_max` and reject larger sizes before allocating.
            getContainer<Medium>().read(in, 4 * static_cast<size_t>(medium_set_size_max));
        }
        else if (container_type == details::ContainerType::LARGE)
        {
            toLarge();
            getContainer<Large>().read(in);
        }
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
    void toMedium()
    {
        if (getContainerType() != details::ContainerType::SMALL)
            throw Poco::Exception("Internal error", ErrorCodes::LOGICAL_ERROR);

        auto tmp_medium = std::make_unique<Medium>();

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
