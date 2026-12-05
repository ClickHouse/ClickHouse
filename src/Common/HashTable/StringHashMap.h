#pragma once

#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashTableAllocator.h>
#include <Common/HashTable/StringHashTable.h>

template <typename Key, typename TMapped>
struct StringHashMapCell : public HashMapCell<Key, TMapped, StringHashTableHash, HashTableNoState>
{
    using Base = HashMapCell<Key, TMapped, StringHashTableHash, HashTableNoState>;
    using value_type = typename Base::value_type;
    using Base::Base;
    static constexpr bool need_zero_value_storage = false;
    // external
    std::string_view getKey() const { return toStringView(this->value.first); } /// NOLINT
    // internal
    static const Key & getKey(const value_type & value_) { return value_.first; }
};

template <typename TMapped>
struct StringHashMapCell<StringKey16, TMapped> : public HashMapCell<StringKey16, TMapped, StringHashTableHash, HashTableNoState>
{
    using Base = HashMapCell<StringKey16, TMapped, StringHashTableHash, HashTableNoState>;
    using value_type = typename Base::value_type;
    using Base::Base;
    static constexpr bool need_zero_value_storage = false;
    [[nodiscard]] bool isZero(const HashTableNoState & state) const { return isZero(this->value.first, state); }

    // Zero means unoccupied cells in hash table. Use key with last word = 0 as
    // zero keys, because such keys are unrepresentable (no way to encode length).
    static bool isZero(const StringKey16 & key, const HashTableNoState &) { return key.items[1] == 0; }
    void setZero() { this->value.first.items[1] = 0; }

    // external
    std::string_view getKey() const { return toStringView(this->value.first); } /// NOLINT
    // internal
    static const StringKey16 & getKey(const value_type & value_) { return value_.first; }
};

template <typename TMapped>
struct StringHashMapCell<StringKey24, TMapped> : public HashMapCell<StringKey24, TMapped, StringHashTableHash, HashTableNoState>
{
    using Base = HashMapCell<StringKey24, TMapped, StringHashTableHash, HashTableNoState>;
    using value_type = typename Base::value_type;
    using Base::Base;
    static constexpr bool need_zero_value_storage = false;
    [[nodiscard]] bool isZero(const HashTableNoState & state) const { return isZero(this->value.first, state); }

    // Zero means unoccupied cells in hash table. Use key with last word = 0 as
    // zero keys, because such keys are unrepresentable (no way to encode length).
    static bool isZero(const StringKey24 & key, const HashTableNoState &)
    { return key.c == 0; }
    void setZero() { this->value.first.c = 0; }

    // external
    std::string_view getKey() const { return toStringView(this->value.first); } /// NOLINT
    // internal
    static const StringKey24 & getKey(const value_type & value_) { return value_.first; }
};

template <typename TMapped>
struct StringHashMapCell<std::string_view, TMapped> : public HashMapCellWithSavedHash<std::string_view, TMapped, StringHashTableHash, HashTableNoState>
{
    using Base = HashMapCellWithSavedHash<std::string_view, TMapped, StringHashTableHash, HashTableNoState>;
    using value_type = typename Base::value_type;
    using Base::Base;
    static constexpr bool need_zero_value_storage = false;
    // external
    using Base::getKey;
    // internal
    static const std::string_view & getKey(const value_type & value_) { return value_.first; }
};

template <typename TMapped, typename Allocator>
struct StringHashMapSubMaps
{
    using T0 = StringHashTableEmpty<StringHashMapCell<std::string_view, TMapped>>;
    using T1 = HashMapTable<StringKey8, StringHashMapCell<StringKey8, TMapped>, StringHashTableHash, StringHashTableGrower<>, Allocator>;
    using T2 = HashMapTable<StringKey16, StringHashMapCell<StringKey16, TMapped>, StringHashTableHash, StringHashTableGrower<>, Allocator>;
    using T3 = HashMapTable<StringKey24, StringHashMapCell<StringKey24, TMapped>, StringHashTableHash, StringHashTableGrower<>, Allocator>;
    using Ts = HashMapTable<std::string_view, StringHashMapCell<std::string_view, TMapped>, StringHashTableHash, StringHashTableGrower<>, Allocator>;
};

template <typename TMapped, typename Allocator = HashTableAllocator>
class StringHashMap : public StringHashTable<StringHashMapSubMaps<TMapped, Allocator>>
{
public:
    using Key = std::string_view;
    using Base = StringHashTable<StringHashMapSubMaps<TMapped, Allocator>>;
    using Self = StringHashMap;
    using LookupResult = typename Base::LookupResult;

    using Base::Base;

    /// Merge every cell's value of current map into the destination map.
    ///  Func should have signature void(Mapped & dst, Mapped & src, bool emplaced).
    ///  Each filled cell in current map will invoke func once. If that map doesn't
    ///  have a key equals to the given cell, a new cell gets emplaced into that map,
    ///  and func is invoked with the third argument emplaced set to true. Otherwise
    ///  emplaced is set to false.
    template <typename Func, bool>
    void ALWAYS_INLINE mergeToViaEmplace(Self & that, Func && func)
    {
        if (this->m0.hasZero() && that.m0.hasZero())
            func(that.m0.zeroValue()->getMapped(), this->m0.zeroValue()->getMapped(), false);
        else if (this->m0.hasZero())
        {
            that.m0.setHasZero();
            func(that.m0.zeroValue()->getMapped(), this->m0.zeroValue()->getMapped(), true);
        }
        this->m1.mergeToViaEmplace(that.m1, func);
        this->m2.mergeToViaEmplace(that.m2, func);
        this->m3.mergeToViaEmplace(that.m3, func);
        this->ms.mergeToViaEmplace(that.ms, func);
    }

    /// Merge every cell's value of current map into the destination map via find.
    ///  Func should have signature void(Mapped & dst, Mapped & src, bool exist).
    ///  Each filled cell in current map will invoke func once. If that map doesn't
    ///  have a key equals to the given cell, func is invoked with the third argument
    ///  exist set to false. Otherwise exist is set to true.
    template <typename Func>
    void ALWAYS_INLINE mergeToViaFind(Self & that, Func && func)
    {
        if (this->m0.size() && that.m0.size())
            func(that.m0.zeroValue()->getMapped(), this->m0.zeroValue()->getMapped(), true);
        else if (this->m0.size())
            func(this->m0.zeroValue()->getMapped(), this->m0.zeroValue()->getMapped(), false);
        this->m1.mergeToViaFind(that.m1, func);
        this->m2.mergeToViaFind(that.m2, func);
        this->m3.mergeToViaFind(that.m3, func);
        this->ms.mergeToViaFind(that.ms, func);
    }

    TMapped & ALWAYS_INLINE operator[](const Key & x)
    {
        LookupResult it;
        bool inserted = false;
        this->emplace(x, it, inserted);
        if (inserted)
            new (&it->getMapped()) TMapped();

        return it->getMapped();
    }

    /// A resumable traversal in `forEachValue` order. The map must outlive it and must not change while it is in use.
    class ConstValueCursor
    {
    public:
        /// Calls `func(key, mapped)` for the following values until it returns false. Returns whether the traversal reached
        /// the end, also when `func` stopped at the last value.
        template <typename Func>
        bool visit(Func && func)
        {
            while (part != Part::End)
            {
                const bool keep_going = visitCurrentSubmap(func);
                skipExhaustedSubmaps();
                if (!keep_going)
                    break;
            }
            return part == Part::End;
        }

    private:
        friend class StringHashMap;

        enum class Part
        {
            Empty,
            Short8,
            Short16,
            Short24,
            Generic,
            End,
        };

        explicit ConstValueCursor(const Self & table_)
            : table(table_)
            , it1(table.m1.begin())
            , it2(table.m2.begin())
            , it3(table.m3.begin())
            , its(table.ms.begin())
        {
            skipExhaustedSubmaps();
        }

        template <typename Func>
        bool visitCurrentSubmap(Func & func)
        {
            switch (part)
            {
                case Part::Empty:
                    part = Part::Short8;
                    return func(std::string_view{}, table.m0.zeroValue()->getMapped());
                case Part::Short8:
                    return visitCells(table.m1, it1, func);
                case Part::Short16:
                    return visitCells(table.m2, it2, func);
                case Part::Short24:
                    return visitCells(table.m3, it3, func);
                case Part::Generic:
                    return visitCells(table.ms, its, func);
                case Part::End:
                    break;
            }
            UNREACHABLE();
        }

        template <typename Map, typename Func>
        static bool visitCells(const Map & map, typename Map::const_iterator & it, Func & func)
        {
            while (it != map.end())
            {
                const bool keep_going = func(it->getKey(), it->getMapped());
                ++it;
                if (!keep_going)
                    return false;
            }
            return true;
        }

        void skipExhaustedSubmaps()
        {
            if (part == Part::Empty && !table.m0.size())
                part = Part::Short8;
            if (part == Part::Short8 && it1 == table.m1.end())
                part = Part::Short16;
            if (part == Part::Short16 && it2 == table.m2.end())
                part = Part::Short24;
            if (part == Part::Short24 && it3 == table.m3.end())
                part = Part::Generic;
            if (part == Part::Generic && its == table.ms.end())
                part = Part::End;
        }

        const Self & table;
        Part part = Part::Empty;
        typename Base::T1::const_iterator it1;
        typename Base::T2::const_iterator it2;
        typename Base::T3::const_iterator it3;
        typename Base::Ts::const_iterator its;
    };

    [[nodiscard]] ConstValueCursor valueCursor() const { return ConstValueCursor(*this); }

    template <typename Func>
    void ALWAYS_INLINE forEachValue(Func && func)
    {
        if (this->m0.size())
        {
            func(std::string_view{}, this->m0.zeroValue()->getMapped());
        }

        for (auto & v : this->m1)
        {
            func(v.getKey(), v.getMapped());
        }

        for (auto & v : this->m2)
        {
            func(v.getKey(), v.getMapped());
        }

        for (auto & v : this->m3)
        {
            func(v.getKey(), v.getMapped());
        }

        for (auto & v : this->ms)
        {
            func(v.getKey(), v.getMapped());
        }
    }

    /// `forEachValue` with the hash of every key, `func(key, mapped, hash)`, taken from its cell (see
    /// `forEachCellWithHash`). It is the hash `hash` computes, which must not be computed from the key handed
    /// out here: a key packed into an integer is a view of that integer in its cell (see `iteratedKey`). Such
    /// a key goes into another table with `emplaceIteratedKey`.
    template <typename Func>
    void ALWAYS_INLINE forEachValueWithHash(Func && func)
    {
        this->forEachCellWithHash([&](auto key_class, auto & cell, size_t hash)
            { func(Base::template iteratedKey<decltype(key_class)::value>(cell), cell.getMapped(), hash); });
    }

    template <typename Func>
    void ALWAYS_INLINE forEachMapped(Func && func)
    {
        if constexpr (std::is_same_v<decltype(func(this->m0.zeroValue()->getMapped())), bool>)
        {
            if (this->m0.size())
            {
                if (!func(this->m0.zeroValue()->getMapped()))
                    return;
            }
            for (auto & v : this->m1)
            {
                if (!func(v.getMapped()))
                    break;
            }
            for (auto & v : this->m2)
            {
                if (!func(v.getMapped()))
                    break;
            }
            for (auto & v : this->m3)
            {
                if (!func(v.getMapped()))
                    break;
            }
            for (auto & v : this->ms)
            {
                if (!func(v.getMapped()))
                    break;
            }
        }
        else
        {
            if (this->m0.size())
                func(this->m0.zeroValue()->getMapped());
            for (auto & v : this->m1)
                func(v.getMapped());
            for (auto & v : this->m2)
                func(v.getMapped());
            for (auto & v : this->m3)
                func(v.getMapped());
            for (auto & v : this->ms)
                func(v.getMapped());
        }
    }
};
