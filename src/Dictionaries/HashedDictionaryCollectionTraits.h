#pragma once

#include <type_traits>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/PackedHashMap.h>

namespace DB::HashedDictionaryImpl
{

/// HashMap/HashMapWithSavedHash/HashSet/HashMapWithSavedHash/PackedHashMap and their Cells
template <typename C>
concept IsBuiltinHashTable = (
    std::is_same_v<C, HashMapWithSavedHash<
        typename C::key_type,
        typename C::mapped_type,
        DefaultHash<typename C::key_type>,
        typename C::grower_type>> ||
    std::is_same_v<C, HashMap<
        typename C::key_type,
        typename C::mapped_type,
        DefaultHash<typename C::key_type>,
        typename C::grower_type>> ||
    std::is_same_v<C, PackedHashMap<
        typename C::key_type,
        typename C::mapped_type,
        DefaultHash<typename C::key_type>,
        typename C::grower_type>> ||
    std::is_same_v<C, HashSetWithSavedHash<
        typename C::key_type,
        DefaultHash<typename C::key_type>,
        typename C::grower_type>> ||
    std::is_same_v<C, HashSet<
        typename C::key_type,
        DefaultHash<typename C::key_type>,
        typename C::grower_type>>
);

template <typename V>
concept IsBuiltinSetCell = requires (V v)
{
    v.getKey();
};

template <typename V>
concept IsBuiltinMapCell = requires (V v)
{
    v->getKey();
    v->getMapped();
};

// NOLINTBEGIN(*)

/// HashMap
template <typename T> auto getSetKeyFromCell(const T & value) requires (IsBuiltinSetCell<T>) { return value.getKey(); }
template <typename T> auto getKeyFromCell(const T & value) requires (IsBuiltinMapCell<T>) { return value->getKey(); }
template <typename T> auto getValueFromCell(const T & value) requires (IsBuiltinMapCell<T>) { return value->getMapped(); }

template <typename C> auto getBufferSizeInBytes(const C & c) requires (IsBuiltinHashTable<C>) { return c.getBufferSizeInBytes(); }
template <typename C> auto getBufferSizeInCells(const C & c) requires (IsBuiltinHashTable<C>) { return c.getBufferSizeInCells(); }
template <typename C> auto resizeContainer(C & c, size_t size) requires (IsBuiltinHashTable<C>) { return c.reserve(size); }
template <typename C> void clearContainer(C & c) requires (IsBuiltinHashTable<C>) { return c.clearAndShrink(); }

// NOLINTEND(*)

}
