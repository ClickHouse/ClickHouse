#pragma once

#include <type_traits>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/PackedHashMap.h>
#include <Common/HashTable/SwissHashTable.h>

namespace DB::HashedDictionaryImpl
{

/// The hash tables of the dictionary (`HashMap`, `HashSet`, `SwissHashTable` and so on) and their cells.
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

template <typename C> auto getBufferSizeInBytes(const C & c) { return c.getBufferSizeInBytes(); }
template <typename C> auto getBufferSizeInCells(const C & c) { return c.getBufferSizeInCells(); }
template <typename C> auto resizeContainer(C & c, size_t size) { return c.reserve(size); }
template <typename C> void clearContainer(C & c) { return c.clearAndShrink(); }

// NOLINTEND(*)

}
