#pragma once

#include <Core/Types_fwd.h>
#include <Dictionaries/IDictionary.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/PackedHashMap.h>

#include <string_view>
#include <type_traits>
#include <variant>


namespace DB::HashedDictionaryImpl
{

/// Grower with custom fill limit/load factor (instead of default 50%).
///
/// Based on HashTableGrowerWithPrecalculation
///
/// With `robin_hood` the hash table works in the Robin Hood mode (see `HashTableGrowerWithPrecalculationAndRobinHood`):
/// the elements of a collision resolution chain are ordered by their optimal positions, so a lookup of a missing key
/// stops where the key would have been, and does not walk to the end of the chain. Linear probing at a load factor of 0.9
/// looks at 50 cells for a missing key on average, and at 1250 cells at 0.98, while the Robin Hood mode looks at about as
/// many cells as for a key that is found: 5.5 and 25.5. At a load factor of 50% the chains are short, the plain linear
/// probing is as fast for the lookups, and it is faster to fill.
///
/// The mode is a parameter of the type, and not a flag that depends on the load factor: a hash table that checks
/// the mode in every lookup is slower in both modes, and its code is larger.
template <size_t initial_size_degree = 8, bool robin_hood = false>
class alignas(CH_CACHE_LINE_SIZE) HashTableGrowerWithPrecalculationAndMaxLoadFactor
{
    UInt8 size_degree = initial_size_degree;
    size_t precalculated_mask = (1ULL << initial_size_degree) - 1;
    size_t precalculated_max_fill = 1ULL << (initial_size_degree - 1);
    float max_load_factor = 0.5;
    /// HashTableGrowerWithPrecalculation has 23, but to decrease memory usage
    /// at least slightly 19 is used here. Also note, that for dictionaries it
    /// is not that important since they are not that frequently loaded.
    static constexpr size_t max_size_degree_quadratic = 19;

public:
    static constexpr auto initial_count = 1ULL << initial_size_degree;

    /// If collision resolution chains are contiguous, we can implement erase operation by moving the elements.
    static constexpr auto performs_linear_probing_with_single_step = true;

    HashTableGrowerWithPrecalculationAndMaxLoadFactor() = default;
    explicit HashTableGrowerWithPrecalculationAndMaxLoadFactor(float max_load_factor_)
        : max_load_factor(max_load_factor_)
    {
        increaseSizeDegree(0);
    }

    [[nodiscard]] UInt8 sizeDegree() const { return size_degree; }

    /// The hash tables check the mode only if the grower has this method, see `GrowerWithRobinHood`.
    [[nodiscard]] bool isRobinHood() const requires robin_hood { return true; }

    /// The hash table calls it after an insert in the Robin Hood mode has moved `num_cells` cells, see
    /// `HashTableGrowerWithPrecalculationAndRobinHood::onCellsShifted`. A dictionary keeps the max load factor that is set
    /// in its layout, which is what the user chose to save memory, so this grower never lowers it.
    bool onCellsShifted(size_t /*num_cells*/, size_t /*num_elems*/) requires robin_hood { return false; }

    void increaseSizeDegree(UInt8 delta)
    {
        size_degree += delta;
        precalculated_mask = (1ULL << size_degree) - 1;
        precalculated_max_fill = static_cast<size_t>(static_cast<double>(1ULL << size_degree) * static_cast<double>(max_load_factor));
        /// An insert in the Robin Hood mode needs two empty cells, see `HashTableGrowerWithPrecalculationAndRobinHood`.
        if constexpr (robin_hood)
            precalculated_max_fill = std::min<size_t>(precalculated_max_fill, (1ULL << size_degree) - 2);
    }

    /// The size of the hash table in the cells.
    [[nodiscard]] size_t bufSize() const { return 1ULL << size_degree; }

    /// From the hash value, get the cell number in the hash table.
    [[nodiscard]] size_t place(size_t x) const { return x & precalculated_mask; }

    /// The next cell in the collision resolution chain.
    [[nodiscard]] size_t next(size_t pos) const { return (pos + 1) & precalculated_mask; }

    /// Whether the hash table is sufficiently full. You need to increase the size of the hash table, or remove something unnecessary from it.
    [[nodiscard]] bool overflow(size_t elems) const { return elems > precalculated_max_fill; }

    /// Increase the size of the hash table. In the Robin Hood mode it is always doubled: the mode is for the layouts that
    /// save memory, and a hash table that grows four times at once is from 22% to 90% full instead of from 45% to 90%.
    void increaseSize() { increaseSizeDegree(robin_hood || size_degree >= max_size_degree_quadratic ? 1 : 2); }

    /// Set the buffer size by the number of elements in the hash table. Used when deserializing a hash table.
    void set(size_t num_elems)
    {
        if (num_elems <= 1)
            size_degree = initial_size_degree;
        else if (initial_size_degree > static_cast<size_t>(log2(num_elems - 1)) + 2)
            size_degree = initial_size_degree;
        else
        {
            /// Slightly more optimal than HashTableGrowerWithPrecalculation
            /// and takes into account max_load_factor.
            size_degree = static_cast<UInt8>(static_cast<size_t>(log2(num_elems - 1)) + 1);
            if (static_cast<double>(1ULL << size_degree) * static_cast<double>(max_load_factor) < static_cast<double>(num_elems))
                ++size_degree;
        }
        increaseSizeDegree(0);
    }

    void setBufSize(size_t buf_size_)
    {
        size_degree = static_cast<UInt8>(static_cast<size_t>(log2(buf_size_ - 1) + 1));
        increaseSizeDegree(0);
    }
};
static_assert(sizeof(HashTableGrowerWithPrecalculationAndMaxLoadFactor<>) == CH_CACHE_LINE_SIZE);

HashTableGrowerWithPrecalculationAndMaxLoadFactor() -> HashTableGrowerWithPrecalculationAndMaxLoadFactor<8>;

/// Above goes various specialisations for the hash table that will be used for
/// HASHED/SPARSE_HASHED dictionary, it could use one of the following depends
/// on the layout of the dictionary and types of key/value (for more info see
/// comments in this file):
/// - HashMap
/// - HashSet
/// - HashMapWithSavedHash
/// - HashSetWithSavedHash
/// - PackedHashMap

///
/// Map (dictionary with attributes)
///

/// Type of the hash table for the dictionary.
/// `Value` is the type of the values of the attribute, and the kind of the hash table is chosen by it.
/// `Stored` is the type by which the hash table keeps the values, see `HashedDictionary::StoredType`.
template <DictionaryKeyType dictionary_key_type, bool sparse, typename Key, typename Value, typename Stored = Value>
struct HashedDictionaryMapType;

/// Implementation for HASHED layout: linear probing without the Robin Hood mode.
///
/// A cell with a simple key and a value of less than 8 bytes has no padding (`PackedHashMap`): 9, 10 and 12 bytes
/// instead of 16, as in SPARSE_HASHED. So a dictionary with a `UInt64` key and a small value takes less memory
/// without the cost of the inserts in the Robin Hood mode, and with `MAX_LOAD_FACTOR` 0.9 it is the same in memory
/// as SPARSE_HASHED, but with slower lookups of the missing keys.
template <DictionaryKeyType dictionary_key_type, typename Key, typename Value, typename Stored>
struct HashedDictionaryMapType<dictionary_key_type, /* sparse= */ false, Key, Value, Stored>
{
    using Type = std::conditional_t<
        dictionary_key_type == DictionaryKeyType::Simple,
        std::conditional_t<
            sizeof(Stored) < 8,
            PackedHashMap<UInt64, Stored, DefaultHash<UInt64>, HashTableGrowerWithPrecalculationAndMaxLoadFactor<>>,
            HashMap<UInt64, Stored, DefaultHash<UInt64>, HashTableGrowerWithPrecalculationAndMaxLoadFactor<>>>,
        HashMapWithSavedHash<std::string_view, Stored, DefaultHash<std::string_view>, HashTableGrowerWithPrecalculationAndMaxLoadFactor<>>>;

    /// For the log.
    static constexpr std::string_view name = dictionary_key_type == DictionaryKeyType::Simple
        ? (sizeof(Stored) < 8 ? "PackedHashMap" : "HashMap")
        : "HashMapWithSavedHash";
};

/// The grower of the hash tables of SPARSE_HASHED.
using HashedDictionarySparseGrower = HashTableGrowerWithPrecalculationAndMaxLoadFactor<8, /* robin_hood= */ true>;

/// Implementation for SPARSE_HASHED.
///
/// The memory of a hash table is the size of a cell divided by the load factor, and SPARSE_HASHED lowers both:
/// its default `max_load_factor` is 0.9 instead of 0.5 (see `registerDictionaryHashed`), which the Robin Hood mode
/// makes practical, and a cell with a simple key and a value of less than 8 bytes has no padding (`PackedHashMap`):
/// 9, 10 and 12 bytes instead of 16. The cells with the values of 8 bytes and more, and the cells with a complex key,
/// have no padding in `HashMap` and `HashMapWithSavedHash` as well.
///
/// It used to be `google::sparse_hash_map` for the values that are not integers or floating point numbers, and for
/// complex keys. Its cells are next to each other, without the empty ones, but it allocates them in many small pieces
/// that grow one cell at a time, and its resident memory was more than twice the size of its cells.
/// A lookup in it was 3 to 11 times slower than in `HashMap`, and the filling was 3 to 9 times slower.
template <DictionaryKeyType dictionary_key_type, typename Key, typename Value, typename Stored>
struct HashedDictionaryMapType<dictionary_key_type, /* sparse= */ true, Key, Value, Stored>
{
    using Type = std::conditional_t<
        dictionary_key_type == DictionaryKeyType::Simple,
        std::conditional_t<
            sizeof(Stored) <= 8,
            PackedHashMap<UInt64, Stored, DefaultHash<UInt64>, HashedDictionarySparseGrower>,
            HashMap<UInt64, Stored, DefaultHash<UInt64>, HashedDictionarySparseGrower>>,
        HashMapWithSavedHash<std::string_view, Stored, DefaultHash<std::string_view>, HashedDictionarySparseGrower>>;

    /// For the log.
    static constexpr std::string_view name = dictionary_key_type == DictionaryKeyType::Simple
        ? (sizeof(Stored) <= 8 ? "PackedHashMap in the Robin Hood mode" : "HashMap in the Robin Hood mode")
        : "HashMapWithSavedHash in the Robin Hood mode";
};

/// Unsigned integer of the given size in bytes.
template <size_t size>
struct UnsignedIntegerOfSize;

template <> struct UnsignedIntegerOfSize<1> { using Type = UInt8; };
template <> struct UnsignedIntegerOfSize<2> { using Type = UInt16; };
template <> struct UnsignedIntegerOfSize<4> { using Type = UInt32; };
template <> struct UnsignedIntegerOfSize<8> { using Type = UInt64; };
template <> struct UnsignedIntegerOfSize<16> { using Type = UInt128; };
template <> struct UnsignedIntegerOfSize<32> { using Type = UInt256; };
template <> struct UnsignedIntegerOfSize<64> { using Type = UInt512; };

/// `std::variant` of the types, each of them once.
template <typename Variant, typename... Types>
struct UniqueVariantImpl;

template <typename... Unique>
struct UniqueVariantImpl<std::variant<Unique...>>
{
    using Type = std::variant<Unique...>;
};

template <typename... Unique, typename T, typename... Rest>
struct UniqueVariantImpl<std::variant<Unique...>, T, Rest...>
    : std::conditional_t<
        (std::is_same_v<Unique, T> || ...),
        UniqueVariantImpl<std::variant<Unique...>, Rest...>,
        UniqueVariantImpl<std::variant<Unique..., T>, Rest...>>
{};

template <typename... Types>
using UniqueVariant = typename UniqueVariantImpl<std::variant<>, Types...>::Type;

///
/// Set (dictionary with attributes)
///

/// Type of the hash table for the dictionary.
template <DictionaryKeyType dictionary_key_type, bool sparse, typename Key>
struct HashedDictionarySetType;

/// Default implementation using builtin HashMap (for HASHED layout).
template <DictionaryKeyType dictionary_key_type, typename Key>
struct HashedDictionarySetType<dictionary_key_type, /* sparse= */ false, Key>
{
    using Type = std::conditional_t<
        dictionary_key_type == DictionaryKeyType::Simple,
        HashSet<UInt64, DefaultHash<UInt64>, HashTableGrowerWithPrecalculationAndMaxLoadFactor<>>,
        HashSetWithSavedHash<std::string_view, DefaultHash<std::string_view>, HashTableGrowerWithPrecalculationAndMaxLoadFactor<>>>;
};

/// Implementation for SPARSE_HASHED, see the comment for the maps.
/// The keys of a complex key are with a saved hash: the Robin Hood mode needs a cheap hash of a cell.
template <DictionaryKeyType dictionary_key_type, typename Key>
struct HashedDictionarySetType<dictionary_key_type, /* sparse= */ true, Key>
{
    using Type = std::conditional_t<
        dictionary_key_type == DictionaryKeyType::Simple,
        HashSet<UInt64, DefaultHash<UInt64>, HashedDictionarySparseGrower>,
        HashSetWithSavedHash<std::string_view, DefaultHash<std::string_view>, HashedDictionarySparseGrower>>;
};

}
