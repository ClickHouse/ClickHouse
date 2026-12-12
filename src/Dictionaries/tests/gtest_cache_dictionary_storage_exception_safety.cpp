#include <Columns/IColumn.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/HashTable/Hash.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <Dictionaries/CacheDictionaryStorage.h>
#include <Dictionaries/DictionaryHelpers.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <numeric>
#include <sstream>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

/// Above `ArenaWithFreeLists::max_fixed_block_size`, so copying it into the storage is an `Allocator::alloc`.
const std::string huge(1 << 20, 'x');

using Row = std::vector<Field>;

DictionaryStructure makeStructure(bool complex_key, const std::vector<std::pair<std::string, std::string>> & attributes)
{
    std::string xml = "<?xml version=\"1.0\"?><dictionaries><dictionary><structure>";
    xml += complex_key ? "<key><attribute><name>k</name><type>String</type></attribute></key>" : "<id><name>id</name></id>";
    for (const auto & [name, type] : attributes)
        xml += fmt::format("<attribute><name>{}</name><type>{}</type><null_value></null_value></attribute>", name, type);
    xml += "</structure></dictionary></dictionaries>";
    std::istringstream stream(xml); // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration(stream));
    return DictionaryStructure(*config, "dictionary");
}

const std::vector<std::pair<std::string, std::string>> two_strings_and_number = {{"a", "String"}, {"c", "String"}, {"b", "UInt64"}};

template <DictionaryKeyType key_type>
CacheDictionaryStorage<key_type> makeStorage(const DictionaryStructure & structure, size_t max_size_in_cells = 16)
{
    DictionaryLifetime lifetime;
    lifetime.min_sec = 1000;
    lifetime.max_sec = 1000;
    CacheDictionaryStorageConfiguration configuration{
        .max_size_in_cells = max_size_in_cells, .strict_max_lifetime_seconds = 1000, .lifetime = lifetime};
    return CacheDictionaryStorage<key_type>(structure, configuration);
}

/// Runs `insert` under a thread memory limit of `limit` bytes. As on a server over its memory limit with the default
/// `min_allocation_size_to_throw_on_memory_limit = 0`, `Allocator` allocations throw and `operator new` does not.
/// Returns whether `insert` failed with `MEMORY_LIMIT_EXCEEDED`.
template <typename F>
bool failsWithMemoryLimit(F && insert, Int64 limit)
{
    MainThreadStatus::getInstance();
    auto & thread_tracker = CurrentThread::get().memory_tracker;

    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

    auto lift_limits = [&]
    {
        thread_tracker.setHardLimit(saved_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    };
    SCOPE_EXIT_SAFE(lift_limits());

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(0);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    thread_tracker.resetCounters();
    thread_tracker.setHardLimit(limit);

    int code = 0;
    try
    {
        insert();
    }
    catch (const Exception & e)
    {
        code = e.code();
    }

    /// Lift the limits before anything else, the assertions allocate.
    lift_limits();
    return code == ErrorCodes::MEMORY_LIMIT_EXCEEDED;
}

/// Inserts one row per key, under a memory limit when `limit` is not 0. Returns whether it failed on that limit.
template <typename Storage>
bool insertRows(
    Storage & storage,
    const DictionaryStructure & structure,
    const std::vector<typename Storage::KeyType> & keys,
    const std::vector<Row> & rows,
    Int64 limit = 0)
{
    PaddedPODArray<typename Storage::KeyType> key_column(keys.data(), keys.data() + keys.size());
    Columns columns;
    for (size_t attribute_index = 0; attribute_index < structure.attributes.size(); ++attribute_index)
    {
        auto column = structure.attributes[attribute_index].type->createColumn();
        for (const auto & row : rows)
            column->insert(row[attribute_index]);
        columns.push_back(std::move(column));
    }

    if (limit == 0)
    {
        storage.insertColumnsForKeys(key_column, std::move(columns));
        return false;
    }
    return failsWithMemoryLimit([&] { storage.insertColumnsForKeys(key_column, std::move(columns)); }, limit);
}

template <typename Storage>
bool insertDefaults(Storage & storage, const std::vector<typename Storage::KeyType> & keys, Int64 limit = 0)
{
    PaddedPODArray<typename Storage::KeyType> key_column(keys.data(), keys.data() + keys.size());
    if (limit == 0)
    {
        storage.insertDefaultKeys(key_column);
        return false;
    }
    return failsWithMemoryLimit([&] { storage.insertDefaultKeys(key_column); }, limit);
}

/// "not found", "default", or the attribute values of the key.
template <typename Storage>
std::string lookup(Storage & storage, const DictionaryStructure & structure, typename Storage::KeyType key)
{
    Strings names;
    DataTypes types;
    for (const auto & attribute : structure.attributes)
    {
        names.push_back(attribute.name);
        types.push_back(attribute.type);
    }

    const Columns default_values(names.size());
    PaddedPODArray<typename Storage::KeyType> keys;
    keys.push_back(key);
    auto result = storage.fetchColumnsForKeys(
        keys, DictionaryStorageFetchRequest(structure, names, types, &default_values), /*default_mask=*/ nullptr);

    const auto & state = result.key_index_to_state[0];
    if (!state.isFound())
        return state.isExpired() ? "expired" : "not found";
    if (state.isDefault())
        return "default";

    std::string values;
    for (const auto & column : result.fetched_columns)
    {
        Field value = (*column)[state.getFetchedColumnIndex()];
        if (!values.empty())
            values += ", ";
        if (value.getType() == Field::Types::String && value.safeGet<String>().size() > 16)
            values += fmt::format("<{} bytes>", value.safeGet<String>().size());
        else
            values += applyVisitor(FieldVisitorToString(), value);
    }
    return values;
}

/// 11 keys of 8 bytes and one huge key, all in the same collision window of a storage with 16 cells.
struct CollidingKeys
{
    std::vector<std::string> keys;
    std::string huge_key;
};

CollidingKeys makeCollidingKeys()
{
    auto cell_index = [](std::string_view key) { return DefaultHash<std::string_view>()(key) & 15; };
    const size_t index = cell_index("key_0000");

    CollidingKeys result;
    for (size_t i = 0; result.keys.size() < 11; ++i)
        if (auto key = fmt::format("key_{:04}", i); cell_index(key) == index)
            result.keys.push_back(key);
    for (size_t i = 0; result.huge_key.empty(); ++i)
        if (auto key = huge + std::to_string(i); cell_index(key) == index)
            result.huge_key = std::move(key);
    return result;
}

std::string valueOf(const std::string & key)
{
    return "val_" + key.substr(4);
}

/// Fills the window with 10 keys, so that the next key of the window evicts `keys[0]`, the oldest.
void fillCollisionWindow(CacheDictionaryStorage<DictionaryKeyType::Complex> & storage, const DictionaryStructure & structure, const CollidingKeys & colliding)
{
    for (size_t i = 0; i < 10; ++i)
        insertRows(storage, structure, {colliding.keys[i]}, {{valueOf(colliding.keys[i])}});
    for (size_t i = 0; i < 10; ++i)
        ASSERT_EQ(lookup(storage, structure, colliding.keys[i]), fmt::format("'{}'", valueOf(colliding.keys[i])));
}

template <DictionaryKeyType key_type>
void checkRepeatedFailuresDoNotGrowTheStorage()
{
    using Storage = CacheDictionaryStorage<key_type>;
    auto structure = makeStructure(key_type == DictionaryKeyType::Complex, two_strings_and_number);
    auto storage = makeStorage<key_type>(structure);

    std::vector<std::string> names;
    for (size_t i = 0; i <= 1011; ++i)
        names.push_back(fmt::format("key_{:04}", i));
    auto key = [&](size_t i) -> typename Storage::KeyType
    {
        if constexpr (key_type == DictionaryKeyType::Complex)
            return names[i];
        else
            return 100 + i;
    };

    insertRows(storage, structure, {key(0)}, {{"a0", "c0", UInt64{0}}});

    /// The limit is far above what the storage itself allocates per insert, so that only copying `huge` fails.
    size_t failed = 0;
    for (size_t i = 1; i <= 10; ++i)
        failed += insertRows(storage, structure, {key(i)}, {{"x", huge, UInt64{i}}}, huge.size() / 2);
    const size_t bytes_allocated = storage.getBytesAllocated();
    for (size_t i = 11; i <= 1010; ++i)
        failed += insertRows(storage, structure, {key(i)}, {{"x", huge, UInt64{i}}}, huge.size() / 2);

    ASSERT_EQ(failed, 1010);
    EXPECT_EQ(storage.getBytesAllocated(), bytes_allocated);

    insertRows(storage, structure, {key(1011)}, {{"a1011", "c1011", UInt64{1011}}});
    EXPECT_EQ(lookup(storage, structure, key(1011)), "'a1011', 'c1011', 1011");
    EXPECT_EQ(lookup(storage, structure, key(0)), "'a0', 'c0', 0");
}

}

/// A new cell whose String value fails to be copied must not shift the values of the cells inserted after it.
TEST(CacheDictionaryStorageExceptionSafety, NewCellKeepsAttributesInStep)
{
    auto structure = makeStructure(false, two_strings_and_number);
    auto storage = makeStorage<DictionaryKeyType::Simple>(structure);

    insertRows(storage, structure, {1}, {{"a1", "c1", UInt64{1}}});
    ASSERT_TRUE(insertRows(storage, structure, {2}, {{huge, "c2", UInt64{2}}}, 1));
    insertRows(storage, structure, {3, 4}, {{"a3", "c3", UInt64{3}}, {"a4", "c4", UInt64{4}}});

    EXPECT_EQ(lookup(storage, structure, 1), "'a1', 'c1', 1");
    EXPECT_EQ(lookup(storage, structure, 2), "not found");
    EXPECT_EQ(lookup(storage, structure, 3), "'a3', 'c3', 3");
    EXPECT_EQ(lookup(storage, structure, 4), "'a4', 'c4', 4");
}

/// The same for a new default cell whose second container fails to grow.
TEST(CacheDictionaryStorageExceptionSafety, NewDefaultCellKeepsAttributesInStep)
{
    auto structure = makeStructure(false, {{"b", "UInt64"}, {"a", "String"}});
    auto storage = makeStorage<DictionaryKeyType::Simple>(structure, 65536);

    /// The containers of `b` and `a` after their first growth: `a` is full after `capacity` keys, `b` is not.
    PaddedPODArray<std::string_view> container_of_a;
    container_of_a.emplace_back();
    const size_t capacity = container_of_a.capacity();
    PaddedPODArray<UInt64> container_of_b;
    container_of_b.emplace_back();
    ASSERT_GT(container_of_b.capacity(), capacity);

    std::vector<UInt64> keys(capacity);
    std::iota(keys.begin(), keys.end(), 1);
    insertDefaults(storage, keys);
    ASSERT_EQ(storage.getSize(), capacity);

    ASSERT_TRUE(insertDefaults(storage, {capacity + 1}, 1));
    insertRows(storage, structure, {capacity + 2}, {{UInt64{42}, "v"}});

    EXPECT_EQ(lookup(storage, structure, capacity + 2), "42, 'v'");
    EXPECT_EQ(lookup(storage, structure, 1), "default");
    EXPECT_EQ(lookup(storage, structure, capacity + 1), "not found");

    /// After an insert that grew both containers and then failed, the next default cell gets an element of its own.
    ASSERT_TRUE(insertRows(storage, structure, {capacity + 3}, {{UInt64{3}, huge}}, 1));
    insertDefaults(storage, {capacity + 4});
    insertRows(storage, structure, {capacity + 5}, {{UInt64{5}, "a5"}});
    insertRows(storage, structure, {capacity + 4}, {{UInt64{4}, "a4"}});
    EXPECT_EQ(lookup(storage, structure, capacity + 5), "5, 'a5'");
    EXPECT_EQ(lookup(storage, structure, capacity + 4), "4, 'a4'");
}

/// A default cell whose values fail to be written stays default or absent, and still switches between values and default.
TEST(CacheDictionaryStorageExceptionSafety, DefaultCellThatFailsToGetValuesStaysUsable)
{
    auto structure = makeStructure(false, two_strings_and_number);
    auto storage = makeStorage<DictionaryKeyType::Simple>(structure);

    insertDefaults(storage, {1});
    ASSERT_TRUE(insertRows(storage, structure, {1}, {{huge, "c1", UInt64{1}}}, 1));

    const auto after_failure = lookup(storage, structure, 1);
    EXPECT_TRUE(after_failure == "not found" || after_failure == "default") << after_failure;

    insertRows(storage, structure, {1}, {{"a1", "c1", UInt64{1}}});
    EXPECT_EQ(lookup(storage, structure, 1), "'a1', 'c1', 1");

    insertDefaults(storage, {1});
    EXPECT_EQ(lookup(storage, structure, 1), "default");
    insertRows(storage, structure, {1}, {{"a2", "c2", UInt64{2}}});
    EXPECT_EQ(lookup(storage, structure, 1), "'a2', 'c2', 2");
}

/// An existing cell whose values are written only in part is not readable.
TEST(CacheDictionaryStorageExceptionSafety, CellIsNotReadableWithPartiallyWrittenValues)
{
    auto structure = makeStructure(false, two_strings_and_number);
    auto storage = makeStorage<DictionaryKeyType::Simple>(structure);

    insertRows(storage, structure, {1}, {{"a_old", "c_old", UInt64{1}}});
    ASSERT_TRUE(insertRows(storage, structure, {1}, {{"a_new", huge, UInt64{2}}}, 1));

    const auto after_failure = lookup(storage, structure, 1);
    EXPECT_TRUE(after_failure == "not found" || after_failure == "'a_old', 'c_old', 1") << after_failure;

    insertRows(storage, structure, {1}, {{"a_new", "c_new", UInt64{2}}});
    EXPECT_EQ(lookup(storage, structure, 1), "'a_new', 'c_new', 2");
}

/// Evicting a cell for a key that fails to be copied keeps the old key valid.
TEST(CacheDictionaryStorageExceptionSafety, EvictionKeepsTheOldKeyWhenTheNewOneFailsToCopy)
{
    auto structure = makeStructure(true, {{"a", "String"}});
    auto storage = makeStorage<DictionaryKeyType::Complex>(structure);
    const auto colliding = makeCollidingKeys();
    fillCollisionWindow(storage, structure, colliding);

    ASSERT_TRUE(insertRows(storage, structure, {colliding.huge_key}, {{"val_huge"}}, 1));
    insertRows(storage, structure, {colliding.keys[10]}, {{valueOf(colliding.keys[10])}});

    EXPECT_EQ(lookup(storage, structure, colliding.keys[10]), fmt::format("'{}'", valueOf(colliding.keys[10])));
    for (size_t i = 1; i < 10; ++i)
        EXPECT_EQ(lookup(storage, structure, colliding.keys[i]), fmt::format("'{}'", valueOf(colliding.keys[i])));
    EXPECT_EQ(lookup(storage, structure, colliding.keys[0]), "not found");
}

/// The same when the evicting key is inserted as a default.
TEST(CacheDictionaryStorageExceptionSafety, EvictionByDefaultKeepsTheOldKeyWhenTheNewOneFailsToCopy)
{
    auto structure = makeStructure(true, {{"a", "String"}});
    auto storage = makeStorage<DictionaryKeyType::Complex>(structure);
    const auto colliding = makeCollidingKeys();
    fillCollisionWindow(storage, structure, colliding);

    ASSERT_TRUE(insertDefaults(storage, {colliding.huge_key}, 1));
    const auto after_failure = lookup(storage, structure, colliding.keys[0]);
    EXPECT_TRUE(after_failure == "not found" || after_failure == fmt::format("'{}'", valueOf(colliding.keys[0]))) << after_failure;

    insertDefaults(storage, {colliding.keys[10]});
    insertRows(storage, structure, {colliding.keys[1]}, {{"val_new1"}});

    EXPECT_EQ(lookup(storage, structure, colliding.keys[10]), "default");
    EXPECT_EQ(lookup(storage, structure, colliding.keys[1]), "'val_new1'");
}

/// Inserts that fail again and again leave nothing behind that accumulates.
TEST(CacheDictionaryStorageExceptionSafety, RepeatedFailuresDoNotGrowTheStorage)
{
    checkRepeatedFailuresDoNotGrowTheStorage<DictionaryKeyType::Simple>();
}

TEST(CacheDictionaryStorageExceptionSafety, RepeatedFailuresDoNotGrowTheComplexKeyStorage)
{
    checkRepeatedFailuresDoNotGrowTheStorage<DictionaryKeyType::Complex>();
}

/// A new default cell keeps no String value that a failed insert left in its element.
TEST(CacheDictionaryStorageExceptionSafety, DefaultCellAfterAFailedInsertHoldsNoValues)
{
    auto structure = makeStructure(false, two_strings_and_number);
    auto storage = makeStorage<DictionaryKeyType::Simple>(structure, 4096);
    auto control = makeStorage<DictionaryKeyType::Simple>(structure, 4096);

    for (UInt64 i = 0; i < 1000; ++i)
    {
        ASSERT_TRUE(insertRows(storage, structure, {2 * i + 1}, {{std::string(4000, 'a'), huge, UInt64{i}}}, huge.size() / 2));
        insertDefaults(storage, {2 * i + 2});
        insertDefaults(control, {2 * i + 2});
    }

    EXPECT_LT(storage.getBytesAllocated(), control.getBytesAllocated() + 128 * 1024);
    EXPECT_EQ(lookup(storage, structure, 2), "default");
}
