#pragma once

#include <Columns/IColumn_fwd.h>
#include <Dictionaries/DictionaryHelpers.h>
#include <Common/HashTable/HashMap.h>
#include <Common/PODArray.h>

#include <functional>

namespace DB
{

struct KeyState
{
    enum State: uint8_t
    {
        not_found = 0,
        expired = 1,
        found = 2,
    };

    KeyState(State state_, size_t fetched_column_index_)
        : state(state_)
        , fetched_column_index(fetched_column_index_)
    {}

    KeyState(State state_) /// NOLINT
        : state(state_)
    {}

    [[nodiscard]] bool isFound() const { return state == State::found; }
    [[nodiscard]] bool isExpired() const { return state == State::expired; }
    [[nodiscard]] bool isNotFound() const { return state == State::not_found; }
    [[nodiscard]] bool isDefault() const { return is_default; }
    void setDefault() { is_default = true; }
    void setDefaultValue(bool is_default_value) { is_default = is_default_value; }
    /// Valid only if keyState is found or expired
    [[nodiscard]] size_t getFetchedColumnIndex() const { return fetched_column_index; }
    void setFetchedColumnIndex(size_t fetched_column_index_value) { fetched_column_index = fetched_column_index_value; }
private:
    State state = not_found;
    size_t fetched_column_index = 0;
    bool is_default = false;
};

/// Result of fetch from CacheDictionaryStorage
template <typename KeyType>
struct KeysStorageFetchResult
{
    /// Fetched column values
    MutableColumns fetched_columns;

    PaddedPODArray<KeyState> key_index_to_state;

    size_t expired_keys_size = 0;

    size_t found_keys_size = 0;

    size_t not_found_keys_size = 0;

    size_t default_keys_size = 0;

};

using SimpleKeysStorageFetchResult = KeysStorageFetchResult<UInt64>;
using ComplexKeysStorageFetchResult = KeysStorageFetchResult<std::string_view>;

class ICacheDictionaryStorage
{
public:

    virtual ~ICacheDictionaryStorage() = default;

    /// Necessary if all keys are found we can return result to client without additional aggregation
    [[nodiscard]] virtual bool returnsFetchedColumnsInOrderOfRequestedKeys() const = 0;

    /// Name of storage
    [[nodiscard]] virtual String getName() const = 0;

    /// Does storage support simple keys
    [[nodiscard]] virtual bool supportsSimpleKeys() const = 0;

    /// Fetch columns for keys, this method is not write thread safe
    virtual SimpleKeysStorageFetchResult fetchColumnsForKeys(
        PaddedSpan<const UInt64> keys,
        const DictionaryStorageFetchRequest & fetch_request,
        IColumn::Filter * default_mask) = 0;

    /// Fetch columns for keys, this method is not write thread safe
    /// `check_cancellation` is called before each write to disk, it throws to stop the insertion.
    virtual void insertColumnsForKeys(PaddedSpan<const UInt64> keys, Columns columns, const std::function<void()> & check_cancellation) = 0;

    /// Insert default keys
    virtual void insertDefaultKeys(PaddedSpan<const UInt64> keys) = 0;

    /// Return cached simple keys
    [[nodiscard]] virtual PaddedPODArray<UInt64> getCachedSimpleKeys() const = 0;

    /// Does storage support complex keys
    [[nodiscard]] virtual bool supportsComplexKeys() const = 0;

    /// Fetch columns for keys, this method is not write thread safe
    virtual ComplexKeysStorageFetchResult fetchColumnsForKeys(
        PaddedSpan<const std::string_view> keys,
        const DictionaryStorageFetchRequest & column_fetch_requests,
        IColumn::Filter * default_mask) = 0;

    /// Fetch columns for keys, this method is not write thread safe
    virtual void insertColumnsForKeys(PaddedSpan<const std::string_view> keys, Columns columns, const std::function<void()> & check_cancellation) = 0;

    /// Insert default keys
    virtual void insertDefaultKeys(PaddedSpan<const std::string_view> keys) = 0;

    /// Return cached complex keys.
    /// It is client responsibility to ensure keys proper lifetime.
    [[nodiscard]] virtual PaddedPODArray<std::string_view> getCachedComplexKeys() const = 0;

    /// Return size of keys in storage
    [[nodiscard]] virtual size_t getSize() const = 0;

    /// Returns storage load factor
    [[nodiscard]] virtual double getLoadFactor() const = 0;

    /// Return bytes allocated in storage
    [[nodiscard]] virtual size_t getBytesAllocated() const = 0;

};

using CacheDictionaryStoragePtr = std::shared_ptr<ICacheDictionaryStorage>;

}
