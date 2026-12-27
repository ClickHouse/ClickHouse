#include <Processors/Streaming/Aggregation/States/KeysCounter.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
}

KeysCounter::KeysCounter(UInt64 max_keys_)
    : max_keys(max_keys_)
{
}

void KeysCounter::incrementAndCheck(size_t added_keys)
{
    const size_t total_keys = num_keys.fetch_add(added_keys) + added_keys;
    if (max_keys && total_keys > max_keys)
        throw Exception(ErrorCodes::TOO_MANY_ROWS, "Too many keys in a streaming aggregation: {}, maximum: {}", total_keys, max_keys);
}

void KeysCounter::decrement(size_t removed_keys)
{
    num_keys.fetch_sub(removed_keys);
}

}
