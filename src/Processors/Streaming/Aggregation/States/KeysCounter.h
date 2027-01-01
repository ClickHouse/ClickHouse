#pragma once

#include <base/types.h>

#include <atomic>
#include <memory>

namespace DB
{

class KeysCounter
{
public:
    explicit KeysCounter(UInt64 max_keys_);

    void incrementAndCheck(size_t added_keys);
    void decrement(size_t removed_keys);

private:
    const UInt64 max_keys;
    std::atomic<size_t> num_keys = 0;
};

using KeysCounterPtr = std::shared_ptr<KeysCounter>;

}
