#pragma once

#include <cstdint>

namespace DB
{

enum class MsgPackExtensionTypes : uint8_t
{
    UUIDType = 0x02,
};

}
