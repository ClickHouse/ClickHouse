#pragma once

/// CRC32C (Castagnoli), used by record batches of version 2. A wrapper over `Deflate::crc32c`.

#include <base/types.h>

#include <string_view>

namespace DB::Kafka::Protocol
{

UInt32 crc32c(std::string_view data);

}
