#include <Storages/Kafka/Clients/Protocol/CRC32C.h>

#include <crc32c/crc32c.h>

namespace DB::Kafka::Protocol
{

UInt32 crc32c(std::string_view data)
{
    return ::crc32c::Crc32c(data.data(), data.size());
}

}
