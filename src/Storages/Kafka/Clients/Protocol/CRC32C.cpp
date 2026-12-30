#include <Storages/Kafka/Clients/Protocol/CRC32C.h>

#include <IO/Deflate/Checksums.h>

namespace DB::Kafka::Protocol
{

UInt32 crc32c(std::string_view data)
{
    return Deflate::crc32c(0, data.data(), data.size());
}

}
