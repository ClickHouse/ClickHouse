#include <Core/MySQL/PacketsReplication.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Core/MySQL/PacketsGeneric.h>

namespace DB
{

namespace MySQLProtocol
{

namespace Replication
{

RegisterSlave::RegisterSlave(UInt32 server_id_)
    : server_id(server_id_), slaves_mysql_port(0x00), replication_rank(0x00), master_id(0x00)
{
}

size_t RegisterSlave::getPayloadSize() const
{
    return 1 + 4 + getLengthEncodedStringSize(slaves_hostname) + getLengthEncodedStringSize(slaves_users)
           + getLengthEncodedStringSize(slaves_password) + 2 + 4 + 4;
}

void RegisterSlave::writePayloadImpl(WriteBuffer & buffer) const
{
    buffer.write(Generic::COM_REGISTER_SLAVE);
    writeBinaryLittleEndian(server_id, buffer);
    writeLengthEncodedString(slaves_hostname, buffer);
    writeLengthEncodedString(slaves_users, buffer);
    writeLengthEncodedString(slaves_password, buffer);
    writeBinaryLittleEndian(static_cast<UInt16>(slaves_mysql_port), buffer);
    writeBinaryLittleEndian(replication_rank, buffer);
    writeBinaryLittleEndian(master_id, buffer);
}

BinlogDumpGTID::BinlogDumpGTID(UInt32 server_id_, String gtid_datas_)
    : flags(0x04), server_id(server_id_), gtid_datas(std::move(gtid_datas_))
{
}

size_t BinlogDumpGTID::getPayloadSize() const { return 1 + 2 + 4 + 4 + 0 + 8 + 4 + gtid_datas.size(); }

void BinlogDumpGTID::writePayloadImpl(WriteBuffer & buffer) const
{
    buffer.write(Generic::COM_BINLOG_DUMP_GTID);
    writeBinaryLittleEndian(flags, buffer);
    writeBinaryLittleEndian(server_id, buffer);

    // Binlog file.
    UInt32 file_size = 0;
    writeBinaryLittleEndian(file_size, buffer);
    buffer.write("", 0);

    const UInt64 position = 4;
    writeBinaryLittleEndian(position, buffer);

    UInt32 gtid_size = static_cast<UInt32>(gtid_datas.size());
    writeBinaryLittleEndian(gtid_size, buffer);
    buffer.write(gtid_datas.data(), gtid_datas.size());
}

}

}
}
