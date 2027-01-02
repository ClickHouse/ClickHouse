#pragma once

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <ctime>
#include <string_view>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// A backup as one sequential stream of bytes: something that can be sent through a socket and read on the other side
/// without a place to store it in between. `BACKUP ... TO Client` writes it (see `BackupStreamWriter`), and
/// `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)` reads it (see `BackupStreamReader`).
///
/// The stream is the metadata followed by the files:
///
///     Header:
///         16 bytes            `BackupStreamFormat::MAGIC`
///         VarUInt             version of the format (`BackupStreamFormat::VERSION`)
///         UUID                UUID of the backup, 16 bytes as in the `Native` format
///         VarUInt             time when the backup was made (seconds since the epoch)
///         VarUInt             number of files
///         for every file:
///             String          name of the file inside the backup, e.g. `data/db/table/all_1_1_0/columns.txt`
///             VarUInt         size of the file
///             UInt128         checksum of the file (the one in the metadata of other backups), little endian
///             UInt8           flags, see `BackupStreamFormat::FileFlags`
///     For every file which is not empty:
///         String              name of the file
///         the contents of the file
///     16 bytes                `BackupStreamFormat::END_MARKER`
///
/// The header lists the files in the order in which their contents follow, and a reader that asks for the files in that
/// order copies each of them straight to its destination. The name is repeated before the contents so that the reader
/// does not depend on that order to be correct, and can check that both sides agree on what is being sent.
///
/// The stream has no checksums of its own: the transport has them (the `BinaryData` packets of the native protocol).
namespace BackupStreamFormat
{
    inline constexpr std::string_view MAGIC = "ClickHouseBackup";
    inline constexpr std::string_view END_MARKER = "EndOfBackupData\n";
    inline constexpr UInt64 VERSION = 1;

    /// A reader refuses a name longer than this.
    inline constexpr size_t MAX_FILE_NAME_SIZE = 4096;

    enum FileFlags : UInt8
    {
        /// The contents are the bytes as an encrypted disk stores them. Such a file can be written only to
        /// an encrypted disk that has the same key.
        ENCRYPTED_BY_DISK = 0x01,

        ALL_FLAGS = ENCRYPTED_BY_DISK,
    };

    /// The list of the files comes from another server, and it can be as long as that server wants it to be:
    /// it is kept in the containers that refuse to grow beyond the memory limit of the query.
    struct File
    {
        StringWithMemoryTracking name;
        UInt64 size = 0;
        UInt128 checksum{0};
        bool encrypted_by_disk = false;
    };

    struct Header
    {
        UUID backup_uuid = UUIDHelpers::Nil;
        time_t timestamp = 0;
        VectorWithMemoryTracking<File> files;
    };

    void writeHeader(const Header & header, WriteBuffer & out);

    /// Does not validate the names of the files: the reader of the stream does.
    /// Throws `BACKUP_DAMAGED` if the stream is not a backup, and `BACKUP_VERSION_NOT_SUPPORTED`
    /// if it was written in a newer format.
    Header readHeader(ReadBuffer & in, const String & backup_name_for_logging);

    void writeEndMarker(WriteBuffer & out);

    /// Throws `BACKUP_DAMAGED` if what follows is not the end marker.
    void readEndMarker(ReadBuffer & in, const String & backup_name_for_logging);
}

}
