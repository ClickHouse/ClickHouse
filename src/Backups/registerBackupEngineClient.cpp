#include <Backups/BackupFactory.h>
#include <Backups/BackupStreamWriter.h>
#include <Core/Defines.h>
#include <Core/ProtocolDefines.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// Sends what is written to it to the client of the query, in `BinaryData` packets of the native protocol.
class WriteBufferToClientBinaryData final : public BufferWithOwnMemory<WriteBuffer>
{
public:
    explicit WriteBufferToClientBinaryData(ClientBinaryDataCallback callback_)
        : BufferWithOwnMemory<WriteBuffer>(DBMS_DEFAULT_BUFFER_SIZE)
        , callback(std::move(callback_))
    {
    }

private:
    void nextImpl() override
    {
        if (offset())
            callback(std::string_view(working_buffer.begin(), offset()));
    }

    const ClientBinaryDataCallback callback;
};

}


void registerBackupEngineClient(BackupFactory & factory);

/// BACKUP ... TO Client
///
/// The backup is not stored: it is sent to the client through the connection of the query, as a stream of
/// `BinaryData` packets (see `BackupStreamFormat.h`). Another server receives it this way when it runs
/// `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`.
void registerBackupEngineClient(BackupFactory & factory)
{
    auto creator_fn = [](const BackupFactory::CreateParams & params) -> std::unique_ptr<IBackup>
    {
        if (!params.backup_info.args.empty() || !params.backup_info.id_arg.empty() || !params.backup_info.kv_args.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Backup engine 'Client' doesn't take arguments");

        if (params.open_mode != IBackup::OpenMode::WRITE)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Backup engine 'Client' is only for making a backup: `BACKUP ... TO Client`. Nothing can be restored from it");

        if (params.is_internal_backup)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`BACKUP ... ON CLUSTER` is not supported for a backup `TO Client`");

        if (params.base_backup_info)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A backup `TO Client` cannot be incremental: the setting `base_backup` is not supported");

        auto callback = params.context->getClientBinaryDataCallback();
        if (!callback)
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "A backup `TO Client` is sent through the connection of the query while the query runs. "
                "It needs a query without `ASYNC` and without `ON CLUSTER` that came through the native protocol "
                "from a client which accepts binary data (of the protocol revision {} or newer)",
                DBMS_MIN_REVISION_WITH_BINARY_DATA_PACKET);

        return std::make_unique<BackupStreamWriter>(params, std::make_unique<WriteBufferToClientBinaryData>(std::move(callback)));
    };

    auto destination_identity_fn = [](const BackupInfo &, ContextPtr) -> Strings
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "A backup `TO Client` does not have a persistent identity");
    };

    /// No external location: nothing to authorize against the SOURCES grant model.
    auto source_access_fn = [](const BackupInfo &, ContextPtr, IBackup::OpenMode)
        -> std::optional<BackupFactory::SourceAccessTarget> { return std::nullopt; };

    factory.registerBackupEngine("Client", creator_fn, destination_identity_fn, source_access_fn, credentialFreeBackupSecretArguments(0));
}

}
