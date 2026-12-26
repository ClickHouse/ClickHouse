#include <Storages/MergeTree/FetchPartitionFromRemote.h>

#include <Access/Common/AccessFlags.h>
#include <Backups/BackupStreamReader.h>
#include <Backups/BackupsWorker.h>
#include <Backups/RestoreSettings.h>
#include <Client/Connection.h>
#include <Core/Defines.h>
#include <Core/Protocol.h>
#include <Core/ProtocolDefines.h>
#include <Core/QualifiedTableName.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/Distributed/parseRemoteFunctionArguments.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/PartitionCommands.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/ITableFunction.h>
#include <Common/Exception.h>
#include <Common/NetException.h>
#include <Common/RemoteHostFilter.h>
#include <Common/SSHWrapper.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/parseAddress.h>
#include <Common/parseRemoteDescription.h>
#include <Common/quoteString.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 table_function_remote_max_addresses;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SOCKET_TIMEOUT;
    extern const int SYNTAX_ERROR;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
}

namespace
{

constexpr auto SYNTAX_HELP = "The syntax is: {ATTACH | FETCH} {PARTITION partition | PART 'name'} FROM "
                             "remote('host[:port]', database.table[, 'user'[, 'password']]), "
                             "or the same with remoteSecure";

/// The table of another server, as the arguments of `remote` or `remoteSecure` name it.
struct RemoteTable
{
    String host;
    UInt16 port = 0;
    bool secure = false;
    String database;
    String table;
    String user = "default";
    String password;

    /// Without the user and the password.
    [[nodiscard]] String getDescription() const
    {
        return fmt::format(
            "{}('{}:{}', {}.{})", secure ? "remoteSecure" : "remote", host, port, backQuoteIfNeed(database), backQuoteIfNeed(table));
    }
};

bool tryGetStringLiteral(const IAST & node, String & res)
{
    const auto * literal = node.as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        return false;
    res = literal->value.safeGet<String>();
    return true;
}

/// The arguments are the ones of the positional form of the table function `remote`, without a sharding key.
RemoteTable parseRemoteTable(const ASTPtr & remote_function, const ContextPtr & context)
{
    const auto & function = remote_function->as<const ASTFunction &>();

    RemoteTable res;
    res.secure = function.name == "remoteSecure";

    /// A copy: the arguments are evaluated in place.
    ASTs args = function.arguments ? function.arguments->children : ASTs{};
    if (args.size() < 2 || args.size() > 5)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "The function `{}` takes from 2 to 5 arguments, and {} are given. {}",
            function.name,
            args.size(),
            SYNTAX_HELP);

    size_t arg_num = 0;

    String address;
    if (!tryGetStringLiteral(*args[arg_num], address))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The first argument of the function `{}` must be the address of a server "
            "as a string literal (in single quotes). {}",
            function.name,
            SYNTAX_HELP);
    ++arg_num;

    /// `database.table`, or `database, table`: as the table function reads it.
    {
        String written_database;
        const bool is_string_literal = tryGetStringLiteral(*args[arg_num], written_database) && !written_database.empty();

        const auto database_arg = evaluateConstantExpressionForDatabaseName(args[arg_num], context);
        const auto database = checkAndGetLiteralArgument<String>(database_arg, "database");
        ++arg_num;

        auto qualified_name = tryParseRemoteDatabaseArgument(database, is_string_literal);
        if (!qualified_name)
            throw Exception(ErrorCodes::SYNTAX_ERROR, "Invalid qualified name: {}", database);

        if (qualified_name->database.empty())
        {
            if (arg_num >= args.size())
                throw Exception(
                    ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table name was not found in function arguments. {}", SYNTAX_HELP);

            std::swap(qualified_name->database, qualified_name->table);
            const auto table_arg = evaluateConstantExpressionOrIdentifierAsLiteral(args[arg_num], context);
            qualified_name->table = checkAndGetLiteralArgument<String>(table_arg, "table");
            ++arg_num;
        }

        res.database = std::move(qualified_name->database);
        res.table = std::move(qualified_name->table);
    }

    if (res.table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of remote table cannot be empty");

    if (arg_num < args.size())
    {
        if (!tryGetStringLiteral(*args[arg_num], res.user))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The user must be a string literal (in single quotes). {}", SYNTAX_HELP);
        ++arg_num;
    }

    if (arg_num < args.size())
    {
        if (!tryGetStringLiteral(*args[arg_num], res.password))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The password must be a string literal (in single quotes). {}", SYNTAX_HELP);
        ++arg_num;
    }

    if (arg_num < args.size())
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Too many arguments of the function `{}`: there is no sharding key here. {}",
            function.name,
            SYNTAX_HELP);

    /// The address is a pattern for the table function. Here it has to name one server: the data of every server
    /// is added to the table by a query of its own, so that a failure does not leave a part of them added.
    const size_t max_addresses = context->getSettingsRef()[Setting::table_function_remote_max_addresses];
    const auto shards = parseRemoteDescriptionWithFailover(address, max_addresses);
    if (shards.size() != 1 || shards.front().replicas.size() != 1)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "ATTACH and FETCH take data from one server, and the address {} names several. "
            "Run the query for every server",
            quoteString(address));

    const auto maybe_secure_port = context->getTCPPortSecure();
    const UInt16 default_port = res.secure ? (maybe_secure_port ? *maybe_secure_port : DBMS_DEFAULT_SECURE_PORT) : context->getTCPPort();
    std::tie(res.host, res.port) = parseAddress(shards.front().replicas.front(), default_port);

    /// The filter sees the bare address, as it does for the table function.
    String host_for_filter = res.host;
    if (host_for_filter.size() >= 2 && host_for_filter.front() == '[' && host_for_filter.back() == ']')
        host_for_filter = host_for_filter.substr(1, host_for_filter.size() - 2);
    context->getRemoteHostFilter().checkHostAndPort(host_for_filter, toString(res.port));

    return res;
}

/// Reads the binary data that a server sends in answer to a query: the chunks of its `BinaryData` packets one after
/// another. The data ends where the query does: a query that failed is an exception of the read, not an end of data.
class ReadBufferFromRemoteBinaryData final : public ReadBuffer
{
public:
    ReadBufferFromRemoteBinaryData(
        std::unique_ptr<Connection> connection_, const ConnectionTimeouts & timeouts_, QueryStatusPtr process_list_element_)
        : ReadBuffer(nullptr, 0)
        , connection(std::move(connection_))
        , receive_timeout_microseconds(timeouts_.receive_timeout.totalMicroseconds())
        , process_list_element(std::move(process_list_element_))
    {
    }

private:
    bool nextImpl() override
    {
        if (query_ended)
            return false;

        while (true)
        {
            /// Also while the data keeps coming: a chunk is small, so the query is canceled soon.
            if (process_list_element)
                process_list_element->checkTimeLimit();

            waitForPacket();
            Packet packet = connection->receivePacket();

            switch (packet.type)
            {
                case Protocol::Server::BinaryData:
                    if (packet.binary_data.empty())
                        break;
                    chunk = std::move(packet.binary_data);
                    working_buffer = Buffer(chunk.data(), chunk.data() + chunk.size());
                    return true;

                case Protocol::Server::Exception:
                    query_ended = true;
                    packet.exception->rethrow();
                    break;

                case Protocol::Server::EndOfStream:
                    query_ended = true;
                    return false;

                /// What a query sends besides its result, and the block with the result of `BACKUP` itself.
                case Protocol::Server::Data:
                case Protocol::Server::Totals:
                case Protocol::Server::Extremes:
                case Protocol::Server::Progress:
                case Protocol::Server::ProfileInfo:
                case Protocol::Server::Log:
                case Protocol::Server::ProfileEvents:
                case Protocol::Server::TableColumns:
                case Protocol::Server::TimezoneUpdate:
                    break;

                default:
                    throw Exception(
                        ErrorCodes::UNKNOWN_PACKET_FROM_SERVER,
                        "Unknown packet {} from server {}",
                        packet.type,
                        connection->getDescription());
            }
        }
    }

    /// Waits for the other server in short steps, so that this query can be canceled meanwhile.
    void waitForPacket()
    {
        static constexpr size_t poll_interval_microseconds = 500'000;

        Stopwatch watch;
        while (!connection->poll(poll_interval_microseconds))
        {
            if (process_list_element)
                process_list_element->checkTimeLimit();

            if (receive_timeout_microseconds && watch.elapsedMicroseconds() > receive_timeout_microseconds)
                throw NetException(
                    ErrorCodes::SOCKET_TIMEOUT,
                    "Timeout exceeded while receiving data from {}: nothing came in {} seconds",
                    connection->getDescription(),
                    receive_timeout_microseconds / 1'000'000);
        }
    }

    const std::unique_ptr<Connection> connection;
    const UInt64 receive_timeout_microseconds;
    const QueryStatusPtr process_list_element;
    String chunk;
    bool query_ended = false;
};

}


void fetchPartitionFromRemote(MergeTreeData & storage, const PartitionCommand & command, ContextPtr query_context)
{
    /// The same grant as for a query to the table function.
    ITableFunction::checkSourceAccessForURI(query_context, AccessType::READ, AccessTypeObjects::Source::REMOTE, "");

    const auto remote_table = parseRemoteTable(command.from_remote, query_context);
    const auto storage_id = storage.getStorageID();
    const auto log = getLogger("FetchPartitionFromRemote (" + storage_id.getNameForLogs() + ")");

    RemoteTableData remote_data;
    remote_data.detached = command.type == PartitionCommand::FETCH_PARTITION;

    /// The other server decides what the partition is: its table can have another partition key.
    WriteBufferFromOwnString backup_query;
    backup_query << "BACKUP TABLE " << backQuoteIfNeed(remote_table.database) << "." << backQuoteIfNeed(remote_table.table);
    if (!command.part && !command.partition->as<const ASTPartition &>().all)
        backup_query << " PARTITION " << command.partition->formatWithSecretsOneLine();
    /// The files of an encrypted disk are sent as they are read from it, not as the disk stores them:
    /// the disks of this server have other keys, or are not encrypted.
    backup_query << " TO Client SETTINGS decrypt_files_from_encrypted_disks = 1";

    if (command.part)
    {
        remote_data.part_name = command.partition->as<ASTLiteral &>().value.safeGet<String>();
        backup_query << ", backup_part_name = " << quoteString(remote_data.part_name);
    }

    const auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithoutFailover(query_context->getSettingsRef());

    auto connection = std::make_unique<Connection>(
        remote_table.host,
        remote_table.port,
        /* default_database_= */ "",
        remote_table.user,
        remote_table.password,
        /* proto_send_chunked_= */ "notchunked",
        /* proto_recv_chunked_= */ "notchunked",
        SSHKey(),
        /* jwt_= */ "",
        /* quota_key_= */ "",
        /* cluster_= */ "",
        /* cluster_secret_= */ "",
        /* client_name_= */ "server",
        /// The files of data parts are compressed already.
        Protocol::Compression::Disable,
        remote_table.secure ? Protocol::Secure::Enable : Protocol::Secure::Disable,
        /* tls_sni_override_= */ "",
        /* bind_host_= */ "");

    /// The limits of the query and of the user for the bytes that go over the network: `max_network_bandwidth`,
    /// `max_network_bytes`, `max_network_bandwidth_for_user`. They apply to the data of the partition.
    connection->setThrottler(getThrottler(query_context));

    /// The partition key of the other table is calculated in the time zone of its server.
    remote_data.time_zone = connection->getServerTimezone(timeouts);

    const UInt64 server_revision = connection->getServerRevision(timeouts);
    if (server_revision < DBMS_MIN_REVISION_WITH_BINARY_DATA_PACKET)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The server {} is too old to send a partition to another server: it has the revision {} of the protocol, "
            "and the revision {} is needed. Upgrade it, or use `INSERT ... SELECT` or a backup",
            connection->getDescription(),
            server_revision,
            DBMS_MIN_REVISION_WITH_BINARY_DATA_PACKET);

    /// A query of this server on its own, not a part of the query of the user: the other server can be in another
    /// cluster, so it gets neither the settings nor the identity of the user of this one.
    ClientInfo client_info;
    client_info.client_name = "server";
    client_info.setInitialQuery();
    client_info.initial_user = remote_table.user;
    client_info.initial_address = Poco::Net::SocketAddress{};

    LOG_DEBUG(log, "Fetching from {} with the query: {}", remote_table.getDescription(), backup_query.str());

    connection->sendQuery(
        timeouts,
        backup_query.str(),
        /* query_parameters= */ {},
        /* query_id_= */ "",
        QueryProcessingStage::Complete,
        /* settings= */ nullptr,
        &client_info,
        /* with_pending_data= */ false,
        /* external_roles= */ {},
        /* process_progress_callback= */ {});

    auto in = std::make_unique<ReadBufferFromRemoteBinaryData>(std::move(connection), timeouts, query_context->getProcessListElement());
    auto backup = std::make_shared<BackupStreamReader>(remote_table.getDescription(), std::move(in), query_context);

    LOG_DEBUG(
        log, "Receiving {} files of {} bytes in total from {}", backup->getNumFiles(), backup->getTotalSize(), remote_table.getDescription());

    query_context->getBackupsWorker().restoreTableDataFromOpenedBackup(
        backup,
        remote_table.database,
        remote_table.table,
        storage_id.getDatabaseName(),
        storage_id.getTableName(),
        remote_data,
        Context::createCopy(query_context));

    /// The restore checks that the stream is complete before publishing the data parts. It has not done it
    /// if there were no parts, and the end of the stream tells if the query has succeeded on the other server.
    backup->ensureComplete();

    LOG_DEBUG(log, "Fetched {} files of {} bytes from {}", backup->getNumReadFiles(), backup->getNumReadBytes(), remote_table.getDescription());
}

}
