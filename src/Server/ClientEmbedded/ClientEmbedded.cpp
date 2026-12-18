#include <Server/ClientEmbedded/ClientEmbedded.h>
#include <Client/ClientBaseHelpers.h>

#include <base/getFQDNOrHostName.h>
#include <Interpreters/Session.h>
#include <Interpreters/Context.h>
#include <Common/setThreadName.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/Exception.h>
#include <Core/Settings.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}


namespace Setting
{
    extern const SettingsNonZeroUInt64 max_insert_block_size;
}


ClientEmbedded::ClientEmbedded(
    std::unique_ptr<Session> && session_,
    int in_fd_,
    int out_fd_,
    int err_fd_)
    : ClientBase(in_fd_, out_fd_, err_fd_), session(std::move(session_))
{
    /// The caller may have already created the session context, e.g. to check the session limits
    /// and to read the user's settings before starting the client.
    global_context = session->sessionContext();
    if (!global_context)
        global_context = session->makeSessionContext();
    configuration = ConfigHelper::createEmpty();
    layered_configuration = new Poco::Util::LayeredConfiguration();
    layered_configuration->addWriteable(configuration, 0);
}

void ClientEmbedded::printHelpMessage(const OptionsDescription & options_description)
{
    output_stream << "Welcome to the ClickHouse embedded client!\n";
    output_stream << "This client runs on the server side inside the ClickHouse's main process.\n";

    if (options_description.main_description.has_value())
        output_stream << formatOptionsDescription(options_description.main_description.value()) << "\n";
    if (options_description.external_description.has_value())
        output_stream << formatOptionsDescription(options_description.external_description.value()) << "\n";
    if (options_description.hosts_and_ports_description.has_value())
        output_stream << formatOptionsDescription(options_description.hosts_and_ports_description.value()) << "\n";

    output_stream << "All settings are documented at https://clickhouse.com/docs/reference/settings/session-settings.\n\n";
    output_stream << "See also: https://clickhouse.com/docs/concepts/features/interfaces/client\n" << flush;
}


void ClientEmbedded::processError(std::string_view query) const
{
    /// `--ignore-error` asks to carry on with the next statement, not to hide what went wrong, so
    /// the exception is reported here rather than rethrown - rethrowing it would end the run.
    if (is_interactive || ignore_error)
    {
        String message;
        if (server_exception)
        {
            message = getExceptionMessage(*server_exception, print_stack_trace, true);
        }
        else if (client_exception)
        {
            message = client_exception->message();
        }

        /// The report goes through printErrorReport, like in the standalone client: after a Ctrl+C
        /// the session's terminal may be exactly what stopped draining, and a plain blocking write
        /// would hang the session right after the cancellation was handled.
        if (is_interactive)
<<<<<<< refs/tmp-t0335b/head
            printErrorReport(fmt::format("Received exception\n{}\n\n", message));
        else
            printErrorReport(fmt::format("Received exception\n{}\n(query: {})\n", message, query));
=======
            error_stream << fmt::format("Received exception\n{}\n\n", message) << flush;
        else
            error_stream << fmt::format("Received exception\n{}\n(query: {})\n", message, query) << flush;
>>>>>>> refs/tmp-t0335b/master
    }
    else
    {
        if (server_exception)
            server_exception->rethrow();
        if (client_exception)
            client_exception->rethrow();
    }
}


void ClientEmbedded::cleanup()
{
    try
    {
        connection.reset();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}


void ClientEmbedded::connect()
{
    if (!session)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Error creating connection without session object");
    }
    connection_parameters = ConnectionParameters::createForEmbedded(session->sessionContext()->getUserName(), default_database);
    connection = LocalConnection::createConnection(
        connection_parameters, std::move(session), std_in.get(), need_render_progress, need_render_profile_events, server_display_name);
    if (!default_database.empty())
    {
        connection->setDefaultDatabase(default_database);
    }
}

Poco::Util::LayeredConfiguration & ClientEmbedded::getClientConfiguration()
{
    chassert(layered_configuration);
    return *layered_configuration;
}


bool ClientEmbedded::isEmbeeddedClient() const
{
    return true;
}


void ClientEmbedded::resetClientContextAfterQuery(const Settings & settings_before_query)
{
    /// The query may have changed the session (`SET`, `SET profile`, `SET ROLE`, `USE`, `EXECUTE AS`), so take its state from there:
    /// the client context also evaluates the expressions in the data of an `INSERT`.
    if (const auto user_id = global_context->getUserID(); user_id && user_id != client_context->getUserID())
        client_context->setUser(*user_id, /* external_roles_= */ {}, global_context->getAuthenticationGrants(), global_context->getAuthenticationValidUntil());
    client_context->setCurrentUserName(global_context->getClientInfo().current_user);
    client_context->setInitialUserName(global_context->getClientInfo().initial_user);
    client_context->setCurrentRoles(global_context->getCurrentRoles(), /* check_grants= */ false);
    client_context->setSettingsConstraintsAndCurrentProfiles(global_context->getSettingsConstraintsAndCurrentProfiles());
    client_context->setSettings(global_context->getSettingsRef());
    /// The session does not have the settings that the AI agent pins for all statements of its query.
    for (const auto & name : settings_pinned_for_running_query)
        client_context->setSetting(name, settings_before_query.get(name));
    if (const String database = global_context->getCurrentDatabase(); database != client_context->getCurrentDatabase())
        client_context->setCurrentDatabase(database);
}


int ClientEmbedded::run(const NameToNameMap & envVars, const String & first_query)
try
{
    DB::setThreadName(ThreadName::LOCAL_SERVER_PTY);

    /**
    * To pass the environment variables through the SSH protocol you need to follow
    * the format: ssh -o SetEnv="key1=value1 key2=value2"
    * But the whole code is used to work with command line options, so we reconstruct them back.
    */
    Arguments arguments;
    arguments.reserve(envVars.size() * 2);
    for (const auto & [key, value] : envVars)
    {
        arguments.emplace_back("--" + key);
        arguments.emplace_back(value);
    }

    OptionsDescription options_description;
    addCommonOptions(options_description);
    addSettingsToProgramOptionsAndSubscribeToChanges(options_description);

    po::variables_map options;
    auto parser = po::command_line_parser(arguments)
                      .options(options_description.main_description.value())
                      .allow_unregistered();
    auto parsed = parser.run();
    po::store(parsed, options);
    po::notify(options);

    if (options.contains("version") || options.contains("V"))
    {
        showClientVersion();
        cleanup();
        return 0;
    }

    if (options.contains("help"))
    {
        printHelpMessage(options_description);
        cleanup();
        return 0;
    }

    addOptionsToTheClientConfiguration(options);

    /// Apply settings specified as command line arguments (read environment variables).
    /// Apply only the changed settings and check them against the constraints: replacing the whole
    /// `Settings` would drop what the session context got from the user's profiles and roles
    /// (e.g. `readonly`, resource limits, `additional_table_filters`).
    global_context = session->sessionContext();
    SettingsChanges cmd_settings_changes = cmd_settings->changes();
    global_context->checkSettingsConstraints(cmd_settings_changes, SettingSource::QUERY);
    global_context->applySettingsChanges(cmd_settings_changes);

    is_interactive = stdin_is_a_tty;
    /// If a query is passed via SSH - just append it to the list of queries to execute:
    /// ssh -i ~/.ssh/id_rsa default@localhost -p 9022 "SELECT 1"
    if (!first_query.empty())
        queries.push_back(first_query);

    delayed_interactive = is_interactive && !queries.empty();
    if (!is_interactive || delayed_interactive)
    {
        ignore_error = getClientConfiguration().getBool("ignore-error", false);
    }

    setupEchoAndHighlightSettings();

    load_suggestions = true;
    wait_for_suggestions_to_load = true;
    server_display_name = global_context->getConfigRef().getString("display_name", getFQDNOrHostName());
    prompt = "{display_name}";
    query_processing_stage = QueryProcessingStage::Enum::Complete;
    pager = getClientConfiguration().getString("pager", "");
    enable_highlight = ConfigHelper::getBool(getClientConfiguration(), "highlight", true);
    multiline = getClientConfiguration().has("multiline");
    print_stack_trace = getClientConfiguration().getBool("stacktrace", false);
    default_database = getClientConfiguration().getString("database", "");

    setDefaultFormatsAndCompressionFromConfiguration();

    initTTYBuffer(toProgressOption(getClientConfiguration().getString("progress", "default")),
        toProgressOption(getClientConfiguration().getString("progress-table", "default")));
    initKeystrokeInterceptor();

    /// A copy, so that the settings the client applies for a single query do not reach the session.
    initClientContext(Context::createCopy(global_context));
    /// Note, QueryScope will be initialized in the LocalConnection

    if (is_interactive)
    {
        clearTerminal();
        showClientVersion();
        error_stream << "\n" << flush;
    }

    connect();


    if (is_interactive && !delayed_interactive)
    {
        runInteractive();
    }
    else
    {
        runNonInteractive();

        if (delayed_interactive)
            runInteractive();
    }

    cleanup();
    return 0;
}
catch (const DB::Exception & e)
{
    cleanup();

    error_stream << getExceptionMessage(e, print_stack_trace, true) << "\n" << flush;
    auto code = DB::getCurrentExceptionCode();
    return static_cast<UInt8>(code) ? code : 1;
}
catch (const po::error & e)
{
    /// A wrong value of an option that is passed in the environment of the SSH session is a mistake of the user,
    /// and is reported as `clickhouse-client` does. It is a `std::logic_error`, so it must not reach
    /// `getCurrentExceptionMessage`, which takes it for a logical error of the server.
    cleanup();

    error_stream << "Bad arguments: " << e.what() << "\n" << flush;
    return ErrorCodes::BAD_ARGUMENTS;
}
catch (...)
{
    cleanup();

    error_stream << getCurrentExceptionMessage(false) << "\n" << flush;
    auto code = DB::getCurrentExceptionCode();
    return static_cast<UInt8>(code) ? code : 1;
}

}
