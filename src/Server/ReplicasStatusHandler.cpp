#include <Server/ReplicasStatusHandler.h>

#include <Common/FailPoint.h>
#include <Common/quoteString.h>
#include <Core/ServerSettings.h>
#include <Databases/IDatabase.h>
#include <IO/HTTPCommon.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTPHandlerFactory.h>
#include <Server/HTTPResponseHeaderWriter.h>
#include <Server/IServer.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageSimpleReplicatedMergeTree.h>
#include <Common/typeid_cast.h>

#include <Poco/Net/HTTPRequestHandlerFactory.h>
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 min_absolute_delay_to_close;
    extern const MergeTreeSettingsUInt64 min_relative_delay_to_close;
}

namespace ErrorCodes
{
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char replicas_status_replica_turns_readonly[];
}

ReplicasStatusHandler::ReplicasStatusHandler(IServer & server) : WithContext(server.context())
{
}

void ReplicasStatusHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & /*write_event*/)
{
    try
    {
        applyHTTPResponseHeaders(response, http_response_headers_override);

        HTMLForm params(getContext()->getSettingsRef(), request);

        const auto & config = getContext()->getConfigRef();

        const MergeTreeSettings & settings = getContext()->getReplicatedMergeTreeSettings();

        /// Even if lag is small, output detailed information about the lag.
        bool verbose = false;
        bool enable_verbose = config.getBool("enable_verbose_replicas_status", true);

        if (params.get("verbose", "") == "1" && enable_verbose)
            verbose = true;

        bool ok = true;
        WriteBufferFromOwnString message;

        auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false});

        /// Iterate through all the replicated tables.
        for (const auto & db : databases)
        {
            /// Check if database can contain replicated tables
            if (db.second->isExternal())
                continue;

            // Note that in case `async_load_databases = true` we do not want replica status handler to be hanging
            // and waiting (in getTablesIterator() call) for every table to be load, so we just skip not-yet-loaded tables.
            // If they have some lag it will be reflected as soon as they are load.
            for (auto iterator = db.second->getTablesIterator(getContext(), {}, true); iterator->isValid(); iterator->next())
            {
                auto table_replicated = castStorage<StorageReplicatedMergeTree>(iterator->table(), DeferredTable::Skip);
                auto table_simple_replicated = table_replicated
                    ? nullptr
                    : castStorage<StorageSimpleReplicatedMergeTree>(iterator->table(), DeferredTable::Skip);
                if (!table_replicated && !table_simple_replicated)
                    continue;

                time_t absolute_delay = 0;
                time_t relative_delay = 0;

                /// A replica of `SimpleReplicatedMergeTree` on read-only disks follows the common set of parts,
                /// so its delay is checked as well: only the lack of a session with Keeper makes it read-only here.
                bool is_readonly = table_replicated ? table_replicated->isTableReadOnly() : table_simple_replicated->isReadonly();
                if (!is_readonly)
                {
                    try
                    {
                        /// Stands for a replica shut down between the check above and the call below.
                        fiu_do_on(FailPoints::replicas_status_replica_turns_readonly,
                        {
                            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (failpoint)");
                        });
                        if (table_replicated)
                            table_replicated->getReplicaDelays(absolute_delay, relative_delay);
                        else
                            table_simple_replicated->getReplicaDelays(absolute_delay, relative_delay);
                    }
                    catch (const Exception & e)
                    {
                        /// The replica can turn read-only after the check above, e.g. on a concurrent `DROP TABLE`.
                        if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY && e.code() != ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY)
                            throw;
                        is_readonly = true;
                    }
                }

                if (!is_readonly)
                {
                    if ((settings[MergeTreeSetting::min_absolute_delay_to_close] && absolute_delay >= static_cast<time_t>(settings[MergeTreeSetting::min_absolute_delay_to_close]))
                        || (settings[MergeTreeSetting::min_relative_delay_to_close] && relative_delay >= static_cast<time_t>(settings[MergeTreeSetting::min_relative_delay_to_close])))
                        ok = false;

                    message << backQuoteIfNeed(db.first) << "." << backQuoteIfNeed(iterator->name())
                        << ":\tAbsolute delay: " << absolute_delay << ". Relative delay: " << relative_delay << ".\n";
                }
                else
                {
                    message << backQuoteIfNeed(db.first) << "." << backQuoteIfNeed(iterator->name())
                        << ":\tis readonly. \n";
                }
            }
        }

        setResponseDefaultHeaders(response);

        if (!ok)
        {
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE);
            if (enable_verbose)
                verbose = true;
        }

        if (verbose)
            *response.send() << message.str();
        else
        {
            const char * data = "Ok.\n";
            response.sendBuffer(data, strlen(data));
        }
    }
    catch (...)
    {
        tryLogCurrentException("ReplicasStatusHandler");

        try
        {
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR);

            if (!response.sent())
            {
                /// We have not sent anything yet and we don't even know if we need to compress response.
                *response.send() << getCurrentExceptionMessage(false) << '\n';
            }
        }
        catch (...)
        {
            LOG_ERROR((getLogger("ReplicasStatusHandler")), "Cannot send exception to client");
        }
    }
}

HTTPRequestHandlerFactoryPtr createReplicasStatusHandlerFactory(IServer & server,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    std::unordered_map<String, String> & common_headers)
{
    std::unordered_map<String, String> http_response_headers_override
        = parseHTTPResponseHeadersWithCommons(config, config_prefix, "text/plain; charset=UTF-8", common_headers);

    auto creator = [&server, http_response_headers_override]() -> std::unique_ptr<ReplicasStatusHandler>
    { return std::make_unique<ReplicasStatusHandler>(server, http_response_headers_override); };

    auto factory = std::make_shared<HandlingRuleHTTPHandlerFactory<ReplicasStatusHandler>>(std::move(creator));
    factory->addFiltersFromConfig(config, config_prefix);
    return factory;
}

}
