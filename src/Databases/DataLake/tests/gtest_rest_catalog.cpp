#include "config.h"

#if USE_AVRO

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/tests/gtest_global_context.h>
#include <Databases/DataLake/HTTPBasedCatalogUtils.h>
#include <Databases/DataLake/RestCatalog.h>
#include <IO/HTTPCommon.h>
#include <Interpreters/Context.h>

#include <Poco/AutoPtr.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Server/tests/TestHTTPServer.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/URI.h>

#include <algorithm>
#include <atomic>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

using namespace DataLake;

namespace ProfileEvents
{
    extern const Event OneLakeAccessTokenRequests;
    extern const Event OneLakeAccessTokenRequestFailures;
    extern const Event OneLakeAccessTokenExpirations;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}
}

namespace
{

constexpr int DEFAULT_TOKEN_EXPIRES_IN_SECONDS = 3600;

enum class CatalogShape
{
    TopLevelTable,
    NestedTableThenEmptySibling,
    Empty,
    /// Flat-namespace catalog (Databricks Delta Sharing style) that ignores the `parent` filter and
    /// echoes the same top-level namespace for every parent. A REST catalog would recurse on this
    /// forever (gold -> gold.gold -> ...); a flat-namespace catalog must list the top level only.
    ParentIgnoringEcho,
    /// Flat-namespace catalog (Apache Polaris federated to AWS Glue) that rejects `parent` with
    /// HTTP 400 instead of ignoring it, and holds a table in its only top-level namespace.
    ParentRejecting,
    /// Rejects the client credentials at the OAuth token endpoint.
    OAuthTokenRejected,
    /// The shapes below advertise two namespaces, `alive` (holding `table_a`) and `doomed`, and then
    /// fail one of the two calls that read `doomed`: modelling a namespace another client dropped
    /// after it was listed. The status varies so that only the not-found case may be tolerated.
    VanishedChildListing,
    VanishedChildListingUnauthorized,
    VanishedChildListingServerError,
    VanishedTableListing,
    VanishedTableListingUnauthorized,
    /// As `VanishedChildListing` / `VanishedTableListing`, but the 404 carries the `google.rpc.Status`
    /// error model of Google APIs (BigLake) rather than the Iceberg REST one.
    VanishedChildListingGoogleError,
    VanishedTableListingGoogleError,
    /// The two shapes below serve a non-empty FIRST page and then 404 the follow-up page, modelling
    /// a namespace dropped part-way through a paginated listing. A 404 names the namespace, so every
    /// page collected so far must be discarded: returning the pages already read would report a
    /// subset of a dropped namespace as if it were the whole of a live one.
    VanishedChildListingSecondPage,
    VanishedTableListingSecondPage,
    /// The root `/v1/namespaces` route itself 404s: a misconfigured endpoint, never a race. The
    /// second shape answers it with a namespace-not-found body, which the root call cannot honestly
    /// produce: it names no namespace.
    MissingRootRoute,
    MissingRootRouteNamespaceBody,
    /// The two shapes below 404 a listing of the still-live namespace `doomed` with a body that does
    /// NOT name a missing namespace, modelling an endpoint the catalog does not serve: the `parent`
    /// filter in the first, the per-namespace table listing in the second. Same status as a race,
    /// different cause.
    ChildListingEndpointNotFound,
    TableListingEndpointNotFound,
    /// A 404 whose `error.type` is another error, with the namespace-not-found type appearing in the
    /// human-readable `message` instead: only the typed field may decide.
    TableListingWrongErrorType,
    /// A 404 carrying a proxy's HTML error page instead of the catalog's error model, so the cause
    /// cannot be read at all.
    TableListingUnparseableBody,
    /// A 500 whose body still names a missing namespace. Only a 404 can mean the namespace is gone,
    /// so the status has to decide too: reading this one as a race would report a broken catalog as
    /// an empty namespace.
    TableListingServerErrorWithNamespaceBody,
    /// `/v1/config` advertises `snapshot-loading-mode` (case-insensitive): `REFS` in `defaults` (Databricks Unity Catalog
    /// advertises `refs` there), `all` in `overrides`, or an unknown value, `bogus`, in `overrides`.
    SnapshotLoadingModeRefsDefault,
    SnapshotLoadingModeAllOverride,
    SnapshotLoadingModeUnknownOverride,
    /// `/branch/v1/config` answers like Nessie for a branch URL: the root URL of the server in `overrides.uri` and the
    /// branch in `prefix`. Only the routes under that root are served.
    UriOverride,
};

bool advertisesDoomedNamespace(CatalogShape shape)
{
    return shape == CatalogShape::VanishedChildListing || shape == CatalogShape::VanishedChildListingUnauthorized
        || shape == CatalogShape::VanishedChildListingServerError || shape == CatalogShape::VanishedTableListing
        || shape == CatalogShape::VanishedTableListingUnauthorized
        || shape == CatalogShape::VanishedChildListingGoogleError || shape == CatalogShape::VanishedTableListingGoogleError
        || shape == CatalogShape::VanishedChildListingSecondPage || shape == CatalogShape::VanishedTableListingSecondPage
        || shape == CatalogShape::ChildListingEndpointNotFound || shape == CatalogShape::TableListingEndpointNotFound
        || shape == CatalogShape::TableListingWrongErrorType || shape == CatalogShape::TableListingUnparseableBody
        || shape == CatalogShape::TableListingServerErrorWithNamespaceBody;
}

/// Requests the fake catalog served, so a test can assert the tolerant branch was really reached
/// (a fixture that never 404s would otherwise pass vacuously).
struct RequestCounters
{
    std::atomic<size_t> doomed_child_listing{0};
    std::atomic<size_t> doomed_table_listing{0};
    std::atomic<size_t> root_listing{0};
    /// Load-table requests for `namespace.snapshots_table`, by their `snapshots` query parameter.
    std::atomic<size_t> load_table_refs{0};
    std::atomic<size_t> load_table_without_snapshots_param{0};
    /// Bodies of the commit requests for `namespace.commit_table`, in arrival order.
    std::mutex commit_bodies_mutex;
    std::vector<std::string> commit_bodies;
    std::optional<Int64> main_snapshot_id;
    /// `<method> <path>` of the requests a `UriOverride` catalog received after the config request.
    std::mutex uri_override_mutex;
    std::vector<std::string> uri_override_requests;
};

bool commitAssertsStaleMain(const std::string & body, Int64 main_snapshot_id)
{
    auto request = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>();
    auto requirements = request ? request->getArray("requirements") : nullptr;
    if (!requirements)
        return false;

    for (unsigned i = 0; i < requirements->size(); ++i)
    {
        auto requirement = requirements->getObject(i);
        if (!requirement || requirement->getValue<std::string>("type") != "assert-ref-snapshot-id")
            continue;
        if (requirement->getValue<std::string>("ref") != "main")
            continue;
        if (!requirement->has("snapshot-id") || requirement->isNull("snapshot-id"))
            return true;
        return requirement->getValue<Int64>("snapshot-id") != main_snapshot_id;
    }
    return false;
}

void writeJSON(DB::HTTPServerResponse & response, const std::string & body, Poco::Net::HTTPResponse::HTTPStatus status = Poco::Net::HTTPResponse::HTTP_OK)
{
    response.setStatus(status);
    response.setContentType("application/json");
    response.setContentLength(body.size());
    DB::sendResponse(response, body);
}

void writeError(
    DB::HTTPServerResponse & response,
    Poco::Net::HTTPResponse::HTTPStatus status,
    const std::string & body,
    const std::string & content_type = "application/json")
{
    response.setStatus(status);
    response.setContentType(content_type);
    response.setContentLength(body.size());
    DB::sendResponse(response, body);
}

std::string getRawPath(const std::string & uri)
{
    const auto query_pos = uri.find('?');
    if (query_pos == std::string::npos)
        return uri;
    return uri.substr(0, query_pos);
}

constexpr auto NO_SUCH_NAMESPACE_BODY
    = R"({"error":{"message":"Namespace doomed not found.","type":"NoSuchNamespaceException","code":404}})";
constexpr auto GOOGLE_NOT_FOUND_BODY
    = R"({"error":{"code":404,"message":"Requested entity was not found.","status":"NOT_FOUND"}})";
constexpr auto ENDPOINT_NOT_FOUND_BODY = R"({"error_code":"ENDPOINT_NOT_FOUND"})";
constexpr auto WRONG_TYPE_BODY
    = R"({"error":{"message":"NoSuchNamespaceException","type":"EndpointNotFound","code":404}})";
constexpr auto PROXY_HTML_BODY = "<html><head><title>404 Not Found</title></head><body>nginx</body></html>";
constexpr auto NOT_AUTHORIZED_BODY = R"({"error":{"message":"The access token has expired","type":"NotAuthorizedException","code":401}})";
constexpr auto SERVER_ERROR_BODY = R"({"error":{"message":"Internal error","type":"ServerError","code":500}})";

class RestCatalogRequestHandler final : public DB::HTTPRequestHandler
{
public:
    RestCatalogRequestHandler(
        CatalogShape shape_, int token_expires_in_seconds_, std::atomic<size_t> & token_requests_, RequestCounters * counters_)
        : shape(shape_)
        , token_expires_in_seconds(token_expires_in_seconds_)
        , token_requests(token_requests_)
        , counters(counters_)
    {
    }

    void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        Poco::URI uri(request.getURI());
        const auto path = getRawPath(request.getURI());
        const auto params = uri.getQueryParameters();

        if (shape == CatalogShape::UriOverride)
        {
            const std::string request_body = DB::readRequestBody(request);
            if (path == "/branch/v1/config")
            {
                writeJSON(
                    response,
                    fmt::format(
                        R"({{"defaults":{{"prefix":"branch_prefix"}},"overrides":{{"uri":"http://{}/"}}}})",
                        request.serverAddress().toString()));
                return;
            }
            if (counters)
            {
                std::lock_guard lock(counters->uri_override_mutex);
                counters->uri_override_requests.push_back(request.getMethod() + " " + path);
            }
            if (path == "/v1/branch_prefix/namespaces/existing" && request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET)
                writeJSON(response, R"({"namespace":["existing"],"properties":{}})");
            else if (path == "/v1/branch_prefix/namespaces/namespace/tables/commit_table" && request_body.contains("remove-snapshots"))
                writeJSON(response, R"({"metadata":{"table-uuid":"33333333-4444-5555-6666-777777777777","location":"s3://bucket/commit_table"}})");
            else
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, R"({"error":{"message":"Not found","type":"NotFoundException","code":404}})");
            return;
        }

        /// Entra ID style token endpoint for the OneLake refresh-token flow.
        if (path == "/token")
        {
            const std::string request_body = DB::readRequestBody(request);
            ++token_requests;
            if (request_body.contains("refresh_token=expired-refresh"))
            {
                writeJSON(
                    response,
                    R"({"error":"invalid_grant","error_description":"AADSTS700082: The refresh token has expired due to inactivity."})",
                    Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
                return;
            }
            writeJSON(
                response,
                fmt::format(
                    R"({{"token_type":"Bearer","expires_in":{},"access_token":"mock-access-token-{}","refresh_token":"rotated-refresh-token"}})",
                    token_expires_in_seconds, token_requests.load()));
            return;
        }

        if (path == "/v1/config")
        {
            if (shape == CatalogShape::SnapshotLoadingModeRefsDefault)
                writeJSON(response, R"({"defaults":{"snapshot-loading-mode":"REFS"},"overrides":{}})");
            else if (shape == CatalogShape::SnapshotLoadingModeAllOverride)
                writeJSON(response, R"({"defaults":{},"overrides":{"snapshot-loading-mode":"all"}})");
            else if (shape == CatalogShape::SnapshotLoadingModeUnknownOverride)
                writeJSON(response, R"({"defaults":{},"overrides":{"snapshot-loading-mode":"bogus"}})");
            else
                writeJSON(response, R"({"defaults":{},"overrides":{}})");
            return;
        }

        if (path == "/v1/oauth/tokens")
        {
            const std::string request_body = DB::readRequestBody(request);
            ++token_requests;
            if (shape == CatalogShape::OAuthTokenRejected)
            {
                writeError(
                    response,
                    Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED,
                    R"({"error":"invalid_client","error_description":"Client secret does not match"})");
                return;
            }
            /// Horizon secret-only credentials omit client_id; standard REST includes it.
            if (request_body.contains("client_secret=") && !request_body.contains("client_id="))
            {
                writeJSON(response, R"({"token_type":"Bearer","expires_in":3600,"access_token":"mock-horizon-secret-only-token"})");
                return;
            }
            writeJSON(response, R"({"token_type":"Bearer","expires_in":3600,"access_token":"mock-access-token"})");
            return;
        }

        if (path == "/v1/namespaces")
        {
            const auto parent = getParent(params);
            if (parent.empty())
            {
                if (counters)
                    ++counters->root_listing;
                if (shape == CatalogShape::MissingRootRoute || shape == CatalogShape::MissingRootRouteNamespaceBody)
                {
                    /// A wrong catalog prefix 404s the root listing, which carries no `parent`.
                    writeError(
                        response,
                        Poco::Net::HTTPResponse::HTTP_NOT_FOUND,
                        shape == CatalogShape::MissingRootRoute ? ENDPOINT_NOT_FOUND_BODY : NO_SUCH_NAMESPACE_BODY);
                    return;
                }
                if (shape == CatalogShape::NestedTableThenEmptySibling)
                    writeJSON(response, R"({"namespaces":[["parent"],["empty_later"]]})");
                else if (shape == CatalogShape::ParentIgnoringEcho)
                    writeJSON(response, R"({"namespaces":[["gold"]]})");
                else if (advertisesDoomedNamespace(shape))
                    writeJSON(response, R"({"namespaces":[["alive"],["doomed"]]})");
                else
                    writeJSON(response, R"({"namespaces":[["namespace"]]})");
                return;
            }

            if (parent == "doomed" && advertisesDoomedNamespace(shape))
            {
                /// Both pages count, so an arm can require >= 2 and thereby prove the follow-up
                /// request really was issued and really did 404.
                if (counters)
                    ++counters->doomed_child_listing;
                if (shape == CatalogShape::VanishedChildListing)
                    writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, NO_SUCH_NAMESPACE_BODY);
                else if (shape == CatalogShape::VanishedChildListingGoogleError)
                    writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, GOOGLE_NOT_FOUND_BODY);
                else if (shape == CatalogShape::ChildListingEndpointNotFound)
                    writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, ENDPOINT_NOT_FOUND_BODY);
                else if (shape == CatalogShape::VanishedChildListingUnauthorized)
                    writeError(response, Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED, NOT_AUTHORIZED_BODY);
                else if (shape == CatalogShape::VanishedChildListingServerError)
                    writeError(response, Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR, SERVER_ERROR_BODY);
                else if (shape == CatalogShape::VanishedChildListingSecondPage)
                {
                    if (getPageToken(params).empty())
                        writeJSON(response, R"({"namespaces":[["doomed","ghost"]],"next-page-token":"p2"})");
                    else
                        writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, NO_SUCH_NAMESPACE_BODY);
                }
                else
                    writeJSON(response, R"({"namespaces":[]})");
                return;
            }

            if (shape == CatalogShape::NestedTableThenEmptySibling && parent == "parent")
                writeJSON(response, R"({"namespaces":[["parent","leaf_with_table"]]})");
            else if (shape == CatalogShape::ParentIgnoringEcho)
                /// Ignores `parent` and echoes the top-level namespace back for any parent.
                writeJSON(response, R"({"namespaces":[["gold"]]})");
            else if (shape == CatalogShape::ParentRejecting)
                writeError(
                    response,
                    Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
                    R"({"error":{"message":"Malformed request: Glue dataCatalog does not support multipart namespace.",)"
                    R"("type":"BadRequestException","code":400}})");
            else
                writeJSON(response, R"({"namespaces":[]})");
            return;
        }

        if (path == "/v1/namespaces/alive/tables")
        {
            /// An endpoint the catalog does not serve is missing for every namespace, not just one.
            if (shape == CatalogShape::TableListingEndpointNotFound)
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, ENDPOINT_NOT_FOUND_BODY);
            else
                writeJSON(response, R"({"identifiers":[{"name":"table_a"}]})");
            return;
        }

        if (path == "/v1/namespaces/doomed/tables")
        {
            /// `getRawPath` drops the query, so the follow-up page arrives on this same route and is
            /// counted too: an arm requiring >= 2 proves the second request happened.
            if (counters)
                ++counters->doomed_table_listing;
            if (shape == CatalogShape::VanishedTableListing)
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, NO_SUCH_NAMESPACE_BODY);
            else if (shape == CatalogShape::VanishedTableListingGoogleError)
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, GOOGLE_NOT_FOUND_BODY);
            else if (shape == CatalogShape::TableListingEndpointNotFound)
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, ENDPOINT_NOT_FOUND_BODY);
            else if (shape == CatalogShape::TableListingWrongErrorType)
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, WRONG_TYPE_BODY);
            else if (shape == CatalogShape::TableListingUnparseableBody)
                writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, PROXY_HTML_BODY, "text/html");
            else if (shape == CatalogShape::TableListingServerErrorWithNamespaceBody)
                writeError(response, Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR, NO_SUCH_NAMESPACE_BODY);
            else if (shape == CatalogShape::VanishedTableListingUnauthorized)
                writeError(response, Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED, NOT_AUTHORIZED_BODY);
            else if (shape == CatalogShape::VanishedTableListingSecondPage)
            {
                if (getPageToken(params).empty())
                    writeJSON(response, R"({"identifiers":[{"name":"ghost_table"}],"next-page-token":"p2"})");
                else
                    writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, NO_SUCH_NAMESPACE_BODY);
            }
            else
                writeJSON(response, R"({"identifiers":[]})");
            return;
        }

        /// A surviving first-page child of `doomed` is only ever requested when the child listing
        /// wrongly keeps it, so serving a table here gives that failure a name to assert on. An
        /// empty list would instead let the wrong behaviour produce the expected table set.
        if (path == "/v1/namespaces/doomed%1Fghost/tables")
        {
            writeJSON(response, R"({"identifiers":[{"name":"ghost_table"}]})");
            return;
        }

        if (path == "/v1/namespaces/doomed/tables/t")
        {
            /// A user who NAMES a table in the vanished namespace must still be told it is absent.
            writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, NO_SUCH_NAMESPACE_BODY);
            return;
        }

        if (path == "/v1/namespaces/namespace/tables")
        {
            if (shape == CatalogShape::TopLevelTable || shape == CatalogShape::ParentRejecting)
                writeJSON(response, R"({"identifiers":[{"name":"table_a"}]})");
            else
                writeJSON(response, R"({"identifiers":[]})");
            return;
        }

        if (path == "/v1/namespaces/parent/tables"
            || path == "/v1/namespaces/empty_later/tables"
            || path == "/v1/namespaces/gold/tables")
        {
            writeJSON(response, R"({"identifiers":[]})");
            return;
        }

        if (path == "/v1/namespaces/parent%1Fleaf_with_table/tables")
        {
            writeJSON(response, R"({"identifiers":[{"name":"table_a"}]})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/table_a")
        {
            writeJSON(
                response,
                R"({"metadata-location":"s3://bucket/table_a/metadata/v1.metadata.json",)"
                R"("metadata":{"table-uuid":"11111111-2222-3333-4444-555555555555","location":"s3://bucket/table_a"}})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/snapshots_table")
        {
            if (counters)
            {
                const auto snapshots_param
                    = std::find_if(params.begin(), params.end(), [](const auto & param) { return param.first == "snapshots"; });
                if (snapshots_param == params.end())
                    ++counters->load_table_without_snapshots_param;
                else if (snapshots_param->second == "refs")
                    ++counters->load_table_refs;
            }
            writeJSON(
                response,
                R"({"metadata-location":"s3://bucket/snapshots_table/metadata/v1.metadata.json",)"
                R"("metadata":{"table-uuid":"22222222-3333-4444-5555-666666666666","location":"s3://bucket/snapshots_table"}})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/commit_table" && request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST)
        {
            std::string request_body = DB::readRequestBody(request);
            if (counters)
            {
                std::lock_guard lock(counters->commit_bodies_mutex);
                counters->commit_bodies.push_back(request_body);
            }
            if (counters && counters->main_snapshot_id && commitAssertsStaleMain(request_body, *counters->main_snapshot_id))
            {
                writeError(
                    response,
                    Poco::Net::HTTPResponse::HTTP_CONFLICT,
                    R"({"error":{"message":"Requirement failed: branch main has changed","type":"CommitFailedException","code":409}})");
                return;
            }
            writeJSON(response, R"({"metadata":{}})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/valid_schema_table")
        {
            writeJSON(
                response,
                R"({"metadata-location":"s3://bucket/valid_schema_table/metadata/v1.metadata.json",)"
                R"("metadata":{"format-version":2,"table-uuid":"11111111-2222-3333-4444-555555555556","location":"s3://bucket/valid_schema_table",)"
                R"("current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"identifier-field-ids":[1],)"
                R"("fields":[{"id":1,"name":"a","required":true,"type":"long"}]}]}})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/invalid_schema_table")
        {
            writeJSON(
                response,
                R"({"metadata-location":"s3://bucket/invalid_schema_table/metadata/v1.metadata.json",)"
                R"("metadata":{"format-version":2,"table-uuid":"11111111-2222-3333-4444-555555555557","location":"s3://bucket/invalid_schema_table",)"
                R"("current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"identifier-field-ids":[9],)"
                R"("fields":[{"id":1,"name":"a","required":true,"type":"long"}]}]}})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/missing_table")
        {
            writeError(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, R"({"error":{"message":"Table does not exist","type":"NoSuchTableException","code":404}})");
            return;
        }

        if (path == "/v1/namespaces/namespace/tables/unauthorized_table")
        {
            writeError(response, Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED, R"({"error":{"message":"The access token has expired","type":"NotAuthorizedException","code":401}})");
            return;
        }

        /// Fabric-style response once the bearer token has expired.
        if (path == "/v1/namespaces/namespace/tables/expired_token_table")
        {
            writeJSON(
                response,
                R"({"error":{"code":"Unauthorized","message":"Lifetime validation failed, the token is expired."}})",
                Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED);
            return;
        }

        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected request to fake Iceberg REST catalog: {}", request.getURI());
    }

private:
    static std::string getParent(const Poco::URI::QueryParameters & params)
    {
        for (const auto & [key, value] : params)
        {
            if (key == "parent")
                return value;
        }
        return {};
    }

    /// Empty when absent, i.e. when the request is for the first page.
    static std::string getPageToken(const Poco::URI::QueryParameters & params)
    {
        for (const auto & [key, value] : params)
        {
            if (key == "pageToken")
                return value;
        }
        return {};
    }

    CatalogShape shape;
    int token_expires_in_seconds;
    std::atomic<size_t> & token_requests;
    RequestCounters * counters;
};

class RestCatalogRequestHandlerFactory final : public DB::HTTPRequestHandlerFactory
{
public:
    RestCatalogRequestHandlerFactory(
        CatalogShape shape_, int token_expires_in_seconds_, std::atomic<size_t> & token_requests_, RequestCounters * counters_)
        : shape(shape_)
        , token_expires_in_seconds(token_expires_in_seconds_)
        , token_requests(token_requests_)
        , counters(counters_)
    {
    }

    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<RestCatalogRequestHandler>(shape, token_expires_in_seconds, token_requests, counters);
    }

private:
    CatalogShape shape;
    int token_expires_in_seconds;
    std::atomic<size_t> & token_requests;
    RequestCounters * counters;
};

class RestCatalogTestServer
{
public:
    explicit RestCatalogTestServer(
        CatalogShape shape, int token_expires_in_seconds = DEFAULT_TOKEN_EXPIRES_IN_SECONDS, RequestCounters * counters = nullptr)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(Poco::Net::SocketAddress("127.0.0.1", 0)))
        , handler_factory(std::make_shared<RestCatalogRequestHandlerFactory>(shape, token_expires_in_seconds, token_requests, counters))
        , server_params(new Poco::Net::HTTPServerParams())
    {
        server_params->setKeepAlive(false);
        server = std::make_unique<DB::TestHTTPServer>(handler_factory, *server_socket, server_params);
        server->start();
    }

    ~RestCatalogTestServer()
    {
        server->stop();
    }

    std::string getUrl() const
    {
        return "http://" + server_socket->address().toString();
    }

    size_t tokenRequests() const
    {
        return token_requests.load();
    }

private:
    std::atomic<size_t> token_requests{0};
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::shared_ptr<RestCatalogRequestHandlerFactory> handler_factory;
    Poco::AutoPtr<Poco::Net::HTTPServerParams> server_params;
    std::unique_ptr<DB::TestHTTPServer> server;
};

void expectThrowsCode(std::function<void()> fn, int expected_code)
{
    try
    {
        fn();
        FAIL() << "expected DB::Exception with code " << expected_code;
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), expected_code);
    }
}

std::shared_ptr<RestCatalog> makeRestCatalog(
    const RestCatalogTestServer & server,
    const DB::ContextMutablePtr & context,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode = DB::DatabaseDataLakeSnapshotLoadingMode::AUTO)
{
    /// Collapse the retry backoff: the arms that exercise a retriable status would otherwise sleep
    /// through the default ladder, which is about 33 seconds. The attempt count is left alone so
    /// that the retry path itself is still exercised.
    context->setSetting("http_retry_initial_backoff_ms", 1u);
    context->setSetting("http_retry_max_backoff_ms", 2u);

    return std::make_shared<RestCatalog>(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        snapshot_loading_mode);
}

/// Whether the one load-table request of a catalog with `snapshot_loading_mode` on a server of `shape` asked for `snapshots=refs`.
bool loadTableRequestsReferencedSnapshots(CatalogShape shape, DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode)
{
    RequestCounters counters;
    RestCatalogTestServer server(shape, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context, snapshot_loading_mode);

    auto metadata = TableMetadata().withLocation();
    EXPECT_TRUE(catalog->tryGetTableMetadata("namespace", "snapshots_table", metadata));
    EXPECT_EQ(counters.load_table_refs.load() + counters.load_table_without_snapshots_param.load(), 1u);
    return counters.load_table_refs.load() == 1;
}

DB::Names sortedTableNames(const CatalogTables & tables)
{
    DB::Names names;
    names.reserve(tables.size());
    for (const auto & table : tables)
        names.push_back(table.name);
    std::sort(names.begin(), names.end());
    return names;
}

bool restCatalogEmpty(CatalogShape shape, bool flat_namespaces = false)
{
    RestCatalogTestServer server(shape);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        flat_namespaces,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    return catalog.empty();
}

DataLake::ICatalog::Namespaces restCatalogNamespaces(CatalogShape shape, bool flat_namespaces)
{
    RestCatalogTestServer server(shape);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        flat_namespaces,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    return catalog.getNamespaces();
}

bool deltaSharingCatalogEmpty(CatalogShape shape)
{
    RestCatalogTestServer server(shape);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    DeltaSharingCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    return catalog.empty();
}

}

TEST(RestCatalog, EmptyReturnsFalseForTopLevelTable)
{
    EXPECT_FALSE(restCatalogEmpty(CatalogShape::TopLevelTable));
}

TEST(RestCatalog, DeltaSharingTerminatesWhenParentFilterIgnored)
{
    /// Databricks Delta Sharing has flat namespaces and echoes the same namespace for any parent. As
    /// a `DeltaSharingCatalog` it must list the top level only and terminate (a plain REST catalog
    /// would recurse gold -> gold.gold -> ... forever). With no tables under the echoed namespace the
    /// catalog is reported empty.
    EXPECT_TRUE(deltaSharingCatalogEmpty(CatalogShape::ParentIgnoringEcho));
}

TEST(RestCatalog, EmptyKeepsFoundTableStateSticky)
{
    EXPECT_FALSE(restCatalogEmpty(CatalogShape::NestedTableThenEmptySibling));
}

TEST(RestCatalog, EmptyReturnsTrueWhenNoTablesExist)
{
    EXPECT_TRUE(restCatalogEmpty(CatalogShape::Empty));
}

TEST(RestCatalog, RejectedClientCredentialsReportTheOAuthError)
{
    RestCatalogTestServer server(CatalogShape::OAuthTokenRejected);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    try
    {
        RestCatalog catalog(
            "warehouse",
            server.getUrl(),
            /* catalog_credential */"client-1:wrong-secret",
            /* auth_scope */"PRINCIPAL_ROLE:ALL",
            /* auth_header */"",
            /* oauth_server_uri */"",
            /* oauth_server_use_request_body */true,
            /* flat_namespaces */false,
            context,
            DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);
        FAIL() << "expected the rejected client credentials to fail the catalog construction";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
        EXPECT_TRUE(e.message().contains("invalid_client")) << e.message();
        EXPECT_TRUE(e.message().contains("Client secret does not match")) << e.message();
        EXPECT_TRUE(e.message().contains("status 401")) << e.message();
        EXPECT_FALSE(e.message().contains("wrong-secret")) << e.message();
    }
}

TEST(RestCatalog, ParentFilterRejectionReportsFlatNamespacesSetting)
{
    try
    {
        restCatalogNamespaces(CatalogShape::ParentRejecting, /* flat_namespaces */false);
        FAIL() << "expected the rejected `parent` filter to fail the namespace listing";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
        EXPECT_TRUE(e.message().contains("flat_namespaces")) << e.message();
        EXPECT_TRUE(e.message().contains("HTTP status: 400")) << e.message();
    }
}

TEST(RestCatalog, FlatNamespacesSettingSkipsSubNamespaceListing)
{
    EXPECT_FALSE(restCatalogEmpty(CatalogShape::ParentRejecting, /* flat_namespaces */true));
    EXPECT_EQ(restCatalogNamespaces(CatalogShape::ParentRejecting, /* flat_namespaces */true), ICatalog::Namespaces{"namespace"});
}

TEST(RestCatalog, FlatNamespacesSettingIgnoresEchoedParent)
{
    EXPECT_EQ(restCatalogNamespaces(CatalogShape::ParentIgnoringEcho, /* flat_namespaces */true), ICatalog::Namespaces{"gold"});
}

TEST(RestCatalog, OneLakeFlatNamespacesSettingSkipsSubNamespaceListing)
{
    RestCatalogTestServer server(CatalogShape::ParentRejecting);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    OneLakeCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* onelake_tenant_id */"tenant-1",
        /* onelake_client_id */"",
        /* onelake_client_secret */"",
        /* bearer_token */"token-1",
        /* refresh_token */"",
        /* auth_scope */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */true,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    EXPECT_FALSE(catalog.empty());
    EXPECT_EQ(catalog.getNamespaces(), ICatalog::Namespaces{"namespace"});
}

TEST(RestCatalog, TryGetTableMetadataDistinguishesMissingTableFromOtherErrors)
{
    RestCatalogTestServer server(CatalogShape::TopLevelTable);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    auto existing = TableMetadata().withLocation();
    EXPECT_TRUE(catalog.tryGetTableMetadata("namespace", "table_a", existing));
    EXPECT_EQ(existing.getLocation(), "s3://bucket/table_a");
    EXPECT_TRUE(catalog.existsTable("namespace", "table_a"));

    TableMetadata missing;
    EXPECT_FALSE(catalog.tryGetTableMetadata("namespace", "missing_table", missing));
    EXPECT_FALSE(catalog.existsTable("namespace", "missing_table"));

    TableMetadata unauthorized;
    EXPECT_THROW(catalog.tryGetTableMetadata("namespace", "unauthorized_table", unauthorized), DB::HTTPException);
    EXPECT_THROW(catalog.existsTable("namespace", "unauthorized_table"), DB::HTTPException);
}

TEST(RestCatalog, TryGetTableMetadataAuthErrorPropagates)
{
    /// An expired or revoked token must not read as "table does not exist" (which surfaces
    /// as `UNKNOWN_TABLE` on SELECT and `EXISTS TABLE` returning 0): the HTTP 401 from the
    /// catalog propagates to the user instead.
    RestCatalogTestServer server(CatalogShape::TopLevelTable);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    OneLakeCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* onelake_tenant_id */"tenant-1",
        /* onelake_client_id */"",
        /* onelake_client_secret */"",
        /* bearer_token */"expired-token",
        /* refresh_token */"",
        /* auth_scope */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    TableMetadata metadata;
    try
    {
        catalog.tryGetTableMetadata("namespace", "expired_token_table", metadata);
        FAIL() << "expected the HTTP 401 from the catalog to propagate";
    }
    catch (const DB::HTTPException & e)
    {
        EXPECT_EQ(e.getHTTPStatus(), Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED);
        EXPECT_NE(e.displayText().find("the token is expired"), std::string::npos);
    }

    EXPECT_THROW(catalog.existsTable("namespace", "expired_token_table"), DB::HTTPException);
}

TEST(RestCatalog, LoadTableSendsNoSnapshotsParameterByDefault)
{
    RequestCounters counters;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    auto metadata = TableMetadata().withLocation();
    EXPECT_TRUE(catalog->tryGetTableMetadata("namespace", "snapshots_table", metadata));
    EXPECT_EQ(metadata.getLocation(), "s3://bucket/snapshots_table");
    EXPECT_EQ(counters.load_table_without_snapshots_param.load(), 1u);
    EXPECT_EQ(counters.load_table_refs.load(), 0u);
}

TEST(RestCatalog, LoadTableRequestsReferencedSnapshotsWhenConfigured)
{
    RequestCounters counters;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context, DB::DatabaseDataLakeSnapshotLoadingMode::REFS);

    auto metadata = TableMetadata().withLocation().withDataLakeSpecificProperties();
    EXPECT_TRUE(catalog->tryGetTableMetadata("namespace", "snapshots_table", metadata));
    EXPECT_EQ(metadata.getLocation(), "s3://bucket/snapshots_table");
    const auto properties = metadata.getDataLakeSpecificProperties();
    ASSERT_TRUE(properties.has_value());
    EXPECT_EQ(properties->iceberg_metadata_file_location, "s3://bucket/snapshots_table/metadata/v1.metadata.json");
    EXPECT_EQ(counters.load_table_refs.load(), 1u);

    /// The vended-credentials refresh loads the table too. The response has no `config`, so it yields no credentials.
    auto refresh_credentials = catalog->getCredentialsConfigurationCallback(DB::StorageID("db", "namespace.snapshots_table"), metadata);
    ASSERT_TRUE(refresh_credentials.has_value());
    EXPECT_EQ((*refresh_credentials)(), nullptr);
    EXPECT_EQ(counters.load_table_refs.load(), 2u);
    EXPECT_EQ(counters.load_table_without_snapshots_param.load(), 0u);
}

TEST(RestCatalog, LoadTableFollowsSnapshotLoadingModeOfCatalogConfig)
{
    /// The catalog's `overrides` win over the setting, which wins over the catalog's `defaults`.
    EXPECT_TRUE(loadTableRequestsReferencedSnapshots(
        CatalogShape::SnapshotLoadingModeRefsDefault, DB::DatabaseDataLakeSnapshotLoadingMode::AUTO));
    EXPECT_FALSE(loadTableRequestsReferencedSnapshots(
        CatalogShape::SnapshotLoadingModeRefsDefault, DB::DatabaseDataLakeSnapshotLoadingMode::ALL));
    EXPECT_FALSE(loadTableRequestsReferencedSnapshots(
        CatalogShape::SnapshotLoadingModeAllOverride, DB::DatabaseDataLakeSnapshotLoadingMode::REFS));
    /// An unknown value is treated as `all`.
    EXPECT_FALSE(loadTableRequestsReferencedSnapshots(
        CatalogShape::SnapshotLoadingModeUnknownOverride, DB::DatabaseDataLakeSnapshotLoadingMode::REFS));
}

TEST(RestCatalog, CommitAssertsMainSnapshotOrItsAbsence)
{
    RequestCounters counters;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    /// Commits `snapshot` and returns the only requirement of the request the catalog received.
    auto commit_requirement = [&](const std::string & snapshot) -> Poco::JSON::Object::Ptr
    {
        EXPECT_TRUE(catalog->updateMetadata(
            "namespace", "commit_table", /* new_metadata_path */ "", /* base_catalog_metadata_location */ "",
            Poco::JSON::Parser().parse(snapshot).extract<Poco::JSON::Object::Ptr>(), /* new_metadata */ nullptr));

        std::string body;
        {
            std::lock_guard lock(counters.commit_bodies_mutex);
            if (counters.commit_bodies.empty())
            {
                ADD_FAILURE() << "the commit did not reach the catalog";
                return nullptr;
            }
            body = counters.commit_bodies.back();
        }

        auto requirements = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>()->getArray("requirements");
        if (!requirements || requirements->size() != 1)
        {
            ADD_FAILURE() << "expected exactly one requirement: " << body;
            return nullptr;
        }
        auto requirement = requirements->getObject(0);
        EXPECT_EQ(requirement->getValue<std::string>("type"), "assert-ref-snapshot-id") << body;
        EXPECT_EQ(requirement->getValue<std::string>("ref"), "main") << body;
        return requirement;
    };

    /// A root snapshot, written with `parent-snapshot-id: -1` or without the field, asserts that `main` does not exist yet.
    for (const auto * root_snapshot : {R"({"snapshot-id": 2, "parent-snapshot-id": -1})", R"({"snapshot-id": 3})"})
    {
        auto requirement = commit_requirement(root_snapshot);
        ASSERT_TRUE(requirement) << root_snapshot;
        EXPECT_TRUE(requirement->has("snapshot-id")) << root_snapshot;
        EXPECT_TRUE(requirement->isNull("snapshot-id")) << root_snapshot;
    }

    auto requirement = commit_requirement(R"({"snapshot-id": 5, "parent-snapshot-id": 4})");
    ASSERT_TRUE(requirement);
    ASSERT_TRUE(requirement->has("snapshot-id"));
    EXPECT_EQ(requirement->getValue<Int64>("snapshot-id"), 4);

    std::lock_guard lock(counters.commit_bodies_mutex);
    EXPECT_EQ(counters.commit_bodies.size(), 3u);
}

TEST(RestCatalog, SetSnapshotRefAssertsTheRefIsAbsent)
{
    RequestCounters counters;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    auto base_metadata = Poco::JSON::Parser()
        .parse(R"({"table-uuid":"11111111-2222-3333-4444-555555555555"})")
        .extract<Poco::JSON::Object::Ptr>();
    EXPECT_THROW(
        (void)catalog->setSnapshotRef("namespace", "unauthorized_table", base_metadata, "probe", "branch", 42, std::nullopt),
        DB::HTTPException);
    ASSERT_TRUE(catalog->setSnapshotRef("namespace", "commit_table", base_metadata, "probe", "branch", 42, std::nullopt));

    std::string body;
    {
        std::lock_guard lock(counters.commit_bodies_mutex);
        ASSERT_EQ(counters.commit_bodies.size(), 1u);
        body = counters.commit_bodies.back();
    }

    auto request = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>();
    auto requirements = request->getArray("requirements");
    ASSERT_TRUE(requirements);
    Poco::JSON::Object::Ptr ref_requirement;
    size_t ref_requirements = 0;
    for (unsigned i = 0; i < requirements->size(); ++i)
    {
        auto requirement = requirements->getObject(i);
        if (!requirement || requirement->getValue<std::string>("type") != "assert-ref-snapshot-id")
            continue;
        ++ref_requirements;
        ref_requirement = requirement;
    }
    EXPECT_EQ(ref_requirements, 1u) << body;
    ASSERT_TRUE(ref_requirement) << body;
    EXPECT_EQ(ref_requirement->getValue<std::string>("ref"), "probe") << body;
    EXPECT_TRUE(ref_requirement->has("snapshot-id")) << body;
    EXPECT_TRUE(ref_requirement->isNull("snapshot-id")) << body;

    auto updates = request->getArray("updates");
    ASSERT_TRUE(updates);
    ASSERT_EQ(updates->size(), 1u);
    auto update = updates->getObject(0);
    EXPECT_EQ(update->getValue<std::string>("action"), "set-snapshot-ref");
    EXPECT_EQ(update->getValue<std::string>("ref-name"), "probe");
    EXPECT_EQ(update->getValue<Int64>("snapshot-id"), 42);
}

TEST(RestCatalog, SetSnapshotRefRetriesWhenCurrentSnapshotMoved)
{
    RequestCounters counters;
    counters.main_snapshot_id = 11;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    auto base_metadata = Poco::JSON::Parser()
        .parse(
            R"({"table-uuid":"11111111-2222-3333-4444-555555555555","current-snapshot-id":10,)"
            R"("refs":{"main":{"snapshot-id":10,"type":"branch"}}})")
        .extract<Poco::JSON::Object::Ptr>();

    EXPECT_TRUE(catalog->setSnapshotRef(
        "namespace", "commit_table", base_metadata, "probe", "branch", /* snapshot_id */ 10, /* expected_main_snapshot_id */ 10).isNull());

    ASSERT_FALSE(catalog->setSnapshotRef(
        "namespace", "commit_table", base_metadata, "probe", "branch", /* snapshot_id */ 11, /* expected_main_snapshot_id */ 11).isNull());

    ASSERT_FALSE(catalog->setSnapshotRef(
        "namespace", "commit_table", base_metadata, "pinned", "tag", /* snapshot_id */ 10, /* expected_main_snapshot_id */ std::nullopt).isNull());

    std::vector<std::string> bodies;
    {
        std::lock_guard lock(counters.commit_bodies_mutex);
        ASSERT_EQ(counters.commit_bodies.size(), 3u);
        bodies = counters.commit_bodies;
    }

    auto requirement_for_ref = [](const std::string & body, const std::string & ref) -> Poco::JSON::Object::Ptr
    {
        auto request = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>();
        auto requirements = request->getArray("requirements");
        Poco::JSON::Object::Ptr found;
        for (unsigned i = 0; i < requirements->size(); ++i)
        {
            auto requirement = requirements->getObject(i);
            if (!requirement || requirement->getValue<std::string>("type") != "assert-ref-snapshot-id")
                continue;
            if (requirement->getValue<std::string>("ref") != ref)
                continue;
            found = requirement;
        }
        return found;
    };

    auto update_snapshot_id = [](const std::string & body) -> Int64
    {
        auto request = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>();
        auto updates = request->getArray("updates");
        return updates->getObject(0)->getValue<Int64>("snapshot-id");
    };

    {
        auto main = requirement_for_ref(bodies[0], "main");
        ASSERT_TRUE(main) << bodies[0];
        EXPECT_EQ(main->getValue<Int64>("snapshot-id"), 10) << bodies[0];
        auto probe = requirement_for_ref(bodies[0], "probe");
        ASSERT_TRUE(probe) << bodies[0];
        EXPECT_TRUE(probe->isNull("snapshot-id")) << bodies[0];
        EXPECT_EQ(update_snapshot_id(bodies[0]), 10);
    }
    {
        auto main = requirement_for_ref(bodies[1], "main");
        ASSERT_TRUE(main) << bodies[1];
        EXPECT_EQ(main->getValue<Int64>("snapshot-id"), 11) << bodies[1];
        auto probe = requirement_for_ref(bodies[1], "probe");
        ASSERT_TRUE(probe) << bodies[1];
        EXPECT_TRUE(probe->isNull("snapshot-id")) << bodies[1];
        EXPECT_EQ(update_snapshot_id(bodies[1]), 11);
    }
    {
        EXPECT_TRUE(requirement_for_ref(bodies[2], "main").isNull()) << bodies[2];
        auto pinned = requirement_for_ref(bodies[2], "pinned");
        ASSERT_TRUE(pinned) << bodies[2];
        EXPECT_TRUE(pinned->isNull("snapshot-id")) << bodies[2];
        EXPECT_EQ(update_snapshot_id(bodies[2]), 10);
    }
}

TEST(RestCatalog, RemoveSnapshotRefAssertsTheCurrentSnapshot)
{
    RequestCounters counters;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    auto base_metadata = Poco::JSON::Parser()
        .parse(
            R"({"table-uuid":"11111111-2222-3333-4444-555555555555",)"
            R"("refs":{"probe":{"snapshot-id":42,"type":"branch"}}})")
        .extract<Poco::JSON::Object::Ptr>();
    EXPECT_THROW((void)catalog->removeSnapshotRef("namespace", "unauthorized_table", base_metadata, "probe"), DB::HTTPException);
    ASSERT_FALSE(catalog->removeSnapshotRef("namespace", "commit_table", base_metadata, "probe").isNull());

    std::string body;
    {
        std::lock_guard lock(counters.commit_bodies_mutex);
        ASSERT_EQ(counters.commit_bodies.size(), 1u);
        body = counters.commit_bodies.back();
    }

    auto request = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>();
    auto requirements = request->getArray("requirements");
    ASSERT_TRUE(requirements);

    Poco::JSON::Object::Ptr uuid_requirement;
    Poco::JSON::Object::Ptr ref_requirement;
    for (unsigned i = 0; i < requirements->size(); ++i)
    {
        auto requirement = requirements->getObject(i);
        if (!requirement)
            continue;
        const auto type = requirement->getValue<std::string>("type");
        if (type == "assert-table-uuid")
            uuid_requirement = requirement;
        else if (type == "assert-ref-snapshot-id")
            ref_requirement = requirement;
    }
    ASSERT_TRUE(uuid_requirement) << body;
    EXPECT_EQ(uuid_requirement->getValue<std::string>("uuid"), "11111111-2222-3333-4444-555555555555") << body;
    ASSERT_TRUE(ref_requirement) << body;
    EXPECT_EQ(ref_requirement->getValue<std::string>("ref"), "probe") << body;
    ASSERT_TRUE(ref_requirement->has("snapshot-id")) << body;
    EXPECT_EQ(ref_requirement->getValue<Int64>("snapshot-id"), 42) << body;

    auto updates = request->getArray("updates");
    ASSERT_TRUE(updates);
    ASSERT_EQ(updates->size(), 1u);
    auto update = updates->getObject(0);
    EXPECT_EQ(update->getValue<std::string>("action"), "remove-snapshot-ref");
    EXPECT_EQ(update->getValue<std::string>("ref-name"), "probe");
}

TEST(RestCatalog, RemoveSnapshotRefReturnsNullWhenTheAssertedSnapshotMoved)
{
    RequestCounters counters;
    counters.main_snapshot_id = 11;
    RestCatalogTestServer server(CatalogShape::TopLevelTable, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    auto stale = Poco::JSON::Parser()
        .parse(
            R"({"table-uuid":"11111111-2222-3333-4444-555555555555",)"
            R"("refs":{"main":{"snapshot-id":10,"type":"branch"}}})")
        .extract<Poco::JSON::Object::Ptr>();
    EXPECT_TRUE(catalog->removeSnapshotRef("namespace", "commit_table", stale, "main").isNull());

    auto current = Poco::JSON::Parser()
        .parse(
            R"({"table-uuid":"11111111-2222-3333-4444-555555555555",)"
            R"("refs":{"main":{"snapshot-id":11,"type":"branch"}}})")
        .extract<Poco::JSON::Object::Ptr>();
    ASSERT_FALSE(catalog->removeSnapshotRef("namespace", "commit_table", current, "main").isNull());

    std::vector<std::string> bodies;
    {
        std::lock_guard lock(counters.commit_bodies_mutex);
        ASSERT_EQ(counters.commit_bodies.size(), 2u);
        bodies = counters.commit_bodies;
    }

    auto asserted_snapshot = [](const std::string & body) -> Int64
    {
        auto request = Poco::JSON::Parser().parse(body).extract<Poco::JSON::Object::Ptr>();
        auto requirements = request->getArray("requirements");
        for (unsigned i = 0; i < requirements->size(); ++i)
        {
            auto requirement = requirements->getObject(i);
            if (!requirement || requirement->getValue<std::string>("type") != "assert-ref-snapshot-id")
                continue;
            if (requirement->getValue<std::string>("ref") != "main")
                continue;
            return requirement->getValue<Int64>("snapshot-id");
        }
        ADD_FAILURE() << "no assert-ref-snapshot-id for main: " << body;
        return -1;
    };

    EXPECT_EQ(asserted_snapshot(bodies[0]), 10) << bodies[0];
    EXPECT_EQ(asserted_snapshot(bodies[1]), 11) << bodies[1];
}

/// The integration test cannot tell where these requests go: Nessie keeps only the current snapshot, so it never gets a
/// snapshot removal, and the existence check of a new namespace gets a 404 from both URLs.
TEST(RestCatalog, WritesFollowTheUriOverride)
{
    RequestCounters counters;
    RestCatalogTestServer server(CatalogShape::UriOverride, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl() + "/branch",
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    /// `existing` is served only under the root URL: a check sent under `/branch` gets a 404 and the creation that follows fails.
    static_cast<const ICatalog &>(catalog).createNamespaceIfNotExists("existing");

    auto base_metadata = Poco::JSON::Parser()
                             .parse(R"({"table-uuid":"33333333-4444-5555-6666-777777777777","current-snapshot-id":2})")
                             .extract<Poco::JSON::Object::Ptr>();
    const auto committed = catalog.removeSnapshots("namespace", "commit_table", base_metadata, /* snapshot_ids */ {1}, /* ref_names */ {});
    ASSERT_FALSE(committed.isNull());
    EXPECT_EQ(committed->getValue<std::string>("location"), "s3://bucket/commit_table");

    std::lock_guard lock(counters.uri_override_mutex);
    EXPECT_EQ(
        counters.uri_override_requests,
        (std::vector<std::string>{
            "GET /v1/branch_prefix/namespaces/existing", "POST /v1/branch_prefix/namespaces/namespace/tables/commit_table"}));
}

/// The schemas of a table returned by the catalog are checked like those of a metadata file.
TEST(RestCatalog, TryGetTableMetadataChecksTheSchemas)
{
    RestCatalogTestServer server(CatalogShape::TopLevelTable);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    auto valid = TableMetadata().withSchema();
    EXPECT_TRUE(catalog.tryGetTableMetadata("namespace", "valid_schema_table", valid));
    EXPECT_EQ(valid.getSchema().toNamesAndTypesDescription(), "`a` Int64");

    auto invalid = TableMetadata().withSchema();
    try
    {
        catalog.tryGetTableMetadata("namespace", "invalid_schema_table", invalid);
        FAIL() << "expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION) << e.message();
        EXPECT_NE(e.message().find("identifier field id 9 does not exist"), std::string::npos) << e.message();
    }
}

/// The tests below cover a namespace that another client drops after it was listed but before its
/// own listing is read. Such a namespace has no tables, so a listing must skip it and return the
/// rest of the catalog; every other error, and a user naming the namespace, must still be reported.

TEST(RestCatalog, GetTablesSkipsNamespaceVanishedDuringChildListing)
{
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::VanishedChildListing, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_EQ(sortedTableNames(catalog->getTables()), DB::Names{"alive.table_a"});
    /// Anti-vacuity: the tolerant branch was really reached.
    EXPECT_GE(counters.doomed_child_listing.load(), 1u);
}

TEST(RestCatalog, GetTablesSkipsNamespaceVanishedDuringTableListing)
{
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::VanishedTableListing, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_EQ(sortedTableNames(catalog->getTables()), DB::Names{"alive.table_a"});
    EXPECT_FALSE(catalog->empty());
    EXPECT_GE(counters.doomed_table_listing.load(), 1u);
}

TEST(RestCatalog, GetTablesSkipsNamespaceVanishedWithGoogleErrorModel)
{
    /// BigLake reports the dropped namespace with the `google.rpc.Status` error model.
    for (const auto shape : {CatalogShape::VanishedChildListingGoogleError, CatalogShape::VanishedTableListingGoogleError})
    {
        RequestCounters counters;
        RestCatalogTestServer server(shape, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
        auto context = DB::Context::createCopy(getContext().context);
        context->makeQueryContext();
        auto catalog = makeRestCatalog(server, context);

        EXPECT_EQ(sortedTableNames(catalog->getTables()), DB::Names{"alive.table_a"});
        EXPECT_GE(counters.doomed_child_listing.load() + counters.doomed_table_listing.load(), 1u);
    }
}

TEST(RestCatalog, ChildListingDiscardsEarlierPagesWhenNamespaceVanishes)
{
    /// The namespace is dropped after its first page of children was already read. That page named
    /// `doomed.ghost`, which owns a table, so keeping the page would report `doomed.ghost.ghost_table`
    /// as a live table of a namespace that no longer exists.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::VanishedChildListingSecondPage, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_EQ(sortedTableNames(catalog->getTables()), DB::Names{"alive.table_a"});
    /// Anti-vacuity: the follow-up page really was requested, and it is the request that 404'd.
    /// `>=` rather than an exact count, because a retriable status may reissue a request.
    EXPECT_GE(counters.doomed_child_listing.load(), 2u);
}

TEST(RestCatalog, TableListingDiscardsEarlierPagesWhenNamespaceVanishes)
{
    /// Same race one level down: the first page of `doomed`'s tables was read before the namespace
    /// was dropped, so keeping it would report `doomed.ghost_table`.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::VanishedTableListingSecondPage, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_EQ(sortedTableNames(catalog->getTables()), DB::Names{"alive.table_a"});
    EXPECT_GE(counters.doomed_table_listing.load(), 2u);
}

TEST(RestCatalog, FilteredListingSkipsVanishedNamespace)
{
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::VanishedTableListing, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    /// `name = 'doomed.t'` and `name LIKE 'do%'` both push the listing down to `doomed` only. The
    /// filtered overload lives on the base class, which is also how `DatabaseDataLake` reaches it.
    /// The count is snapshotted around each call separately: a single assertion after both would
    /// still hold if only one of the two pushdowns ever reached the listing, and each has to be
    /// shown to reach it. `>` rather than an exact count, because a retry may reissue the request.
    const ICatalog & base = *catalog;

    const auto before_in = counters.doomed_table_listing.load();
    EXPECT_TRUE(base.getTables(TableNameFilter{TableNameFilter::Kind::In, "", {"doomed.t"}}).empty());
    const auto after_in = counters.doomed_table_listing.load();
    EXPECT_GT(after_in, before_in);

    EXPECT_TRUE(base.getTables(TableNameFilter{TableNameFilter::Kind::Like, "do%", {}}).empty());
    EXPECT_GT(counters.doomed_table_listing.load(), after_in);
}

TEST(RestCatalog, ChildListingUnauthorizedStillThrows)
{
    RestCatalogTestServer server(CatalogShape::VanishedChildListingUnauthorized);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    expectThrowsCode([&] { catalog->getTables(); }, DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
}

TEST(RestCatalog, ChildListingServerErrorStillThrows)
{
    RestCatalogTestServer server(CatalogShape::VanishedChildListingServerError);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    expectThrowsCode([&] { catalog->getTables(); }, DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
}

TEST(RestCatalog, MissingRootListingRouteStillThrows)
{
    /// A 404 on the root listing means the catalog endpoint is misconfigured, not that a namespace
    /// vanished: it carries no `parent`, so tolerance must not apply to it.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::MissingRootRoute, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    expectThrowsCode([&] { catalog->getTables(); }, DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
    EXPECT_GE(counters.root_listing.load(), 1u);
    /// The root 404 short-circuits before any descent request is issued.
    EXPECT_EQ(counters.doomed_child_listing.load(), 0u);
}

TEST(RestCatalog, RootListingNotFoundNamingANamespaceStillThrows)
{
    /// The root listing names no namespace, so a namespace-not-found answer to it describes nothing
    /// that could have been dropped: the endpoint is wrong and tolerance must not reach it.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::MissingRootRouteNamespaceBody, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    expectThrowsCode([&] { catalog->getTables(); }, DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
    EXPECT_GE(counters.root_listing.load(), 1u);
}

TEST(RestCatalog, TableListingNotFoundTypedAsAnotherErrorStillThrows)
{
    /// The namespace-not-found name appears only in the free-text `message`; the typed field says the
    /// endpoint is wrong, and that is the field that decides.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::TableListingWrongErrorType, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_THROW(catalog->getTables(), DB::HTTPException);
    EXPECT_GE(counters.doomed_table_listing.load(), 1u);
}

TEST(RestCatalog, TableListingServerErrorNamingNamespaceStillThrows)
{
    /// A namespace-not-found body arriving with a 500 is the catalog contradicting itself, and a
    /// server error is never a race: the tolerance is keyed on the status as well as on the type.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::TableListingServerErrorWithNamespaceBody,
        /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS,
        &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_THROW(catalog->getTables(), DB::HTTPException);
    EXPECT_GE(counters.doomed_table_listing.load(), 1u);
}

TEST(RestCatalog, TableListingNotFoundWithUnreadableBodyStillThrows)
{
    /// Nothing in the response says a namespace is missing, so there is nothing to tolerate: a body
    /// the catalog's error model cannot be read out of leaves the failure unexplained.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::TableListingUnparseableBody, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_THROW(catalog->getTables(), DB::HTTPException);
    EXPECT_GE(counters.doomed_table_listing.load(), 1u);
}

TEST(RestCatalog, ChildListingEndpointNotFoundStillThrows)
{
    /// The descent 404s without naming a missing namespace, so the namespace is still there and the
    /// catalog is refusing the request itself: reporting no children would hide that.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::ChildListingEndpointNotFound, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    try
    {
        catalog->getTables();
        /// ADD_FAILURE rather than FAIL so the request-count check below is reached on every path.
        ADD_FAILURE() << "expected an exception for a 404 that names no missing namespace";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
        EXPECT_EQ(e.message().find("`parent` query parameter is not found"), std::string::npos);
        EXPECT_NE(e.message().find("not served at this route"), std::string::npos);
    }
    EXPECT_GE(counters.doomed_child_listing.load(), 1u);
}

TEST(RestCatalog, TableListingEndpointNotFoundStillThrows)
{
    /// The table listing 404s without naming a missing namespace. Reading it as an empty namespace
    /// would make `SHOW TABLES` answer nothing and `CHECK DATABASE` call the catalog healthy, so
    /// both the listing and the emptiness probe have to surface it.
    RequestCounters counters;
    RestCatalogTestServer server(
        CatalogShape::TableListingEndpointNotFound, /* token_expires_in_seconds */ DEFAULT_TOKEN_EXPIRES_IN_SECONDS, &counters);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_THROW(catalog->getTables(), DB::HTTPException);
    EXPECT_GE(counters.doomed_table_listing.load(), 1u);
    EXPECT_THROW((void)catalog->empty(), DB::HTTPException);
}

TEST(RestCatalog, TableListingUnauthorizedStillThrows)
{
    RestCatalogTestServer server(CatalogShape::VanishedTableListingUnauthorized);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    EXPECT_THROW(catalog->getTables(), DB::HTTPException);
}

TEST(RestCatalog, NamedTableInVanishedNamespaceStillReportedAbsent)
{
    /// Listing tolerance must not leak into the path a user reaches by naming a table: it has to
    /// report absence so the engine still answers UNKNOWN_TABLE.
    RestCatalogTestServer server(CatalogShape::VanishedTableListing);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto catalog = makeRestCatalog(server, context);

    TableMetadata metadata;
    EXPECT_FALSE(catalog->tryGetTableMetadata("doomed", "t", metadata));
    EXPECT_FALSE(catalog->existsTable("doomed", "t"));
}

TEST(RestCatalog, ApplySettingsChangesWithoutAuthenticationRejected)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    DB::SettingsChanges changes;
    changes.emplace_back("catalog_credential", "id:secret");
    expectThrowsCode([&] { catalog.applySettingsChanges(changes); }, DB::ErrorCodes::BAD_ARGUMENTS);
}

TEST(RestCatalog, ApplySettingsChangesCredentialMode)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"client-1:secret-1",
        /* auth_scope */"scope",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    EXPECT_EQ(catalog.getStateSnapshot()->client_id, "client-1");

    DB::SettingsChanges changes;
    changes.emplace_back("catalog_credential", "client-2:secret-2");
    catalog.applySettingsChanges(changes);

    const auto snapshot = catalog.getStateSnapshot();
    EXPECT_EQ(snapshot->client_id, "client-2");
    EXPECT_EQ(std::string_view(snapshot->client_secret), "secret-2");

    DB::SettingsChanges mode_switch;
    mode_switch.emplace_back("auth_header", "Authorization: Bearer token");
    expectThrowsCode([&] { catalog.applySettingsChanges(mode_switch); }, DB::ErrorCodes::BAD_ARGUMENTS);

    DB::SettingsChanges unknown_setting;
    unknown_setting.emplace_back("warehouse", "other");
    expectThrowsCode([&] { catalog.applySettingsChanges(unknown_setting); }, DB::ErrorCodes::BAD_ARGUMENTS);

    /// Malformed credential (no `:` separator) fails the ALTER atomically.
    DB::SettingsChanges malformed;
    malformed.emplace_back("catalog_credential", "no-separator");
    expectThrowsCode([&] { catalog.applySettingsChanges(malformed); }, DB::ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(catalog.getStateSnapshot()->client_id, "client-2");
}

TEST(RestCatalog, ApplySettingsChangesAuthHeaderMode)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    RestCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* catalog_credential */"",
        /* auth_scope */"",
        /* auth_header */"Authorization: Bearer token-1",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    DB::SettingsChanges changes;
    changes.emplace_back("auth_header", "Authorization: Bearer token-2");
    catalog.applySettingsChanges(changes);

    const auto snapshot = catalog.getStateSnapshot();
    ASSERT_TRUE(snapshot->auth_header.has_value());
    EXPECT_EQ(snapshot->auth_header->value, " Bearer token-2");

    DB::SettingsChanges mode_switch;
    mode_switch.emplace_back("catalog_credential", "id:secret");
    expectThrowsCode([&] { catalog.applySettingsChanges(mode_switch); }, DB::ErrorCodes::BAD_ARGUMENTS);
}

TEST(RestCatalog, OneLakeApplySettingsChangesBearerMode)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    OneLakeCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* onelake_tenant_id */"tenant-1",
        /* onelake_client_id */"",
        /* onelake_client_secret */"",
        /* bearer_token */"token-1",
        /* refresh_token */"",
        /* auth_scope */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */false,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    const auto snapshot_before = catalog.getStateSnapshot();
    EXPECT_EQ(snapshot_before->tenant_id, "tenant-1");
    EXPECT_EQ(std::string_view(snapshot_before->bearer_token), "token-1");
    ASSERT_TRUE(snapshot_before->auth_header.has_value());
    EXPECT_EQ(snapshot_before->auth_header->value, "Bearer token-1");

    DB::SettingsChanges changes;
    changes.emplace_back("onelake_bearer_token", "token-2");
    changes.emplace_back("onelake_tenant_id", "tenant-2");
    catalog.applySettingsChanges(changes);

    const auto snapshot_after = catalog.getStateSnapshot();
    EXPECT_EQ(snapshot_after->tenant_id, "tenant-2");
    EXPECT_EQ(std::string_view(snapshot_after->bearer_token), "token-2");
    ASSERT_TRUE(snapshot_after->auth_header.has_value());
    EXPECT_EQ(snapshot_after->auth_header->value, "Bearer token-2");

    EXPECT_EQ(snapshot_before->tenant_id, "tenant-1");
    EXPECT_EQ(std::string_view(snapshot_before->bearer_token), "token-1");

    DB::SettingsChanges mode_switch;
    mode_switch.emplace_back("onelake_tenant_id", "tenant-3");
    mode_switch.emplace_back("onelake_client_id", "client-1");
    expectThrowsCode([&] { catalog.applySettingsChanges(mode_switch); }, DB::ErrorCodes::BAD_ARGUMENTS);
    EXPECT_EQ(catalog.getStateSnapshot()->tenant_id, "tenant-2");

    DB::SettingsChanges unknown_setting;
    unknown_setting.emplace_back("warehouse", "other");
    expectThrowsCode([&] { catalog.applySettingsChanges(unknown_setting); }, DB::ErrorCodes::BAD_ARGUMENTS);

    DB::SettingsChanges empty_value;
    empty_value.emplace_back("onelake_bearer_token", "");
    expectThrowsCode([&] { catalog.applySettingsChanges(empty_value); }, DB::ErrorCodes::BAD_ARGUMENTS);
}

TEST(RestCatalog, OneLakeRejectsMalformedBearerToken)
{
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    /// A pre-obtained bearer token becomes the `Authorization: Bearer <token>` header, so it must
    /// pass the same validation as a user-supplied `auth_header`: a token with an embedded newline
    /// would smuggle a second header into the request. The constructor validates the synthetic
    /// header up front and must reject such a token before any request is issued.
    expectThrowsCode(
        [&]
        {
            OneLakeCatalog catalog(
                "warehouse",
                "http://127.0.0.1:1",
                /* onelake_tenant_id */ "tenant",
                /* onelake_client_id */ "",
                /* onelake_client_secret */ "",
                /* bearer_token */ "token\r\nX-Injected: evil",
                /* refresh_token */ "",
                /* auth_scope */ "",
                /* oauth_server_uri */ "",
                /* oauth_server_use_request_body */ false,
                /* flat_namespaces */ false,
                context,
                DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);
        },
        DB::ErrorCodes::BAD_ARGUMENTS);
}

TEST(RestCatalog, ValidateBearerTokenRejectsMalformedHeader)
{
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    /// Every bearer-token catalog path (Unity, and Paimon via HTTPBasedCatalogUtils) runs this
    /// shared check before the token becomes an `Authorization: Bearer <token>` header, matching
    /// the explicit validation OneLake performs. A token with an embedded CR/LF would otherwise
    /// smuggle a second header into the request.
    expectThrowsCode([&] { validateBearerToken(context, "token\r\nX-Injected: evil"); }, DB::ErrorCodes::BAD_ARGUMENTS);

    /// A well-formed token is accepted; an empty token sends no header and is a no-op.
    EXPECT_NO_THROW(validateBearerToken(context, "good-token"));
    EXPECT_NO_THROW(validateBearerToken(context, ""));
}

TEST(RestCatalog, OneLakeRefreshTokenTransparentRenewal)
{
    /// expires_in = 0: every issued access token is immediately expired, so every
    /// catalog request must transparently redeem the refresh token again.
    RestCatalogTestServer server(CatalogShape::Empty, /* token_expires_in_seconds */ 0);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    OneLakeCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* onelake_tenant_id */"tenant-1",
        /* onelake_client_id */"client-1",
        /* onelake_client_secret */"",
        /* bearer_token */"",
        /* refresh_token */"good-refresh",
        /* auth_scope */"https://storage.azure.com/.default",
        /* oauth_server_uri */server.getUrl() + "/token",
        /* oauth_server_use_request_body */true,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    const auto requests_after_construction = server.tokenRequests();
    EXPECT_GE(requests_after_construction, 1u);

    const auto token_requests_before = ProfileEvents::global_counters[ProfileEvents::OneLakeAccessTokenRequests];
    const auto expirations_before = ProfileEvents::global_counters[ProfileEvents::OneLakeAccessTokenExpirations];

    EXPECT_TRUE(catalog.empty());
    EXPECT_GT(server.tokenRequests(), requests_after_construction);

    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::OneLakeAccessTokenRequests], token_requests_before);
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::OneLakeAccessTokenExpirations], expirations_before);

    const auto requests_before_storage_token = server.tokenRequests();
    const auto [storage_token, expires_on] = catalog.getCurrentAccessToken();
    EXPECT_TRUE(std::string_view(storage_token).starts_with("mock-access-token-"));
    EXPECT_GT(server.tokenRequests(), requests_before_storage_token);
}

TEST(RestCatalog, OneLakeClientCredentialsTokenTransparentRenewal)
{
    /// expires_in = 0: every issued access token is immediately expired, so every
    /// catalog request must transparently request a new one with the client credentials.
    RestCatalogTestServer server(CatalogShape::Empty, /* token_expires_in_seconds */ 0);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    OneLakeCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* onelake_tenant_id */"tenant-1",
        /* onelake_client_id */"client-1",
        /* onelake_client_secret */"secret-1",
        /* bearer_token */"",
        /* refresh_token */"",
        /* auth_scope */"https://storage.azure.com/.default",
        /* oauth_server_uri */server.getUrl() + "/token",
        /* oauth_server_use_request_body */true,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    const auto requests_after_construction = server.tokenRequests();
    EXPECT_GE(requests_after_construction, 1u);

    EXPECT_TRUE(catalog.empty());
    EXPECT_GT(server.tokenRequests(), requests_after_construction);
}

TEST(RestCatalog, OneLakeRefreshTokenExpiredThrowsWithAlterHint)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    const auto failures_before = ProfileEvents::global_counters[ProfileEvents::OneLakeAccessTokenRequestFailures];

    try
    {
        OneLakeCatalog catalog(
            "warehouse",
            server.getUrl(),
            /* onelake_tenant_id */"tenant-1",
            /* onelake_client_id */"client-1",
            /* onelake_client_secret */"",
            /* bearer_token */"",
            /* refresh_token */"expired-refresh",
            /* auth_scope */"https://storage.azure.com/.default",
            /* oauth_server_uri */server.getUrl() + "/token",
            /* oauth_server_use_request_body */true,
            /* flat_namespaces */false,
            context,
            DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);
        /// ADD_FAILURE (rather than FAIL) does not return from the test, so the
        /// profile event check below is reached on every path; FAIL would make
        /// `failures_before` a dead store on the no-throw path for clang-tidy.
        ADD_FAILURE() << "expected an exception for an expired refresh token";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
        EXPECT_NE(e.message().find("ALTER DATABASE"), std::string::npos);
        EXPECT_NE(e.message().find("onelake_refresh_token"), std::string::npos);
        EXPECT_NE(e.message().find("AADSTS700082"), std::string::npos);
    }

    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::OneLakeAccessTokenRequestFailures], failures_before);
}

TEST(RestCatalog, OneLakeApplySettingsChangesRefreshMode)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    OneLakeCatalog catalog(
        "warehouse",
        server.getUrl(),
        /* onelake_tenant_id */"tenant-1",
        /* onelake_client_id */"client-1",
        /* onelake_client_secret */"",
        /* bearer_token */"",
        /* refresh_token */"good-refresh",
        /* auth_scope */"https://storage.azure.com/.default",
        /* oauth_server_uri */server.getUrl() + "/token",
        /* oauth_server_use_request_body */true,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    DB::SettingsChanges changes;
    changes.emplace_back("onelake_refresh_token", "another-good-refresh");
    catalog.applySettingsChanges(changes);
    EXPECT_EQ(std::string_view(catalog.getStateSnapshot()->refresh_token), "another-good-refresh");

    /// The mode is fixed: a bearer token cannot be set on a refresh-token catalog.
    DB::SettingsChanges mode_switch;
    mode_switch.emplace_back("onelake_bearer_token", "token");
    expectThrowsCode([&] { catalog.applySettingsChanges(mode_switch); }, DB::ErrorCodes::BAD_ARGUMENTS);

    /// An expired refresh token fails the ALTER during prepare, nothing is published.
    DB::SettingsChanges expired;
    expired.emplace_back("onelake_refresh_token", "expired-refresh");
    expectThrowsCode([&] { catalog.applySettingsChanges(expired); }, DB::ErrorCodes::DATALAKE_DATABASE_ERROR);
    EXPECT_EQ(std::string_view(catalog.getStateSnapshot()->refresh_token), "another-good-refresh");
}

TEST(RestCatalog, HorizonParseCredentialKeepsColonsInSecret)
{
    {
        const auto [client_id, client_secret] = HorizonCatalog::parseHorizonCredential("my-pat-token");
        EXPECT_TRUE(client_id.empty());
        EXPECT_EQ(std::string_view(client_secret), "my-pat-token");
    }
    {
        /// Snowflake PATs may contain `:`; Horizon must not split them into client_id/client_secret.
        const auto [client_id, client_secret] = HorizonCatalog::parseHorizonCredential("ver:1-hint:abc:rest-of-token");
        EXPECT_TRUE(client_id.empty());
        EXPECT_EQ(std::string_view(client_secret), "ver:1-hint:abc:rest-of-token");
    }
    {
        const auto [client_id, client_secret] = HorizonCatalog::parseHorizonCredential("");
        EXPECT_TRUE(client_id.empty());
        EXPECT_TRUE(client_secret.empty());
    }
}

TEST(RestCatalog, HorizonCatalogAuthenticatesWithBarePAT)
{
    RestCatalogTestServer server(CatalogShape::TopLevelTable);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    HorizonCatalog catalog(
        "ICEBERG_TEST_DB",
        server.getUrl(),
        /* catalog_credential */"horizon-pat-without-colon",
        /* auth_scope */"session:role:DATA_ENGINEER",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */true,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    EXPECT_EQ(catalog.getCatalogType(), DB::DatabaseDataLakeCatalogType::ICEBERG_HORIZON);
    EXPECT_TRUE(catalog.getStateSnapshot()->client_id.empty());
    EXPECT_EQ(std::string_view(catalog.getStateSnapshot()->client_secret), "horizon-pat-without-colon");
    EXPECT_FALSE(catalog.empty());

    TableMetadata metadata;
    metadata.withLocation();
    catalog.getTableMetadata("namespace", "table_a", metadata);
    EXPECT_TRUE(metadata.hasLocation());
    EXPECT_EQ(metadata.getLocation(), "s3://bucket/table_a");
}

TEST(RestCatalog, HorizonCatalogRequiresCredentialOrAuthHeader)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    expectThrowsCode(
        [&]
        {
            HorizonCatalog catalog(
                "ICEBERG_TEST_DB",
                server.getUrl(),
                /* catalog_credential */"",
                /* auth_scope */"session:role:DATA_ENGINEER",
                /* auth_header */"",
                /* oauth_server_uri */"",
                /* oauth_server_use_request_body */true,
                /* flat_namespaces */false,
                context,
                DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);
        },
        DB::ErrorCodes::BAD_ARGUMENTS);
}

TEST(RestCatalog, HorizonApplySettingsChangesBarePAT)
{
    RestCatalogTestServer server(CatalogShape::Empty);
    auto context = DB::Context::createCopy(getContext().context);
    context->makeQueryContext();

    HorizonCatalog catalog(
        "ICEBERG_TEST_DB",
        server.getUrl(),
        /* catalog_credential */"pat-one",
        /* auth_scope */"session:role:DATA_ENGINEER",
        /* auth_header */"",
        /* oauth_server_uri */"",
        /* oauth_server_use_request_body */true,
        /* flat_namespaces */false,
        context,
        DB::DatabaseDataLakeSnapshotLoadingMode::AUTO);

    DB::SettingsChanges changes;
    changes.emplace_back("catalog_credential", "pat-two");
    catalog.applySettingsChanges(changes);
    EXPECT_TRUE(catalog.getStateSnapshot()->client_id.empty());
    EXPECT_EQ(std::string_view(catalog.getStateSnapshot()->client_secret), "pat-two");

    /// Mode is fixed: cannot switch to auth_header on a credential catalog.
    DB::SettingsChanges mode_switch;
    mode_switch.emplace_back("auth_header", "Authorization: Bearer token");
    expectThrowsCode([&] { catalog.applySettingsChanges(mode_switch); }, DB::ErrorCodes::BAD_ARGUMENTS);
}

#endif
