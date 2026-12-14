#include <Databases/DataLake/GlueClient.h>

#if USE_AWS_S3 && USE_AVRO

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ThreadStatus.h>
#include <IO/AWS/Error.h>
#include <IO/AWS/HTTP.h>
#include <IO/AWS/ProfileConfig.h>
#include <IO/AWS/Signer.h>

#include <Poco/JSON/Parser.h>
#include <Poco/String.h>

#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <sstream>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DataLake::Glue
{

namespace
{

/// The names of the errors of Glue do not tell whether a request is worth sending again: even a fault of the server,
/// such as `InternalServiceException` (HTTP 500), is not known as a retryable one. So a request is sent again
/// after a transient status as well.
///
/// There is one strategy for every request, so that it can tell whether the request was sent again.
class RetryStrategy final : public DB::AWS::ExponentialRetryStrategy
{
public:
    [[nodiscard]] bool shouldRetry(const DB::AWS::Error & error, size_t attempted_retries) const override
    {
        if (attempted_retries + 1 >= getMaxAttempts())
            return false;
        if (DB::CurrentThread::isInitialized() && DB::CurrentThread::get().isQueryCanceled())
            return false;
        if (!error.retryable && !DB::AWS::isRetryableHTTPStatus(error.http_status))
            return false;

        retried.store(true, std::memory_order_relaxed);
        return true;
    }

    bool wasRetried() const { return retried.load(std::memory_order_relaxed); }

private:
    mutable std::atomic<bool> retried{false};
};

/// The errors of Glue, other than the errors that all the services of AWS share.
constexpr std::string_view glue_error_names[] =
{
    "AlreadyExistsException",
    "ColumnStatisticsTaskNotRunningException",
    "ColumnStatisticsTaskRunningException",
    "ColumnStatisticsTaskStoppingException",
    "ConcurrentModificationException",
    "ConcurrentRunsExceededException",
    "ConditionCheckFailureException",
    "ConflictException",
    "CrawlerNotRunningException",
    "CrawlerRunningException",
    "CrawlerStoppingException",
    "EntityNotFoundException",
    "FederatedResourceAlreadyExistsException",
    "FederationSourceException",
    "FederationSourceRetryableException",
    "GlueEncryptionException",
    "IdempotentParameterMismatchException",
    "IllegalBlueprintStateException",
    "IllegalSessionStateException",
    "IllegalWorkflowStateException",
    "IntegrationConflictOperationFault",
    "IntegrationNotFoundFault",
    "IntegrationQuotaExceededFault",
    "InternalServerException",
    "InternalServiceException",
    "InvalidInputException",
    "InvalidIntegrationStateFault",
    "InvalidStateException",
    "KMSKeyNotAccessibleFault",
    "MLTransformNotReadyException",
    "MaterializedViewRefreshTaskNotRunningException",
    "MaterializedViewRefreshTaskRunningException",
    "MaterializedViewRefreshTaskStoppingException",
    "NoScheduleException",
    "OperationNotSupportedException",
    "OperationTimeoutException",
    "PermissionTypeMismatchException",
    "ResourceNotReadyException",
    "ResourceNumberLimitExceededException",
    "SchedulerNotRunningException",
    "SchedulerRunningException",
    "SchedulerTransitioningException",
    "SessionBusyException",
    "TargetResourceNotFound",
    "VersionMismatchException",
};

Error translateError(DB::AWS::Error && error)
{
    Error res;
    res.http_status = error.http_status;
    res.name = std::move(error.code);
    res.message = std::move(error.message);

    switch (error.type)
    {
        case DB::AWS::ErrorType::ACCESS_DENIED:
            res.type = ErrorType::ACCESS_DENIED;
            return res;
        case DB::AWS::ErrorType::VALIDATION:
            res.type = ErrorType::VALIDATION;
            return res;
        case DB::AWS::ErrorType::UNKNOWN:
            break;
        default:
            return res;
    }

    /// The name can come with the namespace of the service in front of it (`com.amazonaws.glue#EntityNotFoundException`),
    /// or with a URL after it.
    std::string_view name = res.name;
    if (size_t pos = name.find('#'); pos != std::string_view::npos)
        name = name.substr(pos + 1);
    else if (pos = name.find(':'); pos != std::string_view::npos)
        name = name.substr(0, pos);

    if (std::find(std::begin(glue_error_names), std::end(glue_error_names), name) == std::end(glue_error_names))
        return res;

    /// An error whose name is not among the ones of all the services of AWS is reported as an unknown one,
    /// with the name in front of what the service said. It is not unknown here, so the message is what the service said.
    const String unknown_error_prefix = "Unable to parse ExceptionName: " + res.name + " Message: ";
    if (res.message.starts_with(unknown_error_prefix))
        res.message.erase(0, unknown_error_prefix.size());

    res.name = String(name);

    if (res.name == "EntityNotFoundException")
        res.type = ErrorType::ENTITY_NOT_FOUND;
    else if (res.name == "AlreadyExistsException")
        res.type = ErrorType::ALREADY_EXISTS;
    else if (res.name == "ConcurrentModificationException")
        res.type = ErrorType::CONCURRENT_MODIFICATION;
    else if (res.name == "InvalidInputException")
        res.type = ErrorType::INVALID_INPUT;

    return res;
}

String stringify(const Poco::JSON::Object & object)
{
    std::ostringstream out; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    out.exceptions(std::ios::failbit);
    object.stringify(out);
    return out.str();
}

/// An empty string if there is no such member, or if it is null.
String getString(const Poco::JSON::Object::Ptr & object, const String & name)
{
    if (!object || !object->has(name) || object->isNull(name))
        return {};
    return object->getValue<String>(name);
}

Parameters parametersFromJSON(const Poco::JSON::Object::Ptr & object)
{
    Parameters res;
    if (!object)
        return res;
    for (const auto & [name, value] : *object)
        res.emplace(name, value.isEmpty() ? String{} : value.convert<String>());
    return res;
}

Poco::JSON::Object::Ptr toJSON(const Parameters & parameters)
{
    Poco::JSON::Object::Ptr res = new Poco::JSON::Object;
    for (const auto & [name, value] : parameters)
        res->set(name, value);
    return res;
}

Columns columnsFromJSON(const Poco::JSON::Array::Ptr & array)
{
    Columns res;
    if (!array)
        return res;

    res.reserve(array->size());
    for (unsigned i = 0; i < array->size(); ++i)
    {
        auto object = array->getObject(i);
        Column & column = res.emplace_back();
        column.name = getString(object, "Name");
        column.type = getString(object, "Type");
        if (object && object->has("Comment") && !object->isNull("Comment"))
            column.comment = object->getValue<String>("Comment");
        if (object)
            column.parameters = parametersFromJSON(object->getObject("Parameters"));
    }
    return res;
}

Poco::JSON::Array::Ptr toJSON(const Columns & columns)
{
    Poco::JSON::Array::Ptr res = new Poco::JSON::Array;
    for (const auto & column : columns)
    {
        Poco::JSON::Object::Ptr object = new Poco::JSON::Object;
        object->set("Name", column.name);
        object->set("Type", column.type);
        if (column.comment)
            object->set("Comment", *column.comment);
        if (!column.parameters.empty())
            object->set("Parameters", toJSON(column.parameters));
        res->add(object);
    }
    return res;
}

bool isEnabledInEnvironmentOrProfile(const char * variable, std::string_view profile_setting)
{
    String value = DB::AWS::getEnvironmentVariable(variable);
    if (value.empty())
        value = DB::AWS::loadProfile(DB::AWS::getProfileName()).getValue(profile_setting);
    return Poco::toLower(value) == "true";
}

struct Partition
{
    /// The regions of the partition begin with it.
    std::string_view region_prefix;
    std::string_view dns_suffix;
    std::string_view dual_stack_dns_suffix;
};

/// The partitions of AWS other than the main one. The longer prefixes go first.
constexpr Partition partitions[] =
{
    {"us-isob-", "sc2s.sgov.gov", "api.aws.scloud"},
    {"us-isof-", "csp.hci.ic.gov", "api.aws.hci.ic.gov"},
    {"us-iso-", "c2s.ic.gov", "api.aws.ic.gov"},
    {"eu-isoe-", "cloud.adc-e.uk", "api.cloud-aws.adc-e.uk"},
    {"us-gov-", "amazonaws.com", "api.aws"},
    {"eusc-", "amazonaws.eu", "api.amazonwebservices.eu"},
    {"cn-", "amazonaws.com.cn", "api.amazonwebservices.com.cn"},
};

constexpr Partition main_partition{"", "amazonaws.com", "api.aws"};

}

String Client::getEndpointForRegion(const String & region_or_fips_variant)
{
    /// The name of the FIPS variant of a region asks for the FIPS endpoint of the region.
    const auto [region, is_fips_region] = DB::AWS::splitFIPSRegion(region_or_fips_variant);

    /// The region becomes a label of the host of the endpoint.
    if (!DB::AWS::isValidDNSLabel(region))
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Invalid name of an AWS region: '{}'", region_or_fips_variant);

    const Partition * partition = &main_partition;
    for (const auto & candidate : partitions)
    {
        if (region.starts_with(candidate.region_prefix))
        {
            partition = &candidate;
            break;
        }
    }

    const bool use_fips = is_fips_region || isEnabledInEnvironmentOrProfile("AWS_USE_FIPS_ENDPOINT", "use_fips_endpoint");
    const bool use_dual_stack = isEnabledInEnvironmentOrProfile("AWS_USE_DUALSTACK_ENDPOINT", "use_dualstack_endpoint");

    String res = "https://glue";
    if (use_fips)
        res += "-fips";
    res += '.';
    res += region;
    res += '.';
    res += use_dual_stack ? partition->dual_stack_dns_suffix : partition->dns_suffix;
    return res;
}

namespace
{

/// The endpoint rules of AWS do not combine a custom endpoint with the FIPS or the dual-stack endpoints:
/// the request is not sent to a custom host that may be neither of them. The AWS SDK refused this as well.
void checkCustomEndpoint(const String & endpoint, const String & region_or_fips_variant)
{
    const bool is_fips_region = DB::AWS::splitFIPSRegion(region_or_fips_variant).second;
    if (is_fips_region || isEnabledInEnvironmentOrProfile("AWS_USE_FIPS_ENDPOINT", "use_fips_endpoint"))
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS,
            "A custom endpoint of Glue ({}) cannot be used with the FIPS endpoints, "
            "which are enabled by `AWS_USE_FIPS_ENDPOINT`, `use_fips_endpoint` of the AWS profile, or a FIPS region ({})",
            endpoint, region_or_fips_variant);
    if (isEnabledInEnvironmentOrProfile("AWS_USE_DUALSTACK_ENDPOINT", "use_dualstack_endpoint"))
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS,
            "A custom endpoint of Glue ({}) cannot be used with the dual-stack endpoints, "
            "which are enabled by `AWS_USE_DUALSTACK_ENDPOINT` or `use_dualstack_endpoint` of the AWS profile",
            endpoint);
}

}

String Client::getDefaultEndpoint(const String & region)
{
    String endpoint = DB::AWS::getConfiguredEndpoint("glue");
    if (endpoint.empty())
        return getEndpointForRegion(region);

    checkCustomEndpoint(endpoint, region);

    /// An endpoint that is given without a scheme is an `https` one, as for the AWS SDKs.
    if (!endpoint.starts_with("http://") && !endpoint.starts_with("https://"))
        endpoint = "https://" + endpoint;
    return endpoint;
}

String Client::getEndpoint(const String & region, const String & endpoint_override)
{
    if (endpoint_override.empty())
        return getDefaultEndpoint(region);

    checkCustomEndpoint(endpoint_override, region);
    return endpoint_override;
}

Client::Client(
    DB::AWS::HTTPClientPtr http_client_,
    DB::AWS::CredentialsProviderPtr credentials_provider_,
    const String & region,
    const String & endpoint_override,
    const String & user_agent)
    : http_client(std::move(http_client_))
    , credentials_provider(std::move(credentials_provider_))
{
    configuration.endpoint = getEndpoint(region, endpoint_override);
    /// The requests to the FIPS endpoint of a region are signed for the region.
    configuration.signing.region = String(DB::AWS::splitFIPSRegion(region).first);
    configuration.signing.service = "glue";
    configuration.error_format = DB::AWS::ServiceClient::ErrorFormat::JSON;
    configuration.user_agent = user_agent;
}

Outcome<Poco::JSON::Object::Ptr> Client::call(std::string_view operation, const Poco::JSON::Object & body, bool * request_was_retried) const
{
    auto retry_strategy = std::make_shared<RetryStrategy>();
    DB::AWS::ServiceClient client(http_client, credentials_provider, retry_strategy, configuration);

    /// The protocol is `awsJson1_1`: every operation is a `POST` to the root of the endpoint,
    /// the name of the operation is in a header, and both the request and the response are JSON objects.
    auto request = client.createRequest(DB::AWS::HTTPMethod::Post);
    request.setHeader("content-type", "application/x-amz-json-1.1");
    request.setHeader("x-amz-target", fmt::format("AWSGlue.{}", operation));
    request.setBody(stringify(body));

    auto outcome = client.sendAndReadBody(request);

    if (request_was_retried)
        *request_was_retried = retry_strategy->wasRetried();

    if (!outcome)
        return std::unexpected(translateError(std::move(outcome.error())));

    /// The operations that return nothing have an empty object, or nothing at all, in the response.
    if (outcome->empty())
        return Poco::JSON::Object::Ptr(new Poco::JSON::Object);

    try
    {
        Poco::JSON::Parser parser;
        auto object = parser.parse(*outcome).extract<Poco::JSON::Object::Ptr>();
        if (!object)
            return Poco::JSON::Object::Ptr(new Poco::JSON::Object);
        return object;
    }
    catch (const Poco::Exception & e)
    {
        /// The request has succeeded, but what it returned is unknown. This is an error of the request as well,
        /// so that the caller, which tells the errors of a request apart, does it for this one too.
        return std::unexpected(Error{
            .type = ErrorType::OTHER,
            .name = "",
            .message = fmt::format("Cannot parse the response of {}: {}", operation, e.displayText()),
            .http_status = 200});
    }
}

Outcome<GetDatabasesResult> Client::getDatabases(const String & next_token, size_t max_results) const
{
    Poco::JSON::Object body;
    if (!next_token.empty())
        body.set("NextToken", next_token);
    if (max_results)
        body.set("MaxResults", max_results);

    auto outcome = call("GetDatabases", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));

    GetDatabasesResult res;
    if (auto list = (*outcome)->getArray("DatabaseList"))
    {
        res.names.reserve(list->size());
        for (unsigned i = 0; i < list->size(); ++i)
            res.names.push_back(getString(list->getObject(i), "Name"));
    }
    res.next_token = getString(*outcome, "NextToken");
    return res;
}

Outcome<GetTablesResult> Client::getTables(const String & database_name, const String & next_token, size_t max_results) const
{
    Poco::JSON::Object body;
    body.set("DatabaseName", database_name);
    if (!next_token.empty())
        body.set("NextToken", next_token);
    if (max_results)
        body.set("MaxResults", max_results);

    auto outcome = call("GetTables", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));

    GetTablesResult res;
    if (auto list = (*outcome)->getArray("TableList"))
    {
        res.tables.reserve(list->size());
        for (unsigned i = 0; i < list->size(); ++i)
            res.tables.push_back(tableFromJSON(list->getObject(i)));
    }
    res.next_token = getString(*outcome, "NextToken");
    return res;
}

Outcome<Database> Client::getDatabase(const String & name) const
{
    Poco::JSON::Object body;
    body.set("Name", name);

    auto outcome = call("GetDatabase", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));

    auto object = (*outcome)->getObject("Database");
    Database res;
    res.name = getString(object, "Name");
    res.location_uri = getString(object, "LocationUri");
    return res;
}

Outcome<Table> Client::getTable(const String & database_name, const String & name) const
{
    Poco::JSON::Object body;
    body.set("DatabaseName", database_name);
    body.set("Name", name);

    auto outcome = call("GetTable", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));

    return tableFromJSON((*outcome)->getObject("Table"));
}

Outcome<void> Client::createDatabase(const String & name) const
{
    Poco::JSON::Object::Ptr database_input = new Poco::JSON::Object;
    database_input->set("Name", name);

    Poco::JSON::Object body;
    body.set("DatabaseInput", database_input);

    auto outcome = call("CreateDatabase", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));
    return {};
}

Outcome<void> Client::createTable(const String & database_name, const TableInput & table_input) const
{
    Poco::JSON::Object body;
    body.set("DatabaseName", database_name);
    body.set("TableInput", toJSON(table_input));

    auto outcome = call("CreateTable", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));
    return {};
}

Outcome<void> Client::deleteTable(const String & database_name, const String & name) const
{
    Poco::JSON::Object body;
    body.set("DatabaseName", database_name);
    body.set("Name", name);

    auto outcome = call("DeleteTable", body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));
    return {};
}

Outcome<void> Client::updateTable(
    const String & database_name, const TableInput & table_input, const String & version_id, bool & request_was_retried) const
{
    Poco::JSON::Object body;
    body.set("DatabaseName", database_name);
    body.set("TableInput", toJSON(table_input));
    body.set("VersionId", version_id);

    auto outcome = call("UpdateTable", body, &request_was_retried);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));
    return {};
}

Poco::JSON::Object::Ptr Client::toJSON(const TableInput & table_input)
{
    Poco::JSON::Object::Ptr res = new Poco::JSON::Object;
    res->set("Name", table_input.name);
    if (!table_input.description.empty())
        res->set("Description", table_input.description);
    if (!table_input.owner.empty())
        res->set("Owner", table_input.owner);
    if (table_input.retention)
        res->set("Retention", *table_input.retention);
    if (!table_input.table_type.empty())
        res->set("TableType", table_input.table_type);
    res->set("Parameters", Glue::toJSON(table_input.parameters));

    /// A copy, because the object can belong to a table that the caller still uses.
    /// The members of the copy are replaced, and the objects inside the members are not changed.
    Poco::JSON::Object::Ptr storage_descriptor = table_input.storage_descriptor
        ? new Poco::JSON::Object(*table_input.storage_descriptor)
        : new Poco::JSON::Object;
    storage_descriptor->set("Location", table_input.location);
    storage_descriptor->set("Columns", Glue::toJSON(table_input.columns));
    res->set("StorageDescriptor", storage_descriptor);

    if (table_input.partition_keys)
        res->set("PartitionKeys", table_input.partition_keys);

    return res;
}

Table Client::tableFromJSON(const Poco::JSON::Object::Ptr & object)
{
    Table res;
    if (!object)
        return res;

    res.name = getString(object, "Name");
    res.description = getString(object, "Description");
    res.owner = getString(object, "Owner");
    res.table_type = getString(object, "TableType");
    if (object->has("Retention") && !object->isNull("Retention"))
        res.retention = object->getValue<Int64>("Retention");
    if (object->has("VersionId") && !object->isNull("VersionId"))
        res.version_id = object->getValue<String>("VersionId");
    res.parameters = parametersFromJSON(object->getObject("Parameters"));

    res.storage_descriptor = object->getObject("StorageDescriptor");
    if (res.storage_descriptor)
    {
        res.location = getString(res.storage_descriptor, "Location");
        res.columns = columnsFromJSON(res.storage_descriptor->getArray("Columns"));
    }
    res.partition_keys = object->getArray("PartitionKeys");

    return res;
}

}

#endif
