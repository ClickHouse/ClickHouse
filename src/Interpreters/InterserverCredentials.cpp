#include <Interpreters/InterserverCredentials.h>
#include <Server/HTTP/HTTPServerRequest.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/StringUtils.h>
#include <Poco/Exception.h>
#include <Poco/Net/HTTPBasicCredentials.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int REQUIRED_PASSWORD;
}

void InterserverCredentials::checkBasicAuthentication(const HTTPServerRequest & request, const InterserverCredentials * server_credentials)
{
    if (!server_credentials)
    {
        if (request.hasCredentials())
            throw Exception(ErrorCodes::REQUIRED_PASSWORD, "Client requires HTTP Basic authentication, but server doesn't provide it");
        return;
    }

    CheckResult result;
    if (!request.hasCredentials())
        result = server_credentials->isValidUser("", "");
    else
    {
        String scheme;
        String info;
        request.getCredentials(scheme, info);
        if (scheme != "Basic")
            throw Exception(ErrorCodes::REQUIRED_PASSWORD, "Server requires HTTP Basic authentication but client provides another method");

        std::optional<Poco::Net::HTTPBasicCredentials> credentials;
        try
        {
            credentials.emplace(info);
        }
        catch (const Poco::DataFormatException &)
        {
            throw Exception(ErrorCodes::REQUIRED_PASSWORD, "Malformed credentials in the `Authorization` HTTP header for the `Basic` scheme");
        }
        result = server_credentials->isValidUser(credentials->getUsername(), credentials->getPassword());
    }
    if (!result.second)
        throw Exception(ErrorCodes::REQUIRED_PASSWORD, "{}", result.first);
}

std::unique_ptr<InterserverCredentials>
InterserverCredentials::make(const Poco::Util::AbstractConfiguration & config, const std::string & root_tag)
{
    if (config.has("user") && !config.has("password"))
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "Configuration parameter interserver_http_credentials.password can't be empty");

    if (!config.has("user") && config.has("password"))
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
                        "Configuration parameter interserver_http_credentials.user can't be empty if user specified");

    /// They both can be empty
    auto user = config.getString(root_tag + ".user", "");
    SecretString password(config.getString(root_tag + ".password", ""));

    auto store = parseCredentialsFromConfig(user, password, config, root_tag);

    return std::make_unique<InterserverCredentials>(user, password, store);
}

InterserverCredentials::CurrentCredentials InterserverCredentials::parseCredentialsFromConfig(
    const std::string & current_user_,
    const SecretString & current_password_,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & root_tag)
{
    auto log = getLogger("InterserverCredentials");
    CurrentCredentials store;
    store.emplace_back(current_user_, current_password_);
    if (config.getBool(root_tag + ".allow_empty", false))
    {
        LOG_DEBUG(log, "Allowing empty credentials");
        /// Allow empty credential to support migrating from no auth
        store.emplace_back("", "");
    }

    Poco::Util::AbstractConfiguration::Keys old_users;
    config.keys(root_tag, old_users);

    for (const auto & user_key : old_users)
    {
        if (startsWith(user_key, "old"))
        {
            std::string full_prefix = root_tag + "." + user_key;
            std::string old_user_name = config.getString(full_prefix + ".user");
            LOG_DEBUG(log, "Adding credentials for old user {}", old_user_name);

            SecretString old_user_password(config.getString(full_prefix + ".password"));

            store.emplace_back(old_user_name, old_user_password);
        }
    }

    return store;
}

InterserverCredentials::CheckResult InterserverCredentials::isValidUser(const UserWithPassword & credentials) const
{
    auto itr = std::find(all_users_store.begin(), all_users_store.end(), credentials);

    if (itr == all_users_store.end())
    {
        if (credentials.first.empty())
            return {"Server requires HTTP Basic authentication, but client doesn't provide it", false};

        return {"Incorrect user or password in HTTP basic authentication: " + credentials.first, false};
    }

    return {"", true};
}

bool InterserverCredentials::acceptsEmptyPassword() const
{
    return std::ranges::any_of(all_users_store, [](const UserWithPassword & credentials) { return credentials.second.empty(); });
}

InterserverCredentials::CheckResult InterserverCredentials::isValidUser(std::string_view user, std::string_view password) const
{
    return isValidUser(UserWithPassword(std::string(user), SecretString(password)));
}

}
