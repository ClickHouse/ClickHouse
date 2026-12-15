#pragma once
#include <Common/SettingsChanges.h>

#include <exception>

namespace Poco::Net
{
class HTTPResponse;
}

namespace DB
{

class ReadBuffer;

/// Class for parsing authentication response containing session settings
class SettingsAuthResponseParser
{
    static constexpr auto settings_key = "settings";

public:
    struct Result
    {
        bool is_ok = false;
        SettingsChanges settings;
        /// Rejects the login. Not thrown by `parse`, because `HTTPAuthClient` retries a request that throws.
        std::exception_ptr settings_error;
    };

    Result parse(const Poco::Net::HTTPResponse & response, ReadBuffer * body) const;
};

}
