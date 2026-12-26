#pragma once

#include <base/types.h>
#include <IO/ReadBuffer.h>
#include <Poco/JSON/Object.h>

namespace DB
{
    Poco::JSON::Object::Ptr parseElasticsearchJSONObject(const String & data);
    Poco::JSON::Object::Ptr readElasticsearchJSONObject(ReadBuffer & in);
}
