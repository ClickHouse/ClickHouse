#pragma once

#include <memory>

#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{

class RegionsHierarchies;
class RegionsNames;

}


namespace DB
{

// Default implementation of geo dictionaries loader used by native server application
class GeoDictionariesLoader
{
public:
    static std::unique_ptr<RegionsHierarchies> reloadRegionsHierarchies(const Poco::Util::AbstractConfiguration & config);
    static std::unique_ptr<RegionsNames> reloadRegionsNames(const Poco::Util::AbstractConfiguration & config);
};

}
