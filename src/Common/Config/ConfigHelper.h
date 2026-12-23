#pragma once

#include <Poco/AutoPtr.h>
#include <string>
#include <string_view>


namespace Poco::Util
{
    class AbstractConfiguration;
    class XMLConfiguration;
}


namespace DB::ConfigHelper
{

/// Clones a configuration.
/// NOTE: This function assumes the source configuration doesn't have items having both children and a value
/// (i.e. items like "<test>value<child1/></test>").
Poco::AutoPtr<Poco::Util::AbstractConfiguration> clone(const Poco::Util::AbstractConfiguration & src);

Poco::AutoPtr<Poco::Util::AbstractConfiguration> createEmpty();

/// Creates a configuration from the text of an XML document, in the way `Poco::Util::XMLConfiguration` loads a file.
Poco::AutoPtr<Poco::Util::XMLConfiguration> createFromXMLString(std::string_view xml);

/// The behavior is like `config.getBool(key, default_)`,
/// except when the tag is empty (aka. self-closing), `empty_as` will be used instead of throwing Poco::Exception.
bool getBool(const Poco::Util::AbstractConfiguration & config, const std::string & key, bool default_ = false, bool empty_as = true);

}
