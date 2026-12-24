#pragma once

#include <base/types.h>
#include <Poco/DOM/Document.h>
#include <Poco/DOM/AutoPtr.h>


namespace DB
{

/// Loads a YAML configuration into the XML tree of a configuration.
class YAMLParser
{
public:
    static Poco::AutoPtr<Poco::XML::Document> parse(const String & path);

    /// Parse YAML directly from a string (for example, the contents of a ZooKeeper node referenced
    /// by a structural `<include from_zk=.../>`).
    static Poco::AutoPtr<Poco::XML::Document> parseString(const String & yaml);
};

}
