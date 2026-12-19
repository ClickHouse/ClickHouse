#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/Document.h>

#include <vector>


/// Helpers for the XML documents of the REST and Query protocols of AWS: they are small trees of elements with text.
namespace DB::AWS::XML
{

using Node = Poco::XML::Node;
using DocumentPtr = Poco::AutoPtr<Poco::XML::Document>;

/// Returns nullptr if the text is not a well-formed document.
DocumentPtr tryParse(const String & text);

/// Throws if the text is not a well-formed document.
DocumentPtr parse(const String & text);

/// The root element of the document; nullptr if the document is nullptr.
const Node * getRoot(const DocumentPtr & document);

/// The name of an element without the namespace prefix.
String getName(const Node * node);

/// The first child element with the name; nullptr if there is none or if the node is nullptr.
const Node * getChild(const Node * node, std::string_view name);

/// All child elements with the name, in the order of the document.
VectorWithMemoryTracking<const Node *> getChildren(const Node * node, std::string_view name);

/// All child elements.
VectorWithMemoryTracking<const Node *> getChildren(const Node * node);

/// The text of an element; an empty string if the node is nullptr.
String getText(const Node * node);

/// The text of the first child element with the name; an empty string if there is none.
String getChildText(const Node * node, std::string_view name);

/// Appends `<name>value</name>` with the value escaped.
void appendElement(String & out, std::string_view name, std::string_view value);

/// Appends the text with the characters that are special in XML replaced.
void appendEscaped(String & out, std::string_view text);

}

#endif
