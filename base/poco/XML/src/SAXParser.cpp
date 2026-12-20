//
// SAXParser.cpp
//
// Library: XML
// Package: SAX
// Module:  SAX
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/SAX/SAXParser.h"
#include "Poco/SAX/SAXException.h"
#include "Poco/SAX/InputSource.h"
#include "Poco/XML/FileInput.h"
#include "Poco/Exception.h"
#include "Poco/File.h"
#include "Poco/Path.h"
#include "Poco/URI.h"


namespace Poco {
namespace XML {


namespace
{


std::string checkedPath(const Poco::Path& path)
{
	Poco::File file(path);
	if (!file.exists()) throw Poco::FileNotFoundException(path.toString());
	return path.toString();
}


std::string resolveSystemId(const std::string& pathOrURI)
	/// Returns the path of the file that a system identifier refers to.
	/// The identifier is a URI with the "file" scheme or a path, which is normalized
	/// (for example, a leading "~" is the home directory, and ".." removes
	/// the directory before it without a look at the file system).
{
	try
	{
		Poco::URI uri(pathOrURI);
		const std::string& scheme = uri.getScheme();
		if (scheme == "file")
		{
			std::string uriPath = uri.getPath();
			if (uriPath.substr(0, 2) == "./")
				uriPath.erase(0, 2);
			Poco::Path path(uriPath, Poco::Path::PATH_UNIX);
			path.setNode(uri.getHost());
			return checkedPath(path);
		}
		else if (scheme.length() <= 1) // could be Windows path
		{
			Poco::Path path;
			if (path.tryParse(pathOrURI, Poco::Path::PATH_GUESS))
				return checkedPath(path);
		}
		throw Poco::UnknownURISchemeException(pathOrURI);
	}
	catch (Poco::URISyntaxException&)
	{
		Poco::Path path;
		if (path.tryParse(pathOrURI, Poco::Path::PATH_GUESS))
			return checkedPath(path);
		else
			throw;
	}
}


} // namespace


SAXParser::SAXParser():
	_namespaces(true),
	_namespacePrefixes(false)
{
}


SAXParser::~SAXParser()
{
}


void SAXParser::setEntityResolver(EntityResolver* pResolver)
{
	_engine.setEntityResolver(pResolver);
}


EntityResolver* SAXParser::getEntityResolver() const
{
	return _engine.getEntityResolver();
}


void SAXParser::setDTDHandler(DTDHandler* pDTDHandler)
{
	_engine.setDTDHandler(pDTDHandler);
}


DTDHandler* SAXParser::getDTDHandler() const
{
	return _engine.getDTDHandler();
}


void SAXParser::setContentHandler(ContentHandler* pContentHandler)
{
	_engine.setContentHandler(pContentHandler);
}


ContentHandler* SAXParser::getContentHandler() const
{
	return _engine.getContentHandler();
}


void SAXParser::setErrorHandler(ErrorHandler* pErrorHandler)
{
	_engine.setErrorHandler(pErrorHandler);
}


ErrorHandler* SAXParser::getErrorHandler() const
{
	return _engine.getErrorHandler();
}


void SAXParser::setFeature(const XMLString& featureId, bool state)
{
	if (featureId == XMLReader::FEATURE_VALIDATION || featureId == XMLReader::FEATURE_STRING_INTERNING)
		throw SAXNotSupportedException(fromXMLString(XMLReader::FEATURE_VALIDATION));
	else if (featureId == XMLReader::FEATURE_EXTERNAL_GENERAL_ENTITIES || featureId == XMLReader::FEATURE_EXTERNAL_PARAMETER_ENTITIES)
	{
		// The parser does not read external entities.
		if (state) throw SAXNotSupportedException(fromXMLString(featureId));
	}
	else if (featureId == XMLReader::FEATURE_NAMESPACES)
		_namespaces = state;
	else if (featureId == XMLReader::FEATURE_NAMESPACE_PREFIXES)
		_namespacePrefixes = state;
	else throw SAXNotRecognizedException(fromXMLString(featureId));
}


bool SAXParser::getFeature(const XMLString& featureId) const
{
	if (featureId == XMLReader::FEATURE_VALIDATION || featureId == XMLReader::FEATURE_STRING_INTERNING)
		throw SAXNotSupportedException(fromXMLString(XMLReader::FEATURE_VALIDATION));
	else if (featureId == XMLReader::FEATURE_EXTERNAL_GENERAL_ENTITIES || featureId == XMLReader::FEATURE_EXTERNAL_PARAMETER_ENTITIES)
		return false;
	else if (featureId == XMLReader::FEATURE_NAMESPACES)
		return _namespaces;
	else if (featureId == XMLReader::FEATURE_NAMESPACE_PREFIXES)
		return _namespacePrefixes;
	else throw SAXNotRecognizedException(fromXMLString(featureId));
}


void SAXParser::setProperty(const XMLString& propertyId, const XMLString& value)
{
	if (propertyId == XMLReader::PROPERTY_DECLARATION_HANDLER || propertyId == XMLReader::PROPERTY_LEXICAL_HANDLER)
		throw SAXNotSupportedException(std::string("property does not take a string value: ") + fromXMLString(propertyId));
	else
		throw SAXNotRecognizedException(fromXMLString(propertyId));
}


void SAXParser::setProperty(const XMLString& propertyId, void* value)
{
	if (propertyId == XMLReader::PROPERTY_DECLARATION_HANDLER)
		_engine.setDeclHandler(reinterpret_cast<DeclHandler*>(value));
	else if (propertyId == XMLReader::PROPERTY_LEXICAL_HANDLER)
		_engine.setLexicalHandler(reinterpret_cast<LexicalHandler*>(value));
	else throw SAXNotRecognizedException(fromXMLString(propertyId));
}


void* SAXParser::getProperty(const XMLString& propertyId) const
{
	if (propertyId == XMLReader::PROPERTY_DECLARATION_HANDLER)
		return _engine.getDeclHandler();
	else if (propertyId == XMLReader::PROPERTY_LEXICAL_HANDLER)
		return _engine.getLexicalHandler();
	else throw SAXNotSupportedException(fromXMLString(propertyId));
}


void SAXParser::parse(InputSource* pInputSource)
{
	if (pInputSource->getInput())
	{
		setupParse();
		_engine.parse(pInputSource);
	}
	else parse(pInputSource->getSystemId());
}


void SAXParser::parse(const XMLString& systemId)
{
	setupParse();
	FileInput input(resolveSystemId(fromXMLString(systemId)));
	InputSource inputSource(input);
	inputSource.setSystemId(systemId);
	_engine.parse(&inputSource);
}


void SAXParser::parseString(const std::string& xml)
{
	parseMemoryNP(xml.data(), xml.size());
}


void SAXParser::parseMemoryNP(const char* xml, std::size_t size)
{
	setupParse();
	_engine.parse(xml, size);
}


void SAXParser::setupParse()
{
	_engine.setNamespaces(_namespaces, _namespacePrefixes);
}


} } // namespace Poco::XML
