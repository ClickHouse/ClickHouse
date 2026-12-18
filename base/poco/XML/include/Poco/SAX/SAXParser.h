//
// SAXParser.h
//
// Library: XML
// Package: SAX
// Module:  SAX
//
// Implementation of the XMLReader interface.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef SAX_SAXParser_INCLUDED
#define SAX_SAXParser_INCLUDED


#include "Poco/SAX/XMLReader.h"
#include "Poco/XML/ParserEngine.h"
#include "Poco/XML/XML.h"


namespace Poco
{
namespace XML
{


    class XML_API SAXParser : public XMLReader
    /// This class provides a SAX2 (Simple API for XML) interface to
    /// the XML parser (see ParserEngine).
    /// The following SAX2 features and properties are supported:
    ///   * http://xml.org/sax/features/namespaces
    ///   * http://xml.org/sax/features/namespace-prefixes
    ///   * http://xml.org/sax/properties/lexical-handler
    ///   * http://xml.org/sax/properties/declaration-handler
    ///
    /// The parser does not read document type definitions and external entities,
    /// so the following features can only be turned off, which they are:
    ///   * http://xml.org/sax/features/external-general-entities
    ///   * http://xml.org/sax/features/external-parameter-entities
    /// For the same reason nothing is ever reported to the DTDHandler and
    /// to the declaration handler, and the EntityResolver is never asked.
    {
    public:
        SAXParser();
        /// Creates an SAXParser.

        ~SAXParser();
        /// Destroys the SAXParser.

        /// XMLReader
        void setEntityResolver(EntityResolver * pResolver);
        EntityResolver * getEntityResolver() const;
        void setDTDHandler(DTDHandler * pDTDHandler);
        DTDHandler * getDTDHandler() const;
        void setContentHandler(ContentHandler * pContentHandler);
        ContentHandler * getContentHandler() const;
        void setErrorHandler(ErrorHandler * pErrorHandler);
        ErrorHandler * getErrorHandler() const;
        void setFeature(const XMLString & featureId, bool state);
        bool getFeature(const XMLString & featureId) const;
        void setProperty(const XMLString & propertyId, const XMLString & value);
        void setProperty(const XMLString & propertyId, void * value);
        void * getProperty(const XMLString & propertyId) const;
        void parse(InputSource * pSource);
        void parse(const XMLString & systemId);
        void parseMemoryNP(const char * xml, std::size_t size);

        /// Extensions
        void parseString(const std::string & xml);

    protected:
        void setupParse();

    private:
        ParserEngine _engine;
        bool _namespaces;
        bool _namespacePrefixes;
    };


}
} // namespace Poco::XML


#endif // SAX_SAXParser_INCLUDED
