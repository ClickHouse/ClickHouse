//
// ParserEngine.h
//
// Library: XML
// Package: XML
// Module:  ParserEngine
//
// Definition of the ParseEngine class.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0


#ifndef XML_ParserEngine_INCLUDED
#define XML_ParserEngine_INCLUDED


#include "Poco/SAX/Locator.h"
#include "Poco/XML/XML.h"
#include "Poco/XML/XMLStream.h"
#include "Poco/XML/XMLString.h"


namespace DB::XML
{
class Parser;
class IInput;
}


namespace Poco
{
namespace XML
{


    class InputSource;
    class EntityResolver;
    class DTDHandler;
    class DeclHandler;
    class ContentHandler;
    class LexicalHandler;
    class ErrorHandler;


    class XML_API ParserEngine : public Locator
    /// This class connects the SAX interfaces to the XML parser
    /// (see src/Common/XML/Parser.h in the ClickHouse source tree).
    /// It is strongly recommended, that you use the
    /// SAX parser classes (which are based on this
    /// class) instead of this class, since they provide
    /// a standardized, higher-level interface to the parser.
    ///
    /// The parser does not read document type definitions, so there are
    /// no entities other than the predefined ones, and nothing is ever
    /// reported to the DTDHandler and to the DeclHandler,
    /// and nothing is ever asked from the EntityResolver.
    {
    public:
        ParserEngine();
        /// Creates the parser engine.

        ~ParserEngine();
        /// Destroys the parser.

        void setNamespaces(bool namespaces, bool namespacePrefixes);
        /// Sets how the names of elements and attributes are reported:
        ///   * without namespaces, only the qualified name is reported,
        ///     and the declarations of namespaces are ordinary attributes;
        ///   * with namespaces, the namespace URI and the local name are reported,
        ///     and the qualified name as well, if namespacePrefixes is true.
        /// The default is without namespaces.

        void setEntityResolver(EntityResolver * pResolver);
        /// Allow an application to register an entity resolver.

        EntityResolver * getEntityResolver() const;
        /// Return the current entity resolver.

        void setDTDHandler(DTDHandler * pDTDHandler);
        /// Allow an application to register a DTD event handler.

        DTDHandler * getDTDHandler() const;
        /// Return the current DTD handler.

        void setDeclHandler(DeclHandler * pDeclHandler);
        /// Allow an application to register a DTD declarations event handler.

        DeclHandler * getDeclHandler() const;
        /// Return the current DTD declarations handler.

        void setContentHandler(ContentHandler * pContentHandler);
        /// Allow an application to register a content event handler.

        ContentHandler * getContentHandler() const;
        /// Return the current content handler.

        void setLexicalHandler(LexicalHandler * pLexicalHandler);
        /// Allow an application to register a lexical event handler.

        LexicalHandler * getLexicalHandler() const;
        /// Return the current lexical handler.

        void setErrorHandler(ErrorHandler * pErrorHandler);
        /// Allow an application to register an error event handler.

        ErrorHandler * getErrorHandler() const;
        /// Return the current error handler.

        void parse(InputSource * pInputSource);
        /// Parse an XML document from the given InputSource.

        void parse(const char * pBuffer, std::size_t size);
        /// Parses an XML document from the given buffer.

        // Locator
        XMLString getPublicId() const;
        /// Return the public identifier for the current document event.

        XMLString getSystemId() const;
        /// Return the system identifier for the current document event.

        int getLineNumber() const;
        /// Return the line number where the current document event starts.

        int getColumnNumber() const;
        /// Return the column number where the current document event starts.

    private:
        void parse(DB::XML::IInput & input, const XMLString & publicId, const XMLString & systemId);

        bool _namespaces;
        bool _namespacePrefixes;

        EntityResolver * _pEntityResolver;
        DTDHandler * _pDTDHandler;
        DeclHandler * _pDeclHandler;
        ContentHandler * _pContentHandler;
        LexicalHandler * _pLexicalHandler;
        ErrorHandler * _pErrorHandler;

        /// The document that is being parsed, for the Locator.
        DB::XML::Parser * _pParser;
        XMLString _publicId;
        XMLString _systemId;
    };


    //
    // inlines
    //
    inline EntityResolver * ParserEngine::getEntityResolver() const
    {
        return _pEntityResolver;
    }


    inline DTDHandler * ParserEngine::getDTDHandler() const
    {
        return _pDTDHandler;
    }


    inline DeclHandler * ParserEngine::getDeclHandler() const
    {
        return _pDeclHandler;
    }


    inline ContentHandler * ParserEngine::getContentHandler() const
    {
        return _pContentHandler;
    }


    inline LexicalHandler * ParserEngine::getLexicalHandler() const
    {
        return _pLexicalHandler;
    }


    inline ErrorHandler * ParserEngine::getErrorHandler() const
    {
        return _pErrorHandler;
    }


}
} // namespace Poco::XML


#endif // XML_ParserEngine_INCLUDED
