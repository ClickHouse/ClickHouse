//
// InputSource.h
//
// Library: XML
// Package: SAX
// Module:  SAX
//
// SAX InputSource - A single input source for an XML entity.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef SAX_InputSource_INCLUDED
#define SAX_InputSource_INCLUDED


#include "Poco/XML/XML.h"
#include "Poco/XML/XMLString.h"


namespace DB::XML
{
class IInput;
}


namespace Poco
{
namespace XML
{


    class XML_API InputSource
    /// This class allows a SAX application to encapsulate information about an input
    /// source in a single object, which may include a public identifier, a system
    /// identifier, and an input: the source of the bytes of the document
    /// (see DB::XML::IInput in src/Common/XML/InputDecoder.h in the ClickHouse source tree).
    ///
    /// There are two places that the application can deliver an input source to the
    /// parser: as the argument to the Parser.parse method, or as the return value of the
    /// EntityResolver::resolveEntity() method.
    ///
    /// The SAX parser will use the InputSource object to determine how to read XML input.
    /// If there is an input, the parser will read the document from it, autodetecting
    /// the character encoding by the byte order mark and the XML declaration.
    /// If there is no input, the parser will attempt to open the file identified
    /// by the system identifier.
    ///
    /// An InputSource object belongs to the application: the SAX parser shall never modify it in
    /// any way (it may modify a copy if necessary). The parser reads the input to its end,
    /// so applications should not attempt to re-use an input after it has been handed to a parser.
    {
    public:
        InputSource();
        /// Zero-argument default constructor.

        InputSource(const XMLString & systemId);
        /// Creates a new input source with a system identifier.
        /// Applications may use setPublicId to include a public identifier as well,
        /// or setEncoding to specify the character encoding, if known.
        ///
        /// If the system identifier is a URL, it must be fully resolved (it may not
        /// be a relative URL).

        InputSource(DB::XML::IInput & input);
        /// Creates a new input source with an input, which must exist while the document is being parsed.
        ///
        /// Application writers should use setSystemId() to tell where the document is from,
        /// and may use setPublicId to include a public identifier: both are provided
        /// as part of the location information.

        ~InputSource();
        /// Destroys the InputSource.

        void setPublicId(const XMLString & publicId);
        /// Set the public identifier for this input source.
        ///
        /// The public identifier is always optional: if the application writer includes one,
        /// it will be provided as part of the location information.

        void setSystemId(const XMLString & systemId);
        /// Set the system identifier for this input source.
        ///
        /// The system identifier is optional if there is an input,
        /// but it is still useful to provide one, since the application can use it to resolve
        /// relative URIs and it is included in error messages and warnings (the parser will
        /// attempt to open the file only if there is no input specified).
        ///
        /// If the application knows the character encoding of the object pointed to by the system
        /// identifier, it can register the encoding using the setEncoding method.
        ///
        /// If the system identifier is a URL, it must be fully resolved (it may not be a relative URL).

        const XMLString & getPublicId() const;
        /// Get the public identifier for this input source.

        const XMLString & getSystemId() const;
        /// Get the system identifier for this input source.

        void setInput(DB::XML::IInput & input);
        /// Set the input for this input source. It must exist while the document is being parsed.
        /// The SAX parser will use the input in preference to opening the file
        /// identified by the system identifier itself.

        DB::XML::IInput * getInput() const;
        /// Get the input for this input source.

        void setEncoding(const XMLString & encoding);
        /// Set the character encoding, if known.
        /// The encoding must be a string acceptable for an XML encoding declaration
        /// (see section 4.3.3 of the XML 1.0 recommendation).

        const XMLString & getEncoding() const;
        /// Get the character encoding for an input or URI.

    private:
        XMLString _publicId;
        XMLString _systemId;
        XMLString _encoding;
        DB::XML::IInput * _pInput;
    };


    //
    // inlines
    //
    inline const XMLString & InputSource::getPublicId() const
    {
        return _publicId;
    }


    inline const XMLString & InputSource::getSystemId() const
    {
        return _systemId;
    }


    inline const XMLString & InputSource::getEncoding() const
    {
        return _encoding;
    }


    inline DB::XML::IInput * InputSource::getInput() const
    {
        return _pInput;
    }


}
} // namespace Poco::XML


#endif // SAX_InputSource_INCLUDED
