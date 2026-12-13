//
// ParserEngine.cpp
//
// Library: XML
// Package: XML
// Module:  ParserEngine
//
// Copyright (c) 2004-2007, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/XML/ParserEngine.h"
#include "Poco/XML/XMLException.h"
#include "Poco/SAX/AttributesImpl.h"
#include "Poco/SAX/ContentHandler.h"
#include "Poco/SAX/LexicalHandler.h"
#include "Poco/SAX/ErrorHandler.h"
#include "Poco/SAX/InputSource.h"
#include "Poco/SAX/SAXException.h"
#include "Poco/TextEncoding.h"
#include <Common/XML/Parser.h>
#include <algorithm>
#include <istream>


namespace Poco {
namespace XML {


namespace
{


class StreamInput: public DB::XML::IInput
{
public:
	explicit StreamInput(std::istream& istr):
		_istr(istr)
	{
	}

	size_t read(char* to, size_t size) override
	{
		if (!_istr.good()) return 0;
		_istr.read(to, static_cast<std::streamsize>(size));
		return static_cast<size_t>(_istr.gcount());
	}

private:
	std::istream& _istr;
};


class Handler: public DB::XML::IHandler
	/// Passes what the parser finds to the SAX handlers.
{
public:
	Handler(ContentHandler* pContentHandler, LexicalHandler* pLexicalHandler, bool namespaces, bool namespacePrefixes):
		_pContentHandler(pContentHandler),
		_pLexicalHandler(pLexicalHandler),
		_namespaces(namespaces),
		_namespacePrefixes(namespacePrefixes)
	{
		_attrs.reserve(32);
	}

	void startElement(const DB::XML::Name& name, std::span<const DB::XML::Attribute> attributes) override
	{
		if (!_pContentHandler) return;

		_attrs.clear();
		for (const auto& attribute: attributes)
		{
			AttributesImpl::Attribute& attr = _attrs.addAttribute();
			if (_namespaces)
			{
				attr.namespaceURI.assign(attribute.name.namespace_uri);
				attr.localName.assign(attribute.name.local_name);
			}
			if (!_namespaces || _namespacePrefixes)
				attr.qname.assign(attribute.name.qualified_name);
			attr.value.assign(attribute.value);
			attr.specified = true;
		}
		setName(name);
		_pContentHandler->startElement(_uri, _local, _qname, _attrs);
	}

	void endElement(const DB::XML::Name& name) override
	{
		if (!_pContentHandler) return;

		setName(name);
		_pContentHandler->endElement(_uri, _local, _qname);
	}

	void characters(std::string_view text) override
	{
		if (!_pContentHandler) return;

		while (!text.empty())
		{
			size_t length = std::min(text.size(), MAX_LENGTH);
			_pContentHandler->characters(text.data(), 0, static_cast<int>(length));
			text.remove_prefix(length);
		}
	}

	void processingInstruction(std::string_view target, std::string_view data) override
	{
		if (_pContentHandler)
			_pContentHandler->processingInstruction(XMLString(target), XMLString(data));
	}

	void comment(std::string_view text) override
	{
		if (!_pLexicalHandler) return;

		if (text.size() > MAX_LENGTH)
			throw XMLException("Comment is too long");
		_pLexicalHandler->comment(text.data(), 0, static_cast<int>(text.size()));
	}

	void startCDATA() override
	{
		if (_pLexicalHandler)
			_pLexicalHandler->startCDATA();
	}

	void endCDATA() override
	{
		if (_pLexicalHandler)
			_pLexicalHandler->endCDATA();
	}

	void startDocumentType(std::string_view name, std::string_view publicId, std::string_view systemId) override
	{
		if (_pLexicalHandler)
			_pLexicalHandler->startDTD(XMLString(name), XMLString(publicId), XMLString(systemId));
	}

	void endDocumentType() override
	{
		if (_pLexicalHandler)
			_pLexicalHandler->endDTD();
	}

	void startPrefixMapping(std::string_view prefix, std::string_view uri) override
	{
		if (_pContentHandler)
			_pContentHandler->startPrefixMapping(XMLString(prefix), XMLString(uri));
	}

	void endPrefixMapping(std::string_view prefix) override
	{
		if (_pContentHandler)
			_pContentHandler->endPrefixMapping(XMLString(prefix));
	}

private:
	void setName(const DB::XML::Name& name)
	{
		if (_namespaces)
		{
			_uri.assign(name.namespace_uri);
			_local.assign(name.local_name);
		}
		if (!_namespaces || _namespacePrefixes)
			_qname.assign(name.qualified_name);
	}

	/// The lengths in the SAX interfaces are of the int type.
	static constexpr size_t MAX_LENGTH = 0x40000000;

	ContentHandler* _pContentHandler;
	LexicalHandler* _pLexicalHandler;
	bool _namespaces;
	bool _namespacePrefixes;
	AttributesImpl _attrs;
	XMLString _uri;
	XMLString _local;
	XMLString _qname;
};


bool findEncoding(std::string_view name, DB::XML::SingleByteEncoding& encoding)
	/// The encodings that the parser does not know by itself.
{
	TextEncoding::Ptr pEncoding = TextEncoding::find(std::string(name));
	if (!pEncoding) return false;

	const TextEncoding::CharacterMap& map = pEncoding->characterMap();
	for (size_t i = 0; i < encoding.size(); ++i)
	{
		/// A value below -1 is the length of a sequence of more than one byte, which the parser does not read.
		if (map[i] < -1) return false;
		encoding[i] = map[i] < 0 ? DB::XML::invalid_code_point : static_cast<char32_t>(map[i]);
	}
	return true;
}


} // namespace


ParserEngine::ParserEngine():
	_namespaces(false),
	_namespacePrefixes(false),
	_pEntityResolver(0),
	_pDTDHandler(0),
	_pDeclHandler(0),
	_pContentHandler(0),
	_pLexicalHandler(0),
	_pErrorHandler(0),
	_pParser(0)
{
}


ParserEngine::~ParserEngine()
{
}


void ParserEngine::setNamespaces(bool namespaces, bool namespacePrefixes)
{
	_namespaces        = namespaces;
	_namespacePrefixes = namespacePrefixes;
}


void ParserEngine::setEntityResolver(EntityResolver* pResolver)
{
	_pEntityResolver = pResolver;
}


void ParserEngine::setDTDHandler(DTDHandler* pDTDHandler)
{
	_pDTDHandler = pDTDHandler;
}


void ParserEngine::setDeclHandler(DeclHandler* pDeclHandler)
{
	_pDeclHandler = pDeclHandler;
}


void ParserEngine::setContentHandler(ContentHandler* pContentHandler)
{
	_pContentHandler = pContentHandler;
}


void ParserEngine::setLexicalHandler(LexicalHandler* pLexicalHandler)
{
	_pLexicalHandler = pLexicalHandler;
}


void ParserEngine::setErrorHandler(ErrorHandler* pErrorHandler)
{
	_pErrorHandler = pErrorHandler;
}


void ParserEngine::parse(InputSource* pInputSource)
{
	std::istream* pStream = pInputSource->getCharacterStream();
	if (!pStream) pStream = pInputSource->getByteStream();
	if (!pStream) throw XMLException("Input source has no stream");

	StreamInput input(*pStream);
	parse(input, pInputSource->getPublicId(), pInputSource->getSystemId());
}


void ParserEngine::parse(const char* pBuffer, std::size_t size)
{
	DB::XML::MemoryInput input(std::string_view(pBuffer, size));
	parse(input, XMLString(), XMLString());
}


void ParserEngine::parse(DB::XML::IInput& input, const XMLString& publicId, const XMLString& systemId)
{
	Handler handler(_pContentHandler, _pLexicalHandler, _namespaces, _namespacePrefixes);

	DB::XML::ParserSettings settings;
	settings.namespaces = _namespaces;
	settings.unknown_encoding_handler = findEncoding;
	DB::XML::Parser parser(input, handler, settings);

	struct Scope
		/// The locator refers to the parser only while it exists.
	{
		Scope(ParserEngine& engine, DB::XML::Parser& parser, const XMLString& publicId, const XMLString& systemId):
			_engine(engine)
		{
			_engine._pParser  = &parser;
			_engine._publicId = publicId;
			_engine._systemId = systemId;
		}

		~Scope()
		{
			_engine._pParser = 0;
		}

		ParserEngine& _engine;
	};
	Scope scope(*this, parser, publicId, systemId);

	try
	{
		if (_pContentHandler) _pContentHandler->setDocumentLocator(this);
		if (_pContentHandler) _pContentHandler->startDocument();
		parser.parse();
		if (_pContentHandler) _pContentHandler->endDocument();
	}
	catch (const DB::XML::Exception& e)
	{
		SAXParseException exc(
			std::string(DB::XML::getErrorMessage(e.code)),
			publicId,
			systemId,
			static_cast<int>(e.position.line),
			static_cast<int>(e.position.column));
		if (_pErrorHandler) _pErrorHandler->error(exc);
		throw exc;
	}
}


XMLString ParserEngine::getPublicId() const
{
	return _pParser ? _publicId : XMLString();
}


XMLString ParserEngine::getSystemId() const
{
	return _pParser ? _systemId : XMLString();
}


int ParserEngine::getLineNumber() const
{
	return _pParser ? static_cast<int>(_pParser->getPosition().line) : 0;
}


int ParserEngine::getColumnNumber() const
{
	return _pParser ? static_cast<int>(_pParser->getPosition().column) : 0;
}


} } // namespace Poco::XML
