//
// InputSource.cpp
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


#include "Poco/SAX/InputSource.h"


namespace Poco {
namespace XML {


InputSource::InputSource():
	_pInput(0)
{
}


InputSource::InputSource(const XMLString& systemId):
	_systemId(systemId),
	_pInput(0)
{
}


InputSource::InputSource(DB::XML::IInput& input):
	_pInput(&input)
{
}


InputSource::~InputSource()
{
}


void InputSource::setPublicId(const XMLString& publicId)
{
	_publicId = publicId;
}


void InputSource::setSystemId(const XMLString& systemId)
{
	_systemId = systemId;
}


void InputSource::setEncoding(const XMLString& encoding)
{
	_encoding = encoding;
}


void InputSource::setInput(DB::XML::IInput& input)
{
	_pInput = &input;
}


} } // namespace Poco::XML

