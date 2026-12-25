//
// String.h
//
// Library: Foundation
// Package: Core
// Module:  String
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//

#include "Poco/JSONString.h"
#include "Poco/UTF8String.h"


namespace {


void appendString(const std::string &value, std::string &out, int options)
{
	bool wrap = ((options & Poco::JSON_WRAP_STRINGS) != 0);
	bool escapeAllUnicode = ((options & Poco::JSON_ESCAPE_UNICODE) != 0);

	if (value.size() == 0)
	{
		if(wrap) out.append("\"\"", 2);
		return;
	}

	if(wrap) out.push_back('"');
	if(escapeAllUnicode)
	{
		out.append(Poco::UTF8::escape(value.begin(), value.end(), true));
	}
	else
	{
		for(std::string::const_iterator it = value.begin(), end = value.end(); it != end; ++it)
		{
			// Forward slash isn't strictly required by JSON spec, but some parsers expect it
			if((*it >= 0 && *it <= 31) || (*it == '"') || (*it == '\\') || (*it == '/'))
			{
				out.append(Poco::UTF8::escape(it, it + 1, true));
			}else out.push_back(*it);
		}
	}
	if(wrap) out.push_back('"');
}


}


namespace Poco {


std::string toJSON(const std::string& value, bool wrap)
{
	int options = (wrap ? Poco::JSON_WRAP_STRINGS : 0);
	std::string ret;
	appendString(value, ret, options);
	return ret;
}


void toJSON(const std::string& value, std::string& out, int options)
{
	if (&value == &out)
	{
		/// `appendString` grows `out` while iterating over `value`, so they must not alias.
		const std::string copy = value;
		appendString(copy, out, options);
		return;
	}
	appendString(value, out, options);
}


std::string toJSON(const std::string& value, int options)
{
	std::string ret;
	appendString(value, ret, options);
	return ret;
}


} // namespace Poco
