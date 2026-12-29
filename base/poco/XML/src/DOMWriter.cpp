//
// DOMWriter.cpp
//
// Library: XML
// Package: DOM
// Module:  DOMWriter
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//



#include "Poco/DOM/DOMWriter.h"
#include "Poco/XML/XMLWriter.h"
#include "Poco/DOM/Document.h"
#include "Poco/DOM/DocumentFragment.h"
#include "Poco/DOM/DocumentType.h"
#include "Poco/DOM/DOMException.h"
#include "Poco/DOM/DOMSerializer.h"
#include "Poco/SAX/LexicalHandler.h"
#include "Poco/XML/XMLException.h"
#include "Poco/File.h"
#include "Poco/Exception.h"
#include <algorithm>
#if defined(_WIN32)
#include "Poco/UnWindows.h"
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif


namespace Poco {
namespace XML {


namespace
{


/// More than this is not written by one call.
const std::size_t MAX_PORTION = 0x40000000;


class FileOutput
	/// Creates a file, or truncates the one that exists, and writes to it.
{
public:
#if defined(_WIN32)
	explicit FileOutput(const std::string& path):
		_path(path),
		_handle(INVALID_HANDLE_VALUE)
	{
		std::wstring utf16Path;
		FileImpl::convertPath(_path, utf16Path);
		_handle = CreateFileW(utf16Path.c_str(), GENERIC_WRITE, FILE_SHARE_READ, NULL, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
		if (_handle == INVALID_HANDLE_VALUE)
			File::handleLastError(_path);
	}

	~FileOutput()
	{
		if (_handle != INVALID_HANDLE_VALUE) CloseHandle(_handle);
	}

	void write(const std::string& data)
	{
		std::size_t pos = 0;
		while (pos < data.size())
		{
			DWORD bytesWritten = 0;
			if (!WriteFile(_handle, data.data() + pos, static_cast<DWORD>(std::min(data.size() - pos, MAX_PORTION)), &bytesWritten, NULL))
				File::handleLastError(_path);
			if (bytesWritten == 0)
				throw Poco::WriteFileException(_path);
			pos += bytesWritten;
		}
	}

	void close()
	{
		HANDLE handle = _handle;
		_handle = INVALID_HANDLE_VALUE;
		if (!CloseHandle(handle))
			File::handleLastError(_path);
	}
#else
	explicit FileOutput(const std::string& path):
		_path(path),
		_fd(-1)
	{
		_fd = ::open(_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH);
		if (_fd == -1)
			File::handleLastError(_path);
	}

	~FileOutput()
	{
		if (_fd != -1) ::close(_fd);
	}

	void write(const std::string& data)
	{
		std::size_t pos = 0;
		while (pos < data.size())
		{
			ssize_t n = ::write(_fd, data.data() + pos, std::min(data.size() - pos, MAX_PORTION));
			if (n > 0)
				pos += static_cast<std::size_t>(n);
			else if (n == 0)
				throw Poco::WriteFileException(_path);
			else if (errno != EINTR)
				File::handleLastError(_path);
		}
	}

	void close()
	{
		int fd = _fd;
		_fd = -1;
		if (::close(fd) != 0)
			File::handleLastError(_path);
	}
#endif

private:
	FileOutput(const FileOutput&);
	FileOutput& operator = (const FileOutput&);

	std::string _path;
#if defined(_WIN32)
	HANDLE _handle;
#else
	int _fd;
#endif
};


} // namespace


DOMWriter::DOMWriter():
	_pTextEncoding(0),
	_options(0),
	_indent("\t")
{
}


DOMWriter::~DOMWriter()
{
}


void DOMWriter::setEncoding(const std::string& encodingName, Poco::TextEncoding& textEncoding)
{
	_encodingName  = encodingName;
	_pTextEncoding = &textEncoding;
}


void DOMWriter::setOptions(int options)
{
	_options = options;
}


void DOMWriter::setNewLine(const std::string& newLine)
{
	_newLine = newLine;
}


void DOMWriter::setIndent(const std::string& indent)
{
	_indent = indent;
}


void DOMWriter::writeNodeToString(std::string& str, const Node* pNode)
{
	poco_check_ptr (pNode);

	bool isFragment = pNode->nodeType() != Node::DOCUMENT_NODE;

	XMLWriter writer(str, _options, _encodingName, _pTextEncoding);
	writer.setNewLine(_newLine);
	writer.setIndent(_indent);
	
	DOMSerializer serializer;
	serializer.setContentHandler(&writer);
	serializer.setDTDHandler(&writer);
	serializer.setProperty(XMLReader::PROPERTY_LEXICAL_HANDLER, static_cast<LexicalHandler*>(&writer));
	if (isFragment) writer.startFragment();
	serializer.serialize(pNode);
	if (isFragment) writer.endFragment();
}


void DOMWriter::writeNode(const std::string& systemId, const Node* pNode)
{
	/// The file is created before the node is written. If writing the node fails, the file keeps
	/// what was written before the error, so the place of the error is at the end of the file.
	FileOutput file(systemId);
	std::string str;
	try
	{
		writeNodeToString(str, pNode);
	}
	catch (...)
	{
		file.write(str);
		throw;
	}
	file.write(str);
	file.close();
}


} } // namespace Poco::XML

