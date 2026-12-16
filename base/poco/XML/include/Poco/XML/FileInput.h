//
// FileInput.h
//
// Library: XML
// Package: XML
// Module:  FileInput
//
// Definition of the FileInput class.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef XML_FileInput_INCLUDED
#define XML_FileInput_INCLUDED


#include <string>
#include "Poco/XML/XML.h"

/// The interface of an input is in the ClickHouse source tree,
/// so this header is for the code that has it in the include path.
#include <Common/XML/InputDecoder.h>


namespace Poco
{
namespace XML
{


    class XML_API FileInput : public DB::XML::IInput
    /// An input for InputSource that reads a document from a file.
    ///
    /// The path is passed to the operating system as it is. This is the difference
    /// from a system identifier, which the parser takes for a URI or for a path
    /// that it normalizes (see SAXParser::parse()).
    {
    public:
        explicit FileInput(const std::string & path);
        /// Opens the file for reading.
        ///
        /// Throws the exception that corresponds to the error (FileNotFoundException,
        /// FileAccessDeniedException and the like) if the file cannot be opened.

        ~FileInput() override;
        /// Closes the file.

        size_t read(char * to, size_t size) override;
        /// Reads the next bytes of the file. Less than size bytes are read only at the end of the file,
        /// and the file is not read again after that.
        ///
        /// Throws the exception that corresponds to the error if the file cannot be read.

    private:
        FileInput(const FileInput &);
        FileInput & operator=(const FileInput &);

        std::string _path;
#if defined(_WIN32)
        void * _handle;
#else
        int _fd;
#endif
        bool _eof;
    };


}
} // namespace Poco::XML


#endif // XML_FileInput_INCLUDED
