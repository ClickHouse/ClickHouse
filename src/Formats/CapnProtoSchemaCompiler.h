#pragma once

#include <Formats/CapnProtoSchema.h>

#include <optional>

namespace DB
{

namespace CapnProto
{

/// Reads the schema file `schema_path` from the directory `schema_directory` along with the files it imports,
/// checks it, calculates the layout of its structs, and returns the struct with the name `message_name`.
/// The struct and the types it refers to are created in `storage`, which must be empty and must outlive them.
/// When `schema_content` is set, it is the text of the file `schema_path`, and that file is not read from the directory.
/// The files it imports are still read from there.
///
/// The files are read and the declarations are checked in this call. What is left for later is the fields of the structs:
/// they are created when they are asked for the first time (see `IStructFieldsSource`), which can throw
/// if the schema is nested too deeply or uses too many different parameters of generic structs.
///
/// What is not supported, because it does not change the encoding of messages: annotations, constants
/// and default values of fields are parsed and ignored (a field that is absent from a message is zero or empty),
/// and so are the methods of interfaces. An imported file is read only if a type from it is used.
const StructSchema & compileSchema(
    const String & schema_directory,
    const String & schema_path,
    const std::optional<String> & schema_content,
    const String & message_name,
    SchemaStorage & storage);

}

}
