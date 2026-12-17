#pragma once

/// `impl/FileStream.cc` of Avro includes "Windows.h". The header of mingw-w64 is `windows.h`,
/// and the Windows build is a cross-build on a case-sensitive file system.
///
/// `#include_next`, so that on a file system that is not case-sensitive, where this file is
/// found by the name `windows.h` as well, the header of mingw-w64 is still the one included.
#include_next <windows.h>
