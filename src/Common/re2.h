#pragma once

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wzero-as-null-pointer-constant"
#pragma clang diagnostic ignored "-Wgnu-anonymous-struct"
#pragma clang diagnostic ignored "-Wnested-anon-types"
#pragma clang diagnostic ignored "-Wunused-parameter"
#pragma clang diagnostic ignored "-Wshadow-field-in-constructor"
#pragma clang diagnostic ignored "-Wdtor-name"
#pragma clang diagnostic ignored "-Wnullability-extension"
#if defined(__clang__) && __clang_major__ >= 21
#pragma clang diagnostic ignored "-Wms-bitfield-padding"
#endif
#include <re2/re2.h> // IWYU pragma: export
#include <re2/regexp.h> // IWYU pragma: export
#include <re2/walker-inl.h> // IWYU pragma: export
#pragma clang diagnostic pop
