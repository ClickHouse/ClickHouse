#pragma once

/** The types and the macros of the configuration header of zlib, for the API in zlib.h. */

#ifndef ZCONF_H
#define ZCONF_H

#include <stddef.h>
#include <sys/types.h> // IWYU pragma: keep

/* The maximum values of the parameters of deflateInit2: 32 KiB of the window, and the memory level (which is ignored). */
#define MAX_MEM_LEVEL 9
#define MAX_WBITS 15
#define DEF_MEM_LEVEL 8

#ifndef ZEXTERN
#    define ZEXTERN extern
#endif
#ifndef ZEXPORT
#    define ZEXPORT
#endif
#ifndef ZEXPORTVA
#    define ZEXPORTVA
#endif
#ifndef FAR
#    define FAR
#endif
#ifndef OF
#    define OF(args) args
#endif
#ifndef z_const
#    define z_const const
#endif

typedef unsigned char Byte;
typedef unsigned int uInt;
typedef unsigned long uLong;

typedef Byte Bytef;
typedef char charf;
typedef int intf;
typedef uInt uIntf;
typedef uLong uLongf;

typedef void const * voidpc;
typedef void * voidpf;
typedef void * voidp;

typedef unsigned int z_crc_t;
typedef size_t z_size_t;

#ifndef z_off_t
#    define z_off_t off_t
#endif
#ifndef z_off64_t
#    define z_off64_t off_t
#endif

#endif /* ZCONF_H */
