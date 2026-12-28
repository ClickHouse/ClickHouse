//
// RandomStream.cpp
//
// Library: Foundation
// Package: Crypt
// Module:  RandomStream
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/RandomStream.h"
#include "Poco/Error.h"
#include "Poco/Exception.h"
#include <algorithm>
#include <cerrno>
#if defined(POCO_OS_FAMILY_WINDOWS)
#include <windows.h>
#include <bcrypt.h>
#else
#include <unistd.h>
#if defined(__linux__)
#include <sys/syscall.h>
#else
#include <sys/random.h>
#endif
#endif
#if defined(__has_feature)
#if __has_feature(memory_sanitizer)
#include <sanitizer/msan_interface.h>
#define POCO_RANDOM_STREAM_MSAN 1
#endif
#endif


namespace Poco {


RandomBuf::RandomBuf(): BufferedStreamBuf(256, std::ios::in)
{
}


RandomBuf::~RandomBuf()
{
}


int RandomBuf::readFromDevice(char* buffer, std::streamsize length)
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	// The operating system's generator, as `getrandom` below.
	if (BCryptGenRandom(nullptr, reinterpret_cast<PUCHAR>(buffer), static_cast<ULONG>(length), BCRYPT_USE_SYSTEM_PREFERRED_RNG) != 0)
		throw SystemException("BCryptGenRandom failed");
	return static_cast<int>(length);
#else
	std::size_t n = 0;
	const std::size_t size = static_cast<std::size_t>(length);
	while (n < size)
	{
#if defined(__linux__)
		/// Old glibc (e.g. the ppc64le sysroot) has no `getrandom` and `getentropy`, so make the system call directly.
		const long res = ::syscall(SYS_getrandom, buffer + n, size - n, 0);
		if (res < 0)
		{
			if (errno == EINTR)
				continue;
			throw SystemException("Cannot get random bytes with getrandom: " + Error::getMessage(errno), errno);
		}
#if defined(POCO_RANDOM_STREAM_MSAN)
		/// MemorySanitizer does not know that a direct system call writes the buffer.
		__msan_unpoison(buffer + n, static_cast<std::size_t>(res));
#endif
		n += static_cast<std::size_t>(res);
#else
		/// `getentropy` returns at most 256 bytes at once.
		const std::size_t chunk = std::min<std::size_t>(size - n, 256);
		if (::getentropy(buffer + n, chunk) != 0)
		{
			if (errno == EINTR)
				continue;
			throw SystemException("Cannot get random bytes with getentropy: " + Error::getMessage(errno), errno);
		}
		n += chunk;
#endif
	}
	return static_cast<int>(n);
#endif
}


RandomIOS::RandomIOS()
{
	poco_ios_init(&_buf);
}


RandomIOS::~RandomIOS()
{
}


RandomBuf* RandomIOS::rdbuf()
{
	return &_buf;
}


RandomInputStream::RandomInputStream(): std::istream(&_buf)
{
	poco_ios_init(&_buf);
	/// Without it, `std::istream` swallows an exception of the stream buffer and only sets `badbit`,
	/// so a caller would get no random bytes without noticing.
	exceptions(std::ios::badbit);
}


RandomInputStream::~RandomInputStream()
{
}


} // namespace Poco
