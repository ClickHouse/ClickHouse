//
// PurgeStrategy.cpp
//
// Library: Foundation
// Package: Logging
// Module:  FileChannel
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/PurgeStrategy.h"
#include "Poco/Path.h"
#include "Poco/DirectoryIterator.h"
#include "Poco/Timestamp.h"
#include <filesystem>


namespace Poco {


namespace
{
	/// With nanoseconds: `File::getLastModified` has whole seconds, and the archives of a log that rotates often share them.
	/// An archive has the time of its last line (the compression keeps it), so the oldest archive has the smallest time.
	std::filesystem::file_time_type lastModified(const File& file)
	{
		return std::filesystem::last_write_time(file.path());
	}
}


//
// PurgeStrategy
//


PurgeStrategy::PurgeStrategy()
{
}


PurgeStrategy::~PurgeStrategy()
{
}


void PurgeStrategy::list(const std::string& path, std::vector<File>& files)
{
	Path p(path);
	p.makeAbsolute();
	Path parent = p.parent();
	std::string baseName = p.getFileName();
	/// With stream compression the live log file is "<path>.lz4" (see CompressedLogFile).
	/// It matches the archive prefix below, but it is not an archive and must never be purged.
	const std::string live_compressed_name = baseName + ".lz4";
	baseName.append(".");

	DirectoryIterator it(parent);
	DirectoryIterator end;
	while (it != end)
	{
		if (it.name().compare(0, baseName.size(), baseName) == 0
			&& it.name() != live_compressed_name
			&& it.name().find(".incomplete") == std::string::npos)
		{
			files.push_back(*it);
		}
		++it;
	}
}


//
// PurgeByAgeStrategy
//


PurgeByAgeStrategy::PurgeByAgeStrategy(const Timespan& age): _age(age)
{
}


PurgeByAgeStrategy::~PurgeByAgeStrategy()
{
}


void PurgeByAgeStrategy::purge(const std::string& path)
{
	std::vector<File> files;
	list(path, files);
	for (std::vector<File>::iterator it = files.begin(); it != files.end(); ++it)
	{
		if (it->getLastModified().isElapsed(_age.totalMicroseconds()))
		{
			it->remove();
		}
	}
}


//
// PurgeByCountStrategy
//


PurgeByCountStrategy::PurgeByCountStrategy(int count): _count(count)
{
	poco_assert(count > 0);
}


PurgeByCountStrategy::~PurgeByCountStrategy()
{
}


void PurgeByCountStrategy::purge(const std::string& path)
{
	std::vector<File> files;
	list(path, files);
	while (files.size() > _count)
	{
		std::vector<File>::iterator it = files.begin();
		std::vector<File>::iterator purgeIt = it;
		auto purgeTS = lastModified(*purgeIt);
		++it;
		while (it != files.end())
		{
			auto md = lastModified(*it);
			if (md <= purgeTS)
			{
				purgeTS = md;
				purgeIt = it;
			}
			++it;
		}
		purgeIt->remove();
		files.erase(purgeIt);
	}
}


void PurgeOneFileStrategy::purge(const std::string& path)
{
	std::vector<File> files;
	list(path, files);

    if (files.empty())
    {
        /// In stream compression mode the live file is "<path>.lz4", so "path" may not exist.
        File file(path);
        if (file.exists())
            file.setSize(0);
        return;
    }

    auto purge_it = files.begin();
    auto it = files.begin();
    for (++it; it != files.end(); ++it)
        if (lastModified(*it) < lastModified(*purge_it))
            purge_it = it;

	purge_it->remove();
}



} // namespace Poco
