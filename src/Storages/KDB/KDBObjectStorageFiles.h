#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/KDB/KDBFiles.h>


namespace DB::KDB
{

/** Makes the place of the files of a segment of a database that is in an object storage.
  * kdb+ keeps the partitions of a database there: the file `par.txt` in the directory of the database, which is local,
  * lists the URL of the segment (`s3://bucket/path`) in place of a directory, and the lists of symbols stay in that directory.
  *
  * What the scheme of a URL means is told as the `URL` table engine and the `url` table function tell it
  * (`classifyURLScheme`), and the object storage is made as the table function of that storage makes it,
  * so the settings and the credentials of the storage are found in the same way. The files are read
  * through the interface of an object storage (`IObjectStorage`), whatever storage it is.
  *
  * The URL comes from a file that everyone who can write to the directory of the database can write, so it is checked here
  * that the query is allowed to read from there: the grant of the source and the hosts that the server allows.
  */
FilesPtr makeObjectStorageFiles(const String & url, const ContextPtr & context);

}
