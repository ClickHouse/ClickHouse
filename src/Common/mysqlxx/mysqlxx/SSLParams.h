#pragma once

#include <string>


namespace mysqlxx
{

/** TLS/SSL credentials of a MySQL connection.
  *
  * The `*_path` fields are paths to files on the server. They may only be specified in the server
  * configuration file, because the server opens them with its own privileges: accepting a path from
  * SQL would let anyone who is able to define a MySQL source probe the local filesystem and use
  * credentials they are not allowed to read themselves.
  *
  * The `*_pem` fields carry the literal contents of the same files. They can be specified anywhere,
  * including named collections created with SQL and query arguments, and are masked in logs and in
  * `SHOW` queries like passwords are.
  *
  * For each of the three credentials at most one of the two forms can be given.
  *
  * The files are read every time a connection is opened, so the credentials on the disk can be replaced
  * without recreating the connection pool. The contents are never written to the disk.
  */
struct SSLParams
{
    std::string ca_path;
    std::string cert_path;
    std::string key_path;

    std::string ca_pem;
    std::string cert_pem;
    std::string key_pem;

    /// Passphrase of an encrypted `key_path` / `key_pem`. Accepted from SQL and from the configuration
    /// file alike: it is a secret, not a path the server would open with its own privileges.
    std::string key_passphrase;

    [[nodiscard]] bool empty() const
    {
        return ca_path.empty() && cert_path.empty() && key_path.empty() && ca_pem.empty() && cert_pem.empty() && key_pem.empty();
    }

    /// Throws if a credential is given both as a path and as contents.
    void validate() const;
};

}
