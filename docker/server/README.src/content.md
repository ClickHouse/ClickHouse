# ClickHouse Server Docker Image

## What is ClickHouse?

%%LOGO%%

ClickHouse is an open-source column-oriented DBMS (columnar database management system) for online analytical processing (OLAP) that allows users to generate analytical reports using SQL queries in real-time.

ClickHouse works 100-1000x faster than traditional database management systems, and processes hundreds of millions to over a billion rows and tens of gigabytes of data per server per second. With a widespread user base around the globe, the technology has received praise for its reliability, ease of use, and fault tolerance.

For more information and documentation see https://clickhouse.com/.

## Versions

-	The `latest` tag points to the latest release of the latest stable branch.
-	Branch tags like `22.2` point to the latest release of the corresponding branch.
-	Full version tags like `22.2.3` and `22.2.3.5` point to the corresponding release.
-	Starting with ClickHouse 26.12, tags without a suffix use an [image without a shell](#image-without-a-shell) built `FROM scratch`. Earlier releases use Ubuntu.
<!-- docker-official-library:off -->
<!-- This is not related to the docker official library, remove it before commit to https://github.com/docker-library/docs -->
-	The tag `head` is built from the latest commit to the default branch.
-	Each tag has optional `-ubuntu` suffix for the image built on top of `ubuntu`, with a shell and the usual tools.
-	Each tag has optional `-alpine` suffix to reflect that it's built on top of `alpine`.
<!-- REMOVE UNTIL HERE -->
<!-- docker-official-library:on -->

### Compatibility

-	The amd64 image requires support for the [x86-64-v3 microarchitecture level](https://en.wikipedia.org/wiki/X86-64#Microarchitecture_levels) (AVX2, BMI1, BMI2, F16C, FMA, LZCNT, MOVBE, XSAVE). Virtually all x86 CPUs after 2015 support x86-64-v3.
-	The arm64 image requires support for the [ARMv8.2-A architecture](https://en.wikipedia.org/wiki/AArch64#ARMv8.2-A) and additionally the Load-Acquire RCpc register. The register is optional in version ARMv8.2-A and mandatory in [ARMv8.3-A](https://en.wikipedia.org/wiki/AArch64#ARMv8.3-A). Supported in Graviton >=2, Azure and GCP instances. Examples for unsupported devices are Raspberry Pi 4 (ARMv8.0-A) and Jetson AGX Xavier/Orin (ARMv8.2-A).
-	Since the ClickHouse 24.11 Ubuntu images started using `ubuntu:22.04` as their base image. It requires docker version >= `20.10.10` containing [patch](https://github.com/moby/moby/commit/977283509f75303bc6612665a04abf76ff1d2468). As a workaround you could use `docker run --security-opt seccomp=unconfined` instead, however that has security implications.
-	Since ClickHouse 27.1, the entrypoint of the Ubuntu and Alpine images is `clickhouse docker-init`, built into the binary, instead of the shell script `/entrypoint.sh`, which is no longer in the images. If you call the script yourself, call `clickhouse docker-init` with the same arguments instead. Non-executable `*.sh` init scripts are run as separate processes instead of being sourced, see [How to extend this image](#how-to-extend-this-image).

## How to use this image

### start server instance

```bash
docker run -d --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
```

By default, the server instance runs as the `default` user without a password. Without a password, the server listens only on the loopback interface inside the container, so it is accessible only from the container itself. See the **networking** section below.

### connect to it from a native client

```bash
docker run -it --rm --network=container:some-clickhouse-server --entrypoint clickhouse-client %%IMAGE%%
# OR
docker exec -it some-clickhouse-server clickhouse-client
```

More information about the [ClickHouse client](https://clickhouse.com/docs/interfaces/client/).

### connect to it using curl

```bash
echo "SELECT 'Hello, ClickHouse!'" | docker run -i --rm --network=container:some-clickhouse-server buildpack-deps:curl curl 'http://localhost:8123/?query=' -s --data-binary @-
```

More information about the [ClickHouse HTTP Interface](https://clickhouse.com/docs/interfaces/http/).

### stopping / removing the container

```bash
docker stop some-clickhouse-server
docker rm some-clickhouse-server
```

### networking

> ⚠️ Note: unless a password is set, the server listens only on the loopback interface inside the container, and the predefined user `default` does not have the network access, see "How to create default database and user on starting", "Managing `default` user" and "Listening for connections from other hosts" below

You can expose your ClickHouse running in docker by [mapping a particular port](https://docs.docker.com/config/containers/container-networking/) from inside the container using host ports:

```bash
docker run -d -p 18123:8123 -p 19000:9000 -e CLICKHOUSE_PASSWORD=changeme --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
echo 'SELECT version()' | curl 'http://localhost:18123/?password=changeme' --data-binary @-
```

`22.6.3.35`

Or by allowing the container to use [host ports directly](https://docs.docker.com/network/host/) using `--network=host` (also allows achieving better network performance):

```bash
docker run -d --network=host --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
echo 'SELECT version()' | curl 'http://localhost:8123/' --data-binary @-
```

`22.6.3.35`

> ⚠️ Note: no password is set in the example above, so the server listens only on the loopback interface of the host, and the user `default` is available only for the localhost requests

### Volumes

Typically you may want to mount the following folders inside your container to achieve persistency:

-	`/var/lib/clickhouse/` - main folder where ClickHouse stores the data
-	`/var/log/clickhouse-server/` - logs

```bash
docker run -d \
    -v "$PWD/ch_data:/var/lib/clickhouse/" \
    -v "$PWD/ch_logs:/var/log/clickhouse-server/" \
    --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
```

You may also want to mount:

-	`/etc/clickhouse-server/config.d/*.xml` - files with server configuration adjustments
-	`/etc/clickhouse-server/users.d/*.xml` - files with user settings adjustments
-	`/docker-entrypoint-initdb.d/` - folder with database initialization scripts (see below).

### Linux capabilities

ClickHouse has some advanced functionality, which requires enabling several [Linux capabilities](https://man7.org/linux/man-pages/man7/capabilities.7.html).

They are optional and can be enabled using the following [docker command-line arguments](https://docs.docker.com/engine/reference/run/#runtime-privilege-and-linux-capabilities):

```bash
docker run -d \
    --cap-add=SYS_NICE --cap-add=NET_ADMIN --cap-add=IPC_LOCK \
    --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
```

Read more in [knowledge base](https://clickhouse.com/docs/knowledgebase/configure_cap_ipc_lock_and_cap_sys_nice_in_docker).

### Resource limits

At startup, the server adjusts several of its resource limits (`ulimit`). It runs as the unprivileged `clickhouse` user, so it can raise them only up to the hard limits of the container:

-	Pending signals (`ulimit -i`). The [sampling query profiler](https://clickhouse.com/docs/operations/optimizing-performance/sampling-query-profiler) keeps a couple of timers for every thread of the server, and every timer counts towards this limit. When it is reached, the server logs warnings with `CANNOT_CREATE_TIMER` and does not profile the affected threads.
-	Threads (`ulimit -u`). The server warns if the limit is lower than 30000.
-	Open files (`ulimit -n`). The server uses `max_open_files` from its configuration, or the hard limit if it is not set.
-	The size of a core dump (`ulimit -c`). The server uses `core_dump.size_limit` from its configuration.

The limits of pending signals and of threads count all the processes of the same user on the host, including the ones in other containers.

If a hard limit of the container is too low, do one of the following. Either set the limits for the container:

```bash
docker run -d --ulimit sigpending=-1 --ulimit nproc=-1 --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
```

or add the `SYS_RESOURCE` capability, and the entrypoint raises the hard limits itself before it switches to the unprivileged `clickhouse` user:

```bash
docker run -d --cap-add=SYS_RESOURCE --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
```

Without the capability, the entrypoint still raises the soft limit of pending signals up to the hard one.

## Configuration

The container exposes port 8123 for the [HTTP interface](https://clickhouse.com/docs/interfaces/http_interface/) and port 9000 for the [native client](https://clickhouse.com/docs/interfaces/tcp/).

ClickHouse configuration is represented with a file "config.xml" ([documentation](https://clickhouse.com/docs/operations/configuration_files/))

### Start server instance with custom configuration

```bash
docker run -d --name some-clickhouse-server --ulimit nofile=262144:262144 -v /path/to/your/config.xml:/etc/clickhouse-server/config.xml %%IMAGE%%
```

The entrypoint reads the configuration file to prepare the directories and the users, and passes it to the server with `--config-file`. To use a file at another path, set the `CLICKHOUSE_CONFIG` environment variable, or override it in the server arguments after `--` (`docker run %%IMAGE%% -- --config-file=/path/in/the/container.xml`): the entrypoint reads the arguments the same way the server does. The option itself cannot be given a second time, also in its short form `-C`: the server refuses it.

### Start server as custom user

```bash
# $PWD/data/clickhouse should exist and be owned by current user
docker run --rm --user "${UID}:${GID}" --name some-clickhouse-server --ulimit nofile=262144:262144 -v "$PWD/logs/clickhouse:/var/log/clickhouse-server" -v "$PWD/data/clickhouse:/var/lib/clickhouse" %%IMAGE%%
```

When you use the image with local directories mounted, you probably want to specify the user to maintain the proper file ownership. Use the `--user` argument and mount `/var/lib/clickhouse` and `/var/log/clickhouse-server` inside the container. Otherwise, the image will complain and not start.

### Start server from root (useful in case of enabled user namespace)

```bash
docker run --rm -e CLICKHOUSE_RUN_AS_ROOT=1 --name clickhouse-server-userns -v "$PWD/logs/clickhouse:/var/log/clickhouse-server" -v "$PWD/data/clickhouse:/var/lib/clickhouse" %%IMAGE%%
```

### How to create default database and user on starting

Set `CLICKHOUSE_DB` to create a database when the container first initializes the data directory. Set `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` to configure a user. If you omit `CLICKHOUSE_USER`, the image uses the `default` user.

Since version 27.1, setting `CLICKHOUSE_PASSWORD`, or a `CLICKHOUSE_USER` other than `default`, also gives the stock `default` cluster a random `secret`. Queries over this cluster, such as `cluster('default', ...)`, then keep working. They run on the replica as the user who sent them.

With the default configuration file, the image writes a new secret to `/etc/clickhouse-server/config.d/docker-default-cluster.xml` at every start. A `default` cluster that has other replicas than this server, or its own `secret`, `user` or `password`, is left as it is. The image also adds no secret when `remote_servers` or its `default` cluster has an attribute, such as `incl` or `replace`, or comes from an `<include>`. If you change the `default` cluster while the server runs, restart the container: the secret stays until the next start.

`CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` lets the configured user create users and grant privileges. In the example below, this is `username`. When you set a non-default username or a password, SQL access management is disabled if you omit this variable or set it to `0`.

```bash
docker run --rm -e CLICKHOUSE_DB=my_database -e CLICKHOUSE_USER=username -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 -e CLICKHOUSE_PASSWORD=password -p 9000:9000/tcp %%IMAGE%%
```

#### Managing `default` user

With the stock configuration, if you use the `default` user without a password and leave `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT` unset or set it to `0`, the user retains SQL access management and can connect only from localhost.

A user without a password can connect only from localhost in the other cases as well: a user created with `CLICKHOUSE_USER` without `CLICKHOUSE_PASSWORD`, and the `default` user with `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` without `CLICKHOUSE_PASSWORD`.

`CLICKHOUSE_SKIP_USER_SETUP=1` skips user configuration even if you set a username, password, or access-management flag. With the stock configuration, this allows network connections as the `default` user without a password, so use it only when the container is not reachable from untrusted networks, or when your own configuration protects the users.

```bash
docker run --rm -e CLICKHOUSE_SKIP_USER_SETUP=1 -p 9000:9000/tcp %%IMAGE%%
```

#### Listening for connections from other hosts

The server accepts connections from other hosts only if the access is protected:

-	If a password is set with `CLICKHOUSE_PASSWORD` or `CLICKHOUSE_PASSWORD_FILE`, the server listens on all interfaces (`::` and `0.0.0.0`), and the user can connect from any host.
-	If no password is set, the server listens only on the loopback interface inside the container (`::1` and `127.0.0.1`), and the user (`default`, or the one from `CLICKHOUSE_USER`) can connect only from localhost. The server is available to `docker exec`, to the containers that share its network namespace (`--network=container:...`, the containers of the same Kubernetes pod), and, with `--network=host`, on the loopback interface of the host. Published ports and other containers, including the other servers of a cluster, cannot reach it.
-	If a mounted configuration file sets the password of the `default` user or removes the user, the server listens on all interfaces. If the `default` user has no password with your configuration files merged, that is, if the server would let it in with an empty password (`no_password`, an empty `password` or the hash of an empty password, also as one of several `auth_methods`: any of them lets the user in), the server listens only on the loopback interface, even if `CLICKHOUSE_PASSWORD` is set: a mounted file can define `default` again, after the user created from the environment variables. The same applies to the user from `CLICKHOUSE_USER`. A user that also needs a one-time password (`time_based_one_time_password`) is protected.
-	With `CLICKHOUSE_SKIP_USER_SETUP=1`, you manage the users yourself: the server listens on all interfaces, and it is up to you to make sure that no user can connect from other hosts without a password.

The wildcard addresses are in `/etc/clickhouse-server/config.d/docker_related_config.xml`, and the entrypoint of the image enables them. A `listen_host` in your own configuration files is used as is, with or without a password. If the server is started without the setup of the entrypoint, it listens only on the loopback interface unless your configuration specifies `listen_host`. This is the case with another entrypoint (for example, a custom `command` in Kubernetes), and with a command that runs `clickhouse-server` itself instead of passing only the server arguments, which start with `-`.

The entrypoint checks the users in the configuration that the server loads, also when the server arguments select another configuration file or another users file (`-- --config-file=...`, `-- --users_config=...`, `-- --user_directories...`). If the configuration has several users files, the container does not start, because the user setup can manage only one of them: set `CLICKHOUSE_SKIP_USER_SETUP=1` if your configuration protects the users. Only the `default` user and the user from `CLICKHOUSE_USER` are checked, in the configuration files: other users, and users defined elsewhere (users created with SQL), are yours to protect. The entrypoint reads the configuration files as the server does, with the encrypted elements (`encrypted_by`) decrypted, but without ZooKeeper. If it cannot read the authentication of a user that it checks, for example, a password hash or an encryption key included from ZooKeeper with `from_zk`, the server listens only on the loopback interface: set `CLICKHOUSE_SKIP_USER_SETUP=1` in this case.

## How to extend this image

To perform additional initialization in an image derived from this one, add one or more `*.sql`, `*.sql.gz`, or `*.sh` scripts under `/docker-entrypoint-initdb.d`. After the entrypoint calls `initdb`, it will run any `*.sql` and `*.sql.gz` files and any `*.sh` scripts found in that directory to do further initialization before starting the service. They run in the order of their names, compared byte by byte: digits go before uppercase letters, uppercase letters before lowercase ones, and punctuation is not ignored. Use a numeric prefix (`01-`, `02-`) if the order matters. An executable `*.sh` script is run directly, and a non-executable one is run by `bash -e -o pipefail` (by `sh -e -o pipefail` if the image has no `bash`), so it stops at the first failed command. Every script is a process of its own: the scripts are not sourced, and the variables that one of them sets are not available to the next ones. If a script fails, the container stops with an error, rather than starting without the initialization. Hidden files (the names that start with a dot) are skipped.  
Also, you can provide environment variables `CLICKHOUSE_USER` & `CLICKHOUSE_PASSWORD` that will be used for clickhouse-client during initialization. The `*.sh` scripts get them as well, with `default` as the user if it is not set, and with the password from `CLICKHOUSE_PASSWORD_FILE` if it is set there, so `clickhouse-client` in a script connects as this user.

For example, to create a database and a table, add `/docker-entrypoint-initdb.d/init-db.sql` with the following contents.

```sql
CREATE DATABASE docker;
CREATE TABLE docker.docker (x Int32) ENGINE = Log;
```

In the image without a shell, the `*.sh` scripts need a shell that you supply, as described in [Image without a shell](#image-without-a-shell).

## Kubernetes

To run ClickHouse on Kubernetes, use the official [ClickHouse Operator](https://clickhouse.com/docs/clickhouse-operator/overview). It deploys and manages ClickHouse and ClickHouse Keeper clusters through the `ClickHouseCluster` and `KeeperCluster` custom resources, and can be installed with Helm, `kubectl`, or Operator Lifecycle Manager.

## Image without a shell

The `FROM scratch` image contains the statically linked `clickhouse` binary, its configuration, CA certificates and a few system files such as `/etc/passwd`. It has no shell, package manager, shared C library or coreutils.

The logic of the entrypoint (preparing the directories, creating the user from `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD`, creating `CLICKHOUSE_DB`, running the scripts from `/docker-entrypoint-initdb.d`) is built into the binary as `clickhouse docker-init`, so it needs no shell. It is the entrypoint of the images with the `-ubuntu` and `-alpine` suffixes as well, configured with the same environment variables. The differences from these images:

-	The `*.sql` and `*.sql.gz` init scripts work as usual. For executable `*.sh` scripts, mount the interpreter named in the first line of the script. For non-executable scripts, the entrypoint runs `sh -e -o pipefail`, because the image has no `bash`. If the required shell is missing, initialization fails and the container stops, rather than starting without the initialization.
-	`docker run %%IMAGE%% <command>` and `docker exec` can run only the ClickHouse tools, such as `clickhouse-client` or `clickhouse-local`.

When you need a shell, for example for troubleshooting, mount one into the container. It has to be statically linked, such as `busybox` from the `busybox-static` package of Debian and Ubuntu:

```bash
docker run --rm -it -v /bin/busybox:/bin/sh:ro --entrypoint /bin/sh %%IMAGE%%
# Or, to add a shell to a running server, for `docker exec` and the `*.sh` init scripts:
docker run -d -v /bin/busybox:/bin/sh:ro --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
docker exec -it some-clickhouse-server /bin/sh
```
<!-- docker-official-library:off -->

Alternatively, use the image with the `-ubuntu` suffix.
<!-- docker-official-library:on -->

### User-defined functions and executable scripts

[Executable user-defined functions](https://clickhouse.com/docs/sql-reference/functions/udf#executable-user-defined-functions), the `executable` table function, the `Executable` table engine and executable dictionaries start programs from `user_scripts_path` (`/var/lib/clickhouse/user_scripts/`). The image without a shell can run only statically linked programs, because it has no shell, no interpreter such as Python, and no C library. Mount the programs and the configuration of the functions (a file matching `*_function.*ml`) into the container:

```bash
docker run -d \
    -v "$PWD/user_scripts:/var/lib/clickhouse/user_scripts:ro" \
    -v "$PWD/my_function.xml:/etc/clickhouse-server/my_function.xml:ro" \
    --name some-clickhouse-server --ulimit nofile=262144:262144 %%IMAGE%%
```
<!-- docker-official-library:off -->

For scripts, build an image on top of the image with the `-ubuntu` suffix and install the interpreter:

```dockerfile
FROM %%IMAGE%%:latest-ubuntu
RUN apt-get update \
    && apt-get install --yes --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
```
<!-- docker-official-library:on -->

The configuration of the server sets [`filesystem_isolation`](https://clickhouse.com/docs/reference/settings/server-settings/settings/other#filesystem_isolation) to `best_effort`. Docker does not let the server create the namespaces it needs unless the container has `CAP_SYS_ADMIN`, so by default the server runs without the isolation and logs a warning. If the container has `CAP_SYS_ADMIN` and its security profile allows mounting filesystems, the server isolates itself, and the interpreters, libraries and data of the scripts have to be listed in `filesystem_isolation_paths`. [Driver-based user-defined functions](https://clickhouse.com/docs/sql-reference/functions/udf#driver-based-executable-user-defined-functions) need `dynamic_user_defined_executable_functions_path` declared as `<read_write_executable>` when the isolation is in force, and need the tools that the drivers run. See [Executable UDFs with filesystem isolation](https://clickhouse.com/docs/sql-reference/functions/udf#filesystem-isolation).
