---
description: '在 Debian/Ubuntu Linux 上安装 ClickHouse'
keywords: ['ClickHouse', '安装', 'Docker']
sidebarTitle: 'Docker'
slug: /install/docker
title: '使用 Docker 安装 ClickHouse'
hide_title: true
doc_type: 'guide'
---

为方便阅读，下面摘录了 [Docker Hub](https://hub.docker.com/r/clickhouse/clickhouse-server/)
上的指南。可用的 Docker 镜像使用了
官方的 ClickHouse deb 软件包。

Docker pull 命令：

```bash
docker pull clickhouse/clickhouse-server
```

## 版本 {#versions}

* `latest` 标签指向最新稳定分支的最新发布版本。
* `22.2` 这类分支标签指向对应分支的最新发布版本。
* `22.2.3` 和 `22.2.3.5` 这类完整版本标签指向对应的发布版本。
* `head` 标签基于默认分支上的最新 commit 构建。
* 不带后缀的标签指向以 `FROM scratch` 构建的镜像：其中仅包含 ClickHouse 及其所需的少量系统文件，不包含命令行环境、软件包管理器或 coreutils。请参阅下文的[不含命令行环境的镜像](#image-without-a-shell)。
* 每个标签都可附带一个可选的 `-ubuntu` 后缀，表示基于 `ubuntu` 构建的镜像，该镜像包含命令行环境和常用工具，并运行命令行环境脚本 `entrypoint.sh`。
* 每个标签都可附带一个可选的 `-alpine` 后缀，表示它是基于 `alpine` 构建的。
* 每个标签都可附带一个可选的 `-distroless` 后缀，表示基于 distroless 基础镜像构建的镜像，该镜像从一开始即以 `clickhouse` 用户 (uid 101) 身份运行。

### 兼容性 {#compatibility}

* amd64 镜像要求支持 [x86-64-v3 微架构级别](https://en.wikipedia.org/wiki/X86-64#Microarchitecture_levels) (AVX2、BMI1、BMI2、F16C、FMA、LZCNT、MOVBE、XSAVE) 。几乎所有 2015 年之后的 x86 CPU 都支持 x86-64-v3。
* arm64 镜像要求支持 [ARMv8.2-A 架构](https://en.wikipedia.org/wiki/AArch64#ARMv8.2-A)，并且
  还需要支持 Load-Acquire RCpc 寄存器。该寄存器在 ARMv8.2-A 中是可选的，而在
  [ARMv8.3-A](https://en.wikipedia.org/wiki/AArch64#ARMv8.3-A) 中则是必需的。Graviton &gt;=2、Azure 和 GCP 实例均支持此特性。
  不受支持的设备示例包括 Raspberry Pi 4 (ARMv8.0-A) 和 Jetson AGX Xavier/Orin (ARMv8.2-A)。
* 从 ClickHouse 24.11 开始，Ubuntu 镜像已改为使用 `ubuntu:22.04` 作为基础镜像。它要求 docker 版本 &gt;= `20.10.10`
  且包含该 [patch](https://github.com/moby/moby/commit/977283509f75303bc6612665a04abf76ff1d2468)。作为临时变通方案，你也可以
  改用 `docker run --security-opt seccomp=unconfined`，但这会带来安全风险。

## 如何使用此镜像 {#how-to-use-image}

### 启动服务器实例 {#start-server-instance}

```bash
docker run -d --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
```

默认情况下，ClickHouse 只能通过 Docker 网络访问。请参阅下方的网络部分。

默认情况下，上述服务器实例将以无密码的 `default` 用户身份运行。

### 使用原生客户端连接 {#connect-to-it-from-native-client}

```bash
docker run -it --rm --network=container:some-clickhouse-server --entrypoint clickhouse-client clickhouse/clickhouse-server
# OR
docker exec -it some-clickhouse-server clickhouse-client
```

有关 ClickHouse 客户端的更多信息，请参阅 [ClickHouse 客户端](/zh/concepts/features/interfaces/client)。

### 使用 curl 进行连接 {#connect-to-it-using-curl}

```bash
echo "SELECT 'Hello, ClickHouse!'" | docker run -i --rm --network=container:some-clickhouse-server buildpack-deps:curl curl 'http://localhost:8123/?query=' -s --data-binary @-
```

有关 HTTP 接口的更多信息，请参阅 [ClickHouse HTTP Interface](/zh/concepts/features/interfaces/http)。

### 停止 / 删除容器 {#stopping-removing-container}

```bash
docker stop some-clickhouse-server
docker rm some-clickhouse-server
```

### 网络 {#networking}

<Note>
  预定义用户 `default` 默认不具备网络访问权限，除非为其设置了密码，
  请参见下方的“如何在启动时创建默认数据库和用户”和“管理 `default` 用户”
</Note>

你可以通过[映射特定端口](https://docs.docker.com/config/containers/container-networking/)，
使用主机端口将容器内部的端口暴露出来，从而访问在 docker 中运行的 ClickHouse：

```bash
docker run -d -p 18123:8123 -p19000:9000 -e CLICKHOUSE_PASSWORD=changeme --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
echo 'SELECT version()' | curl 'http://localhost:18123/?password=changeme' --data-binary @-
```

或者通过 `--network=host` 让容器[直接使用主机端口](https://docs.docker.com/network/host/)
(也有助于获得更好的网络性能) ：

```bash
docker run -d --network=host --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
echo 'SELECT version()' | curl 'http://localhost:8123/' --data-binary @-
```

<Note>
  上述示例中的 default 用户仅可用于来自 localhost 的请求
</Note>

### 存储卷 {#volumes}

通常，为实现持久化，你可能需要在容器中挂载以下文件夹：

* `/var/lib/clickhouse/` - ClickHouse 存储数据的主要目录
* `/var/log/clickhouse-server/` - 日志

```bash
docker run -d \
    -v "$PWD/ch_data:/var/lib/clickhouse/" \
    -v "$PWD/ch_logs:/var/log/clickhouse-server/" \
    --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
```

你可能还需要挂载：

* `/etc/clickhouse-server/config.d/*.xml` - 包含服务器配置调整的文件
* `/etc/clickhouse-server/users.d/*.xml` - 包含用户设置调整的文件
* `/docker-entrypoint-initdb.d/` - 包含数据库初始化脚本的文件夹 (见下文) 。

## Linux 能力 {#linear-capabilities}

ClickHouse 提供一些高级功能，使用这些功能需要启用若干 [Linux 能力](https://man7.org/linux/man-pages/man7/capabilities.7.html)

这些能力是可选的，可以通过以下 [docker 命令行参数](https://docs.docker.com/engine/reference/run/#runtime-privilege-and-linux-capabilities) 启用：

```bash
docker run -d \
    --cap-add=SYS_NICE --cap-add=NET_ADMIN --cap-add=IPC_LOCK \
    --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
```

更多信息，请参见[&quot;在 Docker 中配置 CAP&#95;IPC&#95;LOCK 和 CAP&#95;SYS&#95;NICE 能力&quot;](/zh/resources/support-center/knowledge-base/troubleshooting/configure-cap-ipc-lock-and-cap-sys-nice-in-docker)

## 资源限制 {#resource-limits}

服务器在启动时会调整自身的若干资源限制 (`ulimit`) 。由于服务器以非特权用户 `clickhouse` 身份运行，这些限制最多只能提高到容器的硬限制：

* 待处理信号 (`ulimit -i`) 。[采样查询分析器](/zh/concepts/features/performance/troubleshoot/sampling-query-profiler)会为服务器的每个线程维护若干计时器，每个计时器都会计入此限制。一旦达到该限制，服务器会在日志中记录带有 `CANNOT_CREATE_TIMER` 的警告，并且不再对受影响的线程进行性能分析。
* 线程 (`ulimit -u`) 。如果该限制低于 30000，服务器会发出警告。
* 打开的文件数 (`ulimit -n`) 。服务器使用其配置中的 `max_open_files`；如果未设置，则使用硬限制。
* core 转储的大小 (`ulimit -c`) 。服务器使用其配置中的 `core_dump.size_limit`。

待处理信号和线程的限制会统计主机上同一用户的所有进程，包括其他容器中的进程。

如果容器的硬限制过低，可以采用以下任一方式处理。一种是为容器设置限制：

```bash
docker run -d --ulimit sigpending=-1 --ulimit nproc=-1 --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
```

或者添加 `SYS_RESOURCE` 能力，这样入口点会先自行提高硬限制，再切换到非特权的 `clickhouse` 用户：

```bash
docker run -d --cap-add=SYS_RESOURCE --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
```

即使没有该能力，入口点仍会将待处理信号数的软限制提高到硬限制。

## 配置 {#configuration}

该容器开放 8123 端口用于 [HTTP 接口](/zh/concepts/features/interfaces/http)，开放 9000 端口用于 [原生客户端](/zh/concepts/features/interfaces/tcp)。

ClickHouse 的配置通过文件 &quot;config.xml&quot; 表示 ([文档](/zh/concepts/features/configuration/server-config/configuration-files))

### 以自定义配置启动服务器实例 {#start-server-instance-with-custom-config}

```bash
docker run -d --name some-clickhouse-server --ulimit nofile=262144:262144 -v /path/to/your/config.xml:/etc/clickhouse-server/config.xml clickhouse/clickhouse-server
```

### 以自定义用户身份启动 服务器 {#start-server-custom-user}

```bash
# $PWD/data/clickhouse should exist and be owned by current user
docker run --rm --user "${UID}:${GID}" --name some-clickhouse-server --ulimit nofile=262144:262144 -v "$PWD/logs/clickhouse:/var/log/clickhouse-server" -v "$PWD/data/clickhouse:/var/lib/clickhouse" clickhouse/clickhouse-server
```

当你使用挂载了本地目录的镜像时，通常需要指定用户，以保持正确的文件所有权。请使用 `--user` 参数，并将 `/var/lib/clickhouse` 和 `/var/log/clickhouse-server` 挂载到容器内。否则，镜像会报错并无法启动。

### 以 root 身份启动服务器 {#start-server-from-root}

当启用用户命名空间时，以 root 身份启动服务器会很有帮助。
为此，请运行：

```bash
docker run --rm -e CLICKHOUSE_RUN_AS_ROOT=1 --name clickhouse-server-userns -v "$PWD/logs/clickhouse:/var/log/clickhouse-server" -v "$PWD/data/clickhouse:/var/lib/clickhouse" clickhouse/clickhouse-server
```

### 如何在启动时创建默认数据库和用户 {#how-to-create-default-db-and-user}

设置 `CLICKHOUSE_DB`，即可在容器首次初始化数据目录时创建数据库。设置 `CLICKHOUSE_USER` 和 `CLICKHOUSE_PASSWORD` 可配置用户。如果省略 `CLICKHOUSE_USER`，镜像将使用 `default` 用户。

`CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` 允许已配置的用户创建用户并授予特权。在下面的示例中，该用户为 `username`。如果你设置了非默认用户名或密码，但省略了此变量或将其设为 `0`，则 SQL 访问管理将被禁用。

```bash
docker run --rm -e CLICKHOUSE_DB=my_database -e CLICKHOUSE_USER=username -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 -e CLICKHOUSE_PASSWORD=password -p 9000:9000/tcp clickhouse/clickhouse-server
```

#### 管理 `default` 用户 {#managing-default-user}

在默认配置下，如果使用未设置密码的 `default` 用户，且未设置 `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT` 或将其设为 `0`，则该用户仍保留 SQL 访问管理权限，但只能从 localhost 连接。

设置 `CLICKHOUSE_SKIP_USER_SETUP=1` 后，即使已设置用户名、密码或访问管理标志，也会跳过用户配置。在默认配置下，这将允许以未设置密码的 `default` 用户身份通过网络连接。

```bash
docker run --rm -e CLICKHOUSE_SKIP_USER_SETUP=1 -p 9000:9000/tcp clickhouse/clickhouse-server
```

## 如何扩展此镜像 {#how-to-extend-image}

如果要在基于此镜像派生的镜像中执行额外的初始化，请在 `/docker-entrypoint-initdb.d` 目录下添加一个或多个 `*.sql`、`*.sql.gz` 或 `*.sh` 脚本。入口点调用 `initdb` 后，会运行所有 `*.sql` 文件、执行所有可执行的 `*.sh` 脚本，并 source 该目录中找到的所有不可执行 `*.sh` 脚本，以便在服务启动前完成进一步的初始化。

<Note>
  `/docker-entrypoint-initdb.d` 目录下的脚本会按文件名字母顺序**依次执行**。如果这些脚本之间存在依赖关系 (例如，创建视图的脚本必须在创建其引用表的脚本之后运行) ，请确保文件名的排序顺序正确。
</Note>

此外，你还可以提供环境变量 `CLICKHOUSE_USER` 和 `CLICKHOUSE_PASSWORD`，初始化期间 `clickhouse-client` 会使用它们。

例如，要添加另一个用户和数据库，请将以下内容添加到 `/docker-entrypoint-initdb.d/init-db.sh`：

```bash
#!/bin/bash
set -e

clickhouse client -n <<-EOSQL
    CREATE DATABASE docker;
    CREATE TABLE docker.docker (x Int32) ENGINE = MergeTree
    ORDER BY ();
EOSQL
```

## 不含命令行环境的镜像 {#image-without-a-shell}

默认镜像 (不带后缀的标签) 基于 `FROM scratch` 构建，仅包含静态链接的 `clickhouse` 二进制文件、其配置，以及运行所需的少量系统文件：CA 证书和 `/etc/passwd`。镜像中没有命令行环境、没有软件包管理器、没有 C 库，也没有其他任何程序，因此唯一需要持续打补丁的软件就是 ClickHouse。

入口点的逻辑 (准备目录、根据 `CLICKHOUSE_USER` 和 `CLICKHOUSE_PASSWORD` 创建用户、创建 `CLICKHOUSE_DB`、运行 `/docker-entrypoint-initdb.d` 中的脚本) 以 `clickhouse docker-init` 的形式内置于二进制文件中，并通过相同的环境变量进行配置。与 `-ubuntu` 镜像相比，区别如下：

* `*.sql` 和 `*.sql.gz` 初始化脚本照常运行。`*.sh` 脚本则需要命令行环境：可执行脚本会被直接运行，不可执行的脚本则由 `sh -e` 运行 (而非通过 source 加载) ，因此会在第一个失败的命令处停止，效果与 `entrypoint.sh` 中的 `set -e` 相同。如果没有命令行环境，容器会报错并停止，而不会跳过初始化直接启动。
* `docker run clickhouse/clickhouse-server <command>` 和 `docker exec` 只能运行 ClickHouse 工具，例如 `clickhouse-client` 或 `clickhouse-local`。

如果需要命令行环境 (例如用于故障排查) ，可将其挂载到容器中。该命令行环境必须是静态链接的，例如 Debian 和 Ubuntu 中 `busybox-static` 软件包提供的 `busybox`：

```bash
docker run --rm -it -v /bin/busybox:/bin/sh:ro --entrypoint /bin/sh clickhouse/clickhouse-server
# Or, to add a shell to a running server, for `docker exec` and the `*.sh` init scripts:
docker run -d -v /bin/busybox:/bin/sh:ro --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
docker exec -it some-clickhouse-server /bin/sh
```

或者，也可以使用带有 `-ubuntu` 后缀的镜像。

### 用户自定义函数与可执行脚本 {#user-defined-functions-and-executable-scripts}

[可执行用户自定义函数](/zh/reference/functions/regular-functions/udf#executable-user-defined-functions)、[`executable`](/zh/reference/functions/table-functions/executable) 表函数、[`Executable`](/zh/reference/engines/table-engines/special/executable) 表引擎以及可执行字典都会从 `user_scripts_path` (`/var/lib/clickhouse/user_scripts/`) 启动程序。不含命令行环境的镜像只能运行静态链接的程序，因为其中既没有命令行环境，也没有 Python 等解释器和 C 库。请将这些程序及函数配置 (即匹配 `*_function.*ml` 的文件) 挂载到容器中：

```bash
docker run -d \
    -v "$PWD/user_scripts:/var/lib/clickhouse/user_scripts:ro" \
    -v "$PWD/my_function.xml:/etc/clickhouse-server/my_function.xml:ro" \
    --name some-clickhouse-server --ulimit nofile=262144:262144 clickhouse/clickhouse-server
```

如需运行脚本，请以带有 `-ubuntu` 后缀的镜像为基础构建新镜像，并安装相应的解释器：

```dockerfile
FROM clickhouse/clickhouse-server:latest-ubuntu
RUN apt-get update \
    && apt-get install --yes --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
```

服务器配置将 [`filesystem_isolation`](/zh/reference/settings/server-settings/settings/other#filesystem_isolation) 设置为 `best_effort`。除非容器具有 `CAP_SYS_ADMIN`，否则 Docker 不允许服务器创建所需的命名空间，因此默认情况下，服务器会在未启用隔离的情况下运行，并记录一条警告。如果容器具有 `CAP_SYS_ADMIN`，且其安全 profile 允许挂载文件系统，服务器就会启用自身隔离，此时必须在 `filesystem_isolation_paths` 中列出脚本所用的解释器、库和数据。隔离生效时，[基于驱动程序的用户自定义函数](/zh/reference/functions/regular-functions/udf#driver-based-executable-user-defined-functions)要求将 `dynamic_user_defined_executable_functions_path` 声明为 `<read_write_executable>`，并且需要提供驱动程序所调用的工具。请参阅[启用文件系统隔离的可执行用户定义函数](/zh/reference/functions/regular-functions/udf#filesystem-isolation)。