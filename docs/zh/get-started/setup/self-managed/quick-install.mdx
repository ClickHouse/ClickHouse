---
description: '使用 curl 安装脚本快速安装 ClickHouse'
keywords: ['ClickHouse', '安装', '快速', 'curl', 'windows']
sidebarTitle: '快速安装'
slug: /install/quick-install
title: '快速安装'
hide_title: true
doc_type: 'guide'
---

如果你不需要在生产环境中安装 ClickHouse，可以使用 curl 运行安装脚本。该脚本会自动为你的操作系统选择合适的可执行文件。

<Steps>
  <Step title="使用 curl 安装 ClickHouse" id="install-clickhouse-using-curl">
    运行以下命令，下载适用于你的操作系统的单个可执行文件。

    ```bash
    curl https://clickhouse.com/ | sh
    ```

    在 Linux 和 macOS (x86&#95;64 和 ARM64) 上，这还会将 ClickHouse 命令行客户端 [`clickhousectl`](/zh/get-started/setup/self-managed/clickhousectl)
    安装到 `~/.local/bin` (并创建一个 `chctl` 别名)。如果脚本
    提示 `~/.local/bin` 不在你的 `PATH` 中，请将其添加进去：

    ```bash
    export PATH="$HOME/.local/bin:$PATH"
    ```

    `clickhousectl` 可帮助你安装和管理多个本地 ClickHouse 版本、
    在后台运行 ClickHouse 和 Postgres 服务器，以及管理 ClickHouse Cloud。

    如果希望改由 `clickhousectl` 为你安装和管理 ClickHouse 版本，
    请运行 `clickhousectl local use latest`。有关基于命令行客户端的工作流程，请参阅 [clickhousectl 安装页面](/zh/get-started/setup/self-managed/clickhousectl)。

    如果只想安装 `clickhouse` 可执行文件而不安装 `clickhousectl`，请设置
    `CLICKHOUSE_ONLY=1`：

    ```bash
    curl https://clickhouse.com/ | CLICKHOUSE_ONLY=1 sh
    ```

    在 Windows 上，请在命令提示符或 PowerShell 中用 `cmd` 代替 `sh` 运行该脚本：

    ```powershell
    curl.exe https://clickhouse.com/ | cmd
    ```

    必须使用 `curl.exe`，而不是 `curl`：在 Windows PowerShell 中，`curl` 是另一个命令的别名。
    在 Git Bash、MSYS2 或 Cygwin 中，请像在 Linux 上一样使用 `curl https://clickhouse.com/ | sh`。
    这两个命令都会将 `clickhouse.exe` 下载到当前目录。

    <Note>
      对于 Mac 用户：如果你遇到“无法验证该可执行文件的开发者”的错误，请参阅[这里](/zh/resources/support-center/knowledge-base/troubleshooting/fix-developer-verification-error-in-macos)。
    </Note>

    <Note>
      对于 Windows 用户：`clickhouse.exe` 是 ClickHouse 面向 Windows 的实验性原生构建版本，移植工作尚未完成。
      它基于 `master` 分支构建，不包含 `clickhousectl`，适用于支持 AVX2 的 x86-64 处理器。ARM64 上的 Windows 11 会通过模拟方式运行它。
      它包含 `clickhouse-local` 和 `clickhouse-client`，但不包含服务器，且缺少大部分集成。
      有关移植进展，请参阅[在 Linux 上为 Windows 构建](/zh/resources/develop-contribute/build/build-cross-windows#current-state)。
      如需在 Windows 上运行 ClickHouse 服务器，请在
      [适用于 Linux 的 Windows 子系统 (WSL)](https://learn.microsoft.com/en-us/windows/wsl/about) 中使用 Linux 构建版本：
      先运行 `wsl --install`，然后在 WSL 终端中运行 `curl https://clickhouse.com/ | sh`。
    </Note>
  </Step>

  <Step title="启动 clickhouse-local" id="start-clickhouse-local">
    `clickhouse-local` 允许你使用 ClickHouse 强大的 SQL 语法处理本地和远程文件，
    且无需任何配置。表数据存储在临时位置，这意味着在 `clickhouse-local`
    重启后，之前创建的表将不再可用。

    运行以下命令以启动 [clickhouse-local](/zh/concepts/features/tools-and-utilities/clickhouse-local)：

    ```bash
    ./clickhouse
    ```

    在 Windows 上，对应的命令为 `.\clickhouse.exe`。
  </Step>

  <Step title="启动 clickhouse-server" id="start-clickhouse-server">
    如果你希望持久化数据，就需要运行 `clickhouse-server`。你可以
    使用以下命令启动 ClickHouse server：

    ```bash
    ./clickhouse server
    ```

    Windows 原生构建版本不包含服务器，但可以通过
    `.\clickhouse.exe client --host <host>` 连接到另一台机器上的服务器。
  </Step>

  <Step title="启动 clickhouse-client" id="start-clickhouse-client">
    在服务器启动后，打开一个新的终端窗口并运行以下命令，
    启动 `clickhouse-client`：

    ```bash
    ./clickhouse client
    ```

    你将看到类似如下内容：

    ```response
    ./clickhouse client
    ClickHouse client version 24.5.1.117 (official build).
    Connecting to localhost:9000 as user default.
    Connected to ClickHouse server version 24.5.1.

    local-host :)
    ```

    表数据存储在当前目录中，并且在 ClickHouse server 重启后
    仍然可用。如有需要，你可以将
    `-C config.xml` 作为附加命令行参数传递给 `./clickhouse server`，
    并在配置文件中提供更多配置。所有可用的配置项都记录在[这里](/zh/reference/settings/server-settings/settings)以及
    [示例配置文件
    模板](https://github.com/ClickHouse/ClickHouse/blob/master/programs/server/config.xml)中。

    现在，你已经可以开始向 ClickHouse 发送 SQL 命令了！

    <Tip>
      [在 ClickHouse 中创建表](/zh/get-started/quickstarts/creating-tables)将引导你完成创建表和插入数据的步骤。
    </Tip>
  </Step>
</Steps>