# BroKnowMySplitDownload (BKMSD)

BKMSD 用于下载静态 HTTP(S) 文件。它可以直接将文件保存到本地，也可以作为本机代理供其他程序使用。当源站限制单连接速度时，BKMSD 可并行请求文件的不同区间，再按顺序交付数据。

## 快速开始

在仓库根目录使用近期稳定版 Rust 构建。访问 HTTPS 源站需要系统 CA 证书。以下示例使用 POSIX shell，请将 `URL` 换成实际文件地址。

```sh
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
URL='https://example.org/file.tar.gz'
bkmsd download "$URL" -o file.tar.gz
```

下载成功后才生成最终文件，已有文件不会被覆盖。可加 `--sha256 "$SHA256"` 校验发布方提供的摘要，或加 `--progress-secs 5` 每 5 秒向标准错误输出 JSON 进度。

若已取得预编译包，请按[安装指南](packaging/INSTALL.md)核对校验和并解压。仓库的 CI 工作流生成构建产物，不会自动公开发布或签名。

## 界面语言

命令行帮助、统计、诊断和终端仪表盘支持简体中文和英文。首次运行跟随系统语言，中文环境使用简体中文，其他环境使用英文。Linux 依次使用首个非空的 `LC_ALL`、`LC_MESSAGES`、`LANG`。macOS 和 Windows 使用当前用户的首选界面语言。

```sh
bkmsd --lang zh-CN --help
bkmsd stats --lang en --help
BKMSD_LANG=zh-CN bkmsd status
bkmsd --config bkmsd.toml doctor
```

语言设置依次取 `--lang`、`BKMSD_LANG`、显式指定的 TOML 配置和系统语言。支持 `auto`、`en`、`en-US`、`zh`、`zh-CN`，大小写和下划线写法均可。显式指定 `auto` 会直接使用系统语言。

```toml
[ui]
language = "zh-CN"
```

命令和参数拼写、确认词 `yes`、JSON、CSV 以及 `Listening on http://…` 启动行沿用原有格式。Clap 解析错误、操作系统或第三方错误原文仍可能显示英文。两份语言资源已嵌入发行程序。

## 分片与测速

默认分片阈值为 8 MiB，每片 2 MiB，最多 4 路并发，下载窗口为 16 MiB。并行下载要求源站提供强 ETag、准确响应 Range 请求，并返回未经内容编码的文件。条件不满足时通常按普通流下载。传输中若发现版本变化或区间不符，下载可能中断。

```sh
bkmsd bench "$URL" --no-accelerate -c 1
bkmsd bench "$URL" -c 1,2,4,8
```

每个并发值都会完整下载一次，以上两条命令共下载五次。每轮输出一行 JSON，查看 `stats.decision` 可确认实际下载方式。`-c 1` 仍可能使用分片，`--no-accelerate` 可关闭分片。

## 校验、缓存与续传

将 `SHA256` 设为可信来源提供的文件摘要。首次下载和中断后运行同一条命令。

```sh
bkmsd download "$URL" -o package.bin --sha256 "$SHA256" \
  --cache-dir "$HOME/.cache/bkmsd" --resume
```

只有实际使用分片时才会保存恢复点。续传前会校验本地前缀，并核对最终 URL、强 ETag 和文件长度。下载完成后再校验整个文件。去掉 `--resume` 仍可复用已校验的完整文件。

缓存命中时不会向源站重新确认访问权限。请使用当前用户独占的目录，与代理缓存分开，并为缓存和输出各预留一份文件的空间。可用以下命令清理较旧的非活动条目。

```sh
bkmsd cache-prune --cache-dir "$HOME/.cache/bkmsd" --max-mib 4096
```

## 本机代理

两种代理都只监听回环地址，没有访问认证，适用于可信的本机环境。默认以前台进程运行，按 Ctrl+C 停止。BKMSD 不会修改系统代理设置。只有在终端明确确认后才会安装根证书。

### 固定上游反向代理

```sh
bkmsd serve --listen 127.0.0.1:8080 --upstream https://downloads.example.org
```

将上游换成实际源站。在另一个终端访问 `http://127.0.0.1:8080/path/file.zip`，代理会向该源站请求相同路径并保留查询参数。重定向由客户端处理。

对公开静态文件，可用 `--cache-dir` 持久缓存符合条件的匿名请求数据，或用 `--coalesce-dir` 让并发请求共享进行中的下载。两种模式互斥，默认均关闭，启用时请使用私有专用目录。

### 正向代理

```sh
bkmsd forward --listen 127.0.0.1:8899
```

在另一个终端为客户端指定代理，例如 `curl --proxy http://127.0.0.1:8899 http://example.org/file.zip -o file.zip`。

首次在终端运行 `bkmsd forward` 时，程序会生成本地 CA，显示证书路径、SHA-256 指纹与信任范围。输入 `yes` 并完成系统授权后，程序会检查信任库，成功后自动启用 HTTPS 加速。将客户端的 HTTP 和 HTTPS 代理均设为 `http://127.0.0.1:8899`。代理能够读取匹配连接中的密码、令牌等内容。只在可信设备上使用。

| 平台 | 信任范围 | 默认 CA 目录 |
| --- | --- | --- |
| Linux | 系统级，需 sudo 和发行版的证书更新工具 | `$XDG_DATA_HOME/bkmsd/ca`，默认 `~/.local/share/bkmsd/ca` |
| macOS | 当前用户登录钥匙串 | `~/Library/Application Support/bkmsd/ca` |
| Windows | 当前用户的受信任根证书库 | `%LOCALAPPDATA%\bkmsd\ca` |

直接回车会记住拒绝，HTTPS 继续透传。后台启动不会询问，只有保存的指纹和进程使用的信任库匹配时才自动启用。设置 `SSL_CERT_FILE` 或 `SSL_CERT_DIR` 会覆盖系统信任来源，系统撤销不会同步到自定义证书包。请同步更新证书包，或使用 `bkmsd ca remove` 撤销授权并重启。Linux 自动识别常见的 `update-ca-certificates` 和 `update-ca-trust` 布局。未识别、安装失败或已失去信任时，仍可使用 HTTP 加速和 HTTPS 隧道。使用独立信任库的客户端可能需要额外配置。

- `bkmsd ca install` 重新引导安装默认 CA。
- `bkmsd ca remove` 撤销默认 CA 信任，保留本地文件。请重启已运行的代理。
- 若信任变更中断，程序会保留原指纹并暂停自动加速。请先恢复原证书，再重试安装或撤销。管理信任时请取消 `SSL_CERT_FILE` 和 `SSL_CERT_DIR` 覆盖。
- `bkmsd forward --tunnel-only` 本次只透传 CONNECT。
- `bkmsd forward --no-prompt` 跳过首次询问，仍使用已保存的授权。升级 Windows 登录任务时请用新版脚本重新注册。
- 仅处理一个自管域名时，用 `--tls-origin`、`--tls-cert` 和 `--tls-key` 指定主机、端口与证书。

### 高级用法：手动管理 CA

显式指定 `--ca-dir` 会跳过安装引导和自动信任检查，直接启用 HTTPS 处理。请使用当前用户独占的目录。

```sh
bkmsd forward --ca-dir "$HOME/.local/share/bkmsd/ca"
```

首次启动生成根证书 `ca.pem` 和私钥 `ca.key`，重启复用。另开终端，先让单次 curl 请求信任该证书，保留源站证书校验。

```sh
curl --proxy http://127.0.0.1:8899 --cacert "$HOME/.local/share/bkmsd/ca/ca.pem" "$URL" -o file.zip
```

长期使用时，可将公开证书 `ca.pem` 导入目标客户端或系统的受信任根证书库，并将 HTTP 和 HTTPS 代理均设为 `http://127.0.0.1:8899`。系统信任会影响其他应用。切勿分享或导入 `ca.key`。停用时撤销代理设置和已导入的根证书。Unix 下目录和私钥权限分别建议为 700 和 600。

默认处理 CONNECT 到 443 端口的 DNS 名，使用 `--ca-port` 可改为另一个端口。IP 地址、带尾点的域名和其他端口仍透传。客户端须支持 SNI 和 HTTP/1.1。使用独立信任库的应用可能需要单独导入证书；证书固定或双向 TLS 的服务应绕过代理。握手失败不会自动降级。符合分片条件的下载由引擎加速，普通请求按现有代理规则转发。

## 配置与后台运行

复制并编辑 `bkmsd.example.toml`。两个代理共用 `[download]`，分别读取 `[proxy]` 和 `[forward]`。命令行参数优先。以下命令只检查配置，不绑定端口或访问上游。去掉 `--check` 即可启动对应代理。

```sh
bkmsd --config bkmsd.example.toml serve --check
bkmsd --config bkmsd.example.toml forward --check
```

按需配置登录启动，参见 [Linux systemd](packaging/systemd/README.md)、[macOS LaunchAgent](packaging/launchd/README.md) 或 [Windows 计划任务](packaging/windows/README.md)。

更多实现细节和验证方法见[架构与边界](docs/architecture.md)及[测试指南](docs/testing.md)。

## 流量统计与终端监控

新启动的 `forward`、`serve` 和 `download` 默认在本机保存匿名聚合统计。正在运行的新版代理可通过本地 IPC 提供实时数据。旧版本需升级并重启代理后才会出现在监控中。历史查询可在代理关闭时使用。

```sh
bkmsd status
bkmsd stats today
bkmsd stats --from 2026-12-01 --to 2026-12-18 --json
bkmsd stats live --watch
bkmsd stats domains --top 20
bkmsd stats history --domain npmjs.org --limit 50 --accelerated
bkmsd stats errors
bkmsd stats acceleration
bkmsd tui
bkmsd doctor
```

TUI 每秒刷新一次，使用数字键或 Tab 切页，方向键或 j/k 移动，Enter 看详情，Esc 返回。用 / 搜索，s 排序，f 筛选，p 暂停，? 查看帮助，q 退出。大写 `L` 切换当前会话的语言，搜索框打开时会输入 `L`。可用 `--refresh-secs` 调节刷新周期。退出 TUI 后代理继续运行。

- `stats session` 查看在线进程自启动以来的计数。`today`、`yesterday`、`week`、`month`、`year`、`total` 查询已刷新到磁盘的历史。区间日期按本地时区，`--from` 和 `--to` 包含指定日期。
- `stats export --format csv` 和 `stats export --format json` 将结果写到标准输出，可用 `--dataset history`、`domains`、`errors` 或 `acceleration` 选择数据集。
- `stats clear` 需要输入 `yes`，脚本可用 `--yes`。可加 `--from` 和 `--to` 指定清理日期。正在运行的服务可能继续生成新的统计。
- `doctor` 默认进行本地只读检查。`doctor --online` 通过本机正向代理执行有时限的小请求，可用 `--http-url` 和 `--https-url` 选择源站。
- 查询的 `--json` 输出带 `schema_version`。查询成功（包括空数据）返回 0，运行或诊断失败返回 1，Clap 参数错误返回 2。`stats live --watch --json` 每行输出一个 JSON 文档。现有 `--stats-secs` 仍向标准错误输出 `proxy_stats`。

在配置文件的 `[stats]` 中选择 `off`、`basic` 或 `detailed`。默认 `basic` 保存匿名聚合与分类错误。`detailed` 增加域名和任务历史，文件名须单独启用 `record_filenames`。`exclude_domains` 匹配大小写无关的主机名及其子域，匹配后域名与文件名均省略，计数仍纳入全局。模式只影响新采集数据，清理时请使用 `stats clear`。`off` 保留服务发现并关闭统计，与非零 `--stats-secs` 互斥。

默认统计目录位于 Linux 的 `$XDG_DATA_HOME/bkmsd/stats`（缺省为 `~/.local/share/bkmsd/stats`）、macOS 的 `~/Library/Application Support/bkmsd/stats` 或 Windows 的 `%LOCALAPPDATA%\bkmsd\stats`。配置中的 `directory` 优先，按配置文件相对路径解析。也可用绝对路径环境变量 `BKMSD_STATS_DIR` 指定。查询和代理应使用同一统计目录。

流量是程序观测到的 HTTP 正文或透传隧道字节。分片并发、重试和缓存有各自的计数口径。TLS、TCP 和 IP 开销未纳入网卡层测量。缺少可比的单流基准时，加速收益显示 `N/A`。[统计架构](docs/architecture.md#统计与监控)

## 许可证

BKMSD 采用双许可证，可任选 MIT 或 Apache-2.0。第三方依赖遵循各自的许可证。
