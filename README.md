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

## 分片与测速

默认分片阈值为 16 MiB，每片 2 MiB，最多 4 路并发，下载窗口为 16 MiB。并行下载要求源站提供强 ETag、准确响应 Range 请求，并返回未经内容编码的文件。条件不满足时通常按普通流下载。传输中若发现版本变化或区间不符，下载可能中断。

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

两种代理都只监听回环地址，没有访问认证，适用于可信的本机环境。默认以前台进程运行，按 Ctrl+C 停止。BKMSD 不会修改系统代理设置或安装 CA。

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

HTTP 请求进入下载引擎。HTTPS 默认通过 CONNECT 隧道透传，无法分片。需要分片时可用 `download` 直连或使用固定反代。仅对自己管理的公开下载域名，可用 `--tls-origin`、`--tls-cert` 和 `--tls-key` 为指定主机和端口终止 TLS，客户端须信任该证书。

## 配置与后台运行

复制并编辑 `bkmsd.example.toml`。两个代理共用 `[download]`，分别读取 `[proxy]` 和 `[forward]`。命令行参数优先。以下命令只检查配置，不绑定端口或访问上游。去掉 `--check` 即可启动对应代理。

```sh
bkmsd --config bkmsd.example.toml serve --check
bkmsd --config bkmsd.example.toml forward --check
```

按需配置登录启动，参见 [Linux systemd](packaging/systemd/README.md)、[macOS LaunchAgent](packaging/launchd/README.md) 或 [Windows 计划任务](packaging/windows/README.md)。

更多实现细节和验证方法见[架构与边界](docs/architecture.md)及[测试指南](docs/testing.md)。

## 许可证

BKMSD 采用双许可证，可任选 MIT 或 Apache-2.0。第三方依赖遵循各自的许可证。
