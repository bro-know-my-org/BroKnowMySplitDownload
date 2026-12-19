# BKMSD 预览包安装指南

选择与系统和处理器匹配的 `bkmsd-<版本>-<Rust target>.tar.gz`，Windows 使用
`.zip`。包内已有可执行文件，无需源码或 Rust 工具链。

文件名中的 `x86_64` 表示 x64，`aarch64` 表示 ARM64。Windows 使用 `pc-windows-msvc`，macOS 使用 `apple-darwin`。Linux 常规发行版优先使用 `unknown-linux-gnu`，Alpine 或系统 glibc 过旧时可试用 `unknown-linux-musl`。静态 musl 包仍依赖系统证书和 DNS 配置，企业内网域名请实际验证。Linux 服务模板仅适合使用 systemd 的系统，其他系统可前台运行。

BKMSD 的许可条款可任选包内的 `LICENSE-MIT` 或 `LICENSE-APACHE`。第三方依赖遵循各自的许可证。

## 解压前校验

从可信渠道取得完整包名后追加 `.sha256` 的校验文件，与压缩包放在同一目录。
文件每行依次为 SHA-256 摘要、两个空格和包名。确认摘要来源可信，单靠同站下载的
两个文件无法证明发布者身份。将命令中的占位符替换为实际值，只执行本平台的命令。

```sh
sha256sum -c 'bkmsd-<版本>-<Rust target>.tar.gz.sha256'  # Linux
shasum -a 256 -c 'bkmsd-<版本>-<Rust target>.tar.gz.sha256'  # macOS
```

```powershell
$pkg = 'bkmsd-<版本>-<Rust target>.zip'
$hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $pkg).Hash
if ((Get-Content -LiteralPath "$pkg.sha256" -Raw).TrimEnd() -ne "$hash  $pkg") {
    throw '校验失败'
}
```

校验失败请停止。成功后解压到新的个人目录，进入含本文件和 `bkmsd.example.toml` 的目录。

## 便携运行

按所需模式复制 `bkmsd.example.toml`，保留已有配置。只执行所选模式的检查命令。

- 固定反代 `serve` 使用 `proxy.toml`，将 `[proxy]` 下的 `upstream` 改为实际源站。
- 正向代理 `forward` 使用 `forward.toml`，检查 `[forward]` 下的 `listen`。

建议保留回环监听。示例端口分别为 8080 和 8899，同时运行时请使用不同端口。
在 Linux 或 macOS 执行以下命令，Windows PowerShell 将 `./bkmsd` 换成 `.\bkmsd.exe`。

```sh
./bkmsd --config proxy.toml serve --check
./bkmsd --config forward.toml forward --check
```

检查通过后，去掉对应命令末尾的 `--check` 即可前台运行。按 Ctrl+C 停止，再安装同模式服务。

## 随登录启动

发行包只附带当前平台的服务指南和脚本。从解压根目录执行对应指南中的命令。

- Linux 使用用户级 systemd，见 `packaging/systemd/README.md`。
- macOS 使用 launchd，生成 plist 需要 Python 3，见 `packaging/launchd/README.md`。
- Windows 使用任务计划程序，见 `packaging/windows/README.md`。注册前将解压目录移到其他用户不可写的固定位置。

Linux 和 macOS 安装时会复制配置。若配置引用相对路径，请将证书等文件一并放到新配置目录下的对应位置。

## 升级与清理

备份配置，校验新包并解压到新目录。用新程序对原配置执行对应的 `--check`。
通过后停止所有使用旧程序的服务或任务，原位替换可执行文件，保留配置，再启动并检查状态。
卸载后，确认没有其他模式共用程序再删除它。按需保留配置和日志。

## 本地监控

监控命令已编入同一个程序。启动新版代理后使用 `bkmsd status`、`bkmsd stats today` 或 `bkmsd tui`。代理以其他账户运行时，应由相同账户执行监控命令。SQLite 统计目录和 IPC 注册项按当前用户隔离。使用 `--config` 指定统计目录的服务应在查询时传入同一配置文件。
