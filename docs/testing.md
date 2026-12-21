# 验证 BKMSD

[使用指南](../README.md) · [架构与边界](architecture.md)

以下命令在仓库根目录执行，使用稳定版 Rust。打包脚本需要 Python 3.11 或更新版本。先按改动范围选择测试，准备发行时再运行完整检查。

## 按功能回归

| 改动范围 | 命令 |
| --- | --- |
| 区间校验、乱序交付、断线与限流 | `cargo test --locked -p bkmsd-core --test origin --test transfer --test weak_network` |
| 文件校验、续传和缓存清理 | `cargo test --locked -p bkmsd --bin bkmsd --test cli --test resume --test entrypoints` |
| 反代并发共享和跨进程缓存 | `cargo test --locked -p bkmsd --test coalesce --test persistent` |
| 代理配置、统计和退出 | `cargo test --locked -p bkmsd --test forward_config --test service_config --test service_stats --test shutdown` |
| HTTPS 正向代理、动态 CA 与分片（Linux，需要 OpenSSL 3） | `cargo build --locked -p bkmsd && BKMSD_BINARY=target/debug/bkmsd uv run --no-project tests/forward_tls.py` |
| 首次授权、拒绝记忆与透传回退（Linux） | `cargo build --locked -p bkmsd && uv run --no-project tests/forward_setup.py` |
| 中英文语言选择、CLI 输出、TUI 和机器接口 | `cargo test --locked -p bkmsd --bin bkmsd --test cli --test statistics --test entrypoints` |

回环源站可模拟弱 ETag、错位区间、传输中断和延迟结束。排查重复下载时，分别核对源站请求区间、实际发送字节和客户端收到的内容。一次探测通常多读一个字节。取消时应单独统计未消费的字节，不能把写入套接字的数据视为客户端已经读取。

## 提交前检查

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
git diff --check
```

默认测试会跳过标记为 `#[ignore]` 的用例。吞吐、流量放大和长期缓存压力测试会大量使用网络、内存或磁盘。需要时先查看对应测试的规模和运行条件，避免批量启用所有忽略项。

## 本机发行包

在当前主机上构建并测试可信的本地程序。建议使用新的输出目录，避免混入旧包。

```sh
cargo build --release --locked
python3 packaging/dist.py --out target/dist
python3 tests/dist_smoke.py target/dist
python3 tests/verify_binary.py
python3 tests/release_set.py
```

冒烟测试会核对摘要、解压到含空格的临时路径、检查版本和服务文件，再预检两种代理并从回环源站下载小文件。它还会在只有发行程序的临时目录运行中英文帮助和 `status`，并逐字节比较 JSON 和 CSV。Linux 和 macOS 使用伪终端，Windows 使用独立的原生控制台，分别启动两种语言的 TUI，验证界面内容及 `q` 退出。二进制格式和发行集合测试使用合成数据，目标平台仍需运行自身的发行包。

Linux 上可用 `bash tests/systemd_manager.sh` 模拟管理命令。运行 `bash tests/systemd.sh` 或加上 `--forward` 会在当前用户的 systemd 环境中启动并停止真实临时服务，需单独安排。

## 跨平台发行

[CI 工作流](../.github/workflows/ci.yml)读取[目标清单](../packaging/targets.json)，分别在 Linux、macOS 和 Windows 上构建与测试。Linux 为每种 CPU 分别构建 GNU 和 musl 版本。需要指定目标时，给构建和打包命令传入相同的 `--target`，并在对应平台验证压缩包。

手动运行工作流或推送符合版本要求的标签时，八个目标通过后会汇总压缩包、逐包摘要和 `SHA256SUMS`。标签必须与工作区版本一致，例如版本 `0.1.0` 对应 `v0.1.0`。下载 `bkmsd-all-targets` 工件后再决定是否签名和公开发布。

## 统计、诊断和 TUI

```sh
BKMSD_STATS_DIR="$(mktemp -d)/stats" cargo test --workspace --locked
cargo test --locked -p bkmsd --test statistics
cargo clippy --locked --workspace --all-targets -- -D warnings
```

统计测试在独立目录中验证双向 HTTP、CONNECT、并行持久化、范围清理、隐私和数据库故障。打包冒烟测试使用提取出的程序验证历史查询和离线状态。已有回环测试覆盖分片成功、弱网络、缓存、共享和续传。

终端验收可将解压得到的程序单独复制到一个空目录，分别运行 `bkmsd tui --lang en` 和 `bkmsd tui --lang zh-CN`。在七页切换并确认历史、趋势、当前任务和服务状态，验证宽字符、缩窗、暂停、搜索、详情、`NO_COLOR`、q 和 Ctrl+C。暂停后在详情和帮助中按大写 `L`，确认文本立即切换且详情记录保持一致。在搜索框输入 `L`，确认查询收到字符。检查实时、缓存、离线提示，并在 Windows 和 macOS 原生终端用 `--lang auto` 核对系统首选语言与字体。

需要断言具体英文文案的子进程应显式设置 `BKMSD_LANG=en` 或 `--lang en`。测试自动语言识别时应清除继承的语言覆盖。解析 `Listening on http://…`、`--version`、JSON 和 CSV 的脚本可直接在中英文环境下运行。

Linux 回环性能基准使用固定负载、固定并发和独立统计目录。统计功能本身仅使用 Rust 可执行文件。Python 用于运行测试负载。

```sh
python3 tests/stats_benchmark.py --baseline /path/to/0.2.1/bkmsd \
  --candidate target/release/bkmsd --repeats 3 --requests 720 \
  --warmup-requests 16 --concurrency 8 --payload-bytes 4194304
```

性能验收目标为回环传输吞吐下降不超过 10%，每种模式空闲 CPU 低于单核 1%，basic 空闲 RSS 较基线增量低于 12 MiB。报告时同时记录重复次数、请求体积及二进制大小。短测试不用于推断全天数据库增长，RSS 仅代表试验机器上的进程。

可加 `--accelerated` 使用支持强 ETag 的本机 Range 夹具，验证并测量分片数据路径。该模式在各组核对源站探测次数和分片字节。开启统计的测量会先等待存储就绪，并在进程退出后核对持久化请求数。详细模式还核对实际历史中的结果与交付字节。
