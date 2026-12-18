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

冒烟测试会核对摘要、解压到含空格的临时路径、检查版本和服务文件，再预检两种代理并从回环源站下载小文件。它不会注册服务。二进制格式和发行集合测试使用合成数据，不能替代目标平台上的实际运行。

Linux 上可用 `bash tests/systemd_manager.sh` 模拟管理命令。运行 `bash tests/systemd.sh` 或加上 `--forward` 会在当前用户的 systemd 环境中启动并停止真实临时服务，需单独安排。

## 跨平台发行

[CI 工作流](../.github/workflows/ci.yml)读取[目标清单](../packaging/targets.json)，分别在 Linux、macOS 和 Windows 上构建与测试。Linux 为每种 CPU 分别构建 GNU 和 musl 版本。需要指定目标时，给构建和打包命令传入相同的 `--target`，并在对应平台验证压缩包。

手动运行工作流或推送符合版本要求的标签时，八个目标通过后会汇总压缩包、逐包摘要和 `SHA256SUMS`。标签必须与工作区版本一致，例如版本 `0.1.0` 对应 `v0.1.0`。下载 `bkmsd-all-targets` 工件后再决定是否签名和公开发布。
