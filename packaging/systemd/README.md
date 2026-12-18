# Linux 用户服务（systemd）

以当前用户从解压根目录执行。先按 `INSTALL.md` 准备并检查所选模式的配置。以下示例使用默认 XDG 目录。

## 首次安装

两个模式共用程序，只需安装一次。

```sh
install -Dm700 ./bkmsd ~/.local/bin/bkmsd
mkdir -p ~/.config/bkmsd
```

选择对应的一组命令。已有配置会保留，脚本检查的是安装目录中的配置。

### 固定反代

```sh
test -e ~/.config/bkmsd/proxy.toml || install -m600 proxy.toml ~/.config/bkmsd/proxy.toml
install -Dm644 packaging/systemd/bkmsd.service ~/.config/systemd/user/bkmsd.service
systemctl --user daemon-reload
packaging/systemd/bkmsd-service check && systemctl --user enable --now bkmsd.service
```

### 正向代理

```sh
test -e ~/.config/bkmsd/forward.toml || install -m600 forward.toml ~/.config/bkmsd/forward.toml
install -Dm644 packaging/systemd/bkmsd-forward.service ~/.config/systemd/user/bkmsd-forward.service
systemctl --user daemon-reload
packaging/systemd/bkmsd-service --forward check && systemctl --user enable --now bkmsd-forward.service
```

## 日常管理

以下命令按需执行。管理正向代理时，在动作前加 `--forward`，例如 `packaging/systemd/bkmsd-service --forward status`。

```bash
packaging/systemd/bkmsd-service check
packaging/systemd/bkmsd-service start
packaging/systemd/bkmsd-service status
packaging/systemd/bkmsd-service logs
packaging/systemd/bkmsd-service restart
packaging/systemd/bkmsd-service stop
```

`check` 调用 `$HOME/.local/bin/bkmsd` 校验 `${XDG_CONFIG_HOME:-$HOME/.config}/bkmsd/proxy.toml`，成功时输出 JSON。它不监听端口，也不调用 systemd。若自定义了 `XDG_CONFIG_HOME`，请确保当前终端与用户级 systemd 使用相同的值。

`start` 和 `restart` 会先执行相同的检查，并省略成功时的 JSON 输出。检查失败时，脚本保留错误信息和退出码，跳过 `systemctl`，已运行的服务不会因此中断。`stop`、`status` 和 `logs` 无需通过配置检查。

`status` 输出 systemd 属性，包括加载状态、活动状态和子状态、主进程 PID、自动重启次数、当前内存用量（字节）和主进程启动时间。系统未提供的指标可能为空或显示为 `[not set]`。

服务处于 `active/running` 时，`status` 返回 0。查询成功但服务未运行时返回 3。参数错误返回 2，底层命令失败时保留其退出码。

`logs` 显示最近 100 条用户服务日志后退出。

## 卸载

以下命令保留程序和配置。卸载正向代理时，将两处 `bkmsd.service` 换成 `bkmsd-forward.service`。

```sh
systemctl --user disable --now bkmsd.service
rm ~/.config/systemd/user/bkmsd.service
systemctl --user daemon-reload
```
