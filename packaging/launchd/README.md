# macOS 用户级固定反代与正向代理

在已登录图形桌面的用户终端中操作，无需 sudo。生成器需要 Python 3，
只向标准输出写入 plist。先按 `INSTALL.md` 准备所选模式的配置。以下命令从解压根目录执行，沿用同一终端。

## 首次安装

```sh
umask 077
domain="gui/$(id -u)"
mkdir -p "$HOME/.local/bin" "$HOME/.config/bkmsd" \
  "$HOME/Library/LaunchAgents" "$HOME/Library/Logs/bkmsd"
install -m 700 ./bkmsd "$HOME/.local/bin/bkmsd"
```

以下命令保留已有配置。配置检查和 plist 校验都通过后再启动。两者可以同时运行，分别生成 plist 并执行一次「启动与状态」。
后续命令使用当前模式的变量，切换模式时请重新设置 `label`、`plist` 和 `log_prefix`。

### 固定反代（默认）

```sh
label=local.bkmsd.proxy
plist="$HOME/Library/LaunchAgents/$label.plist"
log_prefix=""
cp -n proxy.toml "$HOME/.config/bkmsd/proxy.toml"
"$HOME/.local/bin/bkmsd" --config "$HOME/.config/bkmsd/proxy.toml" serve --check
python3 packaging/launchd/generate.py > "$plist" && plutil -lint "$plist"
```

确认 `~/.config/bkmsd/proxy.toml` 中的 `[proxy].upstream` 指向实际源站。

### 正向代理

```sh
label=local.bkmsd.forward
plist="$HOME/Library/LaunchAgents/$label.plist"
log_prefix=forward.
cp -n forward.toml "$HOME/.config/bkmsd/forward.toml"
"$HOME/.local/bin/bkmsd" --config "$HOME/.config/bkmsd/forward.toml" forward --check
python3 packaging/launchd/generate.py --forward > "$plist" && plutil -lint "$plist"
```

确认 plist 校验通过后，检查 `~/.config/bkmsd/forward.toml` 中的 `[forward].listen`。
示例监听 `127.0.0.1:8899`，与反代的 `127.0.0.1:8080` 分开。
该服务使用 `forward` 子命令，日志为 `forward.stdout.log` 和 `forward.stderr.log`。

## 启动与状态

```sh
launchctl bootstrap "$domain" "$plist"
launchctl print "$domain/$label"
tail -n 50 "$HOME/Library/Logs/bkmsd/${log_prefix}stdout.log" \
  "$HOME/Library/Logs/bkmsd/${log_prefix}stderr.log"
```

加载后立即启动，以后随用户登录启动。非零退出时自动重启，启动节流间隔
为 15 秒。停止时 launchd 最多等待 30 秒再强制结束。日志需自行轮转。

## 停止与卸载

```sh
launchctl bootout "$domain/$label"
```

修改配置后重新执行启动命令即可。若要永久卸载，停止后删除注册文件。
以下操作保留二进制、配置和日志。

```sh
rm "$plist"
```
