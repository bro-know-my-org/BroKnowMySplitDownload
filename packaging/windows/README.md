# Windows 当前用户登录启动

将解压目录放在其他用户不可写的固定位置。按 `INSTALL.md` 准备并检查配置，在普通权限的 Windows PowerShell 5.1 中从解压根目录执行。

## 注册与启动

默认管理固定反代。

```powershell
.\packaging\windows\bkmsd-task.ps1 install -Exe "$PWD\bkmsd.exe" -Config "$PWD\proxy.toml"
.\packaging\windows\bkmsd-task.ps1 start
.\packaging\windows\bkmsd-task.ps1 status
```

正向代理使用独立配置。每次管理正向代理时都要加 `-Forward`，省略时会操作反向代理。两者可同时运行，请使用不同的监听地址或端口。

```powershell
.\packaging\windows\bkmsd-task.ps1 install -Forward -Exe "$PWD\bkmsd.exe" -Config "$PWD\forward.toml"
.\packaging\windows\bkmsd-task.ps1 start -Forward
.\packaging\windows\bkmsd-task.ps1 status -Forward
```

安装只注册任务，下次当前用户登录时自动启动。需要立即运行时执行 `start`。任务以当前用户的交互式令牌和最低权限直接执行 `bkmsd.exe --config "<配置绝对路径>" serve` 或 `bkmsd.exe --config "<配置绝对路径>" forward`，工作目录为配置所在目录，无运行时限。注销后不保证继续运行。状态只反映计划任务，不能确认代理已就绪。

反向代理任务名为 `BKMSD-Serve-<当前用户 SID>`，正向代理任务名为 `BKMSD-Forward-<当前用户 SID>`。同名任务会阻止安装，管理命令会检查对应模式的描述标记。更换路径前先卸载。路径须指向盘符下的现有文件，不支持包含 `%` 或 `$(` 的路径。

## 停止与卸载

管理正向代理时，两条命令都要加 `-Forward`。

```powershell
.\packaging\windows\bkmsd-task.ps1 stop
.\packaging\windows\bkmsd-task.ps1 uninstall
```

停止和卸载都可能强制终止进程，中断正在传输的请求，不保证优雅退出。停止后下次登录仍会启动。卸载会删除任务，保留程序和配置。
