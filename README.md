# Ubuntu 下的蓝牙调试工具

这个工具用于调试当前工程的 BLE V2 协议（`YundroneBT-V2.0.0`），支持：
- 扫描 `yundrone-` 设备
- 连接 NUS 服务
- 开启 TX notify 实时日志
- 发送任意 V2 命令
- 自动重组 `response_json` 分片

## 1) 安装依赖

```bash
cd /home/vector/桌面/SunrayNext-AeroBridge_test/firmware-p4/tools/ble_debug_tool
python3 -m pip install -r requirements.txt
```

## 2) 扫描设备

```bash
python3 ble_debug_cli.py scan --name-prefix yundrone-
```

## 3) 发送单条命令

心跳：

```bash
python3 ble_debug_cli.py send --name-prefix yundrone- --cmd link.heartbeat --args '{}'
```

状态：

```bash
python3 ble_debug_cli.py send --name-prefix yundrone- --cmd system.status --args '{}'
```

扫描：

```bash
python3 ble_debug_cli.py send --name-prefix yundrone- --cmd wifi.scan --args '{"ifname":"wlan0"}' --timeout 40
```

## 4) 交互式调试 Shell（推荐）

```bash
python3 ble_debug_cli.py shell --name-prefix yundrone-
```

进入 shell 后可用命令：
- `hb`
- `cap`
- `status`
- `scan [ifname]`
- `provision <ssid> [pwd]`
- `profiles`
- `delete <uuid1,uuid2,...> [force]`
- `send <cmd> <json_args>`
- `quit`

## 4.1) GUI 版（Ubuntu/macOS/Windows）

```bash
python3 ble_debug_gui.py
```

GUI 功能：
- Scan（按前缀扫描设备）
- Connect / Disconnect
- 快捷命令：Heartbeat / Capabilities / Status / WiFi Scan
- Provision（填 SSID + Password）
- Custom Command（任意 `cmd + args(json)`）
- 日志区实时显示 `TX/NTF/EVT/final`，支持分片重组后的最终事件

## 5) 常见问题

1. Linux 权限不足导致扫描失败：确认系统蓝牙已开启。
2. `ModuleNotFoundError: bleak`：先安装 requirements。
3. 扫描不到设备：先确认板端日志里有 `BLE advertising started`。
