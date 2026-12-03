# mvp-reader — UHF 读写器 EPC 读取工具

基于 **PyQt6** 的桌面工具，通过厂商 `uhfReaderApi` 连接 UHF 读写器：
按钮控制**开始 / 停止**读取 EPC，主机侧按 EPC **去重**，重复读到的卡累加次数并刷新 RSSI。

![界面截图](docs/screenshot.png)

## 功能

- **两种链路**：USB-HID（自动挑出厂商数据接口）或 TCP（读写器作 Server）
- **开始 / 停止读取**：连续盘点，点「停止读取」下发停止命令
- **EPC 去重**：同一张卡只占一行，显示读取次数、首次/最近读取时间、最佳 RSSI
- **天线 1~4** 勾选，支持连续盘点 / 单次盘点（每秒重发）两种模式
- **标签表格**：右键复制 EPC、复制全部 EPC；支持清空列表
- **运行日志**：连接、设备信息、启停、错误提示
- 连接与盘点调用都在后台线程，界面不会卡住

## 环境

用 **uv** 管理，Python 固定在 **3.10.11**（`.python-version`），依赖 `uhfReaderApi==1.0.4` + `PyQt6`。

为什么必须 3.10.11：

| 包 | 约束 | 后果 |
|---|---|---|
| `uhfReaderApi` | 只有 sdist，无 wheel | 每次安装都要现场构建 |
| `hidapi==0.13.1` | wheel 只到 cp311 | Python ≥3.12 只能源码编译；失败表现为 `ModuleNotFoundError: No module named 'hid'` |

`uhf/reader/communication/__init__.py` 在包加载时无条件 `from .hid import HidClient`，
所以 `hidapi` 装不上，整个 `uhf.reader` 就 import 失败。本机 macOS arm64 + Python 3.10.11
命中 `hidapi-0.13.1-cp310-cp310-macosx_11_0_arm64.whl`，无需编译。

## 安装与运行

```bash
uv sync                              # 按 uv.lock 安装依赖
uv run python src/reader_gui.py      # 启动图形界面
scripts/run_gui.sh                   # 等价的启动脚本
scripts/run_gui.sh --trace           # 终端打印收发报文 hex
scripts/run_gui.sh --tcp 192.168.1.168:8160
```

`uv run` 会自动使用 `.venv`，不需要手动 activate。

无显示器/无硬件的自动化验证：

```bash
uv run python tests/test_gui_backend.py    # 后端 + 去重逻辑（假读写器）
uv run python tests/test_gui_offscreen.py  # PyQt 界面离屏跑完整流程
uv run python tests/run_fake_tests.py      # 厂商协议 / 命令行脚本回归
```

## 使用

1. **连接**
   - USB-HID：点「刷新」枚举接口，自动选中 `usage_page=0xFF00` 的厂商数据接口，点「连接」。
   - TCP：链路切到「TCP」，填读写器 IP 与端口（默认 8160），点「连接」。
   - 连接成功后会读一次序列号显示在连接区。
2. **选择天线与模式**，点「开始读取」。连续盘点会一直上报，直到点「停止读取」。
3. **去重表**每出现一个新 EPC 就新增一行；同一 EPC 再次上报只累加「读取次数」，
   并更新天线、RSSI、最近读取时间。
4. 「清空列表」只清空本次会话的统计，不影响读写器配置。

> 这里的去重是**主机侧**的：按 EPC 永久去重成一个集合。
> 如果想减少读写器上报次数，还可以配置读写器的「标签上传参数」（重复过滤时间 / RSSI 阈值），
> 见下方 `read_epc_trigger.py setup`。

## 目录结构

```
.
├── pyproject.toml            # 依赖：uhfreaderapi + pyqt6
├── uv.lock / requirements.txt
├── uv.toml                   # uv cache-dir 落到工程内（见“沙箱注意”）
├── .python-version           # 3.10.11
├── scripts/run_gui.sh        # 启动 PyQt 界面
├── src/
│   ├── reader_backend.py     # 连接 / 盘点启停 / EPC 去重（不依赖 GUI）
│   ├── reader_gui.py         # PyQt6 界面
│   ├── reader_link.py        # HID 接口选择 / 客户端打开 / 命令编码
│   ├── read_epc_hid.py       # USB-HID 单次读 EPC（命令行）
│   └── read_epc_trigger.py   # 门禁式被动触发 / 白名单（命令行）
├── tests/
│   ├── fake_reader.py        # 假读写器（内存实现 hid.device + 协议应答）
│   ├── test_gui_backend.py   # 后端与去重测试
│   ├── test_gui_offscreen.py # 离屏 PyQt 界面全流程测试
│   └── run_fake_tests.py     # 命令行脚本回归测试
├── python-api/               # 厂商 SDK 文档 + 官方示例
├── docs/
│   ├── RFID读写器数据通信协议.pdf
│   └── screenshot.png
└── .venv/ .uv/               # 本地环境与缓存（已 gitignore）
```

## 依赖

运行时只有两个直接依赖：

- `uhfreaderapi==1.0.4`：厂商 SDK（自动带上 `hidapi`、`pyserial`、`bitstring`、`setuptools`）
- `pyqt6>=6.6`：界面框架（自动带上 `pyqt6-qt6`、`pyqt6-sip`）

旧的 PySimpleGUI 依赖已移除。`requirements.txt` 是 `uv export` 生成的锁版本清单，供 pip / CI 使用：

```bash
uv export --format requirements-txt --no-hashes -o requirements.txt
```

## 设备连接

厂商示例里两种链路，`GClient` 统一入口：

```python
g_client = GClient()
g_client.openTcp(("192.168.1.168", 8160))   # 读写器作 TCP Server，机器作 Client
# g_client.openSerial(("COM7", 115200))      # 串口模式（Windows）
```

USB-HID 走 `GClient.openUsbHid(path)`，但**不能**用 SDK 自带的 `getUsbHidPathList()[0]`：
它靠 path 是否含 `"kbd"` 排除键盘接口，那是 Windows 的规则；macOS 的 path 形如
`b'DevSrvsID:4295056066'`，不含 `"kbd"`，两个接口都会返回。
本工程按 `usage_page == 0xFF00` 挑厂商数据接口（见 `src/reader_link.py`）。

这台读写器同时暴露两个接口：

```
iface 0  usage_page 0xFF00 usage 0x01  厂商数据接口 ← 协议通道
iface 1  usage_page 0x0001 usage 0x06  键盘模拟接口（产品名 "Keyboard in FS Mode"）
```

## macOS 权限

读写器的 HID 访问受 TCC 管控：
「系统设置 → 隐私与安全性 → 输入监控」里要给**运行程序的终端**（Terminal.app / iTerm）授权，
否则连接会报 `open failed`（`IOReturn = kIOReturnNotPermitted`）。

## 命令行工具

```bash
uv run python src/read_epc_hid.py --list       # 列出 HID 接口
uv run python src/read_epc_hid.py              # USB-HID 单次读卡
uv run python src/read_epc_trigger.py info     # 查设备能力与当前配置
uv run python src/read_epc_trigger.py setup --repeat-ms 3000 --rssi 40
uv run python src/read_epc_trigger.py listen --allow allow.txt
```

### 被动触发 / 门禁模式

| 方案 | 机制 | 协议 MID | 需硬件 |
|---|---|---|---|
| 单次盘点 + 上传参数 | 每轮只扫一次；重复过滤时间去重；RSSI 阈值当距离门限 | Base 0x10 / 0x09 / 0x0A | 无 |
| **GPI 硬件触发** | 引脚电平满足条件时读写器自主执行绑定命令并上报 | App 0x0B / 0x0C | 需 GPI 接线 |
| 间隔读卡模式 | 读卡 X ms / 空闲 Y ms 占空比省电 | Base 0x1C / 0x1D（SDK 未封装） | 无 |

```bash
# 查这台机器支不支持 GPI（不支持时 rtCode=1）
uv run python src/read_epc_trigger.py gpi show --port 0

# 低电平触发 → 单次读 1 号天线 EPC → 500ms 后延时停止
uv run python src/read_epc_trigger.py gpi on --port 0 --start low --stop delay --delay-ms 500

# 触发时读写器自己执行绑定命令，主机只收结果
uv run python src/read_epc_trigger.py gpi listen

# 还原（持久化配置，断电保存）
uv run python src/read_epc_trigger.py gpi off --port 0
```

## 协议速记（已由 fake 测试验证）

- 帧头固定 `0x5A`，大端；
- CRC16-XMODEM，**除帧头外全部参与**（标准校验向量 `"123456789"` → `0x31C3`）；
- 盘点命令 `MsgBaseInventoryEpc(antennaEnable=1, inventoryMode=1)` 打成
  `5a0001021000050000000101f487`（14 字节）。
- GPI 触发绑定命令是完整帧去掉帧头 `0x5A` 与末尾 CRC16 两字节，例如单次读 1 号天线：
  `0001021000050000000100`。

## 沙箱注意

本机沙箱禁止在 `~/.cache/uv` 内做 rename，`uv.toml` 把 `cache-dir` 指到 `.uv/cache`；
`.uv/`、`.venv/` 均已在 `.gitignore` 中忽略。若需要重新下载解释器：

```bash
export UV_PYTHON_INSTALL_DIR="$PWD/.uv/python"
uv python install 3.10.11
```

真机 HID 验证必须由已在「输入监控」里授权的终端运行。

## 参考资料

- `python-api/RFID读写器开发指南-Python.pdf`
- `python-api/example/`（22 个厂商示例）
- `docs/RFID读写器数据通信协议.pdf`
