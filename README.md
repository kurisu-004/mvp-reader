# mvp-reader — UHF 读写器 EPC 读取工具

基于 **PyQt6** 的桌面工具，通过厂商 `uhfReaderApi` 连接 UHF 读写器：
按钮控制**开始 / 停止**读取 EPC，主机侧按 EPC **去重**，重复读到的卡累加次数并刷新 RSSI。
去重后的 EPC 同时通过 **WebSocket** 推给网页前端，用于「新增企业资源」时给物品绑定 EPC。

![界面截图](docs/screenshot.png)

## 功能

- **两种链路**：USB-HID（自动挑出厂商数据接口）或 TCP（读写器作 Server）
- **开始 / 停止读取**：连续盘点，点「停止读取」下发停止命令
- **EPC 去重**：同一张卡只占一行，显示读取次数、首次/最近读取时间、最佳 RSSI
- **天线 1~4** 勾选，支持连续盘点 / 单次盘点（每秒重发）两种模式
- **标签表格**：右键复制 EPC、复制全部 EPC；支持清空列表
- **运行日志**：连接、设备信息、启停、错误提示
- **网页推送**：去重后的 EPC 通过 WebSocket 广播给网页前端（`ws://<桌面机>:8765`），
  前端可远程开始 / 停止盘点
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
scripts/run_gui.sh --ws-port 8765    # 网页推送端口（默认就是 8765）
scripts/run_gui.sh --ws-host 0.0.0.0 # 允许局域网内的前端连进来
scripts/run_gui.sh --no-ws           # 不启动网页推送
```

`uv run` 会自动使用 `.venv`，不需要手动 activate。

无显示器/无硬件的自动化验证：

```bash
uv run python tests/test_gui_backend.py    # 后端 + 去重逻辑（假读写器）
uv run python tests/test_gui_offscreen.py  # PyQt 界面离屏跑完整流程
uv run python tests/test_ws_bridge.py      # WebSocket 推送桥（去重合并 / 广播 / clear）
uv run python tests/test_gui_ws.py         # 桌面端 → WebSocket 端到端联动
uv run python tests/run_fake_tests.py      # 厂商协议 / 命令行脚本回归
```

没有读写器硬件也能看完整效果：

```bash
scripts/run_demo.sh                        # 模拟标签流 + 网页
# 打开 http://127.0.0.1:8000/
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

## 网页推送（WebSocket）

桌面端是 **WebSocket 服务端**，网页前端是客户端。前端连上后就能拿到**去重后的 EPC**，
用于「增加企业资源时给物品绑定 EPC 码」：读到新卡 → 前端自动把 EPC 填进表单。
前端还可以**远程开始 / 停止盘点**。

```bash
# 桌面端启动（默认已开启推送）
scripts/run_gui.sh --ws-port 8765
# 局域网内其它机器的前端要连进来时
scripts/run_gui.sh --ws-host 0.0.0.0
```

- 默认监听 `ws://127.0.0.1:8765`，同一台机器上的浏览器直接连；
  跨机器时用 `--ws-host 0.0.0.0`，前端连 `ws://<桌面机IP>:8765`。
- 界面「连接」区下方有一行状态，显示推送地址和当前前端连接数。
- 重复上报会在桥接层按 EPC 合并（每 250ms 一次），前端不会被刷爆。

### 协议

全部是 JSON 文本帧。服务端 → 客户端：

| type | 字段 | 说明 |
|---|---|---|
| `hello` | `version` `clients` `server` | 连上后的第一帧，握手用 |
| `snapshot` | `tags[]` | 连上时补一份当前标签全量（`tags` 元素结构同 `epc`，`isNew=false`） |
| `epc` | `epc` `pc` `antenna` `rssi` `tid` `count` `isNew` `firstSeen` `lastSeen` | 一张标签的最新状态 |
| `status` | `reading` `connected` `totalReads` `unique` | 桌面端当前状态（连上时先发一次，之后随变化推送） |
| `notice` | `level` `message` | 提示或错误（`level` 为 `info` / `warn` / `error`） |
| `clear` | — | 桌面端清空了标签列表 |
| `pong` | `ts` | 对客户端 `ping` 的回应 |

客户端 → 服务端：

| type | 说明 |
|---|---|
| `{"type":"ping"}` | 服务端回 `pong` |
| `{"type":"hello"}` | 服务端重发一次 `snapshot` |
| `{"type":"command","action":"start_read"}` | 开始盘点 |
| `{"type":"command","action":"stop_read"}` | 停止盘点 |
| `{"type":"command","action":"clear"}` | 清空标签列表 |

关于 `isNew`：**按客户端计算**，即「这个前端连接第一次见到这张 EPC」。
不能用全局去重集合——那样后连上的前端永远收不到新卡，扫码自动填表就失效了。

`epc` 事件示例：

```json
{
  "type": "epc",
  "epc": "E20034120123456789000001",
  "pc": "3000",
  "antenna": 1,
  "rssi": 72,
  "tid": "E2806894000000000000000A",
  "count": 3,
  "isNew": true,
  "firstSeen": 1796295644.18,
  "lastSeen": 1796295646.02
}
```

前端最小接入（原生 WebSocket）：

```js
const ws = new WebSocket("ws://127.0.0.1:8765");

ws.onmessage = (ev) => {
  const msg = JSON.parse(ev.data);
  if (msg.type === "epc" && msg.isNew) {
    document.getElementById("epc").value = msg.epc;   // 扫码 → 自动填表
  }
  if (msg.type === "status") {
    // reading=true 时应锁定表单，停止读取后才允许编辑绑定内容
    setReading(msg.reading);
  }
};

// 远程开始 / 停止盘点
ws.send(JSON.stringify({ type: "command", action: "start_read" }));
ws.send(JSON.stringify({ type: "command", action: "stop_read" }));
```

### 验证用前端

`web/` 是一个**不依赖任何构建工具**的静态页面，模拟「新增企业资源 → 绑定 EPC」的表单：

- 顶栏：**开始读取 / 停止读取**远程控制读写器，状态灯显示当前是否在读取
- 左栏：实时 EPC 列表（已去重，带次数 / RSSI / 天线 / 最近读取），可点「填入」
- 右栏：企业资源表单（名称 / 编号 / 位置 / 数量 / 绑定 EPC），新 EPC 到达时自动填入 EPC 框
- **读取中表单锁定**：盘点时标签持续变动，此时填写绑定内容容易绑错卡，
  所以读取期间名称 / 编号 / 位置 / 数量全部禁用，只保留 EPC 自动填入；停止读取后才解锁
- 底部：事件日志

#### 怎么打开网页端

网页端分两部分：**桌面端提供 WebSocket**（读写器数据 + 远程指令），
**静态文件服务提供页面**（HTML/JS/CSS）。两者要分别起。

```bash
# 1) 桌面端（提供 ws://<本机>:8765）
scripts/run_gui.sh --ws-host 0.0.0.0    # --ws-host 0.0.0.0 才能让别的机器连

# 2) 网页静态服务（另开一个终端）
scripts/run_web.sh                      # 默认 http://127.0.0.1:8000
```

然后浏览器打开 **http://127.0.0.1:8000/**。

页面会自动连 `ws://<当前页面主机名>:8765`，所以从哪台机器打开页面就找哪台机器的桌面端；
桌面端不在本机时，用 `?ws=ws://<桌面机IP>:8765` 覆盖，例如
`http://192.168.1.20:8000/?ws=ws://192.168.1.10:8765`。

> 没有读写器硬件时，一条命令全包（模拟标签流 + 网页 + 远程启停）：
> ```bash
> scripts/run_demo.sh          # 打开 http://127.0.0.1:8000/
> ```
> `run_demo.sh` 用的是**模拟器自己的 WebSocket**，不连真实读写器；
> 要连真机就用上面的 `run_gui.sh` + `run_web.sh` 两步。

端口被占用时：`run_web.sh` 换端口（`scripts/run_web.sh 8080`），
桌面端换端口（`scripts/run_gui.sh --ws-port 9000`，页面用 `?ws=ws://127.0.0.1:9000`）。

### 代码位置

| 文件 | 职责 |
|---|---|
| `src/epc_ws_server.py` | `EpcWebSocketBridge`：独立线程里的 asyncio WebSocket 服务，跨线程安全地广播标签事件、转发前端指令 |
| `src/epc_simulator.py` | 无硬件演示：模拟标签流 + 静态文件服务 + 远程启停 |
| `web/index.html` `app.js` `style.css` | 验证用前端 |
| `tests/test_ws_bridge.py` | 推送桥单元测试 |
| `tests/test_gui_ws.py` | 桌面端 → WebSocket 端到端测试（含远程启停） |

线程模型：Qt 主线程 / SDK 接收线程调用 `bridge.publish_tag()`（非阻塞入队），
桥接线程里的 asyncio 循环每 250ms 合并一次同 EPC 的重复上报，再逐个客户端写帧。
前端下发的指令在事件循环线程收到后，转成 Qt 信号排到主线程执行，避免跨线程操作界面。

## 目录结构

```
.
├── pyproject.toml            # 依赖：uhfreaderapi + pyqt6 + websockets
├── uv.lock / requirements.txt
├── uv.toml                   # uv cache-dir 落到工程内（见“沙箱注意”）
├── .python-version           # 3.10.11
├── scripts/run_gui.sh        # 启动 PyQt 界面
├── scripts/run_web.sh        # 只起网页静态服务（页面 → 真实桌面端）
├── scripts/run_demo.sh       # 无硬件演示（模拟标签流 + 网页）
├── src/
│   ├── reader_backend.py     # 连接 / 盘点启停 / EPC 去重（不依赖 GUI）
│   ├── reader_gui.py         # PyQt6 界面
│   ├── reader_link.py        # HID 接口选择 / 客户端打开 / 命令编码
│   ├── epc_ws_server.py      # WebSocket 推送桥（去重 EPC → 网页前端）
│   ├── epc_simulator.py      # 无硬件演示：模拟标签流 + 静态服务
│   ├── read_epc_hid.py       # USB-HID 单次读 EPC（命令行）
│   └── read_epc_trigger.py   # 门禁式被动触发 / 白名单（命令行）
├── web/                      # 验证用前端（纯静态，无需构建）
│   ├── index.html
│   ├── app.js
│   └── style.css
├── tests/
│   ├── fake_reader.py        # 假读写器（内存实现 hid.device + 协议应答）
│   ├── test_gui_backend.py   # 后端与去重测试
│   ├── test_gui_offscreen.py # 离屏 PyQt 界面全流程测试
│   ├── test_ws_bridge.py     # WebSocket 推送桥测试
│   ├── test_gui_ws.py        # 桌面端 → WebSocket 端到端测试
│   └── run_fake_tests.py     # 命令行脚本回归测试
├── python-api/               # 厂商 SDK 文档 + 官方示例
├── docs/
│   ├── RFID读写器数据通信协议.pdf
│   └── screenshot.png
└── .venv/ .uv/               # 本地环境与缓存（已 gitignore）
```

## 依赖

运行时只有三个直接依赖：

- `uhfreaderapi==1.0.4`：厂商 SDK（自动带上 `hidapi`、`pyserial`、`bitstring`、`setuptools`）
- `pyqt6>=6.6`：界面框架（自动带上 `pyqt6-qt6`、`pyqt6-sip`）
- `websockets>=12`：网页推送用的 WebSocket 服务端（纯 Python，无编译步骤）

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
