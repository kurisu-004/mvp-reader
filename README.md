# mvp-reader — UHF 读写器 EPC/TID 读取工具

基于 **PyQt6** 的桌面工具（另有**无界面常驻服务**），通过厂商 `uhfReaderApi` 连接 UHF 读写器：
按钮控制**开始 / 停止**读取 EPC 与 TID，主机侧按**轮次**对 EPC+TID 复合去重，
重复读到的卡累加次数并刷新 RSSI。去重后的数据通过 **WebSocket** 推给网页前端，
用于「新增企业资源」时给物品绑定 EPC。

2026-12-08 新增：读取 TID、轮次级去重、无界面常驻服务（热插拔自动发现/重连）、
写命令预留框架（只校验并回 `not_implemented`，**不会向读写器下发写指令**）。

2026-12-09 新增（面向工控机长期后台运行）：主循环异常保活、WebSocket 桥线程自愈、
SDK 线程 daemon 化与有界等待（进程不再被卡死、反复拔插不泄漏线程）、
SDK print 与后台线程异常转日志、`--log-file` 滚动落盘。

![界面截图](docs/screenshot.png)

## 功能

- **两种链路**：USB-HID（自动挑出厂商数据接口）或 TCP（读写器作 Server）
- **开始 / 停止读取**：连续盘点，点「停止读取」下发停止命令
- **读取 EPC + TID**：盘点命令同时请求 TID（默认 Auto 模式 6 word），表格与推送带 TID
- **轮次级去重**：一次 `start_read` → `stop_read` 为一轮，每轮从第 1 次开始计数；
  换轮自动清空并广播 `clear(reason="round")`；同一张卡在下一轮再次出现会重新计为新
- **复合去重键（存储层）**：TagStore 内部按 EPC+TID 去重，TID 缺失时退回只用 EPC
  （`tid=""` 照常推送）；TID 从无到有会迁移去重键，不会新建重复记录
- **展示/推送层按 EPC 建行**：GUI 表格、网页标签表与 WS `isNew` 一律以 EPC 为键，
  TID 只是可更新字段；同一张卡 TID 时有时无不会拆成两行、不会重复自动填表
- **无界面常驻服务**：不依赖 PyQt，可跑在无显示器的机器上；HID 热插拔自动发现、
  TCP 失败自动退避重连；只有收到 `start_read` 才盘点，重插后**不自动恢复盘点**
- **写命令预留**：前端可下发 `action="write"`，服务端只做参数校验并返回
  `notice`（`code="not_implemented"`，回显 `requestId`），不构造/发送任何写指令
- **天线 1~4** 勾选，支持连续盘点 / 单次盘点（每秒重发）两种模式
- **标签表格**：右键复制 EPC、复制全部 EPC；支持清空列表
- **运行日志**：连接、设备信息、启停、错误提示（界面日志最多保留 1000 行）
- **网页推送**：数据通过 WebSocket 广播给网页前端（`ws://<主机>:8765`），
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

uv run python src/reader_service.py            # 无界面常驻服务
scripts/run_service.sh                          # 等价
scripts/run_service.sh --tcp 192.168.1.168:8160
scripts/run_service.sh --ws-host 0.0.0.0 --ws-port 8765
```

`uv run` 会自动使用 `.venv`，不需要手动 activate。

### 无界面常驻服务参数

`src/reader_service.py` / `scripts/run_service.sh` 支持以下 8 个参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--tcp HOST[:PORT]` | 不填则自动发现 USB-HID | 连接 TCP Server 模式的读写器；缺省端口 **8160** |
| `--ws-host` | `127.0.0.1` | WebSocket 监听地址（局域网访问用 `0.0.0.0`） |
| `--ws-port` | `8765` | WebSocket 监听端口（默认 8765） |
| `--poll-interval` | `2.0` | 连接/热插拔检查周期（秒） |
| `--ttl` | `600` | 去重表记录保留秒数（默认 600s） |
| `--tid-words` | `6` | 盘点请求的 TID 长度，单位 word（范围 1..16） |
| `--log-level` | `info` | 日志级别，可选 debug/info/warning/error/critical；日志写到 **stderr** |
| `--log-file` | 不写 | 同时把日志滚动写入文件（单文件 5MiB，保留 3 份）；无人值守后台运行时建议开启 |

```bash
uv run python src/reader_service.py --tcp 192.168.1.168:8160 --ws-host 0.0.0.0 --ws-port 8765
```

无显示器/无硬件的自动化验证：

```bash
uv run python tests/test_gui_backend.py    # 后端 + 去重逻辑（假读写器）
uv run python tests/test_gui_offscreen.py  # PyQt 界面离屏跑完整流程
uv run python tests/test_ws_bridge.py      # WebSocket 推送桥（去重合并 / 广播 / clear）
uv run python tests/test_gui_ws.py         # 桌面端 → WebSocket 端到端联动
uv run python tests/run_fake_tests.py      # 厂商协议 / 命令行脚本回归
uv run python tests/test_backend_tid.py    # 后端 TID、轮次、TTL / 上限
uv run python tests/test_round_store.py    # TagStore 轮次语义与有界淘汰
uv run python tests/test_ws_round.py       # WS 桥轮次字段、有序、有界队列
uv run python tests/test_device_identity.py # 设备稳定身份 / 接口选择
uv run python tests/test_write_commands.py  # 写命令校验与 not_implemented 拒绝
uv run python tests/test_reader_service.py  # 无界面服务（连接/退避/指令/写拒绝）
uv run python tests/test_web_static.py      # 网页前端静态检查（TID/轮次/有界）
uv run python tests/test_docs_static.py     # README 文档静态检查
```

**一键全量回归**（13 项，必须串行执行；测试端口分段隔离）：

```bash
scripts/run_tests.sh
```

> 不要并发跑测试：端口按测试类型分段隔离——服务测试 8770-8772、WS 桥轮次 8788-8790、
> GUI 端到端 8795、推送桥接 8796-8799；GUI 离屏测试禁用 WS（不绑定端口）。
> 并发会互相抢端口导致误失败。
> `scripts/run_tests.sh` 已按顺序串行执行，任一失败立即非 0 退出，全部通过才打印 `ALL PASSED`。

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
3. **去重表按轮次组织**：一次 `start_read` → `stop_read` 算**一轮**；
   每轮开始自动清空上一轮数据，`count` 每轮从 1 开始重新计数。
   同一张卡（EPC+TID 相同）在本轮内只占一行，重复上报只累加「读取次数」，
   并更新天线、RSSI、最近读取时间；同一张卡在下一轮再次出现会重新计为新记录。
4. 「清空列表」随时手动清空当前轮的数据（广播 `clear`，**不带** `reason`），
   不影响读写器配置。
5. **TID 缺失兜底**：读写器没返回 TID（例如某些卡 TID 访问失败）时，退回仅按 EPC 去重；
   同一张卡同一轮内 TID 时有时无时会复用同一行：存储层迁移去重键，GUI/网页/推送
   一律按 EPC 建行，TID 只更新单元格。不会拆成两条。
   `tid=""` 仍照常推送给前端，不会整张卡丢弃。

> **去重是轮次级的**：不存在「按 EPC 永久去重」。
> 轮次由后端 `TagStore.begin_round()` 管理，桥接层收到换轮信号后广播
> `{"type":"clear","reason":"round","round":N}`，各前端据此清空自己的表格。
> 如果想减少读写器上报次数，还可以配置读写器的「标签上传参数」（重复过滤时间 / RSSI 阈值），
> 见下方 `read_epc_trigger.py setup`。

> 内存有界：去重表按 TTL（默认 **600s**）淘汰长时间未再读到的记录，
> 记录数上限 **4096**；界面日志最多 **1000** 行；GUI 表格行上限 **4096**；
> 网页前端最多保留 **500** 张标签。服务端 WS 待发送队列上限 **1024**、
> 单客户端队列 **256**；每客户端已见集合上限 **4096**（LRU）。

## 网页推送（WebSocket）

桌面端（GUI）或无界面服务是 **WebSocket 服务端**，网页前端是客户端。
前端连上后就能拿到轮次级去重后的 **EPC/TID 数据**，用于「增加企业资源时给物品绑定 EPC 码」：
读到新卡 → 前端自动把 EPC 填进表单。前端还可以**远程开始 / 停止盘点**。

```bash
# 桌面端启动（默认已开启推送）
scripts/run_gui.sh --ws-port 8765
# 无界面服务启动（同样默认监听 8765）
scripts/run_service.sh --ws-port 8765
# 局域网内其它机器的前端要连进来时
scripts/run_gui.sh --ws-host 0.0.0.0
scripts/run_service.sh --ws-host 0.0.0.0
```

- 默认监听 `ws://127.0.0.1:8765`，同一台机器上的浏览器直接连；
  跨机器时用 `--ws-host 0.0.0.0`，前端连 `ws://<主机IP>:8765`。
- 界面「连接」区下方有一行状态，显示推送地址和当前前端连接数。
- 重复上报会在桥接层按「轮次 + EPC」合并（每 250ms 一次，TID 取最新值），前端不会被刷爆；
  同一张卡 TID 从无到有不会再次触发 `isNew` 自动填表。

### 协议

全部是 JSON 文本帧。服务端 → 客户端：

| type | 字段 | 说明 |
|---|---|---|
| `hello` | `version` `clients` `server` | 连上后的第一帧，握手用 |
| `snapshot` | `tags[]` `round` | 连上时补一份当前轮标签全量；`tags` 元素结构同 `epc`（含 `tid`、`round`），`isNew=false`，顶层也带 `round` |
| `epc` | `epc` `pc` `antenna` `rssi` `tid` `round` `count` `isNew` `firstSeen` `lastSeen` | 一张标签的最新状态；`round` 为所属轮次 |
| `status` | `reading` `connected` `totalReads` `unique` `round`（服务端另有 `serial` `target`） | 当前状态（连上时先发一次，之后随变化推送） |
| `notice` | `level` `message`（写命令另有 `code` `requestId`） | 提示或错误（`level` 为 `info` / `warn` / `error`） |
| `clear` | `reason` `round`（手动清空时两者可缺省） | `reason="round"` = 换轮自动清空；缺失 = 手动 clear |
| `pong` | `ts` | 对客户端 `ping` 的回应 |

客户端 → 服务端：

| type | 说明 |
|---|---|
| `{"type":"ping"}` | 服务端回 `pong` |
| `{"type":"hello"}` | 服务端重发一次 `snapshot` |
| `{"type":"command","action":"start_read"}` | 开始盘点（开启新一轮） |
| `{"type":"command","action":"stop_read"}` | 停止盘点 |
| `{"type":"command","action":"clear"}` | 清空当前轮标签列表 |
| `{"type":"command","action":"write","requestId":"...","area":1,"start":1,"data":"..."}` | 预留写命令；服务端/桌面端校验后回 `notice`，`code="not_implemented"`、回显 `requestId`，**不会向读写器下发写指令** |

关于 `isNew`：**按客户端、按轮、按 EPC 计算**，即「这个前端连接在**当前轮**第一次见到这个 EPC」。
换轮（收到 `clear(reason="round")`）会清空该客户端的已见集合，同一张卡在新一轮会重新标 `isNew=true`。
同一张卡 TID 从无到有只在同一行更新 TID 字段，不会再次标 `isNew`、不会重复自动填表。
不能用全局去重集合——那样后连上的前端永远收不到新卡，扫码自动填表就失效了。

关于 `clear`：`{"type":"clear","reason":"round","round":N}` 是换轮自动清空，
`{"type":"clear"}` 是桌面端/服务端手动清空。前端应优先按 `reason` 区分，
但两种 clear 都意味着本客户端已见集合要清空。

`epc` 事件示例：

```json
{
  "type": "epc",
  "epc": "E20034120123456789000001",
  "pc": "3000",
  "antenna": 1,
  "rssi": 72,
  "tid": "E2806894000000000000000A",
  "round": 2,
  "count": 3,
  "isNew": true,
  "firstSeen": 1796295644.18,
  "lastSeen": 1796295646.02
}
```

写命令被拒绝时的 `notice` 示例：

```json
{
  "type": "notice",
  "level": "warn",
  "message": "写命令框架已预留，当前版本不下发写操作",
  "code": "not_implemented",
  "requestId": "write-1a2b3c4d"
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
    setRound(msg.round);
  }
  if (msg.type === "clear") {
    // reason === "round" 表示换轮自动清空；缺失表示手动 clear
    clearTagTable(msg.reason ?? "manual", msg.round ?? 0);
  }
  if (msg.type === "notice" && msg.code === "not_implemented") {
    console.warn(`写命令未实现：requestId=${msg.requestId}`);
  }
};

// 远程开始 / 停止盘点
ws.send(JSON.stringify({ type: "command", action: "start_read" }));
ws.send(JSON.stringify({ type: "command", action: "stop_read" }));
```

### 验证用前端

`web/` 是一个**不依赖任何构建工具**的静态页面，模拟「新增企业资源 → 绑定 EPC」的表单：

- 顶栏：**开始读取 / 停止读取**远程控制读写器，状态灯显示当前是否在读取，并显示当前轮次
- 左栏：实时 EPC 列表（已去重，带次数 / RSSI / 天线 / TID / 最近读取），可点「填入」；
  换轮或手动 clear 时自动清空，最多保留 500 张
- 右栏：企业资源表单（名称 / 编号 / 位置 / 数量 / 绑定 EPC），新 EPC 到达时自动填入 EPC 框
- **读取中表单锁定**：盘点时标签持续变动，此时填写绑定内容容易绑错卡，
  所以读取期间名称 / 编号 / 位置 / 数量全部禁用，只保留 EPC 自动填入；停止读取后才解锁
- 底部：事件日志（最多保留 300 行）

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
| `src/reader_service.py` | 无界面常驻服务：HID/TCP 自动连接与退避重连、控制指令队列、WebSocket 广播 |
| `src/write_commands.py` | 写命令解析/校验与 `not_implemented` 拒绝响应（不导入 SDK、不下发写操作） |
| `src/epc_ws_server.py` | `EpcWebSocketBridge`：独立线程里的 asyncio WebSocket 服务，跨线程安全地广播标签事件、转发前端指令 |
| `src/epc_simulator.py` | 无硬件演示：模拟标签流 + 静态文件服务 + 远程启停 |
| `scripts/run_service.sh` | 启动无界面常驻服务（参数原样转发给 `src/reader_service.py`） |
| `scripts/run_tests.sh` | 一键串行全量回归（13 个测试文件） |
| `web/index.html` `app.js` `style.css` | 验证用前端 |
| `tests/test_ws_bridge.py` | 推送桥单元测试 |
| `tests/test_gui_ws.py` | 桌面端 → WebSocket 端到端测试（含远程启停） |
| `tests/test_backend_tid.py` | 后端 TID、轮次、TTL / 上限测试 |
| `tests/test_round_store.py` | `TagStore` 轮次语义与有界淘汰测试 |
| `tests/test_ws_round.py` | WS 桥轮次字段、有序推送、有界队列测试 |
| `tests/test_device_identity.py` | 设备稳定身份与接口选择测试 |
| `tests/test_write_commands.py` | 写命令校验与 `not_implemented` 拒绝测试 |
| `tests/test_reader_service.py` | 无界面服务连接/退避/指令/写拒绝测试 |
| `tests/test_web_static.py` | 网页前端静态检查（TID / 轮次 / 内存有界） |
| `tests/test_docs_static.py` | README 文档静态检查 |

线程模型：Qt 主线程 / SDK 接收线程调用 `bridge.publish_tag()`（非阻塞入队），
桥接线程里的 asyncio 循环每 250ms 合并一次**同轮次 + EPC** 的重复上报（TID 取最新），再逐个客户端写帧。
前端下发的指令在事件循环线程收到后，GUI 会转成 Qt 信号排到主线程执行，避免跨线程操作界面；
无界面服务则入有界控制队列，由主循环串行执行。

## 无界面常驻服务

`src/reader_service.py` 是**不依赖 PyQt** 的常驻进程，适合部署在无显示器/无桌面环境的机器上。
它复用 `ReaderBackend` 与 `EpcWebSocketBridge`，WebSocket 协议与桌面端完全一致
（`epc` / `snapshot` / `status` / `clear` / `notice` 等，见上一节），前端无需区分连的是 GUI 还是服务。

```bash
uv run python src/reader_service.py
scripts/run_service.sh
scripts/run_service.sh --tcp 192.168.1.168:8160
scripts/run_service.sh --ws-host 0.0.0.0 --ws-port 8765
```

### 自动连接策略

- **USB-HID**：按 VID/PID（`0x03EB` / `0x2421`）枚举，周期性（`--poll-interval`，默认 2.0s）
  查找 `usage_page=0xFF00` 的厂商数据接口；插上自动连接，拔出自动断开。
- **TCP**：启动即尝试连接；失败或断线后按退避序列重试
  **1 / 2 / 4 / 8 / 16 / 30 秒**，之后一直按 30 秒重试。
- 连接成功后读取一次设备信息，`status` 里的 `serial` 带读写器序列号；断开时清空。

### 行为边界（重要）

- **首次启动只连接、不自动盘点**。服务不会自己下发盘点命令，
  必须由网页前端或任意 WebSocket 客户端下发 `{"type":"command","action":"start_read"}`。
- **读取中拔出**：链路断开、`reading` 变为 `false`（`status` 会推送）；
  重新插入后服务会**自动重连**，但**不自动恢复盘点**，必须重新下发 `start_read`。
  这是刻意的：避免在无人值守时自动开始盘点。
- 换轮语义与 GUI 相同：每次 `start_read` 请求（发送盘点命令**之前**）开启新一轮并清空上一轮，
  服务端广播 `clear(reason="round")`；若盘点命令失败，上一轮数据也已清空。
- 手动 `clear` 只清空当前轮数据，广播的 `clear` 不带 `reason`。
- 写命令只校验参数并回 `notice`（`code="not_implemented"`，回显 `requestId`），
  **绝不下发任何写指令**。校验失败回 `notice`（`level="error"`，`code="invalid_write"`）。
  GUI、无界面服务与模拟器的写命令拒绝都走同一套结构化字段（`code` + `requestId`）。
- 所有控制指令（含 WS 回调与链路事件）都进**有界控制队列（256）**，
  由主循环串行执行，SDK 调用不在 WebSocket 事件循环线程里跑。

### 常驻韧性（2026-12-09 新增）

面向「长期跑在工控机后台、无人值守」补的几条保障：

- **主循环不因单次异常退出**：指令执行、连接轮询里任何未预期异常只记日志（带堆栈），
  服务继续运行；异常路径同样推进轮询周期，不会空转。
- **WebSocket 桥自愈**：桥线程意外退出后，轮询周期内自动重启（失败按 2/4/8/16/30 秒退避），
  并推一条 `notice` 提示前端重连——不再出现「进程活着但前端连不上」的假活状态。
- **SDK 线程可回收**：厂商 SDK 的接收/解析线程强制 daemon，ringLock 等待上限 1 秒。
  连接没干净关闭（SDK 卡死、close 抛异常）时进程仍能退出，反复拔插不泄漏线程。
- **日志不丢**：SDK 内部的 print() 统一转到日志（stdout 不可写时也不会把 SDK 线程打死）；
  后台线程未捕获的异常写入日志；`--log-file` 提供滚动落盘。
- **退出信号**：`SIGINT` / `SIGTERM` / `SIGBREAK`（Windows）都走「停盘点 → 断连接 → 停桥」。

#### 已知限制

- **TCP 连接尝试中收到 SIGTERM**（2026-12-09 实测）：SDK 连接超时已从缺省 **3 秒**
  收紧到 **2.0 秒**（`connect_tcp` 给 `openTcp` 显式传 `timeout`）。用黑洞地址
  `192.0.2.1` 实测：信号在连接开始 0.3 秒后到达约 **1.7 秒**退出；信号恰好落在
  连接刚开始时约 **2.04 秒**——只是压线，**仍可能略超 2 秒目标**（修复前约 3 秒以上）。
  HID 与空闲场景实测约 **0.1–2 秒**。要彻底压进 2 秒，需把 TCP 连接挪出主循环线程（当前未做）。
- **进程退出不再被 SDK 线程卡住**（2026-12-09）：SDK 线程原先是非 daemon 线程，
  连接没干净关闭时解释器退出阶段会一直等它们，`SIGTERM` 之后进程挂死、只能被 `SIGKILL`。
- **写 TID 未实现**：当前版本只读取 EPC/TID；写命令仅做参数校验并回
  `not_implemented`（见上文「写命令预留」），**不会向读写器下发任何写指令**。
  写 TID（写标签区）属于实验性/未实现能力。

### 内存边界

| 位置 | 上限 | 说明 |
|---|---|---|
| 去重表 TTL | 600s | 超过 `last_seen + ttl` 的记录被淘汰（`--ttl` 可调） |
| 去重表记录数 | 4096 | 超出时淘汰最久未读的一条 |
| WS 待发送队列 | 1024 | 全局标签队列；满时 O(1) 丢弃**新** `epc` 帧；控制帧走独立队列（256） |
| 单个客户端队列 | 256 | 慢客户端不拖垮广播，满时丢弃新标签、保留控制帧 |
| 客户端已见集合 | 4096 | 按 EPC 的 LRU 淘汰最旧 key，长轮次内不会无界增长 |
| GUI 表格行 | 4096 | 表格行数 ≤ `MAX_TABLE_ROWS(4096)`；统计以 store 为准，store 侧 TTL/上限淘汰不会回溯删行 |
| 控制队列 | 256 | 前端指令异常密集时丢弃新指令，绝不阻塞发送方 |
| GUI 运行日志 | 1000 行 | `QPlainTextEdit` 最大块数 |
| 网页前端标签 | 500 张 | 浏览器内存有界，按 `lastSeen` 淘汰最旧 |
| 网页事件日志 | 300 行 | 浏览器内存有界 |

### 日志

日志输出到 **stderr**，由 `--log-level` 控制（`debug` / `info` / `warning` / `error` / `critical`）。
重连、拔插、指令执行、写命令拒绝都会记录；`SIGINT` / `SIGTERM` 会先停止盘点、断开连接再退出。

2026-12-09 起：`--log-file PATH` 可把同一份日志滚动写入文件（5MiB × 3 份）；
厂商 SDK 的 print() 与后台线程未捕获异常都会进日志，不再散落到 stdout 或直接丢失。

## 目录结构

```
.
├── pyproject.toml            # 依赖：uhfreaderapi + pyqt6 + websockets
├── uv.lock / requirements.txt
├── uv.toml                   # uv cache-dir 落到工程内（见“沙箱注意”）
├── .python-version           # 3.10.11
├── scripts/run_gui.sh        # 启动 PyQt 界面
├── scripts/run_service.sh    # 启动无界面常驻服务
├── scripts/run_tests.sh      # 一键串行全量回归
├── scripts/run_web.sh        # 只起网页静态服务（页面 → 真实桌面端）
├── scripts/run_demo.sh       # 无硬件演示（模拟标签流 + 网页）
├── src/
│   ├── reader_service.py     # 无界面常驻服务（HID/TCP 自动连接 + WS 广播）
│   ├── reader_backend.py     # 连接 / 盘点启停 / 轮次与 EPC+TID 去重（不依赖 GUI）
│   ├── reader_gui.py         # PyQt6 界面
│   ├── reader_link.py        # HID 接口选择 / 设备稳定身份 / 客户端打开 / 命令编码 / SDK 运行时补丁
│   ├── write_commands.py     # 写命令校验与 not_implemented 拒绝（不碰 SDK）
│   ├── epc_ws_server.py      # WebSocket 推送桥（轮次去重 → 网页前端）
│   ├── epc_simulator.py      # 无硬件演示：模拟标签流 + 静态服务
│   ├── read_epc_hid.py       # USB-HID 单次读 EPC（命令行）
│   └── read_epc_trigger.py   # 门禁式被动触发 / 白名单（命令行）
├── web/                      # 验证用前端（纯静态，无需构建）
│   ├── index.html
│   ├── app.js
│   └── style.css
├── tests/
│   ├── fake_reader.py            # 假读写器（内存实现 hid.device + 协议应答）
│   ├── test_gui_backend.py       # 后端与去重测试
│   ├── test_gui_offscreen.py     # 离屏 PyQt 界面全流程测试
│   ├── test_ws_bridge.py         # WebSocket 推送桥测试
│   ├── test_gui_ws.py            # 桌面端 → WebSocket 端到端测试
│   ├── run_fake_tests.py         # 命令行脚本回归测试
│   ├── test_backend_tid.py       # 后端 TID / 轮次 / TTL / 上限测试
│   ├── test_round_store.py       # TagStore 轮次与有界淘汰测试
│   ├── test_ws_round.py          # WS 桥轮次 / 有序 / 有界队列测试
│   ├── test_device_identity.py   # 设备稳定身份 / 接口选择测试
│   ├── test_write_commands.py    # 写命令校验与拒绝测试
│   ├── test_reader_service.py    # 无界面服务测试
│   ├── test_web_static.py        # 网页前端静态检查
│   └── test_docs_static.py       # README 文档静态检查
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

### 热插拔与稳定身份（2026-12-08 新增）

- **稳定身份**是 `serial_number + usage_page + interface_number` 三元组。
  拔插后 HID 的 `path` 会变化（macOS 形如 `b'DevSrvsID:...'`），**不能**作为持久身份；
  `path` 只用于本次 `openUsbHid(path)`，重连时靠稳定身份重新定位同一个接口。
- 同一台设备枚举出多个 `0xFF00` 接口时，按 `(serial_number, interface_number)` 字典序
  确定性选择，避免系统枚举顺序变化导致每次连到不同接口（见 `select_data_interface()`）。
- **USB-HID 没有断开回调**：靠常驻服务周期轮询接口列表发现拔出/插入
  （`--poll-interval`，默认 2.0s）。
- **TCP 有 `callTcpDisconnect` 回调**：SDK 通知断线后，服务断开并按退避序列重连。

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

## 打包（macOS / Windows 可执行文件）

用 PyInstaller 打 onedir 产物。**不能交叉编译**：macOS 的 `.app` 必须在 mac 上打，
Windows 的 `.exe` 必须在 Windows 上打。

```bash
uv sync --group packaging     # 装 PyInstaller（独立依赖组，不影响开发环境）
scripts/build_dist.sh         # 打包当前平台，产物落在 dist/（已 gitignore）
```

| 平台 | 图形界面 | 常驻服务 |
|---|---|---|
| macOS | `dist/UHF EPC Reader.app` | `dist/uhf-reader-service/uhf-reader-service` |
| Windows | `dist/uhf-reader/uhf-reader.exe` | `dist/uhf-reader-service/uhf-reader-service.exe` |

本机实测体积：`UHF EPC Reader.app` 约 67MB，常驻服务约 18MB。

Windows x64 产物由 `.github/workflows/build-desktop.yml` 在 `windows-latest` 上自动构建：
`main` 分支 push（含 PR 合并进 main）或 `workflow_dispatch` 手动触发，
产物打包为 `uhf-reader-windows-x64.zip` 并上传为 Actions artifact。

打包配置在 `packaging/reader_gui.spec` 与 `packaging/reader_service.spec`。

注意事项：

- **Python 必须锁 3.10**：`hidapi==0.13.1` 的预编译轮子只到 cp311，3.12+ 会退化成源码编译。
- **macOS 输入监控**：打包后授权对象是 `.app` 本身（不是终端），否则 HID 连接报 `open failed`。
- **签名**：本机自用 PyInstaller 的 ad-hoc 签名即可；分发到别的 Mac 需要 Developer ID + 公证，
  未签名 Windows exe 会有 SmartScreen 提示。
- **架构**：arm64 与 x86_64 是两个独立产物，取决于构建机（`macos-latest` 是 arm64）。
- 演示用的 `src/epc_simulator.py` 依赖 `web/` 静态目录，未纳入打包。

## 参考资料

- `python-api/RFID读写器开发指南-Python.pdf`
- `python-api/example/`（22 个厂商示例）
- `docs/RFID读写器数据通信协议.pdf`
