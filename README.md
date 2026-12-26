# 4D 多机位低成本软件同步采集系统

PC Web 主控台 + iOS 相机 App，用**手机热点 / PC 移动热点**组网，通过**简化 NTP 对时 + 预约时间戳触发**实现多台 iPhone 软件同步拍摄，为后续 4DGS / 4DNeRF 动态场景重建提供数据。

- 同步精度目标：软件同步误差 **< 10 ms**（配合 120fps 慢动作，误差在 **1~2 帧**内）
- 后期辅以**闪光灯 / 拍板声**做帧级硬对齐
- 兼容 **iPhone X ~ iPhone 16/17 全系（iOS 15+）**，不依赖新旗舰独占硬件

---

## 目录结构

```text
multicam-4d-sync/
├── README.md                  # 本文档：环境安装、组网、Xcode 配置与现场开拍步骤
├── pc_controller/
│   ├── requirements.txt       # websockets, aiohttp
│   └── pc_controller.py       # WebSocket 同步服务 + 内置 Web 图形化主控台（单文件）
└── ios_app/
    ├── Info_Additions.plist   # 需要添加到 Xcode Info.plist 的权限字段说明
    └── MultiCamSync/
        ├── SyncCameraManager.swift   # 相机管线 + 对时 + 预约录制
        └── ContentView.swift         # SwiftUI 界面
```

---

## 一、同步原理

### 1. 简化 NTP 对时（Ping-Pong）

```
PC                                   iPhone
│  ping {seq, t0}  ────────────────► │  t1 = 手机本地毫秒时间
│  ◄──────────────  pong {seq, t0, t1}
│  记 t_recv
│
│  RTT    = t_recv - t0
│  offset = t1 - (t0 + t_recv) / 2      # 手机时钟 − PC 时钟
```

- 新设备注册上线、或点击「🔄 全部重新对时」时，连续发送 **10 轮** ping。
- 取 **RTT 最小**的那一轮计算 `offset`（网络抖动最小的一次最接近真实时钟偏移）。
- 手机端时钟使用 `CACurrentMediaTime() * 1000 + bootEpochOffsetMs`：单调时钟递推，**系统后台校时 / 手动改时间都不会导致跳变**。

### 2. 预约时间戳触发

PC 选定一个未来时刻 `target_pc_ms = now + 倒计时 + 300ms 余量`，然后**逐台换算**成各手机自己的触发时刻：

```
target_phone_ms = target_pc_ms + offset_ms
```

手机端用 2ms 轮询本地时钟，到点即调用 `startRecording`，误差主要来自调度抖动（通常 1~3 ms）。

### 3. 误差预算

| 来源 | 典型量级 |
| --- | --- |
| 对时误差（Wi-Fi RTT 2~8 ms，取最小 RTT 轮） | 1~4 ms |
| 手机端触发调度抖动 | 1~3 ms |
| 录像文件首帧落盘偏差 | ≤ 1 帧 |
| **合计（120fps，1 帧 = 8.33 ms）** | **约 1~2 帧** |

---

## 二、PC 主控台安装与启动

### 环境

- Python 3.8+（Windows / macOS / Linux 均可）
- 无需外网，PC 与所有 iPhone 处于同一局域网即可

### 安装

```bash
cd multicam-4d-sync/pc_controller
pip install -r requirements.txt
```

### 启动

```bash
python pc_controller.py
# 可选参数
python pc_controller.py --ws-port 8765 --http-port 8080 --host 0.0.0.0
```

启动后终端会打印：

```
====================================================================
  4D 多机位同步采集系统 —— PC 主控台已启动
====================================================================
  WebSocket 同步服务 : ws://0.0.0.0:8765
  Web 图形控制台     : http://127.0.0.1:8080
  手机 App 填写的 IP : 192.168.137.1   端口 8765
====================================================================
```

浏览器打开 **http://127.0.0.1:8080** 即为暗色主控台。

### 端口

| 服务 | 地址 |
| --- | --- |
| WebSocket 同步服务 | `0.0.0.0:8765` |
| Web 图形控制台 | `http://127.0.0.1:8080` |

### 防火墙（Windows 首次运行必看）

首次启动会弹出 Windows 防火墙授权框，**必须同时勾选「专用网络」和「公用网络」**并允许访问。
若手机连不上，把 `python.exe` 加入防火墙白名单，或手动放行入站 TCP 8765。

### 主控台功能

- 顶部显示 PC 局域网 IP 与端口提示（自动探测，无需手查 `ipconfig`）
- 参数输入：**场次 (Scene)**、**镜号 (Take，开拍后自动 +1)**、**录制时长 (秒)**、**开拍倒计时 (秒)**
- 三个大按钮：**🔄 全部重新对时**、**🔒 锁定曝光/对焦**、**⏺ 同步开拍**
- 实时机位表格（每 800 ms 轮询 `/api/status`）：机位 ID、帧率、最小 RTT、Offset、状态徽章

### HTTP 接口（供脚本/自动化调用）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/status` | 机位列表与对时结果快照 |
| POST | `/api/resync` | 全部重新对时（10 轮） |
| POST | `/api/lock` | `{"locked": true}` 广播锁定/解锁 AE/AF/AWB |
| POST | `/api/record` | `{"scene","take","countdown_sec","duration_sec"}` 预约开拍 |

---

## 三、组网

### 推荐做法

> **用 PC 移动热点或一台独立备用机开 5GHz 热点，不要用采集机（要拍的 iPhone）开热点。**

原因：采集机开热点时射频与相机 ISP 同时满载，容易发热降频、帧率掉到 60fps 以下；
且热点主机会占用额外电量与带宽。PC 移动热点（Windows 设置 → 网络和 Internet → 移动热点，
频段选 **5 GHz**）是最省事的方案，PC 有线/无线上网都不影响，PC 自身也稳在局域网里。

| 热点方式 | 手机端填的 PC IP | 备注 |
| --- | --- | --- |
| Windows 移动热点 | 通常 `192.168.137.1` | 以主控台页面顶部显示为准 |
| 另一台 iPhone 个人热点 | `172.20.10.1`（热点机） | PC 连该热点后，PC 自己的 IP 见主控台 |
| 独立路由器 | PC 的局域网 IP | 5GHz Wi-Fi，关闭 AP 隔离 |

**务必关闭 AP 隔离 / 客户端隔离**（部分路由器默认开启，会导致设备互 ping 不通）。

### 检查清单

1. 所有 iPhone 连同一个 5GHz 热点（不要混用 2.4GHz）
2. 每台手机关闭「低数据模式」「个人热点自动关闭」，**不要开省电模式**（会限制性能与帧率）
3. PC 防火墙已放行 8765
4. 手机能 ping 通 PC（可用 App Store 上的 Ping 工具验证）

---

## 四、iOS App：Xcode 配置

### 1. 新建工程

1. Xcode → File → New → Project → **iOS → App**
2. Product Name: `MultiCamSync`，Interface: **SwiftUI**，Language: **Swift**
3. Deployment Target 设为 **iOS 15.0**（兼容 iPhone X ~ iPhone 16/17）

### 2. 放入源码

把 `ios_app/MultiCamSync/` 下的两个文件拖进工程（勾选 **Copy items if needed**、**Add to target**）：

- `SyncCameraManager.swift`
- `ContentView.swift`

工程会自动生成的 `ContentView.swift` 直接覆盖即可（保留 `MultiCamSyncApp.swift`）。

### 3. 配置 Info.plist

按 `ios_app/Info_Additions.plist` 的注释，逐条添加（**缺一项都会出问题**）：

| Key | 类型 | 必填原因 |
| --- | --- | --- |
| `NSCameraUsageDescription` | String | 相机权限，缺了启动即崩 |
| `NSMicrophoneUsageDescription` | String | 录制拍板声参考 |
| `NSLocalNetworkUsageDescription` | String | **必须**，否则 iOS 拦截局域网 WebSocket |
| `UIFileSharingEnabled` | YES | 开启后可用数据线在访达/iTunes 批量拷出 MP4 |
| `LSSupportsOpeningDocumentsInPlace` | YES | 建议开启，方便文件管理 |
| `UISupportedInterfaceOrientations` | Array | 建议只留横屏，与相机锁定的 landscapeRight 一致 |

### 4. 签名与真机运行

- Signing & Capabilities → 勾选 Automatically manage signing，选自己的 Team
- 选真机（**高帧率必须真机测试，模拟器无相机**）→ Run
- 首次启动会弹「允许访问相机 / 麦克风 / 本地网络」，**三个都要点允许**

### 5. 相机管线要点（代码已实现）

- 防息屏：`UIApplication.shared.isIdleTimerDisabled = true`
- 恒定高帧率：遍历 `AVCaptureDevice.formats`，优先 **1920×1080 @ 120fps**；
  旧机型不支持时**自动降级到 1920×1080 @ 60fps**；同时锁死
  `activeVideoMinFrameDuration` 与 `activeVideoMaxFrameDuration`
- **关闭防抖**：`conn.preferredVideoStabilizationMode = .off`
  （防抖会逐帧裁切/形变画面，破坏相机内参一致性）
- **锁定方向**：`landscapeRight`（iOS 17+ 用 `videoRotationAngle = 90`，等价）
- AE / AF / AWB 一键锁定/解锁，并响应 PC 端 `lock_camera` 远程指令
- 防时钟跳变：`CACurrentMediaTime() * 1000.0 + bootEpochOffsetMs`
- 文件命名：`{scene}_{take}_{device_id}.mp4`，保存到 App Documents 目录

### 6. 用 iPad 试拍（推荐先做一遍）

iPad 可以直接用同一份工程试跑，工程不需要改：

- 选 iPad 设备 Run；Info.plist 里建议再加 `UIRequiresFullScreen = YES`（只支持横屏的 iPad App 需要声明全屏，本地调试不加也能跑）
- 界面在 iPad 上字会偏小但功能完整，横屏握持即可
- 帧率按机型自动选择：支持 1080p@120 的 iPad（多数 iPad Pro / Air）跑 120fps，
  其余自动降到 1080p@60，极老机型可能只有 1080p@30 —— 以顶部 FPS 标签的实际值为准
- 免费 Apple ID 签名同样 7 天过期，到期重新 Run 一次即可
- 单台 iPad 就能验证「连接 → 对时 → 锁定 → 预约开拍 → 导出 MP4」整条链路；
  要验证多机位同步误差，再借一台手机/iPad 加入即可

---

## 五、现场开拍步骤

1. **组网**：PC 开 5GHz 移动热点（或备用机开热点），所有 iPhone 连上同一热点。
2. **PC**：启动 `python pc_controller.py`，浏览器打开 `http://127.0.0.1:8080`，记下页面顶部的 PC IP。
3. **手机**：打开 App，底部面板填 PC IP 和机位 ID（`cam1`、`cam2`…），点「连接」。
   - 状态栏圆点变绿、出现 `offset xx ms` 即表示**已对时**
   - 主控台表格里能看到该机位、帧率、最小 RTT、Offset
4. **锁定**：在主控台点「🔒 锁定曝光/对焦」，各机位自动锁定 AE/AF/AWB
   （拍摄期间画面不会再自动变化，避免各机位曝光漂移）。
5. **开拍**：填场次、镜号、录制时长（**建议 ≤ 30 秒**）、倒计时，点「⏺ 同步开拍」。
   - 手机屏幕显示大号倒计时，倒计时归零瞬间各机位同时开始录制
   - 镜号会自动 +1，方便连续拍多条
6. **硬对齐锚点**：开拍瞬间在**所有机位的共同视野内**按一次闪光灯或拍一次手。
7. **导出**：录完后用数据线连接 PC → 访达（macOS）/ iTunes（Windows）→ 选中 App → 文件 → MultiCamSync → Documents，
   把 `{scene}_{take}_{device_id}.mp4` 批量拷出（比热点回传快得多）。
   文件名自带场次/镜号/机位，无需再整理。

---

## 六、注意事项（避坑）

### 热点组网

- **建议用 PC 移动热点或独立备用机开 5GHz 热点，不要用采集机开热点。**
  采集机开热点会同时占用射频与相机 ISP，极易发热降频、帧率跌破 120fps。
- 优先 5GHz；2.4GHz 干扰大、RTT 抖动高，容易把对时误差推到 10 ms 以上。
- 关闭路由器的 AP 隔离 / 客户端隔离。

### 拍摄避坑

- **单次录制控制在 30 秒以内**，防止老款 iPhone 发烫降频（降频后帧率从 120 掉到 60 甚至 30，恒定帧率就没了）。
- 长时间拍摄每条之间**留 20~30 秒散热**；必要时摘掉手机壳、避免阳光直射。
- **室内避免使用会频闪的灯管**（普通日光灯、劣质 LED），120fps 下会拍出滚动条纹；
  优先用自然光或高频无频闪灯。
- **开拍瞬间在共同视野内按一次闪光灯或拍手**，作为后期帧级硬对齐锚点。
- 拍摄前固定好机位再点「锁定曝光/对焦」，锁定后不要触碰镜头。
- 手机电量建议 > 50%，关闭省电模式 / 低电量模式。

### 后期抽帧

手机录的是可变帧率（VFR），直接按帧号抽帧会**越往后越不同步**，必须强制恒定帧率：

```bash
# 强制 120fps 恒定帧率抽帧（老版本 ffmpeg）
ffmpeg -i scene01_1_cam1.mp4 -vsync cfr -r 120 frames/cam1/%05d.png

# 新版 ffmpeg（>= 5.1，-vsync 已废弃）用 -fps_mode
ffmpeg -i scene01_1_cam1.mp4 -fps_mode cfr -r 120 frames/cam1/%05d.png

# 60fps 降级机型
ffmpeg -i scene01_1_cam1.mp4 -fps_mode cfr -r 60 frames/cam1/%05d.png

# 先探测真实帧率与时间戳
ffprobe -v error -select_streams v:0 -show_entries stream=r_frame_rate,avg_frame_rate,nb_frames -of default=nw=1 scene01_1_cam1.mp4
```

抽帧后用**闪光灯那一帧**（或拍板声波峰对应帧）作为各机位帧号对齐的基准。

---

## 七、常见问题

| 现象 | 排查 |
| --- | --- |
| App 点「连接」无反应 | 未加 `NSLocalNetworkUsageDescription`；或手机连的是 2.4GHz/不同热点；或 PC 防火墙拦了 8765 |
| 主控台一直不显示机位 | 先确认手机能 ping 通 PC；确认 PC 页面顶部 IP 是当前热点网段 |
| 状态一直「连接中」没 offset | 对时失败，看 PC 终端日志（是否有 pong 超时）；Wi-Fi 干扰大时重试 |
| 最小 RTT 很大（> 20 ms） | 2.4GHz / 距离远 / 有设备在下载；换 5GHz、靠近热点 |
| 帧率不是 120 | 机型不支持 1080p@120，App 已自动降到 60；或手机过热降频（静置散热后重试） |
| 录制没有声音 | 未授权麦克风；`NSMicrophoneUsageDescription` 未配置 |
| 文件在访达里看不到 | `UIFileSharingEnabled` 未开启，或需要在 App 里先录一条 |
| 抽帧越往后越不同步 | 未用 `-vsync cfr -r 120` / `-fps_mode cfr` |

---

## 八、通信协议（WebSocket，JSON 文本）

**手机 → PC**

```json
{"type":"register","device_id":"cam1","fps":120.0}
{"type":"pong","seq":3,"t0":1798211494025.8,"t1":1798211494150.2}
{"type":"status","fps":119.8,"state":"recording","locked":true}
{"type":"record_done","file":"scene01_1_cam1.mp4"}
{"type":"error","message":"..."}
```

**PC → 手机**

```json
{"type":"ping","seq":3,"t0":1798211494025.8}
{"type":"sync_result","offset_ms":123.456,"rtt_ms":4.12,"rounds_ok":10}
{"type":"lock_camera","locked":true}
{"type":"schedule_record","scene":"scene01","take":"1",
 "target_pc_ms":1798211494025.8,"target_phone_ms":1798211494149.2,"duration_sec":10}
```

---

## 九、无 Mac：GitHub Actions 云端编译 + Sideloadly 安装

Xcode 只有 macOS 版，Windows 上装不了。没有 Mac 时走这条路：
**GitHub 的 macOS 虚拟机跑 Xcode 编译 → 产出未签名 ipa → 在 Windows 上用 Sideloadly 签名装进 iPad**。

仓库里已经备好三样东西：

| 文件 | 作用 |
| --- | --- |
| `ios_app/project.yml` | XcodeGen 工程描述，自动生成 `MultiCamSync.xcodeproj` 和 `Info.plist`（含全部权限键、横屏、文件共享），不用手动建工程 |
| `.github/workflows/ios-build.yml` | 云端编译脚本：装 XcodeGen → 生成工程 → 编译 → 校验权限键 → 打包 ipa → 上传产物 |
| `ios_app/MultiCamSync/MultiCamSyncApp.swift` | SwiftUI 入口（`@main`），云端生成工程时必须有 |

### 步骤

1. **建仓库**：注册/登录 GitHub → New repository → 名字随意 → **Public**（公开仓库 Actions 免费；私有仓库每月 2000 分钟，macOS 按 10 倍计，一次构建约吃掉 30~50 分钟额度）
2. **推代码**：把 `multicam-4d-sync` 整个目录推上去（Git Bash 或 GitHub Desktop 都行）
   ```bash
   cd multicam-4d-sync
   git init && git add . && git commit -m "init"
   git branch -M main
   git remote add origin https://github.com/<你的用户名>/<仓库名>.git
   git push -u origin main
   ```
   `.gitignore` 已排除生成物（`.xcodeproj`、`Info.plist`、`build/`、`*.ipa`）
3. **等编译**：push 后 Actions 自动跑；也可在仓库 **Actions → Build iOS ipa → Run workflow** 手动触发。约 3~6 分钟
4. **下载产物**：构建成功的页面底部 **Artifacts → MultiCamSync-unsigned-ipa**，下载后解压得到 `MultiCamSync-unsigned.ipa`
5. **装到 iPad**：
   - Windows 下载安装 **Sideloadly**（https://sideloadly.io）
   - 数据线连 iPad，iPad 上点「信任此电脑」
   - 把 ipa 拖进 Sideloadly，填 **Apple ID + 密码**（建议用 App 专用密码），设备选你的 iPad，点 **Start**
6. **信任开发者**：iPad → 设置 → 通用 → VPN与设备管理 → 找到你的 Apple ID → **信任**
7. **7 天后过期**：免费 Apple ID 签名有效期 7 天，到期重新走第 5 步即可（想自动续签可用 AltStore）

### 限制与排查

- 免费 Apple ID：最多同时 3 个 App、每年最多 10 台设备
- 构建失败先看 Actions 日志；`Verify Info.plist keys` 这一步会把最终打进包里的权限键打印出来，可用来确认配置生效
- 若报签名错误，确认 workflow 里的 `CODE_SIGNING_ALLOWED=NO` 生效（云端只做编译，不签名）
- 若报 `No scheme named MultiCamSync`，说明 `project.yml` 没被 XcodeGen 正确读取，检查 `ios_app` 目录下是否只有一份 `project.yml`
- **构建秒变 Cancelled（只跑 1~2 秒）**：`runs-on` 用了已下线的镜像标签。`macos-14` 已于 2026-11-02 退役，现在用 `macos-15`（或 `macos-latest` = macOS 26）
- 若报 `invalid value '5.9' in '-swift-version 5.9'`：`SWIFT_VERSION` 只能填 `4.0 / 4.2 / 5.0 / 6.0`，本项目固定用 `5.0`（Swift 5 语言模式，避开 Swift 6 严格并发检查）
- 若报 iOS 部署目标告警：Xcode 26 起最低只支持 15.6，`project.yml` 里已改为 `15.6`

---

## 十、实时监看与参数调节

控制台新增「实时监看与参数调节」卡片：每台机位一块预览画面 + 一组独立控件，顶部还有一套「统一调整」控件。

### 监看是怎么做的

- 手机端从 `AVCaptureVideoDataOutput` 抓帧 → 缩放到宽 640 → JPEG（质量 0.5）→ base64 → 通过**已有的 WebSocket** 推给 PC
- PC 缓存每台最新一帧，浏览器用 `GET /api/frame/{device_id}` 轮询（约 2.5 次/秒）显示
- **预览只是监看用**，与录制完全独立：录制仍是 1080p@120fps 全质量，不会因为开了预览而掉帧
- 预览帧率可选 1 / 2 / 4 fps；多机位时建议 1~2 fps，避免挤占无线带宽

### 可调参数

| 参数 | 键名 | 取值 | 说明 |
| --- | --- | --- | --- |
| 帧率 | `fps` | 30 / 60 / 120 | 只在 1920×1080 格式内切换；不支持时自动选最接近的可用值；录制中不可切换 |
| 变焦（焦距） | `zoom` | 1.0 ~ 设备上限 | 数字变焦倍数，范围由机位能力上报 |
| 曝光模式 | `exposure_mode` | `auto` / `locked` / `custom` | `custom` 需配合下面两项 |
| 手动快门 | `exposure_duration` | 秒 | 自动按机型能力范围夹紧 |
| 手动 ISO | `iso` | 数值 | 自动按机型能力范围夹紧 |
| 曝光补偿 | `exposure_bias` | EV | 范围由机位上报（常见 -2 ~ +2） |
| 对焦模式 | `focus_mode` | `auto` / `locked` | |
| 对焦位置 | `focus_position` | 0（远）~ 1（近） | 配合 `locked` 使用 |
| 白平衡 | `wb_mode` | `auto` / `locked` | |

所有参数都支持**单台下发**和**全部下发**（`device_id: "cam1"` 或 `"all"`），未出现的键保持不变。

### 新增 HTTP 接口

| 接口 | 方法 | 说明 |
| --- | --- | --- |
| `/api/frame/{device_id}` | GET | 该机位最新一帧预览（JPEG） |
| `/api/params` | POST | `{"device_id": "cam1"\|"all", "params": {...}}` 下发参数 |
| `/api/preview` | POST | `{"device_id": "all", "enabled": true, "fps": 2}` 开关预览推流 |
| `/api/caps` | POST | 请求机位重新上报能力（可用帧率、变焦范围、曝光范围） |

### 新增 WebSocket 消息（手机 → PC）

`caps`（能力 + 当前参数）、`param_result`（参数应用结果与最新值）、`preview_state`（预览开关状态）、`frame`（预览帧）。

### 已知限制

- 预览有 100~200 ms 延迟，仅用于监看，**不能用于帧级对齐**
- 变焦是数字变焦，会降低画质；做 4D 重建建议保持 1.0
- 改帧率会重新协商 `activeFormat`，切换瞬间预览可能闪一下
