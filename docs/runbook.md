# 运行指南

目标、模块和当前完成度统一见 [架构事实](../.arch/ground_truth.md) 与 [看板](../.arch/dashboard.html)。本页只维护可直接操作的安装、运行与恢复步骤。

## 当前版本

- 下载：[GitHub Release v1.2.0](https://github.com/Tobi1chi/OpenRayneo/releases/tag/v1.2.0)（正式版），含 Mac arm64 zip（1.2.0／22，内置 CoreAudio `v0.3.0` Universal `.pkg`）、Android arm64 release APK（39）和 DSH 插件 `openrayneo-dsh-0.1.8.tgz`（也可在 `integrations/dsh-go` 用 `npm pack` 生成）。
- Android release 自 `v1.2.0` 正式版起改用 OpenRayneo 正式密钥，并以 APK v3 签名轮换（lineage）从原开发签名过渡：已装旧包（含 `v1.2.0-beta.5`）的手机可直接覆盖升级、保留配置与记录；升级后旧开发签名的包（含 debug 构建）不能再覆盖，需先卸载。回退用更早的 GitHub Release（同样需卸载）。
- 本地开发构建按下方命令生成；仓库不提交安装包、模型下载物或私钥，阶段结束后清理 `.build/` 下的构建与候选包。

## 构建

Mac已使用Apple Silicon / macOS 15验证，需要Xcode Command Line Tools与Opus。模型和动态库由现有准备／打包脚本处理。

```sh
sh scripts/prepare-mac-voice.sh
swift build
OPENRAYNEO_APP_DIR="$PWD/.build/dev-candidate/OpenRayneoBridge.app" sh scripts/build-app.sh
open .build/dev-candidate/OpenRayneoBridge.app
```

界面颜色只在 `assets/design-tokens/` 修改（VS Code式语义token：`registry.json` 登记含义，明暗主题JSON给色值），随后运行 `uv run python scripts/generate-design-tokens.py` 重新生成 `DesignTokens.swift` 与 `DesignTokens.kt`；生成文件不手改。

实时3D眼镜使用 `assets/models/` 的同一模型：`scripts/build-app.sh` 把 `rayneo-io.usdz` 放入Mac App资源，Android构建把 `rayneo-io.glb` 同步进APK assets；替换模型时保留部件命名（左右镜腿、铰链、镜片、状态灯）。

打包使用现有脚本的签名、内嵌库与RPATH流程。读取已有声纹时使用正常签名的App；独立未授权helper可能触发钥匙串提示。分发包通过 `sh scripts/package-release.sh` 生成，发布与上传按相应任务授权执行。

Android需要JDK17、SDK Platform36 / Build-Tools36.0.0；使用 `ANDROID_HOME` 或不提交的 `android/local.properties` 指向本机SDK。

```sh
cd android
./gradlew :app:assembleDebug :app:assembleRelease :app:lintDebug -Popenrayneo.abis=arm64-v8a,x86_64 --console=plain
adb install -r app/build/outputs/apk/release/app-release.apk
adb shell am start -n com.openrayneo.android/.MainActivity
```

macOS的Homebrew JDK17可通过 `JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home` 选择。默认Gradle输出在下一次构建生成；固定交付件放 `outputs/candidates/<版本>/`。`assembleRelease` 产出未签名包后由 `signRelease` 调 `apksigner` 做 v3-only 签名（minSdk 33）：密钥 `~/.openrayneo-signing/openrayneo-release.jks`（别名 `openrayneo`）、轮换链 `~/.openrayneo-signing/rotation.lineage`，口令存 macOS 钥匙串服务 `openrayneo-android-release`。密钥与 lineage 务必离线备份，丢失后无法再发布可覆盖升级的包；`~/.android/debug.keystore` 仍需保留以便日后再次轮换。不在文档或源码写入密码。系统阻止ADB安装时，把APK推送到手机Download后由用户手动安装。

## 连接与恢复

1. 普通切换先在占用端断开眼镜，保留已有配对；Mac、手机和官方App同时争用会阻塞数据通道。
2. Mac在“设备连接”选择已有配对，连接并启用API；Android授予附近设备权限后选择目标。首次配对用应用配对流程并由用户确认系统提示。
3. 分别检查BLE认证、RFCOMM数据通道及页面／音频业务状态；Mac `/health` 的 `ok` 是服务状态，设备操作还需 `bleReady` 与 `rfcommConnected`。
4. `channel did not finish opening` 时保留诊断，清理本次失败连接；确认手机／其他App释放连接、眼镜已展开佩戴并亮屏，再连接一次。不要连续点击连接、常规恢复不要删配对或清应用数据。
5. API地址和token从当前“Agent工作台／设备连接”复制。GUI优先8765，端口占用可选备用端口，连接服务重启会换token；使用界面当前值。
6. 眼镜没有唤醒响应时先区分设备无响应与Mac没收到：读取native事件及连接状态，再核助手／语音唤醒／唤醒词实际回报。助手页面尚未退出时先回到表盘。GUI默认勾选或已发送指令不能代替设备读回。

Mac GUI退出会停止自己持有的后台服务；“重启连接服务”仅重启该worker，不重置眼镜或系统蓝牙。蓝牙bond损坏时才重新配对；细节见 [协议](protocol.md)。

## Agent与记录同步

语音响应、等待／提示、工具和工作流由本机外部Agent负责；OpenRayneo负责音频、基础转写、记录与官方通路回写。Mac工作台也可“仅启动记录与Agent服务”，不连接眼镜：

```sh
.build/debug/openrayneo-bridge --headless --local-services-only
```

| 入口 | 默认监听 | 凭据 |
| --- | --- | --- |
| Mac设备／Agent API | loopback `8765`，GUI可选备用端口 | 当前Mac token |
| Android本机Agent API | loopback `8766`，设置中启用 | 手机本机token |
| 手机与Mac记录同步 | 手机LAN `8767`，独立启用 | 专用sync token |

接口与会话参数见 [API技能](../.agents/skills/openrayneo-api/SKILL.md)。请求脚本使用 `OPENRAYNEO_API_URL` / `OPENRAYNEO_API_TOKEN` 的本机安全配置，勿打印凭据；`GET /health`无需token，其他路由使用Bearer。

手机在“设置 → DSH Go与外部Agent”启用本机入口；DSH选择“本机 / This phone”，先验证普通聊天。插件安装／工具见 [插件说明](../integrations/dsh-go/README.md)。tgz顶层为 `package/`，在手机DSH终端解压：

```sh
mkdir -p "$HOME/.dsh/dsh-go/plugins/openrayneo-dsh"
tar -xzf /sdcard/Download/openrayneo-dsh-0.1.8.tgz --strip-components=1 -C "$HOME/.dsh/dsh-go/plugins/openrayneo-dsh"
dsh plugin --profile web add "$HOME/.dsh/dsh-go/plugins/openrayneo-dsh"
```

首次安装执行add；更新使用原目录替换，再在DSH“引擎”页重启内核。连接动作存入`OPENRAYNEO_TOKEN`凭据服务。live原生唤醒跨wake复用对话，手机助手“新建对话”显式重开；录音／任务／wake身份各自独立。

相遇同步将手机专用地址和sync token填入Mac工作台，默认15秒补齐文字／人物／总结／派生，音频按需获取。Mac持久副本位于 `~/Library/Application Support/OpenRayneo/MemoryLibrary/PhoneReplica/`；离线派生回写与游标规则见 [同步契约](record-sync-contract.md)。

## 声音与录音

- 原生自动接听需要显式开启。双路默认ch1本人、ch2完整说话人；native／全天混合mono全量处理。手工登记默认选实时ch1，Mac与手机声纹库独立。“小雷小雷”唤醒轮默认在本机自动更新本人声纹（无档案时累计一致人声≥10秒、3段自动建档；已有档案只收≥0.50的片段，自动样本最多10个、不替换手动样本），Mac在“声音与说话人 → 本机声音档案”、手机在“语音与记忆配置”开关，人物卡可“清除自动样本”。
- Mac每次原生capture自动流式保存最近完整WAV，位置为 `~/Library/Application Support/OpenRayneo/NativeDiagnostics/`。`GET /v1/assistant/native/diagnostic`查询当前状态和`latest`，核对captureID、complete、frames和路径后使用；无需arm或等待窗口，保存不受ASR游标清理影响。
- 下次完整会话成功后，旧WAV移入Trash；异常轮不冒充完整，当前失败与上一有效latest分别给出。原生capture沿用既有时长设置，保存没有额外60秒截断。
- 实时双麦（AI助手“实时提示双麦”与“声音与说话人”眼镜收音）默认不落盘；在“录音开发者工具”打开“自动保存最近一轮实时双麦 WAV”后，下一次开始收音起保存到 `~/Library/Application Support/OpenRayneo/RealtimeDiagnostics/`，规则同上（丢包、解码错误或中断的一轮不覆盖上一份）。眼镜已连接时 `GET /v1/assistant-audio/diagnostic` 查询状态与`latest`，未连接时直接读该目录的`latest.json`。
- Mac“内容 → 声音与说话人”选择文件，先关闭ASR分析边界和身份；“本轮结果”可逐段回听。“导出结果”的`matchingDiagnostics`包含参考／query标量矩阵，原导出人物与文字字段保持。
- Mac“录音资料库”按天回看本机与手机副本记录，手机原音点“从手机获取”（需服务运行且已连接同步）；剪辑、标记、重转写和恢复在“录音开发者工具”页。
- 手机“记录 → 记录日程”打开已结束记录，“导出WAV”保留原通道；当前正在录制的那条先停止并等待收尾。文件名不用于判断native／实时／全天来源。
- 虚拟麦克风与蓝牙耳机 A2DP 共存（macOS）：内置 CoreAudio HAL 驱动自 `v0.4.0` 起在系统拾音列表中仅暴露单一默认输入设备 `OpenRayneo iO Microphone`（UID `com.openrayneo.microphone.channel1`），用于配合蓝牙耳机高音质 A2DP 输出而不触发 HFP/HSP 降质。默认 `demandMode="auto"` 下，任意会议／语音／听写应用打开该输入设备时按防抖（默认 `250 ms`）自动启动 `0x17` 收音，应用关闭并经宽限（默认 `3000 ms`）自动退出；也可在 GUI“麦克风设置”或 `POST /v1/virtual-mic/mode` 实时切换 `demandMode`（`auto`/`off`/`on`）与 `sourceMode`（`wearer`/`ambient`/`mix`，无需重启或更换 SID）。第二路 `com.openrayneo.microphone.channel2` 在 `v0.4.0` 中默认对系统拾音列表隐藏，仅在显式指定 `deviceUID` 时定向使用；旧版 `v0.3.0` 驱动仍兼容保留原双名称并回退至 `IsRunningSomewhere` 采样存在检测。
- 实际声纹仍有漏认与单人误分组，当前基准和下一步见 [未解决问题](../.arch/ground_truth.md#当前实现与未解决问题)。

## Linux 原生无头桥接（`openrayneo-linux`）

Linux 原生守护进程位于 `linux/`（Rust），基于 BlueZ 纯 BLE GATT（`514 B` 分块、非特权 L2CAP ATT `CID=4` 唤醒 LE 链路、无需 Classic RFCOMM 或系统绑定）与 PipeWire 用户态单一即插即用虚拟麦克风 `OpenRayneo iO Microphone`（`openrayneo.channel1`，默认按需自动激活、可实时切换 `wearer`/`ambient`/`mix` 音频源；可选 `--enable-ch2` 额外启用旧第二路 `openrayneo.channel2`），复用与 Mac 一致的 `127.0.0.1:8765` Bearer API。已在 Ubuntu（BlueZ 5.85、PipeWire 1.6.2、`libopus.so.0`）与实体 RayNeo iO（`Strix OS 1.0.5.12`）验证 BLE 认证、`0x15` HUD 通知与 `0x17` 48 kHz 虚拟麦克风录音。

```sh
sudo apt install -y libpipewire-0.3-dev libclang-dev libdbus-1-dev libopus0 wl-clipboard ydotool
cd linux && cargo build --release
install -Dm755 target/release/openrayneo-linux ~/.local/bin/openrayneo-linux
install -Dm644 systemd/openrayneo-linux.service ~/.config/systemd/user/openrayneo-linux.service
systemctl --user daemon-reload && systemctl --user enable --now openrayneo-linux
```

- 令牌自动以 `0600` 写入 `~/.config/openrayneo/token`（或 `$XDG_CONFIG_HOME/openrayneo/token`）。`GET /health` 额外返回 `dataChannelReady` 与 `transport: "ble"`（纯 BLE 模式下 `rfcommConnected` 如实为 `false`；客户端应优先判定 `dataChannelReady`，仅在旧版 macOS 桥接缺失该字段时回退 `bleReady && rfcommConnected`）。
- 单麦按需激活与蓝牙 A2DP 耳机共存：系统声音输出保持蓝牙耳机高音质 A2DP，输入选择 `OpenRayneo iO Microphone`（`openrayneo.channel1`）。`openrayneo-linux` 默认 `--mic-mode auto`（环境变量 `OPENRAYNEO_MIC_MODE=auto|on|off`）与 `--mic-source wearer`（环境变量 `OPENRAYNEO_MIC_SOURCE=wearer|ambient|mix`），外部会议／录音应用连接主麦克风后按 `startDebounceMs`（默认 `250 ms`）自动启动 `0x17` 收音，全部断开经 `stopGraceMs`（默认 `3000 ms`）自动关闭；可通过 `POST /v1/virtual-mic/mode` 在线切换模式或音频源（不换 SID），或在需要旧双节点时通过 `--enable-ch2` 显式开启 `openrayneo.channel2`（可通过 `systemctl --user edit openrayneo-linux` 覆盖环境或参数）。`POST /v1/virtual-mic/{start,stop}` 与 `/v1/prompts/{start,stop}` 支持可选 `sid` 字段以按会话归属停止（不匹配时返回 `409` 且不干扰其他客户端会话或降级 `demandMode`）。`rayneo_voice_agent.py`（含主唤醒与续聊录音器）及 `rayneo_dictate.py` 的表冠 `0x0d` 通道会自动为 `pw-record` / `parecord` 标记 `openrayneo.internal=native` 与 `application.id=com.openrayneo.voice-agent`，PipeWire 消费者追踪自动排除这些内部进程与峰值电平表，不会误触发 `0x17` 按需收音；`rayneo_dictate.py` 快捷键 PTT 仍走未标记的 `0x17` 路径并按会话 `sid` 启停与超时清理。
- 切换到 Mac 使用前推荐调用 `POST /v1/device/handoff`（自动停止当前音频／提示会话、暂停后台自动重连并通过 BlueZ 断开当前 BLE 链路以立即释放眼镜；稍后由 Linux 重新接管时调用 `POST /v1/device/connect`）。`POST /v1/device/recovery/suspend` 仅暂停后台自动恢复而保持已有连接；若需手动释放，亦可在暂停恢复后执行 `bluetoothctl disconnect <MAC>` 或 `systemctl --user stop openrayneo-linux`。桌面通知脚本 `linux/contrib/desktop-glue/rayneo_notify.py` 与听写脚本 `rayneo_dictate.py` 均强制校验目标 URL 为 `http://` 本机回环地址（`127.0.0.1`、`localhost` 或 `[::1]`，显式端口且无凭据/路径/查询串），忽略代理并拒绝重定向，防止令牌与正文离开回环（含本地 SSH 反向隧道）；通知脚本支持本地 `8765` 断开时自动回退至 Mac 反向 SSH 隧道（`ssh -N -R 8766:127.0.0.1:8765 <ubuntu-host>`，设置 `OPENRAYNEO_FALLBACK_URL=http://127.0.0.1:8766` 与 `0600` 权限的 `~/.config/openrayneo/fallback_token`）。默认以 `mode: "prompt"`（15 秒实时提词浮窗）发送并在繁忙或超时时自动回退为 `0x15` toast，支持在 300 ms 宽限期后通过 Smart Crown 单击或旋转提前关闭（可用 `--mode toast` 切回纯 toast）。
- 语音听写脚本 `linux/contrib/desktop-glue/rayneo_dictate.py` 支持 GNOME 自定义快捷键（`--toggle-ptt`）与 250 ms 表冠 `0x0d` 轮询（`--daemon`），通过 PipeWire `openrayneo.channel1`、本地 GPU `faster-whisper`（或 `--stt-backend http` / `OPENRAYNEO_STT_BACKEND=http` 接入本机 OpenAI 兼容 STT 服务）与 `wl-copy`/`ydotool` 上屏；`ydotool` 权限与钩子示例见脚本 `--help` 与 `linux/contrib/desktop-glue/hooks/`。
- v2 HUD 工具套件（同用 `127.0.0.1:8765` Bearer API）：`rayneoctl.py` 通过 `0x0f`（`/v1/glasses/*`）查询电量/设置、调节亮度/熄屏（`auto-lock`）/表冠/勿扰与清理首页卡片（`declutter`）；`rayneo_voice_agent.py`（配合 `rayneo_dictate.py --crown-mode off` 与 `systemd/openrayneo-voice-agent.service`）通过 `0x0d` `/v1/assistant/native/{asr,reply,exit}` 形成“Hey RayNeo”/表冠唤醒 → 本地 Whisper 回显 → 单次 `Thinking...` 与增量流式回复（`final: false`），默认 `--next-round-mode follow-up` 在回答后保持屏幕并直接监听续聊，说 `bye`/`done`/`close` 直接调用 `exit` 退出；`rayneo_hud.py`（依赖同目录 `hud_board.py` 与 `remote_state.py`）通过 `0x13` `/v1/captions/*` 两步握手提供 `20×5` 管道尾随与 `--watch-agents` 看板，并支持 Smart Crown 提前关闭。
- Hybrid Antigravity + `pstack` 语音遥控与混合看板（`--preset agy` 默认启用持久 `--backend agy-stream`，保持 `--backend oneshot` / `claude` / `codex` / `--agent-cmd` 向后兼容）：
  - 服务安装复制 13 个语音/伴随 UI 模块与前端静态资源：`linux/contrib/desktop-glue/{dictate_backends,stt_backends,turn_detector,rayneo_dictate,voice_agent_responder,agy_session,agy_meta,remote_state,crown_cancel,voice_remote_helpers,remote_chat_hub,remote_ui_server,rayneo_voice_agent}.py`、`linux/contrib/desktop-glue/remote_ui.{html,css,js}` 与 `linux/systemd/openrayneo-voice-agent.service`（默认启用 Smart Turn v3 语义停顿检测 `--endpoint-mode smart` 与内置 Silero VAD；即使搭配 `--stt-backend http`，仍需经 `--with faster-whisper` 提供 CPU 侧 `faster-whisper`/`onnxruntime`/`huggingface_hub`，缺失时日志会明确提示并自动将回退静音阈值提升至 `≥1.8s` 且在伴随 UI 弹出面板中展示当前实际 `Voice VAD` 状态，亦可用 `--endpoint-mode timer` 或 `OPENRAYNEO_ENDPOINT_MODE=timer` 显式退回固定静音时长；如需在仓库外运行混合看板与钩子，同时复制 `{remote_state,hud_board,rayneo_hud,rayneo_notify}.py` 到 `~/.local/share/openrayneo/desktop-glue/`，并将 `hooks/antigravity-hooks.json`、`hooks/claude-settings.json` 与 `hooks/codex-hooks.json` 中的 `~/Projects/OpenRayneo/linux/contrib/desktop-glue/rayneo_notify.py` 均替换为 `~/.local/share/openrayneo/desktop-glue/rayneo_notify.py`）。
  - 本机共享伴随聊天 UI（`--backend agy-stream` 默认在 `127.0.0.1:8766` 启动，启动日志输出一次 `http://127.0.0.1:8766/#token=<32hex>`，页面加载后将令牌存入 `sessionStorage` 并立即通过 `history.replaceState` 剥离 URL 片段）：支持 `--ui-host`（仅限 loopback；`localhost` 固定绑定数值地址 `127.0.0.1`）、`--ui-port`（默认 `8766`；若同时启用上述 Mac 反向 SSH 隧道 `8766` 端口，请显式传入如 `--ui-port 8767` 或 `--no-ui`）、`--no-ui` 与固定令牌配置（推荐使用 `--ui-token-file <0600-path>` 或经 `0600` `EnvironmentFile=` 传入 `OPENRAYNEO_UI_TOKEN`，启动读取后即从环境变量清除不透传子进程；字面量 `--ui-token` 会暴露在进程命令行 `/proc` 中，仅建议临时本地调试）。界面实时显示当前工作目录与 Git 分支、活跃模型（支持通过 `POST /api/model` 从 `agy models` 在线切换并保留 `conversation_id`）、执行模式与实际权限策略（`request-review` / `always-proceed`）、实际 `Voice VAD` 端点状态以及 `agy usage --json` 的 5 小时与每周剩余额度（支持 `POST /api/usage/refresh` 手动刷新与每轮自动刷新）。眼镜 `0x0d` 语音与浏览器文本共享同一持久 `conversation_id`：语音轮次同步流式输出至眼镜与浏览器并按轮附加轻量简洁提示；浏览器在眼镜处于空闲监听（`listening`）时开始键入或提交会自动发送 `POST /api/cancel`（`only_listening: true`，绝不中断已进入思考/工具的语音轮）结束语音监听并无缝提交文本；浏览器输入轮次保持原始 Markdown/代码/表格且不弹出 `0x0d`/`0x15`/`0x17`，同时更新 `$XDG_RUNTIME_DIR/openrayneo-remote.json`（回退 `~/.cache/openrayneo/remote.json`）供 `rayneo_hud.py --watch-agents` 实时显示工具与子代理进度；浏览器运行期间眼镜仍可通过叠加唤醒说 `status` 查看进度或说 `stop`/`cancel` 中断；`POST /api/message`、`POST /api/mode`、`POST /api/model` 与 `POST /api/reset` 在有活跃轮次时统一返回 `409 Conflict`（需先调用 `POST /api/cancel` 或点击 Stop 停止当前轮）。启动 `--resume` / `--continue` 时按最佳努力只读回放 `~/.gemini/antigravity-cli/brain/<cid>/.system_generated/logs/transcript.jsonl` 历史轮次。
  - 可选本地多语种 HTTP STT（Qwen3-ASR）：安装 `linux/systemd/openrayneo-asr-vllm.service`（通过 `CUDA_DEVICE_ORDER=PCI_BUS_ID` 与 `CUDA_VISIBLE_DEVICES=0` 绑定 GPU 0，仅监听 `127.0.0.1:8000`，默认 `Qwen/Qwen3-ASR-0.6B` 并设置 `--max-model-len 4096` 以适配 `--gpu-memory-utilization 0.25`，可在 drop-in 中切换 `Qwen/Qwen3-ASR-1.7B`），并在 `rayneo_voice_agent.py` / `rayneo_dictate.py` 或对应 systemd drop-in 设置 `--stt-backend http`（或 `OPENRAYNEO_STT_BACKEND=http`、`OPENRAYNEO_STT_URL`、`OPENRAYNEO_STT_MODEL`；需要鉴权时通过 `0600` 权限的 `EnvironmentFile=` 提供 `VLLM_API_KEY` 与 `OPENRAYNEO_STT_API_KEY`，不经命令行参数传递且不会透传给子 Agent 进程）。`http` 后端仅允许本机 loopback、自动忽略代理并拒绝重定向；未显式传入 `--whisper-language` 时默认省略 `language` 字段以自动识别中英双语及中英混说。
  - 工作区优先级为 `--cwd` > `OPENRAYNEO_AGY_CWD` > 当前目录（服务单元可通过 `systemctl --user edit openrayneo-voice-agent` 覆盖 `OPENRAYNEO_AGY_CWD` 或设置 `OPENRAYNEO_AGY_SKIP_PERMISSIONS=1`）；支持 `--mode accept-edits|plan|auto`、`--dangerously-skip-permissions`（无头模式下允许 `run_command` 等命令工具免交互执行，亦可在 `~/.gemini/antigravity-cli/settings.json` 配置 `permissions.allow`）、`--project`、`--agy-model`、`--resume <id>`、`--continue`，`--backend agy-stream` 默认不设单轮硬超时（`--timeout-s 0` / `OPENRAYNEO_AGY_TIMEOUT_S`，对齐 `agy --print-timeout 0s`，可随时传入正秒数设置上限；`--backend oneshot` 仍默认 `45s`），完整保留斜杠命令与 `pstack` 技能，子进程固定设置 `OPENRAYNEO_VOICE_AGENT=1` 抑制自触发通知钩子，并在日志输出 `agy -r <conversation_id>` 供随时在终端接管同一会话。
  - 长任务期间实时流式上屏 `[tool]` / `[subagent]` 状态行，支持本地零 LLM 中英文语音元命令：`new chat`/`reset`/`新对话`/`重新开始`/`重置`/`重置对话`（开启新会话）、`status`/`状态`/`查看状态`/`当前状态`（回报会话 ID、仓库/分支、模式与运行中工具）、`stop`/`cancel`/`停止`/`取消`（干净中断当前轮并保留会话 ID 供续接），以及 `bye`/`done`/`close`/`拜拜`/`再见`/`退出`/`关闭`/`结束`/`好了` 直接退出眼镜原生界面并保持后台持久会话在线。思考或工具调用期间短按 Smart Crown 亦可立即中止当前轮、在镜片显示 `Cancelled.` 并保留会话 ID 进入下一轮监听（可用 `--no-crown-cancel` 关闭；旋转表冠滚动与空闲短按唤醒保持不变）。
  - 运行态以 `0600` 原子写入 `$XDG_RUNTIME_DIR/openrayneo-remote.json`（回退 `~/.cache/openrayneo/remote.json`，含进程身份校验防 PID 复用），桌面钩子记录写入 `$XDG_RUNTIME_DIR/openrayneo-hooks.json`（回退 `~/.cache/openrayneo/hooks.json`）；`rayneo_hud.py --watch-agents` 同屏展示实时语音遥控会话与 Antigravity 2.0 / 桌面 Agent 钩子（自动忽略已退出、僵尸或已复用的 PID）。

## 数据与远端开发

手机加密记录与Keystore、Mac Application Support／Keychain均为用户数据，清构建产物时保留。原始APK／固件／反编译与当前诊断证据在已忽略的 `analysis/`，不作为发布资源。

部分开发证据在SSH别名 `ubuntu-rx7800xt` 的 `~/openrayneo-lab/`。远端工作使用 `ssh-control` 技能；保留原源码基线、模型、SDK和用户资料，临时排错代码阶段结束Trash，不将远端端口、密钥或个人记录抄进项目文档。
