# Mon3trBot

面向微信的 AstrBot 后端 · An AstrBot backend for WeChat

[中文](#中文) · [English](#english) · [WeRC](https://github.com/RulerCor/WeRC) · [RCBridge](https://github.com/RulerCor/RCBridge) · [AstrBot](https://github.com/AstrBotDevs/AstrBot)

## 中文

- **群聊与私聊** — 支持点名、追问、引用和近期上下文。可按群开关主动插话；主动私聊围绕具体话题开场。
- **丰富消息** — B 站分享可结合可用字幕、预览画面和用户评论理解。支持 GIF 表情和可选的微信原生语音回复。
- **会话管理** — 在面板设置白名单、管理员和唤醒称呼，按会话和日期补读 WeRC 历史。

**安装**需要 Python 3.12 以上和 [uv](https://docs.astral.sh/uv/)。在源码根目录创建虚拟环境，再进入专用的运行目录。

```sh
uv venv
uv pip install -r mon3trbot/requirements.txt
mkdir instance
cd instance
```

PowerShell 使用 `..\.venv\Scripts\Activate.ps1`，macOS 或 Linux 使用 `source ../.venv/bin/activate`。在运行目录中执行：

```sh
astrbot init --yes
python ../mon3trbot/install.py
python data/plugins/akasha_rc_patches/bootstrap.py run
```

在 AstrBot 面板配置模型和 OneBot v11 反向 WebSocket，平台 ID 填 `wechat_bridge`。分别安装 WeRC 和 RCBridge，再让 RCBridge 连接 WeRC 与 OneBot。主动私聊需要选装 Humanizer 并启用其主动发送设置；原生语音需要配置 TTS。更新已有实例前先备份 `data/`，在该实例目录重新执行插件安装命令后重启。

## English

- **Group and private chat** — Name-based wake-up, follow-ups, quotes, and recent context. Control proactive replies per group. Proactive DMs open with a concrete topic.
- **Rich messages** — Understand Bilibili shares using available captions, preview frames, and nearby comments. Send GIF stickers and optional native WeChat voice replies.
- **Conversation controls** — Manage allowlists, admins, and wake names in the dashboard. Backfill WeRC history by conversation and date range.

**Installation** requires Python 3.12 or newer and [uv](https://docs.astral.sh/uv/). From the source root, create a virtual environment and enter a dedicated instance directory.

```sh
uv venv
uv pip install -r mon3trbot/requirements.txt
mkdir instance
cd instance
```

Activate the environment with `..\.venv\Scripts\Activate.ps1` on PowerShell or `source ../.venv/bin/activate` on macOS or Linux. From the instance directory, run:

```sh
astrbot init --yes
python ../mon3trbot/install.py
python data/plugins/akasha_rc_patches/bootstrap.py run
```

Configure a model and a OneBot v11 reverse WebSocket adapter in the AstrBot dashboard. Set the platform ID to `wechat_bridge`. Install WeRC and RCBridge separately, then connect RCBridge to WeRC and the OneBot endpoint. Proactive DMs require Humanizer with proactive messaging enabled. Native voice replies require a TTS provider. To upgrade an existing instance, back up `data/`, rerun the plugin installer from that instance directory, and restart the bot.

## 许可 / License

基于 AstrBot · Forked from AstrBot · [AGPL-3.0](LICENSE)
