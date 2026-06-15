# Feishu-Kiro-Bridge

飞书机器人 ↔ Kiro CLI ACP 桥接服务。在飞书中与 Kiro AI 对话，支持文字、图片、截图识别和流式输出。

## Quick Start

```bash
# 1. 确保 kiro-cli 已登录
kiro-cli whoami

# 2. 克隆并安装依赖
git clone <repo> && cd feishu-kiro-bridge
pip install -r requirements.txt

# 3. 配置飞书凭证（从飞书开放平台获取）
cp .env.example .env && vi .env

# 4. 启动
export $(cat .env | xargs) && python3 main.py
```

> 💡 无需公网 IP，使用飞书 WebSocket 长连接模式。飞书应用配置详见下方「飞书应用配置」章节。

## 功能

- 💬 文字对话：发送文字消息，Kiro 实时回复
- 🖼️ 图片识别：发送图片或截图，Kiro 进行多模态分析
- 📝 富文本：支持图片+文字混合消息
- ⚡ 流式输出：回复内容逐步显示，通过飞书卡片实时更新
- ⌨️ 即时反馈：消息收到后立即显示"正在处理"状态
- 🔄 自动恢复：Kiro 进程异常退出时自动重启
- ⏱️ 超时保护：单次请求最长 120 秒，超时自动取消
- 🔒 会话隔离：每个用户独立对话上下文

## 架构

```
飞书用户 ──消息──→ 飞书服务器 ──WebSocket──→ feishu-kiro-bridge ──JSON-RPC──→ kiro-cli acp
                                                    ↑                              │
                                                    └───流式更新卡片消息─────────────┘
```

- **飞书侧**：通过 WebSocket 长连接接收消息（无需公网 IP）
- **Kiro 侧**：通过 ACP 协议（stdin/stdout JSON-RPC）与 `kiro-cli acp` 子进程通信
- **流式输出**：攒批更新（间隔 1.5 秒 + 最少 30 字符增量），首次响应 10 字符即展示

## 前置条件

1. **Kiro CLI**：已安装并登录（`kiro-cli whoami` 能正常输出）
2. **Python 3.9+**
3. **飞书应用**：在[飞书开放平台](https://open.feishu.cn)创建企业自建应用

### 飞书应用配置

1. 创建应用，获取 App ID 和 App Secret
2. 开通权限：
   - `im:message`（接收消息）
   - `im:message:send_as_bot`（发送消息）
   - `im:resource`（下载图片/文件）
3. 事件订阅方式选择 **"使用长连接接收事件"**（WebSocket 模式）
4. 订阅事件：`im.message.receive_v1`
5. 发布应用版本

## 安装

```bash
git clone <repo>
cd feishu-kiro-bridge
pip install -r requirements.txt
```

## 配置

通过环境变量配置（**必须**设置飞书凭证，否则启动报错）：

```bash
cp .env.example .env
# 编辑 .env 填入你的飞书应用凭证
```

```bash
export FEISHU_APP_ID="cli_xxxxx"           # 飞书应用 App ID（必填）
export FEISHU_APP_SECRET="xxxxx"           # 飞书应用 App Secret（必填）
export KIRO_CLI_PATH="kiro-cli"            # kiro-cli 路径（默认在 PATH 中）
export KIRO_WORKING_DIR="/path/to/project" # Kiro 工作目录（可选）
```

> ⚠️ **安全提醒**：不要将 `.env` 文件提交到 Git，已在 `.gitignore` 中排除。

> ⚠️ 如果你的 Kiro CLI 需要代理才能连接，请确保代理环境变量（`HTTP_PROXY` 等）已设置。程序会在启动 Kiro 后自动清除代理供飞书使用。

## 运行

```bash
python3 main.py
```

输出示例：
```
2026-06-15 14:01:30 [INFO] 启动中...
2026-06-15 14:01:32 [INFO] kiro-cli acp pid=16473
2026-06-15 14:01:35 [INFO] ACP ready: Kiro CLI Agent v2.7.0
2026-06-15 14:01:35 [INFO] 飞书 WebSocket 连接中...
[Lark] [INFO] connected to wss://msg-frontier.feishu.cn/ws/v2?...
```

启动成功后，在飞书中找到你的机器人发消息即可开始对话。

## 使用方式

| 操作 | 说明 |
|------|------|
| 发送文字 | 直接输入文字，Kiro 回复 |
| 发送图片 | 直接发送图片或截图，Kiro 识别分析 |
| 图片+文字 | 在飞书中用富文本编辑器发送图片并附带文字说明 |

### 快捷指令

| 指令 | 说明 |
|------|------|
| `/help` | 显示帮助信息 |
| `/new` | 新建会话（清除上下文，重新开始对话） |
| `/model` | 查看可用模型列表 |
| `/model <名称>` | 切换模型（如 `claude-sonnet`、`claude-haiku`、`auto`） |
| `/agent` | 查看可用 Agent 列表 |
| `/agent <名称>` | 切换 Agent（`kiro_default`、`kiro_planner`、`kiro_guide`） |

## 项目结构

```
feishu-kiro-bridge/
├── main.py              # 核心桥接服务
├── requirements.txt     # Python 依赖
├── .env.example         # 环境变量模板
├── .gitignore           # Git 忽略规则
└── README.md            # 本文件
```

## 技术细节

### ACP 协议

Kiro CLI 的 ACP（Agent Client Protocol）模式通过 stdin/stdout 的 JSON-RPC 2.0 通信：

- `initialize` — 初始化连接
- `session/new` — 创建会话（需要 `cwd` 和 `mcpServers` 参数）
- `session/prompt` — 发送消息（字段名为 `prompt`，支持 text 和 image 类型）
- `session/cancel` — 取消正在执行的请求
- `session/update` — 流式响应通知（`agent_message_chunk`）

### 图片格式

ACP 图片消息格式：
```json
{"type": "image", "data": "<base64>", "mimeType": "image/jpeg"}
```

程序会自动检测图片类型（JPEG/PNG）。

## 常见问题

**Q: 飞书连接失败，报 proxy 错误**
A: 程序会自动在飞书连接前清除代理。如果仍有问题，手动设置 `no_proxy=*.feishu.cn`。

**Q: Kiro 响应为空**
A: 检查 `$TMPDIR/kiro-log/kiro-chat.log` 中的错误日志，常见原因是图片 MIME 类型不匹配。

**Q: 消息卡住没响应**
A: 超时 120 秒后会自动恢复。如果进程崩溃会自动重启。

## License

MIT
