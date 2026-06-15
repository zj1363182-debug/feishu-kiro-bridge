"""飞书机器人 ↔ kiro-cli acp 桥接服务

通过飞书 WebSocket 长连接接收消息，转发给 kiro-cli acp 子进程（JSON-RPC over stdin/stdout），
读取流式响应并通过飞书 API 实时更新消息实现流式输出。支持文字和图片消息。
"""

import base64
import json
import logging
import os
import re
import subprocess
import threading
import time
from typing import Optional

import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    GetMessageResourceRequest,
    PatchMessageRequest,
    PatchMessageRequestBody,
    ReplyMessageRequest,
    ReplyMessageRequestBody,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# === 加载 .env ===
from pathlib import Path
_env_file = Path(__file__).parent / ".env"
if _env_file.exists():
    for line in _env_file.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())

# === 配置 ===
APP_ID = os.environ["FEISHU_APP_ID"]
APP_SECRET = os.environ["FEISHU_APP_SECRET"]
KIRO_CLI_PATH = os.environ.get("KIRO_CLI_PATH", "kiro-cli")
STREAM_UPDATE_INTERVAL = 1.5  # 流式更新间隔（秒）
STREAM_MIN_CHARS = 30  # 最少新增字符数才触发更新
STREAM_FIRST_CHARS = 10  # 首次响应达到此字符数立即显示
WORKING_DIR = os.environ.get("KIRO_WORKING_DIR", os.getcwd())

# 保存完整环境（含代理）给 kiro-cli 用
KIRO_ENV = os.environ.copy()


class KiroAcpClient:
    """管理 kiro-cli acp 子进程，同步 subprocess"""

    def __init__(self):
        self.process: Optional[subprocess.Popen] = None
        self._request_id = 0
        self._lock = threading.Lock()  # 单锁保证读写原子性

    def start(self):
        self.process = subprocess.Popen(
            [KIRO_CLI_PATH, "acp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=KIRO_ENV,
            bufsize=0,
        )
        logger.info("kiro-cli acp pid=%d", self.process.pid)
        threading.Thread(target=self._drain_stderr, daemon=True).start()
        self._initialize()

    def _drain_stderr(self):
        for line in iter(self.process.stderr.readline, b""):
            if line:
                logger.debug("[kiro stderr] %s", line.decode().strip())

    def _ensure_alive(self):
        """检查进程是否存活，若退出则重启"""
        if self.process.poll() is not None:
            logger.warning("kiro-cli acp 进程已退出(code=%d)，正在重启...", self.process.returncode)
            self.start()
            return True  # 表示重启了
        return False

    def _initialize(self):
        resp = self._request("initialize", {
            "protocolVersion": "2025-01-01",
            "clientInfo": {"name": "feishu-kiro-bridge", "version": "1.0.0"},
        })
        info = resp.get("result", {}).get("agentInfo", {})
        logger.info("ACP ready: %s v%s", info.get("name"), info.get("version"))

    def new_session(self) -> str:
        resp = self._request("session/new", {"cwd": WORKING_DIR, "mcpServers": []})
        session_id = resp.get("result", {}).get("sessionId", "")
        logger.info("新会话: %s", session_id)
        # 消耗 session/new 后的通知消息（commands/available, metadata 等）
        self._drain_notifications()
        return session_id

    def set_model(self, session_id: str, model_id: str):
        """切换模型"""
        self._request("session/set_model", {"sessionId": session_id, "modelId": model_id})
        logger.info("模型已切换: %s", model_id)

    def send_prompt(self, session_id: str, prompt: list, on_chunk=None, timeout=120) -> str:
        """发送 prompt，流式读取响应。on_chunk(full_text) 每次有新文本时调用。"""
        import select
        if self._ensure_alive():
            session_id = self.new_session()
        request_id = self._next_id()
        msg = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "session/prompt",
            "params": {"sessionId": session_id, "prompt": prompt},
        }
        with self._lock:
            self.process.stdin.write((json.dumps(msg) + "\n").encode())
            self.process.stdin.flush()

        full_text = ""
        deadline = time.time() + timeout
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                logger.warning("prompt 超时 (%ds)", timeout)
                self._cancel(session_id)
                break
            if self.process.poll() is not None:
                logger.warning("kiro 进程已退出 (code=%d)", self.process.returncode)
                break
            r, _, _ = select.select([self.process.stdout], [], [], min(remaining, 1.0))
            if not r:
                continue
            line = self.process.stdout.readline()
            if not line:
                break
            decoded = line.decode().strip()
            if not decoded:
                continue
            try:
                data = json.loads(decoded)
            except json.JSONDecodeError:
                continue

            if data.get("method") == "session/update":
                update = data.get("params", {}).get("update", {})
                if update.get("sessionUpdate") == "agent_message_chunk":
                    chunk_text = update.get("content", {}).get("text", "")
                    full_text += chunk_text
                    if on_chunk:
                        on_chunk(full_text)
            elif data.get("id") == request_id:
                break

        return full_text

    def _cancel(self, session_id: str):
        """取消当前正在执行的 prompt"""
        cancel_id = self._next_id()
        msg = {"jsonrpc": "2.0", "id": cancel_id, "method": "session/cancel", "params": {"sessionId": session_id}}
        with self._lock:
            self.process.stdin.write((json.dumps(msg) + "\n").encode())
            self.process.stdin.flush()

    def _drain_notifications(self):
        """读取并丢弃 session 创建后的通知消息"""
        import select
        while True:
            r, _, _ = select.select([self.process.stdout], [], [], 2.0)
            if not r:
                break
            line = self.process.stdout.readline()
            if not line:
                break

    def _next_id(self) -> int:
        self._request_id += 1
        return self._request_id

    def _request(self, method: str, params: dict) -> dict:
        request_id = self._next_id()
        msg = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
        with self._lock:
            self.process.stdin.write((json.dumps(msg) + "\n").encode())
            self.process.stdin.flush()
        while True:
            line = self.process.stdout.readline()
            if not line:
                raise RuntimeError("kiro-cli acp 进程已退出")
            decoded = line.decode().strip()
            if not decoded:
                continue
            try:
                data = json.loads(decoded)
            except json.JSONDecodeError:
                continue
            if data.get("id") == request_id:
                return data


class FeishuBot:
    """飞书机器人"""

    def __init__(self):
        self.client = None  # 延迟初始化，等代理清除后再创建
        self.kiro = KiroAcpClient()
        self.user_sessions: dict = {}  # open_id -> session_id
        self._user_locks: dict = {}  # open_id -> threading.Lock，保证每个用户串行

    def init_lark_client(self):
        """代理清除后调用，创建飞书 client"""
        self.client = lark.Client.builder().app_id(APP_ID).app_secret(APP_SECRET).build()

    def handle_message(self, event_data: dict):
        try:
            sender_id = event_data["sender"]["sender_id"]["open_id"]
            # 每个用户串行处理，避免并发读写 kiro stdout
            if sender_id not in self._user_locks:
                self._user_locks[sender_id] = threading.Lock()
            with self._user_locks[sender_id]:
                self._do_handle(event_data)
        except Exception as e:
            logger.exception("处理消息异常: %s", e)

    def _do_handle(self, event_data: dict):
        message = event_data["message"]
        msg_type = message["message_type"]
        message_id = message["message_id"]
        sender_id = event_data["sender"]["sender_id"]["open_id"]
        content = json.loads(message.get("content", "{}"))
        logger.info("收到消息: type=%s sender=%s content=%s", msg_type, sender_id, json.dumps(content, ensure_ascii=False)[:100])

        # 对非文本消息（图片等），先发占位消息再处理
        reply_msg_id = ""
        if msg_type in ("image", "post"):
            reply_msg_id = self._reply_message(message_id, "⌨️ 图片处理中...")

        # 构造 ACP prompt
        prompt = []

        if msg_type == "text":
            text = re.sub(r"@_user_\d+", "", content.get("text", "")).strip()
            # 处理指令
            if text.startswith("/"):
                if text == "/help":
                    self._reply_message(message_id,
                        "**可用指令：**\n"
                        "- `/new` — 新建会话（清除上下文）\n"
                        "- `/model` — 查看/切换模型\n"
                        "- `/agent` — 查看/切换 Agent\n"
                        "- `/help` — 显示本帮助")
                    return
                if text == "/new":
                    self.user_sessions[sender_id] = self.kiro.new_session()
                    self._reply_message(message_id, "✅ 新会话已创建")
                    return
                if text.startswith("/model"):
                    self._handle_model_command(text, message_id, sender_id)
                    return
                if text.startswith("/agent"):
                    self._handle_agent_command(text, message_id, sender_id)
                    return
            if text:
                prompt.append({"type": "text", "text": text})

        elif msg_type == "image":
            image_key = content.get("image_key", "")
            logger.info("图片消息: image_key=%s", image_key)
            if image_key:
                img = self._download_image(message_id, image_key)
                logger.info("图片下载: %s", f"{len(img)} bytes" if img else "失败")
                if img:
                    mime = "image/jpeg" if img[:2] == b'\xff\xd8' else "image/png"
                    prompt.append({"type": "image", "data": base64.b64encode(img).decode(), "mimeType": mime})
                    prompt.append({"type": "text", "text": "请分析这张图片"})

        elif msg_type == "post":
            # post 消息的 content 直接是 {"title": "", "content": [[...]]}
            logger.info("post 完整内容: %s", json.dumps(content, ensure_ascii=False)[:500])
            paras = content.get("content", [])
            # 也兼容旧格式 content.post.zh_cn.content
            if not paras:
                post = content.get("post", {})
                lang = post.get("zh_cn") or post.get("en_us") or {}
                paras = lang.get("content", [])
            lines = []
            for para in paras:
                for elem in para:
                    if elem.get("tag") == "text":
                        lines.append(elem.get("text", ""))
                    elif elem.get("tag") == "img":
                        img_key = elem.get("image_key", "")
                        logger.info("post 图片: %s", img_key)
                        if img_key:
                            img = self._download_image(message_id, img_key)
                            logger.info("post 图片下载: %s", f"{len(img)} bytes" if img else "失败")
                            if img:
                                mime = "image/jpeg" if img[:2] == b'\xff\xd8' else "image/png"
                                prompt.append({"type": "image", "data": base64.b64encode(img).decode(), "mimeType": mime})
            if lines:
                prompt.append({"type": "text", "text": "\n".join(lines)})
            elif prompt:
                # 有图片但没文字，加个默认提示
                prompt.append({"type": "text", "text": "请分析这张图片"})

        if not prompt:
            return

        # 文字消息的占位消息在这里发（图片的已经提前发了）
        if not reply_msg_id:
            reply_msg_id = self._reply_message(message_id, "⌨️ ...")
        logger.info("占位消息: %s", reply_msg_id)

        # 获取/创建 session
        if sender_id not in self.user_sessions:
            self.user_sessions[sender_id] = self.kiro.new_session()
        session_id = self.user_sessions[sender_id]

        # 流式发送
        last_t = [0.0]
        last_len = [0]
        first_shown = [False]

        def on_chunk(full_text: str):
            now = time.time()
            new_chars = len(full_text) - last_len[0]
            stripped = full_text.strip()
            if not stripped:
                return
            # 首次有内容，快速展示
            if not first_shown[0] and len(stripped) >= STREAM_FIRST_CHARS:
                first_shown[0] = True
                last_t[0] = now
                last_len[0] = len(full_text)
                self._update_message(reply_msg_id, stripped)
                return
            # 后续：间隔 + 最小字符增量 双条件
            if now - last_t[0] >= STREAM_UPDATE_INTERVAL and new_chars >= STREAM_MIN_CHARS:
                last_t[0] = now
                last_len[0] = len(full_text)
                self._update_message(reply_msg_id, stripped)

        logger.info("发送 prompt 到 kiro...")
        final = self.kiro.send_prompt(session_id, prompt, on_chunk=on_chunk)
        logger.info("kiro 响应完成: %d 字符", len(final))
        self._update_message(reply_msg_id, final.strip() or "[无响应]", done=True)

    def _handle_model_command(self, text: str, message_id: str, sender_id: str):
        """处理 /model 指令"""
        parts = text.strip().split(maxsplit=1)
        if len(parts) < 2:
            self._reply_message(message_id,
                "用法: `/model <模型名>`\n\n可用模型:\n"
                "- `auto` — 自动选择（默认）\n"
                "- `claude-opus-4.8` — Opus 4.8 (2.20x)\n"
                "- `claude-opus-4.7` — Opus 4.7 (2.20x)\n"
                "- `claude-opus-4.6` — Opus 4.6 (2.20x)\n"
                "- `claude-sonnet-4.6` — Sonnet 4.6 (1.30x)\n"
                "- `claude-opus-4.5` — Opus 4.5 (2.20x)\n"
                "- `claude-sonnet-4.5` — Sonnet 4.5 (1.30x)\n"
                "- `claude-sonnet-4` — Sonnet 4 (1.30x)\n\n"
                "💡 也可直接输入模型名尝试切换，支持的模型可能会更新")
            return
        model_id = parts[1].strip()
        if sender_id not in self.user_sessions:
            self.user_sessions[sender_id] = self.kiro.new_session()
        session_id = self.user_sessions[sender_id]
        try:
            self.kiro.set_model(session_id, model_id)
            self._reply_message(message_id, f"✅ 模型已切换为 `{model_id}`")
        except Exception as e:
            self._reply_message(message_id, f"❌ 切换失败: {e}")

    def _handle_agent_command(self, text: str, message_id: str, sender_id: str):
        """处理 /agent 指令"""
        parts = text.strip().split(maxsplit=1)
        available = ["kiro_default", "kiro_planner", "kiro_guide"]
        if len(parts) < 2:
            self._reply_message(message_id,
                "用法: `/agent <名称>`\n\n可用 Agent:\n"
                "- `kiro_default` — 默认开发助手\n"
                "- `kiro_planner` — 规划助手（拆解需求）\n"
                "- `kiro_guide` — Kiro CLI 使用指南")
            return
        agent_id = parts[1].strip()
        if sender_id not in self.user_sessions:
            self.user_sessions[sender_id] = self.kiro.new_session()
        session_id = self.user_sessions[sender_id]
        try:
            self.kiro._request("session/set_mode", {"sessionId": session_id, "modeId": agent_id})
            self._reply_message(message_id, f"✅ Agent 已切换为 `{agent_id}`")
        except Exception as e:
            self._reply_message(message_id, f"❌ 切换失败: {e}")

    def _download_image(self, message_id: str, image_key: str) -> Optional[bytes]:
        try:
            req = GetMessageResourceRequest.builder().message_id(message_id).file_key(image_key).type("image").build()
            resp = self.client.im.v1.message_resource.get(req)
            if resp.success():
                return resp.file.read()
            logger.error("下载图片失败: code=%d msg=%s", resp.code, resp.msg)
            return None
        except Exception as e:
            logger.error("下载图片异常: %s", e)
            return None

    def _reply_message(self, message_id: str, text: str) -> str:
        """用卡片消息回复，方便后续更新"""
        try:
            card = json.dumps({
                "header": {"template": "blue", "title": {"tag": "plain_text", "content": "Kiro"}},
                "elements": [{"tag": "markdown", "content": text}],
            })
            req = ReplyMessageRequest.builder().message_id(message_id).request_body(
                ReplyMessageRequestBody.builder().msg_type("interactive").content(card).build()
            ).build()
            resp = self.client.im.v1.message.reply(req)
            return resp.data.message_id if resp.success() else ""
        except Exception as e:
            logger.error("回复消息失败: %s", e)
            return ""

    def _update_message(self, message_id: str, text: str, done: bool = False):
        """更新卡片消息内容"""
        if not message_id:
            return
        try:
            card = json.dumps({
                "header": {"template": "green" if done else "blue", "title": {"tag": "plain_text", "content": "Kiro" + (" ✅" if done else " ⌨️")}},
                "elements": [{"tag": "markdown", "content": text}],
            })
            req = PatchMessageRequest.builder().message_id(message_id).request_body(
                PatchMessageRequestBody.builder().content(card).build()
            ).build()
            resp = self.client.im.v1.message.patch(req)
            if not resp.success():
                logger.error("更新消息失败: code=%d msg=%s", resp.code, resp.msg)
        except Exception as e:
            logger.error("更新消息异常: %s", e)


# === 全局 ===
bot = FeishuBot()


def on_message_receive(data) -> None:
    event = data.event
    if not event:
        return
    event_data = {
        "message": {
            "chat_id": event.message.chat_id,
            "message_id": event.message.message_id,
            "message_type": event.message.message_type,
            "content": event.message.content,
        },
        "sender": {"sender_id": {"open_id": event.sender.sender_id.open_id if event.sender and event.sender.sender_id else ""}},
    }
    threading.Thread(target=bot.handle_message, args=(event_data,), daemon=True).start()


def main():
    logger.info("启动中...")

    # 1. 启动 kiro-cli acp（带代理）
    bot.kiro.start()

    # 2. 清除代理（飞书不走代理）
    for k in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"]:
        os.environ.pop(k, None)

    # 3. 初始化飞书 client（代理已清除）
    bot.init_lark_client()

    # 4. 飞书 WebSocket
    handler = lark.EventDispatcherHandler.builder("", "").register_p2_im_message_receive_v1(on_message_receive).build()
    ws = lark.ws.Client(APP_ID, APP_SECRET, event_handler=handler, log_level=lark.LogLevel.INFO)
    logger.info("飞书 WebSocket 连接中...")
    ws.start()


if __name__ == "__main__":
    main()
