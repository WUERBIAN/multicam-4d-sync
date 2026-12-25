#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
4D 多机位低成本软件同步采集系统 —— PC 主控台
================================================================
单文件同时启动两个服务：
  1) WebSocket 同步服务   ws://0.0.0.0:8765      (iPhone 相机 App 接入)
  2) Web 图形化主控台     http://127.0.0.1:8080   (浏览器操作)

同步原理（简化 NTP / Ping-Pong）：
  PC 发送 ping(seq, t0)  ->  手机回复 pong(seq, t0, t1=手机本地毫秒时间)
  PC 收到时记 t_recv
    RTT    = t_recv - t0
    offset = t1 - (t0 + t_recv) / 2      # 手机时钟 - PC 时钟
  连续 10 轮，取 RTT 最小的那一轮计算 offset（抖动最小的一次最接近真实偏移）。

  预约触发：PC 选定一个未来时刻 target_pc_ms，
  每台手机自己的触发时刻 target_phone_ms = target_pc_ms + offset_ms。

用法：
    python pc_controller.py
    python pc_controller.py --ws-port 8765 --http-port 8080 --host 0.0.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import socket
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from aiohttp import web

# websockets 新旧 API 兼容（>=13 走 asyncio 实现，<=12 走 legacy）
try:
    from websockets.asyncio.server import serve as ws_serve  # type: ignore
except ImportError:  # pragma: no cover
    from websockets.server import serve as ws_serve  # type: ignore

try:
    from websockets.exceptions import ConnectionClosed  # type: ignore
except ImportError:  # pragma: no cover
    ConnectionClosed = Exception  # type: ignore


LOG = logging.getLogger("pc_controller")

SYNC_ROUNDS = 10          # 每次对时的 ping 轮数
PING_TIMEOUT_SEC = 1.5    # 单轮 pong 超时
PING_GAP_SEC = 0.04       # 轮与轮之间的间隔
SAFETY_MARGIN_MS = 300.0  # 预约时刻额外留出的余量（网络传输 + 手机端解析）


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #
def pc_ms() -> float:
    """PC 当前毫秒时间（Unix epoch 毫秒，float 保留小数）。"""
    return time.time() * 1000.0


def detect_lan_ips() -> List[str]:
    """枚举本机所有非回环 IPv4，优先返回 192.168.x.x / 10.x.x.x。"""
    ips: List[str] = []
    try:
        host = socket.gethostname()
        for info in socket.getaddrinfo(host, None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127.") and ip not in ips:
                ips.append(ip)
    except OSError:
        pass

    # UDP 路由探测：不会真的发包，只是让内核选出默认出口网卡
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(0.3)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        if ip and not ip.startswith("127.") and ip not in ips:
            ips.insert(0, ip)
    except OSError:
        pass

    def rank(ip: str) -> int:
        if ip.startswith("192.168."):
            return 0
        if ip.startswith("10."):
            return 1
        if ip.startswith("172."):
            return 2
        return 3

    return sorted(ips, key=rank)


def detect_lan_ip() -> str:
    ips = detect_lan_ips()
    return ips[0] if ips else "127.0.0.1"


# --------------------------------------------------------------------------- #
# 设备
# --------------------------------------------------------------------------- #
@dataclass
class Device:
    device_id: str
    ws: Any
    offset_ms: float = 0.0
    rtt_ms: Optional[float] = None
    status: str = "connected"
    fps: Optional[float] = None
    synced: bool = False
    ip: str = ""
    last_seen: float = field(default_factory=time.time)
    last_file: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "device_id": self.device_id,
            "fps": self.fps,
            "rtt_ms": None if self.rtt_ms is None else round(self.rtt_ms, 3),
            "offset_ms": round(self.offset_ms, 3),
            "status": self.status,
            "synced": self.synced,
            "ip": self.ip,
            "last_file": self.last_file,
            "age_sec": round(time.time() - self.last_seen, 1),
        }


# --------------------------------------------------------------------------- #
# 中心 Hub：设备管理 + 对时 + 广播
# --------------------------------------------------------------------------- #
class SyncHub:
    def __init__(self, ws_port: int, http_port: int) -> None:
        self.devices: Dict[str, Device] = {}
        self.pending: Dict[Tuple[str, int], asyncio.Future] = {}
        self._seq = 0
        self.ws_port = ws_port
        self.http_port = http_port
        self.take = 1
        self.last_record: Optional[Dict[str, Any]] = None
        self._sync_lock = asyncio.Lock()

    # ---------------- 设备上下线 ---------------- #
    async def wait_register(self, ws: Any) -> Optional[Device]:
        """读取第一条 register 消息并登记设备。"""
        raw = await asyncio.wait_for(ws.recv(), timeout=10.0)
        msg = json.loads(raw)
        if msg.get("type") != "register":
            LOG.warning("首条消息不是 register: %s", msg)
            return None

        device_id = str(msg.get("device_id") or "").strip()
        if not device_id:
            LOG.warning("register 缺少 device_id")
            return None

        # 同名旧连接直接顶掉
        old = self.devices.pop(device_id, None)
        if old is not None:
            try:
                await old.ws.close()
            except Exception:
                pass

        dev = Device(device_id=device_id, ws=ws)
        dev.fps = msg.get("fps")
        dev.ip = str(getattr(ws, "remote_address", ("",))[0] or "")
        dev.status = "connected"
        self.devices[device_id] = dev
        LOG.info("设备上线: %s  fps=%s  ip=%s", device_id, dev.fps, dev.ip)
        return dev

    async def unregister(self, dev: Device) -> None:
        cur = self.devices.get(dev.device_id)
        if cur is dev:
            self.devices.pop(dev.device_id, None)
        for key in [k for k in self.pending if k[0] == dev.device_id]:
            fut = self.pending.pop(key)
            if not fut.done():
                fut.cancel()
        LOG.info("设备下线: %s", dev.device_id)

    # ---------------- 接收循环 ---------------- #
    async def receive_loop(self, dev: Device) -> None:
        async for raw in dev.ws:
            t_recv = pc_ms()
            dev.last_seen = time.time()
            try:
                msg = json.loads(raw)
            except (ValueError, TypeError):
                LOG.warning("[%s] 非 JSON 消息: %r", dev.device_id, raw)
                continue

            mtype = msg.get("type")

            if mtype == "pong":
                fut = self.pending.pop((dev.device_id, msg.get("seq")), None)
                if fut is not None and not fut.done():
                    # t1 = 手机收到 ping 时的本地毫秒时间
                    fut.set_result((float(msg.get("t1", 0.0)), t_recv))

            elif mtype == "status":
                if msg.get("fps") is not None:
                    dev.fps = msg.get("fps")
                state = msg.get("state")
                if state:
                    dev.status = str(state)

            elif mtype == "record_done":
                dev.last_file = str(msg.get("file", ""))
                dev.status = "idle"
                LOG.info("[%s] 录制完成: %s", dev.device_id, dev.last_file)

            elif mtype == "error":
                dev.status = "error"
                LOG.error("[%s] %s", dev.device_id, msg.get("message"))

            elif mtype == "register":
                if msg.get("fps") is not None:
                    dev.fps = msg.get("fps")

            else:
                LOG.debug("[%s] 未处理消息: %s", dev.device_id, msg)

    # ---------------- 对时 ---------------- #
    def _next_seq(self) -> int:
        self._seq = (self._seq + 1) % 1_000_000
        return self._seq

    async def sync_device(self, dev: Device, rounds: int = SYNC_ROUNDS) -> Optional[Tuple[float, float]]:
        """对单台设备做 rounds 轮 Ping-Pong，取 RTT 最小的一轮计算 offset。"""
        loop = asyncio.get_running_loop()
        best: Optional[Tuple[float, float]] = None  # (rtt, offset)
        ok = 0

        for i in range(rounds):
            seq = self._next_seq()
            fut: asyncio.Future = loop.create_future()
            key = (dev.device_id, seq)
            self.pending[key] = fut

            t0 = pc_ms()
            try:
                await dev.ws.send(json.dumps({"type": "ping", "seq": seq, "t0": t0}))
            except Exception as exc:  # 连接已断
                self.pending.pop(key, None)
                LOG.warning("[%s] ping 发送失败: %s", dev.device_id, exc)
                break

            try:
                t_phone, t_recv = await asyncio.wait_for(fut, timeout=PING_TIMEOUT_SEC)
            except asyncio.TimeoutError:
                self.pending.pop(key, None)
                LOG.debug("[%s] 第 %d 轮 pong 超时", dev.device_id, i + 1)
                continue
            except asyncio.CancelledError:
                self.pending.pop(key, None)
                raise

            rtt = t_recv - t0
            offset = t_phone - (t0 + t_recv) / 2.0
            ok += 1
            if best is None or rtt < best[0]:
                best = (rtt, offset)

            await asyncio.sleep(PING_GAP_SEC)

        if best is None:
            dev.synced = False
            dev.status = "sync_failed"
            LOG.warning("[%s] 对时失败（%d 轮均无响应）", dev.device_id, rounds)
            return None

        dev.rtt_ms, dev.offset_ms = best
        dev.synced = True
        if dev.status not in ("recording", "scheduled"):
            dev.status = "synced"

        LOG.info(
            "[%s] 对时完成: offset=%.3f ms  min_rtt=%.3f ms  (%d/%d 轮有效)",
            dev.device_id, dev.offset_ms, dev.rtt_ms, ok, rounds,
        )
        try:
            await dev.ws.send(json.dumps({
                "type": "sync_result",
                "offset_ms": round(dev.offset_ms, 3),
                "rtt_ms": round(dev.rtt_ms, 3),
                "rounds_ok": ok,
            }))
        except Exception:
            pass
        return best

    async def resync_all(self, rounds: int = SYNC_ROUNDS) -> List[Dict[str, Any]]:
        """对全部在线设备并发重新对时。"""
        async with self._sync_lock:
            devs = list(self.devices.values())
            results = await asyncio.gather(
                *[self.sync_device(d, rounds) for d in devs],
                return_exceptions=True,
            )
        out: List[Dict[str, Any]] = []
        for dev, res in zip(devs, results):
            if isinstance(res, Exception):
                out.append({"device_id": dev.device_id, "ok": False, "error": str(res)})
            elif res is None:
                out.append({"device_id": dev.device_id, "ok": False, "error": "no pong"})
            else:
                out.append({
                    "device_id": dev.device_id,
                    "ok": True,
                    "rtt_ms": round(res[0], 3),
                    "offset_ms": round(res[1], 3),
                })
        return out

    # ---------------- 广播指令 ---------------- #
    async def broadcast(self, payload: Dict[str, Any], only_synced: bool = False) -> int:
        data = json.dumps(payload, ensure_ascii=False)
        sent = 0
        for dev in list(self.devices.values()):
            if only_synced and not dev.synced:
                continue
            try:
                await dev.ws.send(data)
                sent += 1
            except Exception as exc:
                LOG.warning("[%s] 广播失败: %s", dev.device_id, exc)
        return sent

    async def lock_camera(self, locked: bool) -> int:
        sent = await self.broadcast({"type": "lock_camera", "locked": locked})
        LOG.info("广播 lock_camera locked=%s -> %d 台", locked, sent)
        return sent

    async def schedule_record(
        self, scene: str, take: str, countdown_sec: float, duration_sec: float
    ) -> Dict[str, Any]:
        """
        统一下发预约开拍指令。
        同一个 target_pc_ms，各机位换算成自己的 target_phone_ms = target_pc_ms + offset_ms。
        """
        target_pc_ms = pc_ms() + countdown_sec * 1000.0 + SAFETY_MARGIN_MS
        per_device: List[Dict[str, Any]] = []
        sent = 0

        for dev in list(self.devices.values()):
            if not dev.synced:
                per_device.append({
                    "device_id": dev.device_id,
                    "skipped": True,
                    "reason": "未完成对时",
                })
                continue

            target_phone_ms = target_pc_ms + dev.offset_ms
            payload = {
                "type": "schedule_record",
                "scene": scene,
                "take": take,
                "target_pc_ms": target_pc_ms,
                "target_phone_ms": target_phone_ms,
                "duration_sec": duration_sec,
            }
            try:
                await dev.ws.send(json.dumps(payload, ensure_ascii=False))
                dev.status = "scheduled"
                sent += 1
                per_device.append({
                    "device_id": dev.device_id,
                    "skipped": False,
                    "target_phone_ms": round(target_phone_ms, 3),
                    "offset_ms": round(dev.offset_ms, 3),
                })
            except Exception as exc:
                per_device.append({
                    "device_id": dev.device_id,
                    "skipped": True,
                    "reason": str(exc),
                })

        record = {
            "scene": scene,
            "take": take,
            "duration_sec": duration_sec,
            "countdown_sec": countdown_sec,
            "target_pc_ms": round(target_pc_ms, 3),
            "sent": sent,
            "devices": per_device,
        }
        self.last_record = record
        LOG.info(
            "预约开拍 scene=%s take=%s target_pc_ms=%.1f -> %d 台",
            scene, take, target_pc_ms, sent,
        )
        return record

    # ---------------- 状态快照 ---------------- #
    def snapshot(self) -> Dict[str, Any]:
        return {
            "pc_ip": detect_lan_ip(),
            "all_ips": detect_lan_ips(),
            "ws_port": self.ws_port,
            "http_port": self.http_port,
            "server_time_ms": round(pc_ms(), 3),
            "take": self.take,
            "device_count": len(self.devices),
            "synced_count": sum(1 for d in self.devices.values() if d.synced),
            "devices": [d.to_dict() for d in sorted(self.devices.values(), key=lambda x: x.device_id)],
            "last_record": self.last_record,
        }


# --------------------------------------------------------------------------- #
# WebSocket 接入
# --------------------------------------------------------------------------- #
async def ws_handler(ws: Any, *_args: Any) -> None:
    dev: Optional[Device] = None
    recv_task: Optional[asyncio.Task] = None
    hub: SyncHub = HUB  # type: ignore[name-defined]

    try:
        dev = await hub.wait_register(ws)
        if dev is None:
            await ws.close()
            return

        recv_task = asyncio.create_task(hub.receive_loop(dev))
        # 新设备上线自动对时 10 轮
        await hub.sync_device(dev)
        await recv_task
    except ConnectionClosed:
        pass
    except asyncio.TimeoutError:
        LOG.warning("等待 register 超时")
    except Exception as exc:  # pragma: no cover
        LOG.exception("ws_handler 异常: %s", exc)
    finally:
        if recv_task is not None and not recv_task.done():
            recv_task.cancel()
        if dev is not None:
            await hub.unregister(dev)


# --------------------------------------------------------------------------- #
# HTTP 接口 + 静态主控台
# --------------------------------------------------------------------------- #
async def handle_index(_request: web.Request) -> web.Response:
    html = INDEX_HTML.replace("__PC_IP__", detect_lan_ip()).replace(
        "__WS_PORT__", str(HUB.ws_port)  # type: ignore[name-defined]
    ).replace("__HTTP_PORT__", str(HUB.http_port))  # type: ignore[name-defined]
    return web.Response(text=html, content_type="text/html")


async def handle_status(_request: web.Request) -> web.Response:
    return web.json_response(HUB.snapshot())  # type: ignore[name-defined]


async def handle_resync(_request: web.Request) -> web.Response:
    results = await HUB.resync_all()  # type: ignore[name-defined]
    return web.json_response({"ok": True, "results": results})


async def handle_lock(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}
    locked = bool(body.get("locked", True))
    sent = await HUB.lock_camera(locked)  # type: ignore[name-defined]
    return web.json_response({"ok": True, "locked": locked, "sent": sent})


async def handle_record(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}

    scene = str(body.get("scene") or "scene01").strip() or "scene01"
    take_raw = str(body.get("take") or HUB.take).strip()  # type: ignore[name-defined]
    try:
        countdown = max(0.0, float(body.get("countdown_sec", 3)))
    except (TypeError, ValueError):
        countdown = 3.0
    try:
        duration = max(1.0, float(body.get("duration_sec", 10)))
    except (TypeError, ValueError):
        duration = 10.0

    if len(HUB.devices) == 0:  # type: ignore[name-defined]  # noqa: E501
        return web.json_response({"ok": False, "error": "当前没有在线机位"}, status=400)

    record = await HUB.schedule_record(scene, take_raw, countdown, duration)  # type: ignore[name-defined]

    # 镜号自动 +1
    try:
        HUB.take = int(float(take_raw)) + 1  # type: ignore[name-defined]
    except ValueError:
        HUB.take += 1  # type: ignore[name-defined]

    record["next_take"] = HUB.take  # type: ignore[name-defined]
    return web.json_response({"ok": True, "record": record})


def build_http_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/api/status", handle_status)
    app.router.add_post("/api/resync", handle_resync)
    app.router.add_post("/api/lock", handle_lock)
    app.router.add_post("/api/record", handle_record)
    return app


# --------------------------------------------------------------------------- #
# 主控台页面
# --------------------------------------------------------------------------- #
INDEX_HTML = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>4D 多机位同步主控台</title>
<style>
  :root {
    --bg: #0d1117; --panel: #161b22; --panel2: #1c2128; --border: #30363d;
    --fg: #e6edf3; --muted: #8b949e; --accent: #58a6ff;
    --red: #f85149; --green: #3fb950; --yellow: #d29922; --purple: #bc8cff;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0; padding: 24px; background: var(--bg); color: var(--fg);
    font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
    font-size: 15px; line-height: 1.5;
  }
  .wrap { max-width: 1180px; margin: 0 auto; }
  header { display: flex; flex-wrap: wrap; align-items: baseline; gap: 12px 20px; margin-bottom: 6px; }
  h1 { font-size: 22px; margin: 0; font-weight: 600; }
  .net { margin: 0 0 20px; color: var(--muted); font-size: 14px; }
  .net b { color: var(--accent); font-family: ui-monospace, Consolas, monospace; font-size: 15px; }
  .net code { background: var(--panel2); border: 1px solid var(--border); border-radius: 5px; padding: 1px 6px; }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 18px; margin-bottom: 18px; }
  .grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 14px; }
  @media (max-width: 860px) { .grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  label { display: block; font-size: 13px; color: var(--muted); margin-bottom: 6px; }
  input {
    width: 100%; padding: 10px 12px; background: var(--panel2); color: var(--fg);
    border: 1px solid var(--border); border-radius: 8px; font-size: 15px; outline: none;
  }
  input:focus { border-color: var(--accent); }
  .btns { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; margin-top: 18px; }
  @media (max-width: 860px) { .btns { grid-template-columns: 1fr; } }
  button {
    padding: 18px 14px; font-size: 17px; font-weight: 600; color: #fff; cursor: pointer;
    border: 1px solid var(--border); border-radius: 10px; background: var(--panel2);
    transition: transform .06s ease, filter .15s ease;
  }
  button:hover { filter: brightness(1.15); }
  button:active { transform: translateY(1px); }
  button:disabled { opacity: .5; cursor: not-allowed; filter: none; }
  #btn-sync { background: #1f6feb; border-color: #1f6feb; }
  #btn-lock { background: #6e40c9; border-color: #6e40c9; }
  #btn-rec  { background: #da3633; border-color: #da3633; }
  table { width: 100%; border-collapse: collapse; font-size: 14px; }
  th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); white-space: nowrap; }
  th { color: var(--muted); font-weight: 500; font-size: 13px; }
  tbody tr:hover { background: var(--panel2); }
  .num { font-family: ui-monospace, Consolas, monospace; }
  .badge { display: inline-block; padding: 2px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; border: 1px solid transparent; }
  .b-idle { background: #21262d; color: var(--muted); border-color: var(--border); }
  .b-connected { background: #21262d; color: var(--fg); border-color: var(--border); }
  .b-synced { background: rgba(63,185,80,.15); color: var(--green); border-color: rgba(63,185,80,.4); }
  .b-scheduled { background: rgba(210,153,34,.15); color: var(--yellow); border-color: rgba(210,153,34,.4); }
  .b-recording { background: rgba(248,81,73,.18); color: var(--red); border-color: rgba(248,81,73,.45); animation: pulse 1s infinite; }
  .b-error { background: rgba(248,81,73,.12); color: var(--red); border-color: rgba(248,81,73,.3); }
  @keyframes pulse { 50% { opacity: .55; } }
  .empty { color: var(--muted); padding: 18px 4px; }
  .log { font-family: ui-monospace, Consolas, monospace; font-size: 13px; color: var(--muted); white-space: pre-wrap; max-height: 220px; overflow: auto; margin: 0; }
  .row-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 12px; }
  .row-head h2 { font-size: 16px; margin: 0; font-weight: 600; }
  .pill { font-size: 12px; color: var(--muted); border: 1px solid var(--border); border-radius: 999px; padding: 2px 10px; }
  .hint { color: var(--muted); font-size: 13px; margin-top: 10px; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <h1>4D 多机位同步主控台</h1>
    <span class="pill" id="pill-count">在线 0 台 / 已对时 0 台</span>
  </header>
  <p class="net">
    PC 局域网 IP：<b id="pc-ip">__PC_IP__</b>
    &nbsp;·&nbsp; 手机 App 填 <code id="ip-hint">__PC_IP__</code>，端口 <code id="port-hint">__WS_PORT__</code>
    &nbsp;·&nbsp; 本控制台端口 <code>__HTTP_PORT__</code>
  </p>

  <div class="card">
    <div class="grid">
      <div>
        <label for="scene">场次 (Scene)</label>
        <input id="scene" value="scene01" autocomplete="off">
      </div>
      <div>
        <label for="take">镜号 (Take，开拍后自动 +1)</label>
        <input id="take" value="1" autocomplete="off">
      </div>
      <div>
        <label for="duration">录制时长 (秒)</label>
        <input id="duration" type="number" value="10" min="1" max="30" step="1">
      </div>
      <div>
        <label for="countdown">开拍倒计时 (秒)</label>
        <input id="countdown" type="number" value="3" min="0" max="60" step="1">
      </div>
    </div>

    <div class="btns">
      <button id="btn-sync">🔄 全部重新对时</button>
      <button id="btn-lock">🔒 锁定曝光/对焦</button>
      <button id="btn-rec">⏺ 同步开拍</button>
    </div>
    <p class="hint">建议单次录制 ≤ 30 秒；开拍瞬间在共同视野内按一次闪光灯或拍手，作为后期帧级硬对齐锚点。</p>
  </div>

  <div class="card">
    <div class="row-head">
      <h2>实时机位</h2>
      <span class="pill">每 800 ms 刷新</span>
    </div>
    <table>
      <thead>
        <tr>
          <th>机位 ID</th><th>帧率</th><th>最小 RTT (ms)</th><th>Offset (ms)</th><th>状态</th>
        </tr>
      </thead>
      <tbody id="tbody">
        <tr><td colspan="5" class="empty">暂无在线机位，请在 iPhone App 中填入上面的 IP 并点击「连接」。</td></tr>
      </tbody>
    </table>
  </div>

  <div class="card">
    <div class="row-head"><h2>操作日志</h2></div>
    <pre class="log" id="log">等待操作…</pre>
  </div>
</div>

<script>
const $ = (id) => document.getElementById(id);
const logEl = $('log');
let logInit = false;
let takeTouched = false;

function log(msg) {
  const ts = new Date().toLocaleTimeString('zh-CN', { hour12: false });
  logEl.textContent = (logInit ? logEl.textContent + '\n' : '') + `[${ts}] ${msg}`;
  logInit = true;
  logEl.scrollTop = logEl.scrollHeight;
}

async function post(path, body) {
  const r = await fetch(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body || {})
  });
  return r.json();
}

const STATUS_TEXT = {
  connected: '已连接', synced: '已对时', scheduled: '已预约',
  recording: '录制中', idle: '空闲', error: '错误', sync_failed: '对时失败'
};

function badge(status) {
  const s = status || 'idle';
  const cls = {
    connected: 'b-connected', synced: 'b-synced', scheduled: 'b-scheduled',
    recording: 'b-recording', idle: 'b-idle', error: 'b-error', sync_failed: 'b-error'
  }[s] || 'b-idle';
  return `<span class="badge ${cls}">${STATUS_TEXT[s] || s}</span>`;
}

function esc(v) {
  return String(v).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}

async function refresh() {
  try {
    const r = await fetch('/api/status');
    const s = await r.json();
    $('pc-ip').textContent = s.pc_ip;
    $('ip-hint').textContent = s.pc_ip;
    $('port-hint').textContent = s.ws_port;
    $('pill-count').textContent = `在线 ${s.device_count} 台 / 已对时 ${s.synced_count} 台`;
    if (!takeTouched) { $('take').value = s.take; }

    const tb = $('tbody');
    if (!s.devices.length) {
      tb.innerHTML = '<tr><td colspan="5" class="empty">暂无在线机位，请在 iPhone App 中填入上面的 IP 并点击「连接」。</td></tr>';
      return;
    }
    tb.innerHTML = s.devices.map(d => `
      <tr>
        <td><b>${esc(d.device_id)}</b></td>
        <td class="num">${d.fps == null ? '—' : esc(Math.round(d.fps * 10) / 10)}</td>
        <td class="num">${d.rtt_ms == null ? '—' : d.rtt_ms.toFixed(2)}</td>
        <td class="num">${d.synced ? d.offset_ms.toFixed(2) : '—'}</td>
        <td>${badge(d.status)}</td>
      </tr>`).join('');
  } catch (e) {
    log('状态轮询失败: ' + e.message);
  }
}

$('btn-sync').addEventListener('click', async (ev) => {
  const b = ev.currentTarget; b.disabled = true;
  try {
    log('开始全部重新对时（10 轮 Ping-Pong）…');
    const r = await post('/api/resync');
    const ok = (r.results || []).filter(x => x.ok);
    log(`对时完成：${ok.length}/${(r.results || []).length} 台成功` +
        (ok.length ? ' → ' + ok.map(x => `${x.device_id} offset=${x.offset_ms}ms rtt=${x.rtt_ms}ms`).join(' | ') : ''));
  } catch (e) { log('对时失败: ' + e.message); }
  b.disabled = false; refresh();
});

$('btn-lock').addEventListener('click', async (ev) => {
  const b = ev.currentTarget; b.disabled = true;
  try {
    const r = await post('/api/lock', { locked: true });
    log(`已广播锁定曝光/对焦/白平衡 → ${r.sent} 台`);
  } catch (e) { log('锁定失败: ' + e.message); }
  b.disabled = false;
});

$('btn-rec').addEventListener('click', async (ev) => {
  const b = ev.currentTarget; b.disabled = true;
  try {
    const body = {
      scene: $('scene').value.trim() || 'scene01',
      take: $('take').value.trim() || '1',
      duration_sec: parseFloat($('duration').value) || 10,
      countdown_sec: parseFloat($('countdown').value) || 0
    };
    const r = await post('/api/record', body);
    if (!r.ok) { log('开拍失败：' + (r.error || '未知错误')); }
    else {
      const rec = r.record;
      const skipped = (rec.devices || []).filter(d => d.skipped);
      log(`已预约开拍 scene=${rec.scene} take=${rec.take} 时长=${rec.duration_sec}s → ${rec.sent} 台，` +
          `PC 目标时刻 ${rec.target_pc_ms.toFixed(0)} ms`);
      if (skipped.length) log('跳过：' + skipped.map(d => `${d.device_id}(${d.reason})`).join(', '));
      $('take').value = rec.next_take;
    }
  } catch (e) { log('开拍失败: ' + e.message); }
  b.disabled = false; refresh();
});

refresh();
setInterval(refresh, 800);
$('take').addEventListener('input', () => { takeTouched = true; });
</script>
</body>
</html>
"""


# --------------------------------------------------------------------------- #
# 启动
# --------------------------------------------------------------------------- #
HUB: SyncHub  # 在 main() 中赋值，供 handler 引用


async def main_async(host: str, ws_port: int, http_port: int) -> None:
    global HUB
    HUB = SyncHub(ws_port=ws_port, http_port=http_port)

    runner = web.AppRunner(build_http_app(), access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, host, http_port)
    await site.start()

    # 关闭 websockets 自带的心跳 ping，避免和我们的对时 ping 混淆
    async with ws_serve(ws_handler, host, ws_port, ping_interval=None, max_size=4 * 1024 * 1024):
        ip = detect_lan_ip()
        print("=" * 68)
        print("  4D 多机位同步采集系统 —— PC 主控台已启动")
        print("=" * 68)
        print(f"  WebSocket 同步服务 : ws://{host}:{ws_port}")
        print(f"  Web 图形控制台     : http://127.0.0.1:{http_port}")
        print(f"  手机 App 填写的 IP : {ip}   端口 {ws_port}")
        if len(detect_lan_ips()) > 1:
            print(f"  本机全部局域网 IP  : {', '.join(detect_lan_ips())}")
        print("=" * 68)
        print("  按 Ctrl+C 退出")
        await asyncio.Event().wait()


def main() -> None:
    parser = argparse.ArgumentParser(description="4D 多机位同步采集 PC 主控台")
    parser.add_argument("--host", default="0.0.0.0", help="监听地址（默认 0.0.0.0）")
    parser.add_argument("--ws-port", type=int, default=8765, help="WebSocket 端口（默认 8765）")
    parser.add_argument("--http-port", type=int, default=8080, help="Web 控制台端口（默认 8080）")
    parser.add_argument("--verbose", action="store_true", help="打印调试日志")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    try:
        asyncio.run(main_async(args.host, args.ws_port, args.http_port))
    except KeyboardInterrupt:
        print("\n已退出。")


if __name__ == "__main__":
    main()
