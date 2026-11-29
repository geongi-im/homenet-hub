"""EW11 RS-485 패킷 추적 웹 서버.

EW11 의 TCP 8899 는 raw 소켓이라 브라우저로 직접 볼 수 없다. 이 서버가 EW11 에
TCP 클라이언트로 붙어서 바이트를 받고, 프레임으로 잘라서, 브라우저에 WebSocket 으로
실시간 전달한다. 동시에 logs/ 에 원시 바이트와 프레임을 밀리초 단위로 기록한다.

읽기 전용이다. 버스로 아무것도 보내지 않는다(가스/난방 오작동 방지).

실행: .venv\\Scripts\\python.exe server.py [--ew11-host 192.168.45.137] [--ew11-port 8899]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import time
import uuid
from collections import Counter, deque
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel

from framer import Framer, decode_elevator

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

EW11_HOST = os.environ.get("EW11_HOST", "192.168.45.137")
EW11_PORT = int(os.environ.get("EW11_PORT", "8899"))
LOG_DIR = Path(os.environ.get("EW11_LOG_DIR", str(BASE_DIR / "logs")))

HISTORY_SIZE = 5000      # 새로 접속한 브라우저에 다시 보내줄 최근 이벤트 수
CLIENT_QUEUE_SIZE = 10000  # 느린 브라우저 한 개가 서버를 막지 않도록 하는 상한


def now_ms() -> float:
    return time.time() * 1000.0


def fmt_ts(ts_ms: float) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{int(ts_ms % 1000):03d}"


def hexs(b: bytes) -> str:
    return b.hex(" ")


class Hub:
    """수신 데이터 처리, 통계, 로그 기록, 브라우저 전달을 한곳에서 담당한다."""

    def __init__(self) -> None:
        self.run_id = uuid.uuid4().hex[:8]
        self.started = now_ms()
        self.seq = 0
        self.history: deque[dict] = deque(maxlen=HISTORY_SIZE)
        self.clients: set[asyncio.Queue] = set()
        self.framer = Framer()

        self.conn_state = "idle"
        self.conn_msg = ""
        self.bytes_total = 0
        self.frames_total = 0
        self.junk_total = 0
        self.last_rx_ms: float | None = None
        self.cs_counts: Counter[str] = Counter()
        self.dev_counts: Counter[str] = Counter()
        self._rate_window: deque[tuple[float, int]] = deque()

        LOG_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.log_path = LOG_DIR / f"capture_{stamp}.log"
        self._log = open(self.log_path, "a", encoding="utf-8")
        self._write_log(now_ms(), "INFO", f"start run_id={self.run_id} target={EW11_HOST}:{EW11_PORT}")

    # ---- 로그 ----
    def _write_log(self, ts: float, kind: str, *fields: str) -> None:
        self._log.write("\t".join((fmt_ts(ts), kind, *fields)) + "\n")
        self._log.flush()

    def close(self) -> None:
        self._write_log(now_ms(), "INFO", "stop")
        self._log.close()

    # ---- 전달 ----
    def _publish(self, ev: dict, keep: bool = True) -> None:
        if keep:
            self.seq += 1
            ev["seq"] = self.seq
            self.history.append(ev)
        msg = json.dumps(ev, ensure_ascii=False)
        dead = []
        for q in self.clients:
            try:
                q.put_nowait(msg)
            except asyncio.QueueFull:
                dead.append(q)
        for q in dead:
            # 큐가 넘친 브라우저는 목록에서 뺀다. 핸들러가 이를 보고 연결을 닫는다.
            self.clients.discard(q)

    # ---- 이벤트 ----
    def on_conn(self, state: str, msg: str) -> None:
        self.conn_state = state
        self.conn_msg = msg
        ts = now_ms()
        self._write_log(ts, "CONN", state, msg)
        self._publish({"t": "conn", "ts": ts, "state": state, "msg": msg})

    def on_mark(self, text: str) -> None:
        ts = now_ms()
        self._write_log(ts, "MARK", text)
        self._publish({"t": "mark", "ts": ts, "text": text})

    def on_chunk(self, chunk: bytes) -> None:
        ts = now_ms()
        self.bytes_total += len(chunk)
        self.last_rx_ms = ts
        self._rate_window.append((ts, len(chunk)))

        self._write_log(ts, "RAW", hexs(chunk))
        self._publish({"t": "raw", "ts": ts, "hex": hexs(chunk)})

        res = self.framer.feed(chunk)
        if res.junk:
            self.junk_total += len(res.junk)
            self._write_log(ts, "JUNK", hexs(res.junk))
            self._publish({"t": "junk", "ts": ts, "hex": hexs(res.junk)})

        for fr in res.frames:
            self.frames_total += 1
            cs = fr.checksum_kind()
            self.cs_counts[cs] += 1
            dev = f"{fr.dev:02X}" if fr.dev is not None else "--"
            self.dev_counts[dev] += 1
            elev = decode_elevator(fr)
            self._write_log(ts, "FRAME", hexs(fr.data), f"dev={dev}", f"cs={cs}")
            self._publish({
                "t": "frame",
                "ts": ts,
                "hex": hexs(fr.data),
                "dev": dev,
                "addr": f"{fr.addr:02X}" if fr.addr is not None else "--",
                "len": fr.length,
                "cs": cs,
                "elev": elev,
            })

    def reset_framer(self) -> None:
        self.framer.reset()

    # ---- 통계 ----
    def stats(self) -> dict:
        ts = now_ms()
        while self._rate_window and ts - self._rate_window[0][0] > 5000:
            self._rate_window.popleft()
        rate = sum(n for _, n in self._rate_window) / 5.0
        return {
            "t": "stats",
            "ts": ts,
            "target": f"{EW11_HOST}:{EW11_PORT}",
            "conn": self.conn_state,
            "conn_msg": self.conn_msg,
            "bytes": self.bytes_total,
            "frames": self.frames_total,
            "junk": self.junk_total,
            "rate": rate,
            "last_rx_ago": None if self.last_rx_ms is None else (ts - self.last_rx_ms) / 1000.0,
            "cs": dict(self.cs_counts),
            "dev": dict(self.dev_counts),
            "log": str(self.log_path),
            "uptime": (ts - self.started) / 1000.0,
        }

    def push_stats(self) -> None:
        self._publish(self.stats(), keep=False)


hub: Hub | None = None


def _make_socket() -> socket.socket:
    """TCP keepalive 를 켠 소켓. WiFi 가 조용히 끊긴 경우를 OS 가 감지하게 한다."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, "SIO_KEEPALIVE_VALS"):  # Windows: 켜짐, 10초 후 시작, 5초 간격
            sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 10000, 5000))
    except (OSError, AttributeError):
        pass
    return sock


async def _connect() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    sock = _make_socket()
    try:
        loop = asyncio.get_running_loop()
        await asyncio.wait_for(loop.sock_connect(sock, (EW11_HOST, EW11_PORT)), timeout=5)
        return await asyncio.open_connection(sock=sock)
    except BaseException:
        sock.close()
        raise


async def ew11_reader() -> None:
    """EW11 에 접속해서 계속 읽는다. 끊기면 점점 간격을 늘리며 재접속한다."""
    assert hub is not None
    while True:
        try:
            await _ew11_session_loop()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 예상 못한 버그로 태스크가 조용히 죽지 않게 화면에 알린다
            hub.on_conn("disconnected", f"내부 오류: {type(e).__name__} {e}")
            await asyncio.sleep(5.0)


async def _ew11_session_loop() -> None:
    assert hub is not None
    backoff = 1.0
    while True:
        hub.on_conn("connecting", f"{EW11_HOST}:{EW11_PORT} 접속 시도")
        try:
            reader, writer = await _connect()
        except (OSError, asyncio.TimeoutError) as e:
            hub.on_conn("disconnected", f"접속 실패: {type(e).__name__} {e}".strip())
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
            continue

        backoff = 1.0
        hub.reset_framer()
        hub.on_conn("connected", f"{EW11_HOST}:{EW11_PORT} 연결됨")
        try:
            while True:
                chunk = await reader.read(4096)
                if not chunk:
                    hub.on_conn("disconnected", "EW11 이 연결을 닫음")
                    break
                hub.on_chunk(chunk)
        except OSError as e:
            hub.on_conn("disconnected", f"연결 끊김: {type(e).__name__} {e}".strip())
        finally:
            writer.close()
        await asyncio.sleep(1.0)


async def stats_loop() -> None:
    assert hub is not None
    while True:
        await asyncio.sleep(1.0)
        hub.push_stats()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global hub
    hub = Hub()
    print(f"[ew11] 대상 {EW11_HOST}:{EW11_PORT} / 로그 {hub.log_path}")
    tasks = [asyncio.create_task(ew11_reader()), asyncio.create_task(stats_loop())]
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        hub.close()


app = FastAPI(title="EW11 패킷 추적", lifespan=lifespan)


class MarkIn(BaseModel):
    text: str


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/status")
async def status() -> dict:
    assert hub is not None
    return hub.stats()


@app.post("/api/mark")
async def mark(body: MarkIn) -> dict:
    assert hub is not None
    text = body.text.strip()[:200] or "(빈 마커)"
    hub.on_mark(text)
    return {"ok": True}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    assert hub is not None
    await ws.accept()
    q: asyncio.Queue = asyncio.Queue(maxsize=CLIENT_QUEUE_SIZE)
    # 큐 등록과 이력 복사를 await 없이 함께 해야 그 사이 이벤트가 빠지지 않는다.
    # 겹치는 이벤트는 브라우저가 seq 로 걸러낸다.
    hub.clients.add(q)
    snapshot = list(hub.history)

    async def drain_incoming() -> None:
        # 브라우저가 닫히면 여기서 WebSocketDisconnect 가 난다.
        while True:
            await ws.receive_text()

    recv_task = asyncio.create_task(drain_incoming())
    try:
        # 접속 직후: 서버 실행 식별자, 현재 통계, 최근 이력
        await ws.send_text(json.dumps({"t": "hello", "run_id": hub.run_id}, ensure_ascii=False))
        await ws.send_text(json.dumps(hub.stats(), ensure_ascii=False))
        for ev in snapshot:
            await ws.send_text(json.dumps(ev, ensure_ascii=False))
        while True:
            get_task = asyncio.create_task(q.get())
            done, _ = await asyncio.wait({get_task, recv_task}, return_when=asyncio.FIRST_COMPLETED)
            if recv_task in done:
                get_task.cancel()
                break
            await ws.send_text(get_task.result())
            if q not in hub.clients:  # 큐가 넘쳐서 잘린 경우
                await ws.close(code=1013, reason="client too slow")
                break
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        hub.clients.discard(q)
        recv_task.cancel()


def main() -> None:
    global EW11_HOST, EW11_PORT
    ap = argparse.ArgumentParser(description="EW11 RS-485 패킷 추적 웹 서버")
    ap.add_argument("--ew11-host", default=EW11_HOST, help=f"EW11 IP (기본 {EW11_HOST})")
    ap.add_argument("--ew11-port", type=int, default=EW11_PORT, help=f"EW11 TCP 포트 (기본 {EW11_PORT})")
    ap.add_argument("--host", default="127.0.0.1", help="웹 서버 바인드 주소. 폰에서 보려면 0.0.0.0")
    ap.add_argument("--port", type=int, default=8000, help="웹 서버 포트 (기본 8000)")
    args = ap.parse_args()
    EW11_HOST, EW11_PORT = args.ew11_host, args.ew11_port
    print(f"[ew11] 브라우저에서 http://{'127.0.0.1' if args.host == '0.0.0.0' else args.host}:{args.port} 열기")
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
