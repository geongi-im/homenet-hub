"""패킷 추적. 브리지와 같은 EW11 연결에서 받은 바이트/프레임을 화면(WebSocket)과 로그 파일로 보낸다.

읽기 전용이다. 버스로 아무것도 보내지 않는다. 브리지가 보낸 프레임은 TX 로 함께 기록한다.

수집은 중지 상태로 시작한다. '수집 시작'(POST /api/start)을 누르면 새 로그 파일을 열고
화면과 로그에 기록하기 시작하고, '수집 중지'(POST /api/stop)를 누르면 기록을 멈춘다.
EW11 연결 자체는 브리지가 쓰므로 수집 여부와 관계없이 항상 유지된다.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections import Counter, deque
from datetime import datetime
from typing import TextIO

import config
from ew11 import EW11
from protocol import FeedResult, decode_elevator

HISTORY_SIZE = 5000        # 새로 접속한 브라우저에 다시 보내줄 최근 이벤트 수
CLIENT_QUEUE_SIZE = 10000  # 느린 브라우저 한 개가 앱을 막지 않도록 하는 상한


def now_ms() -> float:
    return time.time() * 1000.0


def fmt_ts(ts_ms: float) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{int(ts_ms % 1000):03d}"


def hexs(b: bytes) -> str:
    return b.hex(" ")


class Monitor:
    """수신 데이터 통계, 로그 기록, 브라우저 전달을 한곳에서 담당한다."""

    def __init__(self, link: EW11) -> None:
        self.link = link
        self.run_id = uuid.uuid4().hex[:8]
        self.started = now_ms()
        self.seq = 0
        self.history: deque[dict] = deque(maxlen=HISTORY_SIZE)
        self.clients: set[asyncio.Queue] = set()

        self.running = False
        self.log_path = ""
        self._log: TextIO | None = None
        self.bytes_total = 0
        self.frames_total = 0
        self.junk_total = 0
        self.last_rx_ms: float | None = None
        self.cs_counts: Counter[str] = Counter()
        self.dev_counts: Counter[str] = Counter()
        self._rate_window: deque[tuple[float, int]] = deque()

        link.on_conn.append(self.on_conn)
        link.on_rx.append(self.on_rx)
        link.on_tx.append(self.on_tx)

    # ---- 수집 시작/중지 ----
    def start(self) -> None:
        if self.running:
            return
        config.LOG_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        path = config.LOG_DIR / f"capture_{stamp}.log"
        self._log = open(path, "a", encoding="utf-8")
        self.log_path = str(path)
        self.running = True
        self._write_log(now_ms(), "INFO", f"start run_id={self.run_id} target={self.link.target}")
        self._write_log(now_ms(), "CONN", self.link.state, self.link.msg)
        self.push_stats()

    def stop(self) -> None:
        if not self.running:
            return
        self._write_log(now_ms(), "INFO", "stop")
        self.running = False
        if self._log is not None:
            self._log.close()
            self._log = None
        self.push_stats()

    # ---- 로그 ----
    def _write_log(self, ts: float, kind: str, *fields: str) -> None:
        if self._log is None:
            return
        self._log.write("\t".join((fmt_ts(ts), kind, *fields)) + "\n")
        self._log.flush()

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
        # 연결 상태는 수집 중이 아니어도 화면에 보여준다
        ts = now_ms()
        self._write_log(ts, "CONN", state, msg)
        self._publish({"t": "conn", "ts": ts, "state": state, "msg": msg})

    def on_mark(self, text: str) -> None:
        ts = now_ms()
        self._write_log(ts, "MARK", text)
        self._publish({"t": "mark", "ts": ts, "text": text})

    def on_tx(self, pkt: bytes) -> None:
        if not self.running:
            return
        ts = now_ms()
        dev = f"{pkt[3]:02X}"
        self._write_log(ts, "TX", hexs(pkt), f"dev={dev}")
        self._publish({"t": "tx", "ts": ts, "hex": hexs(pkt), "dev": dev})

    def on_rx(self, chunk: bytes, res: FeedResult) -> None:
        if not self.running:
            return
        ts = now_ms()
        self.bytes_total += len(chunk)
        self.last_rx_ms = ts
        self._rate_window.append((ts, len(chunk)))

        self._write_log(ts, "RAW", hexs(chunk))
        self._publish({"t": "raw", "ts": ts, "hex": hexs(chunk)})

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
            self._write_log(ts, "FRAME", hexs(fr.data), f"dev={dev}", f"cs={cs}")
            self._publish({
                "t": "frame",
                "ts": ts,
                "hex": hexs(fr.data),
                "dev": dev,
                "addr": f"{fr.addr:02X}" if fr.addr is not None else "--",
                "len": fr.length,
                "cs": cs,
                "elev": decode_elevator(fr.data),
            })

    # ---- 통계 ----
    def stats(self) -> dict:
        ts = now_ms()
        while self._rate_window and ts - self._rate_window[0][0] > 5000:
            self._rate_window.popleft()
        rate = sum(n for _, n in self._rate_window) / 5.0
        return {
            "t": "stats",
            "ts": ts,
            "target": self.link.target,
            "running": self.running,
            "conn": self.link.state,
            "conn_msg": self.link.msg,
            "bytes": self.bytes_total,
            "frames": self.frames_total,
            "junk": self.junk_total,
            "rate": rate,
            "last_rx_ago": None if self.last_rx_ms is None else (ts - self.last_rx_ms) / 1000.0,
            "cs": dict(self.cs_counts),
            "dev": dict(self.dev_counts),
            "log": self.log_path or "-",
            "uptime": (ts - self.started) / 1000.0,
        }

    def push_stats(self) -> None:
        self._publish(self.stats(), keep=False)

    async def run(self) -> None:
        """1초마다 통계를 화면에 보낸다."""
        try:
            while True:
                await asyncio.sleep(1.0)
                self.push_stats()
        finally:
            self.stop()
