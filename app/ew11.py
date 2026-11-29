"""EW11(RS-485 to TCP) 연결. 앱 전체에서 EW11 접속은 이것 하나만 쓴다.

받은 바이트는 프레임으로 잘라 등록된 핸들러(브리지, 패킷 추적)에 넘긴다.
끊기면 1초부터 최대 30초 간격으로 계속 재접속한다.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from typing import Callable

from protocol import FeedResult, Framer

log = logging.getLogger("ew11")

# 월패드는 1초 남짓마다 폴링하므로 30초 동안 아무것도 안 오면 끊긴 것으로 본다
READ_IDLE_TIMEOUT = 30


def _make_socket() -> socket.socket:
    """TCP keepalive 를 켠 소켓. WiFi 가 조용히 끊긴 경우를 OS 도 감지하게 한다."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        for name, val in (("TCP_KEEPIDLE", 10), ("TCP_KEEPINTVL", 5), ("TCP_KEEPCNT", 3)):  # Linux
            if hasattr(socket, name):
                sock.setsockopt(socket.IPPROTO_TCP, getattr(socket, name), val)
        if hasattr(socket, "SIO_KEEPALIVE_VALS"):  # Windows: 켜짐, 10초 후 시작, 5초 간격
            sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 10000, 5000))
    except (OSError, AttributeError):
        pass
    return sock


class EW11:
    def __init__(self, host: str, port: int) -> None:
        self.target = f"{host}:{port}"
        self._addr = (host, port)
        self._writer: asyncio.StreamWriter | None = None
        self._framer = Framer()
        self.state = "connecting"  # connecting / connected / disconnected
        self.msg = ""
        # 핸들러는 이벤트 루프 안에서 불린다. 하나가 예외를 내도 나머지와 연결은 계속 돈다
        self.on_conn: list[Callable[[str, str], None]] = []
        self.on_rx: list[Callable[[bytes, FeedResult], None]] = []
        self.on_tx: list[Callable[[bytes], None]] = []

    @property
    def connected(self) -> bool:
        return self._writer is not None

    async def send(self, pkt: bytes) -> None:
        """버스로 보낸다. 연결이 없으면 ConnectionError."""
        if self._writer is None:
            raise ConnectionError("EW11 연결 없음")
        self._writer.write(pkt)
        await self._writer.drain()
        self._emit(self.on_tx, pkt)

    def _emit(self, handlers: list, *args) -> None:
        for h in handlers:
            try:
                h(*args)
            except Exception:
                log.exception("핸들러 오류: %s", getattr(h, "__qualname__", h))

    def _set_state(self, state: str, msg: str) -> None:
        self.state, self.msg = state, msg
        (log.info if state != "disconnected" else log.warning)("EW11 %s: %s", state, msg)
        self._emit(self.on_conn, state, msg)

    async def _connect(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        sock = _make_socket()
        try:
            loop = asyncio.get_running_loop()
            await asyncio.wait_for(loop.sock_connect(sock, self._addr), timeout=10)
            return await asyncio.open_connection(sock=sock)
        except BaseException:
            sock.close()
            raise

    async def run(self) -> None:
        backoff = 1.0
        while True:
            self._set_state("connecting", f"{self.target} 접속 시도")
            try:
                reader, writer = await self._connect()
            except (OSError, asyncio.TimeoutError) as e:
                self._set_state("disconnected", f"접속 실패: {type(e).__name__} {e}".strip())
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue

            backoff = 1.0
            self._framer.reset()
            self._writer = writer
            self._set_state("connected", f"{self.target} 연결됨")
            msg = ""
            try:
                while True:
                    chunk = await asyncio.wait_for(reader.read(4096), READ_IDLE_TIMEOUT)
                    if not chunk:
                        msg = "EW11 이 연결을 닫음"
                        break
                    self._emit(self.on_rx, chunk, self._framer.feed(chunk))
            except asyncio.TimeoutError:
                msg = f"{READ_IDLE_TIMEOUT}초 동안 수신 없음"
            except OSError as e:
                msg = f"연결 끊김: {type(e).__name__} {e}".strip()
            finally:
                self._writer = None
                writer.close()
            self._set_state("disconnected", msg)
            await asyncio.sleep(1.0)
