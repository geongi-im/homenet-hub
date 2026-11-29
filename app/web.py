"""패킷 추적 웹 화면 (FastAPI). 화면 파일은 static/ 에 있다 (index.html, css/, js/)."""

from __future__ import annotations

import asyncio
import json

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import config
from monitor import CLIENT_QUEUE_SIZE, Monitor


class MarkIn(BaseModel):
    text: str


def create_app(mon: Monitor) -> FastAPI:
    app = FastAPI(title="homenet-hub 패킷 추적")
    app.mount("/static", StaticFiles(directory=config.STATIC_DIR), name="static")

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(config.STATIC_DIR / "index.html")

    @app.get("/api/status")
    async def status() -> dict:
        return mon.stats()

    @app.post("/api/start")
    async def start() -> dict:
        mon.start()
        return mon.stats()

    @app.post("/api/stop")
    async def stop() -> dict:
        mon.stop()
        return mon.stats()

    @app.post("/api/mark")
    async def mark(body: MarkIn) -> dict:
        text = body.text.strip()[:200] or "(빈 마커)"
        mon.on_mark(text)
        return {"ok": True}

    @app.websocket("/ws")
    async def ws_endpoint(ws: WebSocket) -> None:
        await ws.accept()
        q: asyncio.Queue = asyncio.Queue(maxsize=CLIENT_QUEUE_SIZE)
        # 큐 등록과 이력 복사를 await 없이 함께 해야 그 사이 이벤트가 빠지지 않는다.
        # 겹치는 이벤트는 브라우저가 seq 로 걸러낸다.
        mon.clients.add(q)
        snapshot = list(mon.history)

        async def drain_incoming() -> None:
            # 브라우저가 닫히면 여기서 WebSocketDisconnect 가 난다.
            while True:
                await ws.receive_text()

        recv_task = asyncio.create_task(drain_incoming())
        try:
            # 접속 직후: 실행 식별자, 현재 통계, 최근 이력
            await ws.send_text(json.dumps({"t": "hello", "run_id": mon.run_id}, ensure_ascii=False))
            await ws.send_text(json.dumps(mon.stats(), ensure_ascii=False))
            for ev in snapshot:
                await ws.send_text(json.dumps(ev, ensure_ascii=False))
            while True:
                get_task = asyncio.create_task(q.get())
                done, _ = await asyncio.wait({get_task, recv_task}, return_when=asyncio.FIRST_COMPLETED)
                if recv_task in done:
                    get_task.cancel()
                    break
                await ws.send_text(get_task.result())
                if q not in mon.clients:  # 큐가 넘쳐서 잘린 경우
                    await ws.close(code=1013, reason="client too slow")
                    break
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            mon.clients.discard(q)
            recv_task.cancel()

    return app
