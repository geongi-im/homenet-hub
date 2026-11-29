"""homenet-hub 앱 진입점.

EW11 연결 하나를 브리지(MQTT/HA)와 패킷 추적(웹 화면)이 같이 쓴다.

  ew11.py      EW11 TCP 연결, 프레임 분리, 송신
  protocol.py  프레임 형식, 검증된 제어 프레임, 해석
  bridge.py    MQTT <-> Home Assistant
  monitor.py   패킷 추적 (통계, 로그, 화면 전달)
  web.py       패킷 추적 웹 화면 (static/index.html)

실행: docker compose up -d --build   (직접 실행: python main.py, 설정은 config.py 의 환경변수)
"""

from __future__ import annotations

import asyncio
import logging

import uvicorn

import config
from bridge import Bridge
from ew11 import EW11
from monitor import Monitor
from web import create_app

log = logging.getLogger("main")


async def main() -> None:
    link = EW11(config.EW11_HOST, config.EW11_PORT)
    bridge = Bridge(link)
    monitor = Monitor(link)
    server = uvicorn.Server(uvicorn.Config(
        create_app(monitor), host=config.WEB_HOST, port=config.WEB_PORT, log_level="warning"))

    log.info("EW11 %s, MQTT %s:%s, 패킷 추적 화면 포트 %s",
             link.target, config.MQTT_HOST, config.MQTT_PORT, config.WEB_PORT)
    # 웹 서버가 종료 신호(docker stop)를 받아 끝나거나, 어느 하나가 예외로 죽으면 전부 정리하고 끝낸다.
    # 예외로 끝나면 컨테이너가 재시작된다 (restart: unless-stopped).
    tasks = [
        asyncio.create_task(link.run(), name="ew11"),
        asyncio.create_task(bridge.run(), name="bridge"),
        asyncio.create_task(monitor.run(), name="monitor"),
        asyncio.create_task(server.serve(), name="web"),
    ]
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for t in pending:
        t.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    for t in done:
        if t.exception() is not None:
            log.error("%s 태스크가 예외로 끝남", t.get_name())
            raise t.exception()
    log.info("종료")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
