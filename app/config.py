"""설정. docker-compose.yml 이 .env 값을 환경변수로 넘겨준다."""

from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

EW11_HOST = os.environ.get("EW11_HOST", "192.168.45.223")
EW11_PORT = int(os.environ.get("EW11_PORT", "8899"))

MQTT_HOST = os.environ.get("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))

# 패킷 추적 화면. 컨테이너 안에서는 항상 8000, 밖으로 내는 포트는 docker-compose.yml 에서 정한다
WEB_HOST = os.environ.get("WEB_HOST", "0.0.0.0")
WEB_PORT = int(os.environ.get("WEB_PORT", "8000"))

# 패킷 추적 캡처 로그
LOG_DIR = Path(os.environ.get("LOG_DIR", str(BASE_DIR / "logs")))
