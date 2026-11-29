"""EW11 <-> MQTT <-> Home Assistant 브리지.

- 버스 프레임을 읽어 상태를 MQTT 로 발행한다.
- HA 엔티티는 MQTT discovery 로 자동 생성된다 (조명 3, 난방 4, 엘베 호출/층/상태).
- HA 의 명령을 받아 README 9장에서 검증한 프레임만 버스로 보낸다 (protocol.WRITABLE_DEVS).
- 월패드가 계속 폴링하므로, 해당 기기의 응답이 지나간 직후에 보내고 ACK 를 확인해 재시도한다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading

import paho.mqtt.client as mqtt

import config
from ew11 import EW11
from protocol import (
    DEV_HEAT, DEV_LIGHT, ELEV_CALL_DOWN, TEMP_MAX, TEMP_MIN, FeedResult, elev_active, floor_text,
    heat_power_frame, heat_temp_frame, is_elev_query, is_heat_status, is_light_status, light_frame,
)

BASE = "homenet"
DISCOVERY = "homeassistant"
AVAIL = f"{BASE}/bridge/availability"

LIGHTS = {1: "거실 조명 1", 2: "거실 조명 2", 3: "거실 조명 3"}
ROOMS = {1: "거실", 2: "안방", 3: "옷방", 4: "서재"}
# HA entity_id 에 쓰는 영어 이름. 지정하지 않으면 HA 가 한글 이름을 로마자로 바꿔 ID 를 만든다
ROOM_IDS = {1: "living_room", 2: "master_bedroom", 3: "dressing_room", 4: "study"}

ELEV_ARRIVED_HOLD = 15  # 도착 표시를 유지하는 시간(초)

log = logging.getLogger("bridge")


class Bridge:
    def __init__(self, link: EW11) -> None:
        self.link = link
        self.loop: asyncio.AbstractEventLoop | None = None
        self.cmds: asyncio.Queue | None = None
        self.waiters: list[tuple] = []
        self.lock = threading.Lock()
        self.states: dict[str, str] = {AVAIL: "offline"}
        self.elev_phase = "idle"  # idle / active / arrived
        self.elev_timer: asyncio.TimerHandle | None = None

        self.mqtt = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="homenet-bridge")
        self.mqtt.will_set(AVAIL, "offline", qos=1, retain=True)
        self.mqtt.reconnect_delay_set(1, 30)
        self.mqtt.on_connect = self.on_mqtt_connect
        self.mqtt.on_message = self.on_mqtt_message

        link.on_conn.append(self.on_link_conn)
        link.on_rx.append(self.on_link_rx)

    # -- MQTT --

    def pub(self, topic: str, payload: str) -> None:
        """값이 바뀌었을 때만 retained 로 발행한다."""
        with self.lock:
            if self.states.get(topic) == payload:
                return
            self.states[topic] = payload
        self.mqtt.publish(topic, payload, qos=1, retain=True)

    def republish(self) -> None:
        with self.lock:
            items = list(self.states.items())
        for topic, payload in items:
            self.mqtt.publish(topic, payload, qos=1, retain=True)

    def publish_discovery(self) -> None:
        device = {
            "identifiers": ["homenet_hub"],
            "name": "홈넷",
            "manufacturer": "Hyundai HT / Honeywell",
            "model": "imazu HNT-4105 + G-14013L (EW11)",
        }
        common = {"availability_topic": AVAIL, "device": device}
        configs = []
        for n, name in LIGHTS.items():
            configs.append(("light", f"homenet_light_{n}", {
                "name": name,
                "default_entity_id": f"light.living_room_light_{n}",
                "command_topic": f"{BASE}/light/{n}/set",
                "state_topic": f"{BASE}/light/{n}/state",
                "payload_on": "ON",
                "payload_off": "OFF",
            }))
        for n, room in ROOMS.items():
            configs.append(("climate", f"homenet_heat_{n}", {
                "name": f"{room} 난방",
                "default_entity_id": f"climate.{ROOM_IDS[n]}_heating",
                "modes": ["off", "heat"],
                "mode_command_topic": f"{BASE}/heat/{n}/mode/set",
                "mode_state_topic": f"{BASE}/heat/{n}/mode",
                "temperature_command_topic": f"{BASE}/heat/{n}/target/set",
                "temperature_state_topic": f"{BASE}/heat/{n}/target",
                "current_temperature_topic": f"{BASE}/heat/{n}/current",
                "min_temp": TEMP_MIN,
                "max_temp": TEMP_MAX,
                "temp_step": 1,
                "precision": 1.0,
                "temperature_unit": "C",
            }))
        configs.append(("button", "homenet_elevator_call", {
            "name": "엘리베이터 호출",
            "default_entity_id": "button.elevator_call",
            "command_topic": f"{BASE}/elevator/call",
            "payload_press": "PRESS",
            "icon": "mdi:elevator",
        }))
        configs.append(("sensor", "homenet_elevator_floor", {
            "name": "엘리베이터 층",
            "default_entity_id": "sensor.elevator_floor",
            "state_topic": f"{BASE}/elevator/floor",
            "icon": "mdi:elevator-passenger",
        }))
        configs.append(("sensor", "homenet_elevator_status", {
            "name": "엘리베이터 상태",
            "default_entity_id": "sensor.elevator_status",
            "state_topic": f"{BASE}/elevator/status",
            "json_attributes_topic": f"{BASE}/elevator/raw",
            "icon": "mdi:elevator",
        }))
        for component, uid, cfg in configs:
            payload = {**common, **cfg, "unique_id": uid}
            self.mqtt.publish(f"{DISCOVERY}/{component}/{uid}/config", json.dumps(payload, ensure_ascii=False),
                              qos=1, retain=True)

    def on_mqtt_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code.is_failure:
            log.warning("MQTT 접속 실패: %s", reason_code)
            return
        log.info("MQTT 연결됨 %s:%s", config.MQTT_HOST, config.MQTT_PORT)
        client.subscribe([
            (f"{BASE}/light/+/set", 1),
            (f"{BASE}/heat/+/+/set", 1),
            (f"{BASE}/elevator/call", 1),
            (f"{DISCOVERY}/status", 1),
        ])
        self.publish_discovery()
        self.republish()

    def on_mqtt_message(self, client, userdata, msg) -> None:
        payload = msg.payload.decode(errors="ignore").strip()
        if msg.topic == f"{DISCOVERY}/status":
            if payload == "online":  # HA 재시작
                self.publish_discovery()
                self.republish()
            return
        if msg.retain:
            return  # 남아 있던 오래된 명령은 실행하지 않는다
        self.loop.call_soon_threadsafe(self.cmds.put_nowait, (msg.topic, payload))

    # -- EW11 --

    def on_link_conn(self, state: str, msg: str) -> None:
        # EW11 과 끊기면 HA 엔티티가 모두 "사용 불가"가 된다
        self.pub(AVAIL, "online" if state == "connected" else "offline")

    def on_link_rx(self, chunk: bytes, res: FeedResult) -> None:
        for fr in res.frames:
            if fr.valid:
                self.on_frame(fr.data)

    # -- 상태 갱신 (버스 -> MQTT) --

    def on_frame(self, f: bytes) -> None:
        dev, cmd = f[3], f[4]
        if dev == DEV_LIGHT and cmd == 0x04:
            if f[1] == 0x0D:  # 상태 응답: [조명1][조명2][조명3]
                for i in range(3):
                    self.set_light(i + 1, f[8 + i])
            elif f[1] == 0x0B:  # 제어 ACK: 40 1N [명령값] [결과]
                n = f[6] - 0x10
                for i in ([1, 2, 3] if n == 0 else [n]):
                    self.set_light(i, f[8])
        elif dev == DEV_HEAT and cmd == 0x04:
            if f[1] == 0x22:  # 전체 상태: 방마다 [상태][현재][희망]
                for k in range(4):
                    self.set_room(k + 1, f[8 + 3 * k], f[9 + 3 * k], f[10 + 3 * k])
            elif f[1] == 0x0D:  # 방 하나 응답/ACK: [명령값][상태][현재][희망]
                self.set_room(f[6] - 0x10, f[8], f[9], f[10])
        elif is_elev_query(f):
            self.set_elevator(f[8], f[9])

        for pred, fut in list(self.waiters):
            if not fut.done() and pred(f):
                fut.set_result(f)

    def set_light(self, n: int, v: int) -> None:
        if n in LIGHTS and v in (0x01, 0x02):
            self.pub(f"{BASE}/light/{n}/state", "ON" if v == 0x01 else "OFF")

    def set_room(self, n: int, state: int, cur: int, target: int) -> None:
        if n not in ROOMS:
            return
        if state in (0x01, 0x04):
            self.pub(f"{BASE}/heat/{n}/mode", "heat" if state == 0x01 else "off")
        self.pub(f"{BASE}/heat/{n}/current", str(cur))
        self.pub(f"{BASE}/heat/{n}/target", str(target))

    def set_elevator(self, state: int, floor: int) -> None:
        self.pub(f"{BASE}/elevator/raw", json.dumps({"state": f"{state:02x}", "floor": f"{floor:02x}"}))
        if elev_active(state):
            if self.elev_timer:
                self.elev_timer.cancel()
                self.elev_timer = None
            self.elev_phase = "active"
            self.pub(f"{BASE}/elevator/status", "호출됨" if state >> 4 == 0 else "이동 중")
            self.pub(f"{BASE}/elevator/floor", floor_text(floor))
        elif self.elev_phase == "active":
            # 호출 중이다가 대기로 돌아옴 = 도착
            self.elev_phase = "arrived"
            log.info("엘베 도착 (%s층)", floor_text(floor))
            self.pub(f"{BASE}/elevator/status", "도착")
            self.pub(f"{BASE}/elevator/floor", floor_text(floor))
            self.elev_timer = self.loop.call_later(ELEV_ARRIVED_HOLD, self.elev_idle)
        elif self.elev_phase == "idle":
            self.elev_idle()

    def elev_idle(self) -> None:
        # 대기 중의 층 값은 실제 위치가 아니므로 내보내지 않는다
        self.elev_phase = "idle"
        self.elev_timer = None
        self.pub(f"{BASE}/elevator/status", "대기")
        self.pub(f"{BASE}/elevator/floor", "-")

    # -- 명령 (MQTT -> 버스) --

    def add_waiter(self, pred) -> asyncio.Future:
        fut = self.loop.create_future()
        self.waiters.append((pred, fut))
        return fut

    def drop_waiter(self, fut: asyncio.Future) -> None:
        self.waiters = [w for w in self.waiters if w[1] is not fut]

    async def wait_frame(self, pred, timeout: float) -> bytes:
        fut = self.add_waiter(pred)
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self.drop_waiter(fut)

    async def transact(self, pkt: bytes, sync, ack, offsets=(0.02,), tries=5, ack_timeout=2.5) -> bool:
        """sync 프레임이 지나간 직후에 pkt 를 보내고 ack 프레임을 기다린다. 없으면 재시도."""
        for attempt in range(1, tries + 1):
            if not self.link.connected:
                return False
            try:
                await self.wait_frame(sync, 5)
            except asyncio.TimeoutError:
                continue
            t0 = self.loop.time()
            fut = self.add_waiter(ack)
            try:
                for off in offsets:
                    delay = t0 + off - self.loop.time()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    await self.link.send(pkt)
                await asyncio.wait_for(fut, ack_timeout)
                log.info("TX %s -> ACK (시도 %d)", pkt.hex(" "), attempt)
                return True
            except asyncio.TimeoutError:
                log.info("TX %s -> ACK 없음 (시도 %d)", pkt.hex(" "), attempt)
            except OSError:  # ConnectionError 포함
                return False
            finally:
                self.drop_waiter(fut)
        return False

    async def handle(self, topic: str, payload: str) -> None:
        parts = topic.split("/")
        ok = None
        if parts[1] == "light" and len(parts) == 4 and payload in ("ON", "OFF"):
            n, on = int(parts[2]), payload == "ON"
            if n in LIGHTS:
                want = 0x01 if on else 0x02
                ok = await self.transact(
                    light_frame(n, on), is_light_status,
                    lambda f: f[3] == DEV_LIGHT and f[4] == 0x04 and f[1] == 0x0B
                    and f[6] == 0x10 + n and f[8] == want)
        elif parts[1] == "heat" and len(parts) == 5 and int(parts[2]) in ROOMS:
            n = int(parts[2])
            if parts[3] == "mode" and payload in ("off", "heat"):
                val = 0x01 if payload == "heat" else 0x04
                ok = await self.transact(
                    heat_power_frame(n, payload == "heat"), is_heat_status,
                    lambda f: f[3] == DEV_HEAT and f[4] == 0x04 and f[5] == 0x46
                    and f[6] == 0x10 + n and f[7] == val)
            elif parts[3] == "target":
                temp = round(float(payload))
                if not TEMP_MIN <= temp <= TEMP_MAX:
                    log.warning("희망온도 %s 는 허용 범위(%d~%d) 밖이라 무시", payload, TEMP_MIN, TEMP_MAX)
                    return
                # 꺼진 방에 희망온도를 보내면 그 방이 켜진다 (월패드 동작과 같음)
                ok = await self.transact(
                    heat_temp_frame(n, temp), is_heat_status,
                    lambda f: f[3] == DEV_HEAT and f[4] == 0x04 and f[5] == 0x45
                    and f[6] == 0x10 + n and f[7] == temp)
        elif topic == f"{BASE}/elevator/call":
            if self.elev_phase == "active":
                log.info("엘베가 이미 호출 중이라 다시 보내지 않음")
                return
            # 조회가 지나갈 때마다 0.1초 간격으로 3번. 접수되면 다음 조회의 상태값이 바뀐다
            ok = await self.transact(
                ELEV_CALL_DOWN, is_elev_query,
                lambda f: is_elev_query(f) and elev_active(f[8]),
                offsets=(0.02, 0.12, 0.22), tries=10, ack_timeout=3.0)
        if ok is None:
            log.warning("알 수 없는 명령 무시: %s %s", topic, payload)
        elif not ok:
            log.warning("명령 실패: %s %s", topic, payload)
            self.republish()  # HA 화면을 실제 상태로 되돌린다

    async def run(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.cmds = asyncio.Queue()
        self.mqtt.connect_async(config.MQTT_HOST, config.MQTT_PORT, keepalive=30)
        self.mqtt.loop_start()
        try:
            while True:
                topic, payload = await self.cmds.get()
                log.info("명령 수신: %s %s", topic, payload)
                try:
                    await self.handle(topic, payload)
                except Exception:
                    log.exception("명령 처리 중 오류: %s %s", topic, payload)
        finally:
            self.mqtt.publish(AVAIL, "offline", qos=1, retain=True)
            self.mqtt.disconnect()
            self.mqtt.loop_stop()
