"""현대통신 월패드 RS-485 프레임 (이 집 기준, README 9장).

프레임: F7 [길이] [주소] [기기코드] [명령] [하위코드] [대상] [데이터...] [XOR] EE
- 길이 = F7 부터 EE 까지 전체 바이트 수
- 체크섬 = F7 부터 체크섬 직전까지 XOR (2026-11-29 확정. 패킷 추적 화면용으로 SUM 일치 여부도 계속 센다)
- 명령: 01 = 월패드 조회, 02 = 제어, 04 = 기기 응답

EW11 은 자체 gap time 기준으로 바이트를 묶어 TCP 로 보내므로, 수신 묶음 경계와
프레임 경계는 무관하다. Framer.feed() 에 바이트를 계속 넣으면 완성된 프레임만 꺼내준다.
"""

from __future__ import annotations

from dataclasses import dataclass, field

STX = 0xF7
ETX = 0xEE

# 길이 바이트로 허용할 범위. 이 밖이면 F7 이 데이터 중간에 우연히 나온 것으로 보고 버린다.
MIN_LEN = 5
MAX_LEN = 64

DEV_HEAT, DEV_LIGHT, DEV_ELEV = 0x18, 0x19, 0x34
# 버스로 보낼 수 있는 기기코드. 이 밖(특히 가스 0x1B)으로는 절대 보내지 않는다
WRITABLE_DEVS = (DEV_HEAT, DEV_LIGHT, DEV_ELEV)

TEMP_MIN, TEMP_MAX = 16, 30  # 실제로 확인한 값은 22~25도. 이 범위 밖은 보내지 않는다


def xor(data: bytes) -> int:
    x = 0
    for b in data:
        x ^= b
    return x


# ---- 수신: 프레임 분리 ----

@dataclass
class Frame:
    data: bytes

    @property
    def length(self) -> int:
        return len(self.data)

    @property
    def addr(self) -> int | None:
        return self.data[2] if self.length > 2 else None

    @property
    def dev(self) -> int | None:
        """기기코드. 프레임의 4번째 바이트(index 3)."""
        return self.data[3] if self.length > 3 else None

    def checksum_kind(self) -> str:
        """체크섬이 어느 계산식과 맞는지. 'xor', 'sum', 'both', 'none'."""
        body = self.data[:-2]
        cs = self.data[-2]
        ok_xor = cs == xor(body)
        ok_add = cs == sum(body) & 0xFF
        if ok_xor and ok_add:
            return "both"
        if ok_xor:
            return "xor"
        if ok_add:
            return "sum"
        return "none"

    @property
    def valid(self) -> bool:
        """XOR 체크섬이 맞는 프레임인지. 브리지는 이것만 쓴다."""
        return self.checksum_kind() in ("xor", "both")


@dataclass
class FeedResult:
    frames: list[Frame] = field(default_factory=list)
    # 프레임으로 인정받지 못하고 버려진 바이트. 많으면 배선/baud/parity 문제를 의심한다.
    junk: bytes = b""


class Framer:
    def __init__(self) -> None:
        self._buf = bytearray()

    def reset(self) -> None:
        self._buf.clear()

    def feed(self, chunk: bytes) -> FeedResult:
        self._buf.extend(chunk)
        out = FeedResult()
        junk = bytearray()
        buf = self._buf

        while buf:
            if buf[0] != STX:
                idx = buf.find(bytes([STX]))
                if idx < 0:
                    junk.extend(buf)
                    buf.clear()
                    break
                junk.extend(buf[:idx])
                del buf[:idx]
                continue

            if len(buf) < 2:
                break  # 길이 바이트를 기다린다

            n = buf[1]
            if n < MIN_LEN or n > MAX_LEN:
                junk.append(buf[0])
                del buf[0]
                continue

            if len(buf) < n:
                break  # 나머지 바이트를 기다린다

            if buf[n - 1] != ETX:
                # 길이가 맞지 않는다 -> 이 F7 은 가짜 시작. 한 바이트 버리고 재동기화.
                junk.append(buf[0])
                del buf[0]
                continue

            out.frames.append(Frame(bytes(buf[:n])))
            del buf[:n]

        out.junk = bytes(junk)
        return out


# ---- 송신: 검증된 제어 프레임 ----

def build(*body: int) -> bytes:
    """F7 부터 체크섬 직전까지 받아 체크섬과 EE 를 붙인다."""
    raw = bytes(body)
    out = raw + bytes([xor(raw), ETX])
    # assert 는 python -O 로 실행하면 꺼지므로 if/raise 로 검사한다
    if len(out) < 4 or out[0] != STX or out[1] != len(out):
        raise ValueError(f"프레임 형식 오류: {out.hex(' ')}")
    if out[3] not in WRITABLE_DEVS:  # 다른 기기(특히 가스)로는 절대 보내지 않는다
        raise ValueError(f"송신 금지 기기코드 {out[3]:02X}: {out.hex(' ')}")
    return out


def light_frame(n: int, on: bool) -> bytes:
    if not 1 <= n <= 3:
        raise ValueError(f"조명 번호 범위 밖: {n}")
    return build(0xF7, 0x0B, 0x01, DEV_LIGHT, 0x02, 0x40, 0x10 + n, 0x01 if on else 0x02, 0x00)


def heat_power_frame(n: int, on: bool) -> bytes:
    if not 1 <= n <= 4:
        raise ValueError(f"난방 방 번호 범위 밖: {n}")
    return build(0xF7, 0x0B, 0x01, DEV_HEAT, 0x02, 0x46, 0x10 + n, 0x01 if on else 0x04, 0x00)


def heat_temp_frame(n: int, temp: int) -> bytes:
    if not 1 <= n <= 4:
        raise ValueError(f"난방 방 번호 범위 밖: {n}")
    if not TEMP_MIN <= temp <= TEMP_MAX:
        raise ValueError(f"희망온도 범위({TEMP_MIN}~{TEMP_MAX}) 밖: {temp}")
    return build(0xF7, 0x0B, 0x01, DEV_HEAT, 0x02, 0x45, 0x10 + n, temp, 0x00)


# 복도 패드가 "하행 버튼 눌림" 이라고 대답하는 형식 (README 9장 엘베 프로토콜)
ELEV_CALL_DOWN = build(0xF7, 0x0B, 0x01, DEV_ELEV, 0x04, 0x41, 0x10, 0x00, 0x06)


# ---- 해석 ----

def is_light_status(f: bytes) -> bool:
    return f[3] == DEV_LIGHT and f[4] == 0x04 and f[1] == 0x0D


def is_heat_status(f: bytes) -> bool:
    return f[3] == DEV_HEAT and f[4] == 0x04 and f[1] == 0x22 and f[5] == 0x45


def is_elev_query(f: bytes) -> bool:
    """월패드 -> 복도 패드 조회: F7 0D 01 34 01 41 10 00 [상태] [층] [호기] [XOR] EE"""
    return f[3] == DEV_ELEV and f[4] == 0x01 and f[1] == 0x0D


def floor_text(b: int) -> str:
    """층 바이트는 BCD. 0x23 = 23층, 0xB2 = 지하2층."""
    if b >> 4 == 0xB:
        return f"B{b & 0x0F}"
    return str((b >> 4) * 10 + (b & 0x0F))


def elev_active(state: int) -> bool:
    """호출 중인지. 아래 자리 5/6/7 = 호출 방향, 위 자리 A/B = 운행 중."""
    return (state & 0x0F) in (5, 6, 7) or (state >> 4) in (0xA, 0xB)


def decode_elevator(f: bytes) -> dict | None:
    """엘베 조회 프레임을 패킷 추적 화면용으로 푼다. 대기 중의 층 값은 실제 위치가 아니라 '-' 로 둔다."""
    if len(f) != 13 or not is_elev_query(f):
        return None
    state, floor, car = f[8], f[9], f[10]
    if elev_active(state):
        move = "호출됨" if state >> 4 == 0 else "운행 중"
        floor_txt = f"{floor_text(floor)}층"
    else:
        move = "대기" if state == 0x01 else f"상태 {state:02X}"
        floor_txt = "-"
    return {
        "move": move,
        "floor_raw": f"{floor:02X}",
        "floor": floor_txt,
        "car": car,
        "state_raw": f"{state:02X}",
    }
