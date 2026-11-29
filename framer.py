"""현대통신 RS-485 프레임 분리기.

프레임 구조(문서 기준): F7 [길이] [주소] [기기코드] ... [체크섬] EE
- 길이 바이트는 F7 부터 EE 까지 전체 바이트 수다.
- 체크섬 계산식은 아직 이 집에서 확인되지 않았다. 그래서 XOR 와 SUM 두 후보를
  모두 계산해서 어느 쪽이 맞는지 보고만 한다. 실제 캡처에서 한쪽이 일관되게
  맞으면 그게 이 집의 계산식이다.

EW11 은 자체 gap time 기준으로 바이트를 묶어 TCP 로 보내므로, 수신 묶음 경계와
프레임 경계는 무관하다. feed() 에 바이트를 계속 넣으면 완성된 프레임만 꺼내준다.
"""

from __future__ import annotations

from dataclasses import dataclass, field

STX = 0xF7
ETX = 0xEE

# 길이 바이트로 허용할 범위. 이 밖이면 F7 이 데이터 중간에 우연히 나온 것으로 보고 버린다.
MIN_LEN = 5
MAX_LEN = 64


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

    @property
    def checksum(self) -> int:
        return self.data[-2]

    def checksum_kind(self) -> str:
        """체크섬이 어느 후보식과 맞는지. 'xor', 'sum', 'both', 'none'."""
        body = self.data[:-2]
        xor = 0
        for b in body:
            xor ^= b
        add = sum(body) & 0xFF
        cs = self.checksum
        ok_xor = cs == xor
        ok_add = cs == add
        if ok_xor and ok_add:
            return "both"
        if ok_xor:
            return "xor"
        if ok_add:
            return "sum"
        return "none"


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


def decode_elevator(frame: Frame) -> dict | None:
    """엘리베이터 조회 프레임 해석(추정).

    문서의 형식: F7 0D 01 34 01 41 10 00 [이동상태] [현재층] [호기] [체크섬] EE
    yogyui 단지 기준이므로 이 집에서는 실제 캡처로 다시 확인해야 한다.
    """
    d = frame.data
    if frame.dev != 0x34 or frame.length != 13:
        return None
    state, floor, car = d[8], d[9], d[10]
    hi = state >> 4
    move = {0xA: "상행", 0xB: "하행", 0x0: "정지"}.get(hi, f"미확인(0x{hi:X})")
    if floor >> 4 == 0xB:
        floor_txt = f"B{floor & 0x0F}"
    else:
        floor_txt = f"{floor}층"
    return {
        "move": move,
        "floor_raw": f"{floor:02X}",
        "floor": floor_txt,
        "car": car,
        "state_raw": f"{state:02X}",
    }
