"""Water Management shared protocol

Shared stuff here
"""

from __future__ import annotations

import time

# --- logs ----------------------------------------------------------------------
OK = "\033[1;32m"
WARNING = "\033[1;33m"
ERROR = "\033[1;31m"
INFO = "\033[1;36m"
RESET = "\033[1;0m"


def stamp() -> str:
    return time.strftime("%H:%M:%S")


# TODO: make a fully featured logger (import logging) and get rid of reimplementations
# Function make_logger returns a tell function with it's internal state

# TODO: maybe make instruction classes or something that distributes the namespace the right way

# TODO: substitute compress/decompress instructions with ininite timeout Expectation -> ActionChain

# --- watering station states ---------------------------------------------------
# TODO: this should remain inside the WateringStation class
# State names and all the information related to states
DISCONNECTED = 0  # the monitor is not connected to CENTRAL (GRAY)
AVAILABLE = 1  # waiting for a watering request (GREEN)
WATERING = 2  # the valve is open (BLINKING GREEN)
LEAK = 3  # the monitor reported a fault, no watering allowed (RED)
OUT_OF_SERVICE = 4  # blocked by CENTRAL (ORANGE)

WS_STATES: tuple[int, ...] = (DISCONNECTED, AVAILABLE, WATERING, LEAK, OUT_OF_SERVICE)
WS_STATE_NAMES: list[str] = [
    "DISCONNECTED",
    "AVAILABLE",
    "WATERING",
    "LEAK",
    "OUT_OF_SERVICE",
]
WS_STATE_LABELS: list[str] = [
    "Desconectada",
    "Disponible",
    "Regando",
    "Fuga",
    "Fuera de Servicio",
]

# --- opcodes -------------------------------------------------------------------
# General
EXIT = 0x00
STX = 0x01
ETX = 0x02
NACK = 0x03
ACK = 0x04

# WS_M <-> CENTRAL (socket): authentication, then one WS_HEALTH per second
WS_REGISTER = 0x05  # [id, x, y, STX, name, ETX, state]
WS_LOGIN = 0x06  # [id]
SERVER_ACK_WS_LOGIN = 0x07  # [id, x, y, STX, name, ETX, state]
SERVER_ACK_WS_REGISTER = 0x08  # [id]
WS_HEALTH = 0x1D  # [ws_id, ACK | NACK] NACK: the engine is KO or silent

# CENTRAL -> FO (T_OP_CONTROL)
OP_PING = 0x09  # [op_id] heartbeat, answered with PING_OP
OP_LS = 0x0A  # [] roll call: every operator answers with OP_I_AM
OP_LOGOUT_PLEASE = 0x0B  # [op_id] the operator was rejected
ANS_WATERING = 0x0C  # [op_id, ws_id, reason] final answer to REQ_WATERING
OP_NOTICE = 0x20  # [op_id, ws_id, step] progress of a watering request
WATERING_PROGRESS = 0x21  # [op_id, ws_id, flow u16, accum u32]
WATERING_SUMMARY = 0x22  # [op_id, ws_id, end_reason, accum u32, seconds u16]
WS_INFO = 0x23  # [op_id, ws_id, x, y, STX, name, ETX, state] op_id 0: everyone

# FO -> CENTRAL
PING_OP = 0x0D  # [op_id] answer to OP_PING (T_OP_CHANNEL)
REQ_WATERING = 0x0E  # [op_id, ws_id, seconds u16] (T_WATERING_REQUESTS)
CUR_STATION = 0x0F  # [op_id] (T_OP_CHANNEL), answered with [op_id, ws_id]
OP_I_AM = 0x10  # [op_id, x, y, STX, name, ETX, cur_station] (T_OP_CHANNEL)
OP_GOODBYE = 0x11  # [op_id] (T_OP_CHANNEL)
LIST_STATIONS = 0x24  # [op_id] answered with one WS_INFO per station

# CENTRAL -> WS_E (T_WS_CONTROL)
WS_STOP = 0x12  # [ws_id] close the valve
WS_LS = 0x13  # [] roll call: every engine answers with PUBLISH_STATE
WS_BLOCK = 0x14  # [ws_id] out of service (stops any watering)
WATERING_ASSIGN = 0x15  # [ws_id, origin, seconds u16] open the valve
ASK_BUSY = 0x16  # [ws_id] the engine must republish its state
WS_ACTIVATE = 0x1C  # [ws_id] back to service

# WS_E -> CENTRAL (T_WS_CHANNEL)
PUBLISH_STATE = 0x17  # [ws_id, state]
WS_GOODBYE = 0x19  # [ws_id]
WS_WATERINFO = 0x1A  # [ws_id, flow u16, accum u32] every second while watering
WATERING_END = 0x1F  # [ws_id, origin, end_reason, accum u32, seconds u16]

# WS_M <-> WS_E (socket)
WS_I_AM = 0x18  # [ws_id, x, y, STX, name, ETX, state] the monitor assigns the id
HEALTH_CHECK = 0x1E  # [] answered with ACK (fine) or NACK (KO)

# Miscellaneous
FLUSH_DB = 0x1B  # [] the CENTRAL watchdog commits right away

# Who opened the valve (origin field). Operator ids are 1..254
ORIGIN_CENTRAL = 0
ORIGIN_LOCAL = 255  # from the station's own menu
MIN_OP_ID, MAX_OP_ID = 1, 254
MIN_WS_ID, MAX_WS_ID = 1, 255

# cur_station of an operator that is not at any station
NO_STATION = 0
# WS_INFO addressed to every operator
EVERYONE = 0

# ANS_WATERING reasons
WATERING_OK = 0x00
NON_EXISTENT_STATION = 0x01
NON_EXISTENT_OPERATOR = 0x02
OPERATOR_IS_BUSY = 0x03
STATION_UNAVAILABLE = 0x04  # the station refused or did not answer in time
STATION_DISCONNECTED = 0x05
STATION_LEAK = 0x06
STATION_OUT_OF_SERVICE = 0x07
STATION_BUSY = 0x08  # already watering or attending another request
REASON_LABELS: dict[int, str] = {
    WATERING_OK: "riego autorizado",
    NON_EXISTENT_STATION: "la estación no existe",
    NON_EXISTENT_OPERATOR: "el operario no está dado de alta",
    OPERATOR_IS_BUSY: "el operario ya está atendiendo un riego",
    STATION_UNAVAILABLE: "la estación no ha aceptado el riego",
    STATION_DISCONNECTED: "la estación está desconectada",
    STATION_LEAK: "la estación tiene una fuga",
    STATION_OUT_OF_SERVICE: "la estación está fuera de servicio",
    STATION_BUSY: "la estación está ocupada",
}

# OP_NOTICE steps
STEP_RECEIVED = 0x01
STEP_CHECKING = 0x02
STEP_ASKING_STATION = 0x03
STEP_LABELS: dict[int, str] = {
    STEP_RECEIVED: "CENTRAL ha recibido la solicitud",
    STEP_CHECKING: "CENTRAL comprueba el estado de la estación",
    STEP_ASKING_STATION: "estación disponible, CENTRAL solicita su autorización",
}

# WATERING_END / WATERING_SUMMARY end reasons
END_TIME = 0x00  # the time limit was reached
END_MANUAL = 0x01  # stopped from the station menu
END_LEAK = 0x02  # a fault was detected
END_BLOCKED = 0x03  # CENTRAL blocked the station
END_STOPPED = 0x04  # CENTRAL closed the valve
END_DISCONNECTED = 0x05  # the station lost its connection
END_LABELS: dict[int, str] = {
    END_TIME: "tiempo límite alcanzado",
    END_MANUAL: "finalizado desde la estación",
    END_LEAK: "avería (fuga) detectada",
    END_BLOCKED: "estación bloqueada por CENTRAL",
    END_STOPPED: "detenido por CENTRAL",
    END_DISCONNECTED: "la estación se ha desconectado",
}

DEFAULT_WATERING_SECONDS = 10

# Expected format of every instruction, shown in format errors
INSTRUCTION_FORMATS: dict[int, str] = {
    EXIT: "EXIT []",
    STX: "STX []",
    ETX: "ETX []",
    NACK: "NACK []",
    ACK: "ACK []",
    WS_REGISTER: "WS_REGISTER [id, x, y, STX, name, ETX, state]",
}


# --- instructions --------------------------------------------------------------
class InsFmtError(Exception):
    def __init__(
        self, i: bytes, msg: str | Exception = "", expected_bytes: int | None = None
    ) -> None:
        self.instruction: bytes = i
        self.msg: str = str(msg)
        self.expected_bytes: int | None = expected_bytes
        xb_msg: str = "tiene un formato de instrucción erróneo"
        extra_info: str = ""
        if expected_bytes:
            xb_msg = f"esperaba {expected_bytes} bytes y tiene {len(i)} bytes"
        if self.msg:
            extra_info = ", " + self.msg
        opcode = i[0] if i else None
        self.format: str | None = (
            INSTRUCTION_FORMATS.get(opcode) if opcode is not None else None
        )
        fmt_info = f" (formato: {self.format})" if self.format else " desconocido"
        super().__init__(f"(opcode: {opcode}) {xb_msg}{extra_info}{fmt_info}")
