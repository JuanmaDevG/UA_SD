"""Water Management Central

CENTRAL governs the whole watering network:
    - login_server: socket server for the station monitors (WM_WS_M). A monitor
      authenticates (WS_LOGIN / WS_REGISTER) and then keeps the connection
      open, reporting the health of its engine every second (WS_HEALTH)
    - run_kafka: the system logic. Validates watering requests of operators
      (WM_FO) and of CENTRAL itself, talks with the station engines (WM_WS_E)
      and keeps every station state up to date
    - watchdog: the only writer of the SQLite database
    - ui_server: the web monitoring panel (HTTP, http://<host>:<http_port>)

Station state = derive_state(monitor online, engine healthy, blocked, watering)
"""

from __future__ import annotations

import os
import random
import sqlite3
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from queue import Queue  # , Empty
from typing import ClassVar, Self, cast, override

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "WM_Common"))
from wm_helpers import *
from wm_instructions import *

USAGE_MSG = """
Usage:
    WM_Central <ws_port> <kafka_host>:<kafka_port> [<http_port>]
    WM_Central here
Arguments:
    <ws_port>       - Port of the socket server for the station monitors (WM_WS_M)
    <kafka_host>    - Kafka server host name
    <kafka_port>    - Kafka server port
    <http_port>     - Port of the web panel (default: $PORT or 8080)
    here            - $ WM_Central 5000 localhost:8000
"""


UI_PORT = 8080
UI_SRC = Path(__file__).resolve().parent / "web"


class Entity:
    MIN_X: float = 0.05
    MAX_X: float = 0.95
    MIN_Y: float = 0.05
    MAX_Y: float = 0.95

    table_name: str = "entities"
    base_attrs: ClassVar[set[str]] = {"guid", "x", "y", "name"}

    def __init__(self, guid: int, x: float, y: float, name: str):
        self.guid: int = guid  # GLOBALLY UNIQUE IDENTIFIER
        self.x: float = x
        self.y: float = y
        self.name: str = name

    @staticmethod
    def randomloc() -> tuple[float, float]:
        return (
            random.uniform(Entity.MIN_X, Entity.MAX_X),
            random.uniform(Entity.MIN_Y, Entity.MAX_Y),
        )

    @classmethod
    def delete_query(cls, guid: int) -> str:
        return f"DELETE FROM {cls.table_name} WHERE guid = {guid};"

    @classmethod
    def update_query(cls, tb_name: str, guid: int, **d: float | str) -> str:
        base: dict[str, float | str] = {}
        attrs: dict[str, float | str] = {}
        for k, v in d:
            if k in cls.base_attrs:
                base[k] = v
            else:
                attrs[k] = v

        return (  # update cls.table_name + tb_name
            f"UPDATE {cls.table_name} SET " + ",".join([f"{k} = {v}" for k, v in base])
        )


# TODO: make a __str__ of every class
class FieldOperator(Entity):
    type ExpectedRowType = tuple[int, float, float, str, int | None, int | None]
    table_name: str = "field_operators"

    def __init__(
        self,
        guid: int,
        x: float,
        y: float,
        name: str,
        op_id: int | None,
        current_ws: int | None,
    ):
        super().__init__(guid, x, y, name)
        self.op_id: int | None = op_id
        self.current_ws: int | None = current_ws

    @classmethod
    def table_query(cls, condition: str = "") -> str:
        return (
            f"SELECT (guid, x, y, name, op_id, current_ws) FROM {cls.table_name}, {super().table_name}"
            + (f"WHERE {condition}" if condition else "")
            + ";"
        )

    @classmethod
    def guid_query(cls, guid: int) -> str:
        return cls.table_query(f"guid = {guid}")

    @classmethod
    def row_factory(cls, _cursor: sqlite3.Cursor, row: tuple[object, ...]) -> Self:
        return cls(*cast(FieldOperator.ExpectedRowType, row))


class WateringStation(Entity):
    type ExpectedRowType = tuple[int, float, float, str, float, int]
    table_name: str = "watering_stations"

    # State information
    disconnected: int = 0
    available: int = 1
    watering: int = 2
    leak: int = 3
    out_of_service: int = 4

    def __init__(
        self,
        guid: int,
        x: float,
        y: float,
        name: str,
        accum: float = 0.0,
        state: int = 0,
    ):
        super().__init__(guid, x, y, name)
        self.ws_id: int | None = None
        self.lpm: float = 0.0  # liters per minute
        self.accum: float = accum  # accumulated liters
        self.state: int = state

    @classmethod
    def table_query(cls, condition: str = "") -> str:
        return (
            f"SELECT (guid, x, y, name, accum, state) FROM {cls.table_name}, {super().table_name}"
            + (f"WHERE {condition}" if condition else "")
            + ";"
        )

    @classmethod
    def guid_query(cls, guid: int) -> str:
        return cls.table_query(f"guid = {guid}")

    @classmethod
    def row_factory(cls, _cursor: sqlite3.Cursor, row: tuple[object, ...]) -> Self:
        return cls(*cast(WateringStation.ExpectedRowType, row))


class DB:
    type ValidEntity = FieldOperator | WateringStation

    SCHEMA: str = f"""
    CREATE TABLE IF NOT EXISTS {Entity.table_name} (
        guid INTEGER PRIMARY KEY,
        x REAL NOT NULL CHECK (x BETWEEN {Entity.MIN_X} AND {Entity.MAX_X}),
        y REAL NOT NULL CHECK (y BETWEEN {Entity.MIN_Y} AND {Entity.MAX_Y}),
        name TEXT UNIQUE NOT NULL
    );

    CREATE TABLE IF NOT EXISTS {FieldOperator.table_name} (
        guid INTEGER UNIQUE,
        op_id INTEGER REFERENCES(entities),
        current_ws INTEGER DEFAULT NULL REFERENCES {WateringStation.table_name}(guid),
        PRIMARY KEY (guid, op_id)
    );

    CREATE TABLE IF NOT EXISTS {WateringStation.table_name} (
        guid INTEGER UNIQUE,
        ws_id INTEGER REFERENCES({Entity.table_name}),
        accum REAL NOT NULL DEFAULT 0,
        state INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (guid, ws_id)
    );
    """

    TABLE_NAMES: ClassVar[dict[type, str]] = {
        FieldOperator: "field_operators",
        WateringStation: "watering_stations",
    }
    LOCATIONS: ClassVar[list[str]] = ["DOCKER_VOLUME", "LOG_DIR"]
    OPERATORS: ClassVar[list[str]] = ["Jeffrey", "Donald", "Charlie", "Kanye"]

    def __init__(self):
        db_loc: Path = Path(__file__).parent.parent / ".log"
        for var in DB.LOCATIONS:
            loc = os.environ.get(var)
            if loc is not None:
                db_loc = Path(loc).resolve()
                break
        db_loc.mkdir(0o700, parents=True, exist_ok=True)
        db_loc /= "wm.db"
        self.conn: sqlite3.Connection = sqlite3.Connection(db_loc)
        _ = self.conn.execute("PRAGMA foreign_keys = ON;")
        _ = self.conn.executescript(DB.SCHEMA)

        for op_id, name in enumerate(DB.OPERATORS, start=1):
            guid = self.conn.execute(
                "INSERT OR IGNORE INTO entities (x, y, name) values (?,?,?)",
                (*Entity.randomloc(), name),
            ).lastrowid
            if guid is None:
                continue  # Entity did exist
            _ = self.conn.execute(
                "INSERT OR IGNORE INTO field_operators (id, op_id) values (?,?)",
                (guid, op_id),
            )
        self.conn.commit()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object):
        self.conn.commit()
        self.conn.close()

    def __del__(self):
        self.conn.commit()
        self.conn.close()

    def table[EnType: ValidEntity](self, entype: type[EnType]) -> dict[int, EnType]:
        self.conn.row_factory = (
            entype.row_factory
        )  # TODO: cada entidad va a tener un row_factory, punto
        cursor = self.conn.execute(entype.table_query())
        return {en.guid: en for en in cursor}

    def entity[EnType: ValidEntity](
        self, guid: int, entype: type[EnType]
    ) -> EnType | None:
        self.conn.row_factory = entype.row_factory
        cursor = self.conn.execute(entype.guid_query(guid))
        return cursor.fetchone()

    def update(self, entity: ValidEntity):
        pass

    def create[EnType: ValidEntity](self, entype: type[EnType], name: str) -> EnType:
        cursor = self.conn.execute(
            f"INSERT OR IGNORE INTO {Entity.table_name} (x, y, name) values (?,?,?,?);",
            Entity.spawn_tuple(name),
        )
        if cursor.lastrowid is None:
            return False
        en_id: int = cursor.lastrowid
        tname = DB.TABLE_NAMES[entype]
        # Insert specific entity with given general entity id
        _ = self.conn.execute(
            f"INSERT OR IGNORE INTO {tname} (id) values (?)", (en_id,)
        )


# Seconds that CENTRAL waits for a station to answer a WATERING_ASSIGN
PENDING_LIFETIME = 5.0
# Watering requests older than this are dropped: the operator stopped waiting
REQUEST_TTL = 15.0

# Operators are pinged every HEARTBEAT_PERIOD seconds and dropped when nothing
# is heard from them in HEARTBEAT_TIMEOUT
HEARTBEAT_PERIOD = 5.0
HEARTBEAT_TIMEOUT = 15.0

# Monitors send WS_HEALTH every second: silent for HEALTH_TIMEOUT means gone
HEALTH_TIMEOUT = 3.0
# Time a monitor has to authenticate after connecting
LOGIN_TIMEOUT = 3.0


# TODO: make a fully functional logger with state using logging
# TODO: remove and make logger with the logging lib


# --- startup -----------------------------------------------------------------------
def get_netparams(args: tuple[str, ...]) -> tuple[int, str, int]:
    if len(args) == 0:
        print(USAGE_MSG)
        sys.exit(1)
    login_port: int
    kafka: str
    http_port: int = UI_PORT
    if os.environ.get("PORT", "").isnumeric():
        http_port = int(os.environ["PORT"])  # Railway's public port
    if len(args) == 1 and args[0] == "here":
        login_port = 5000
        kafka = "localhost:8000"
    elif (
        len(args) >= 2
        and len(args) <= 3
        and args[0].isnumeric()
        and (l := args[1].find(":")) not in (-1, 0, len(args[1]) - 1)
        and args[1][l + 1 :].isnumeric()
        and (len(args) == 2 or args[2].isnumeric())
    ):
        login_port = int(args[0])
        kafka = args[1]
        if len(args) == 3:
            http_port = int(args[2])
    else:
        print(USAGE_MSG)
        sys.exit(1)

    return login_port, kafka, http_port


# --- station monitors (sockets) ------------------------------------------------
# TODO: fn ws_login
# TODO: fn ws_register
# TODO: fn login_server (login_port, DB, shutdown: threading.Event) accesses DB, maybe asyncio
#   srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
#   srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
#   srv.bind(("0.0.0.0", login_port))
#   srv.listen(16)
#   srv.settimeout(0.3)
# TODO: fn watchdog (q: Queue, shudtown: threading.Event)
#   db = DB()
#   _ = db.conn.execute("PRAGMA journal_mode=EXCLUSIVE")
#   _ = db.conn.execute("PRAGMA synchronous=NORMAL")
#   _ = db.conn.execute("PRAGMA busy_timeout=5000")
#   _ = db.conn.execute("BEGIN")
# TODO: callbacks for the panel to be automatically updated
# TODO: fn ui_server (events: Queue, shutdown: threading.Event)
#   Uses BaseHTTPRequestHandler
#   Opens the browser with a loading screen and the application
#   everything must be ready to go
# TODO: fn run_kafka (kafka: str, watchdog_queue, ui_in: Queue, ui_out: Queue, shutdown: threading.Event)
#   Must use http, urllib and http.server
#
# WARNING: the web updates must follow a clear interface as independent from the project as possible
# WARNING: classes must manage their topics and return KafkaPackages ready to be sent


# TODO: this template code is an asynchronous masterpiece, use for everything in this architecture
class Expectation:
    def __init__(self, opcode: int, author: int):
        self.opcode: int = opcode
        self.author: int = author

    @staticmethod
    def from_bytes(raw: bytes) -> Expectation:
        if len(raw) < 2:
            return Expectation(NACK, 0)
        return Expectation(raw[0], raw[1])

    @override
    def __eq__(self, value: object) -> bool:
        if isinstance(value, Expectation):
            return self.opcode == value.opcode and self.author == value.author
        if isinstance(value, bytes):
            if len(value) < 2:
                return False
            return self.opcode == value[0] and self.author == value[1]
        return False

    @override
    def __hash__(self) -> int:
        return hash(bytes([self.opcode, self.author]))


class Action:
    type KafkaPackage = tuple[str, bytes, bytes]
    type Callback = Callable[[Action, bytes], KafkaPackage]
    type Timeout = Callable[[Action, bytes], KafkaPackage | None]

    def __init__(
        self,
        topic: str,
        opcode: int,
        params: bytes,
        maker: Action.Callback,
        timeout_call: Action.Timeout,
    ):
        self.topic: str = topic
        self.opcode: int = opcode
        self.params: bytes = params
        self.maker: Action.Callback = maker
        self.timeout_call: Action.Timeout | None = timeout_call

    def do(self, caller: bytes) -> KafkaPackage:
        return self.maker(self, caller)

    def timeout(self, raw_invoker: bytes) -> KafkaPackage | None:
        if self.timeout_call is None:
            return None
        return self.timeout_call(self, raw_invoker)


class ActionChain:
    def __init__(self, producer: Producer, *actions: Action, timeout: float = -1):
        self.timestamp: float = time.monotonic()
        self.actions: tuple[Action, ...] = actions
        self.producer: Producer = producer
        self.timeout: float
        if timeout <= 0:
            self.timeout = float("inf")
        else:
            self.timeout = timeout

    def valid(self) -> bool:
        return time.monotonic() - self.timestamp < self.timeout

    def execute(self, raw_invoker: bytes) -> None:
        """Run the actions, or their timeout calls if the chain expired"""
        expired = not self.valid()
        for a in self.actions:
            v = a.timeout(raw_invoker) if expired else a.do(raw_invoker)
            if v is not None:
                self.producer.produce(*v)
        _ = self.producer.poll(0)


pending: dict[Expectation, ActionChain] = {}

#   producer = Producer({"bootstrap.servers": kafka, "client.id": "wm-central"})
#   consumer = Consumer(
#       {
#           "bootstrap.servers": kafka,
#           "group.id": "wm-central",
#           "auto.offset.reset": "earliest",
#           "allow.auto.create.topics": True,
#       }
#   )


def main(*args: str):
    login_port, kafka, http_port = get_netparams(args)

    db: DB = DB()
    del db

    shutdown_event = threading.Event()
    watchdog_queue: Queue[bytes] = Queue()
    events: Queue[bytes] = Queue()

    def putname():
        pass

    threading.Thread(
        target=putname,
        name="wm-login",
        args=(),
        daemon=True,
    ).start()

    db_thread = threading.Thread(
        target=putname,
        name="wm-dbwatchdog",
        args=(),
        daemon=True,
    )
    db_thread.start()

    threading.Thread(
        target=putname,
        name="wm-ui",
        args=(),
        daemon=True,
    ).start()

    try:
        putname()  # run_kafka
    finally:
        # Whatever stopped CENTRAL, the database gets the last changes
        shutdown_event.set()
        watchdog_queue.put(bytes([EXIT]))
        db_thread.join(timeout=5)


if __name__ == "__main__":
    main(*sys.argv[1:])
