import os
from pathlib import Path
from queue import Empty, Queue
import shutil
import socket
import sqlite3
import threading
import time
from types import SimpleNamespace
from typing import override
import unittest
from unittest import mock
import uuid
from typing import Final

from confluent_kafka import (
    Consumer,
    KafkaException,
    OFFSET_BEGINNING,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
import psutil

import WM_Central as wm_central
from WM_Central import ETX, FLUSH_DB, NACK, STX, WATERING
from WM_Central import get_netparams
from WM_Central import FIELD_OPERATORS, getdb
from WM_Central import load_entities
from WM_Central import (
    AVAILABLE,
    DISCONNECTED,
    LEAK,
    OUT_OF_SERVICE,
    SERVER_ACK_WS_LOGIN,
    SERVER_ACK_WS_REGISTER,
    WS_LOGIN,
    WS_REGISTER,
    login_server,
)
from WM_Central import EXIT, OP_I_AM, PUBLISH_STATE, WS_I_AM, watchdog
from WM_Central import (
    ANS_WATERING,
    NON_EXISTENT_STATION,
    NO_STATION,
    OPERATOR_IS_BUSY,
    OP_GOODBYE,
    REQ_WATERING,
    STATION_UNAVAILABLE,
    WATERING_ASSIGN,
    WATERING_OK,
    WS_GOODBYE,
    WS_WATERINFO,
    run_kafka,
)
from tests import DOCKER_VOLUME, ENV_LOG_DIR, LOG_DIR

DB_PATH = LOG_DIR / "wm.db"
DB_BACKUP = LOG_DIR / "wm.db.testbackup"


def setUpModule() -> None:
    """Keep the development database (.log/wm.db) safe from the tests"""
    if DB_PATH.exists() and not DB_BACKUP.exists():
        _ = DB_PATH.rename(DB_BACKUP)
    DB_PATH.unlink(missing_ok=True)


def tearDownModule() -> None:
    DB_PATH.unlink(missing_ok=True)
    if DB_BACKUP.exists():
        _ = DB_BACKUP.rename(DB_PATH)


class TestParams(unittest.TestCase):
    def test_01_noparams(self):
        self.assertRaises(SystemExit, get_netparams, ())

    def test_02_wrongparams(self):
        self.assertRaises(SystemExit, get_netparams, ("not_here",))
        self.assertRaises(SystemExit, get_netparams, ("not_a_port", "localhost:8000"))
        self.assertRaises(SystemExit, get_netparams, ("5000", "not_a_broker"))
        self.assertRaises(SystemExit, get_netparams, ("5000", "broker.domain:"))
        self.assertRaises(SystemExit, get_netparams, ("5000", ":8000"))
        self.assertRaises(SystemExit, get_netparams, ("5000", ":"))
        self.assertRaises(
            SystemExit, get_netparams, ("5000", "broker.domain:not_a_port")
        )

    def test_03_lessparams(self):
        self.assertRaises(SystemExit, get_netparams, ("5000"))
        self.assertRaises(SystemExit, get_netparams, ("localhost:8000"))

    def test_04_toomanyparams(self):
        self.assertRaises(
            SystemExit, get_netparams, ("5000", "localhost:8000", "unrelated")
        )

    def test_05_correctparams(self):
        self.assertEqual(
            get_netparams(("2000", "localhost:3000")), (2000, "localhost:3000")
        )
        self.assertEqual(get_netparams(("here",)), (5000, "localhost:8000"))


class TestDBIntegrity(unittest.TestCase):
    @override
    def __init__(self, methodName: str = "runTest") -> None:
        self.db: sqlite3.Connection
        super().__init__(methodName)

    def test_01_no_env(self):
        self.db = getdb()
        self.assertTrue(LOG_DIR.exists())
        self.check_data(self.db)
        self.db.close()

    def test_02_env_vars(self):
        with mock.patch.dict(os.environ, {"DOCKER_VOLUME": str(DOCKER_VOLUME)}):
            self.db = getdb()
        self.assertTrue(DOCKER_VOLUME.exists())
        self.check_data(self.db)
        self.db.close()

        with mock.patch.dict(os.environ, {"LOG_DIR": str(ENV_LOG_DIR)}):
            self.db = getdb()
        self.assertTrue(ENV_LOG_DIR.exists())
        self.check_data(self.db)
        self.db.close()

    @override
    @classmethod
    def setUpClass(cls) -> None:
        DB_PATH.unlink(missing_ok=True)
        shutil.rmtree(DOCKER_VOLUME, ignore_errors=True)
        shutil.rmtree(ENV_LOG_DIR, ignore_errors=True)

    @override
    def tearDown(self):
        if hasattr(self, "db"):
            self.db.close()

    def check_data(self, db: sqlite3.Connection):
        db.row_factory = sqlite3.Row
        rows: list[sqlite3.Row] = db.execute(
            "SELECT id, name FROM operators ORDER BY id"
        ).fetchall()
        self.assertEqual(len(rows), 4)
        for i, fo in enumerate(FIELD_OPERATORS):
            self.assertEqual(rows[i]["id"], i + 1)
            self.assertEqual(rows[i]["name"], fo)
        self.assertIsNone(db.execute("SELECT id FROM stations LIMIT 1").fetchone())

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        DB_PATH.unlink(missing_ok=True)
        shutil.rmtree(DOCKER_VOLUME, ignore_errors=True)
        shutil.rmtree(ENV_LOG_DIR, ignore_errors=True)


class TestEntities(unittest.TestCase):
    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.db: sqlite3.Connection

    def test_01_load_entities(self):
        stations, operators = load_entities(self.db)
        self.assertEqual(len(stations), 0)
        sample_op: SimpleNamespace = next(iter(operators.values()))
        self.assertTrue(hasattr(sample_op, "id"))
        self.assertTrue(hasattr(sample_op, "x"))
        self.assertTrue(hasattr(sample_op, "y"))
        self.assertTrue(hasattr(sample_op, "name"))
        for i, fo in enumerate(operators.values()):
            self.assertEqual(fo.id, i + 1)
            self.assertEqual(fo.name, FIELD_OPERATORS[i])

    def test_02_load_with_station(self):
        _ = self.db.executescript(
            "INSERT INTO stations (id, x, y, name) VALUES (1, 2, 3, 'shawty')"
        )
        stations, _ = load_entities(self.db)
        sample_ws: SimpleNamespace = next(iter(stations.values()))
        self.assertTrue(hasattr(sample_ws, "id"))
        self.assertTrue(hasattr(sample_ws, "x"))
        self.assertTrue(hasattr(sample_ws, "y"))
        self.assertTrue(hasattr(sample_ws, "name"))
        self.assertTrue(hasattr(sample_ws, "state"))
        self.assertEqual(sample_ws.id, 1)
        self.assertEqual(sample_ws.x, 2)
        self.assertEqual(sample_ws.y, 3)
        self.assertEqual(sample_ws.name, "shawty")
        self.assertEqual(sample_ws.state, 0)

    @override
    def setUp(self) -> None:
        DB_PATH.unlink(missing_ok=True)
        self.db = getdb()

    @override
    def tearDown(self) -> None:
        self.db.close()

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        DB_PATH.unlink(missing_ok=True)


class TestLoginServer(unittest.TestCase):
    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.shutdown: threading.Event
        self.stations: dict[int, SimpleNamespace]
        self.q: Queue[bytes]
        self.server: threading.Thread
        self.client: socket.socket

    @override
    @classmethod
    def setUpClass(cls) -> None:
        cls.login_port: int = 5000
        cls.lock: threading.Lock = threading.Lock()

    @override
    def setUp(self):
        self.shutdown = threading.Event()
        self.stations = {
            1: SimpleNamespace(
                id=1, x=127, y=127, name="City Center", state=DISCONNECTED
            ),
            2: SimpleNamespace(id=2, x=76, y=25, name="Sample Park", state=AVAILABLE),
        }
        self.q = Queue()
        self.server = threading.Thread(
            target=login_server,
            name="login-server",
            args=(self.login_port, self.stations, self.lock, self.q, self.shutdown),
        )
        self.server.start()

    def wait_for_server(self):
        deadline = time.monotonic() + 5
        while not self.server_is_alive():
            if time.monotonic() > deadline:
                self.fail(f"login server not listening on port {self.login_port}")
            time.sleep(0.01)

    def client_interaction(self, msg: bytes) -> bytes:
        self.client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.client.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.wait_for_server()
        self.client.connect(("0.0.0.0", self.login_port))
        self.client.settimeout(2)
        self.client.sendall(msg)
        response = self.client.recv(512)
        if self.client.recv(512):  # Conn not closed
            self.fail()
        self.client.close()
        return response

    def server_is_alive(self) -> bool:
        for conn in psutil.net_connections(kind="inet"):
            if (
                conn.laddr
                and conn.laddr.port == self.login_port
                and conn.status == psutil.CONN_LISTEN
            ):
                return True
        return False

    @override
    def tearDown(self):
        self.shutdown.set()
        if hasattr(self, "client") and self.client and self.client.fileno() != -1:
            self.client.close()
        try:
            self.server.join(timeout=3)
            self.assertFalse(self.server.is_alive())
        except TimeoutError:
            self.fail()

    def test_01_start_and_shutdown(self):
        pass

    def test_02_register(self):
        response = self.client_interaction(
            bytes([WS_REGISTER, 3, 50, 50, STX, *list(b"Six Seven"), ETX, AVAILABLE])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 3]))
        with self.lock:
            self.assertTrue(3 in self.stations)

    def test_03_register_wsexist_update(self):
        response = self.client_interaction(
            bytes([WS_REGISTER, 2, 100, 100, STX, *b"New name", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 2]))
        with self.lock:
            self.assertTrue(2 in self.stations)
            self.assertEqual(
                self.stations[2],
                SimpleNamespace(
                    id=2,
                    x=100,
                    y=100,
                    name="New name",
                    state=LEAK,
                ),
            )

    def test_04_login(self):
        response = self.client_interaction(bytes([WS_LOGIN, 2]))
        self.assertEqual(
            response,
            bytes(
                [SERVER_ACK_WS_LOGIN, 2, 76, 25, STX, *b"Sample Park", ETX, AVAILABLE]
            ),
        )

    def test_05_login_wsnoexist(self):
        response = self.client_interaction(bytes([WS_LOGIN, 3]))
        self.assertEqual(response, bytes([NACK]))

    def test_06_nonexistent_instruction(self):
        response = self.client_interaction(bytes([NACK, 0x01, 0x02]))
        self.assertEqual(response, bytes([NACK]))

    def test_07_malformed_instruction(self):
        response = self.client_interaction(bytes([WS_LOGIN, 1, *b"bad"]))
        self.assertEqual(response, bytes([NACK]))
        response = self.client_interaction(
            bytes([WS_REGISTER, 1, *b"longer string is worse"])
        )
        self.assertEqual(response, bytes([NACK]))

    def test_08_multiple_ops(self):
        response = self.client_interaction(bytes([WS_LOGIN, 1]))
        self.assertEqual(
            response,
            bytes(
                [
                    SERVER_ACK_WS_LOGIN,
                    1,
                    127,
                    127,
                    STX,
                    *b"City Center",
                    ETX,
                    DISCONNECTED,
                ]
            ),
        )
        response = self.client_interaction(
            bytes([WS_REGISTER, 2, 76, 25, STX, *b"Sample Park", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 2]))
        with self.lock:
            self.assertEqual(
                self.stations[2],
                SimpleNamespace(id=2, x=76, y=25, name="Sample Park", state=LEAK),
            )
        response = self.client_interaction(
            bytes([WS_REGISTER, 3, 123, 40, STX, *b"Las mil viviendas", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 3]))
        with self.lock:
            self.assertEqual(
                self.stations[3],
                SimpleNamespace(
                    id=3, x=123, y=40, name="Las mil viviendas", state=LEAK
                ),
            )
        response = self.client_interaction(
            bytes([WS_REGISTER, 4, 45, 12, STX, *b"Centro", ETX, OUT_OF_SERVICE])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 4]))
        with self.lock:
            self.assertEqual(
                self.stations[4],
                SimpleNamespace(id=4, x=45, y=12, name="Centro", state=OUT_OF_SERVICE),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 5, 78, 23, STX, *b"La Estacion", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 5]))
        with self.lock:
            self.assertEqual(
                self.stations[5],
                SimpleNamespace(id=5, x=78, y=23, name="La Estacion", state=LEAK),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 6, 200, 55, STX, *b"El Parque", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 6]))
        with self.lock:
            self.assertEqual(
                self.stations[6],
                SimpleNamespace(id=6, x=200, y=55, name="El Parque", state=LEAK),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 7, 33, 90, STX, *b"San Jose", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 7]))
        with self.lock:
            self.assertEqual(
                self.stations[7],
                SimpleNamespace(id=7, x=33, y=90, name="San Jose", state=LEAK),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 8, 150, 67, STX, *b"Las Flores", ETX, DISCONNECTED])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 8]))
        with self.lock:
            self.assertEqual(
                self.stations[8],
                SimpleNamespace(
                    id=8, x=150, y=67, name="Las Flores", state=DISCONNECTED
                ),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 9, 89, 34, STX, *b"El Mirador", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 9]))
        with self.lock:
            self.assertEqual(
                self.stations[9],
                SimpleNamespace(id=9, x=89, y=34, name="El Mirador", state=LEAK),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 10, 12, 78, STX, *b"La Colina", ETX, AVAILABLE])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 10]))
        with self.lock:
            self.assertEqual(
                self.stations[10],
                SimpleNamespace(id=10, x=12, y=78, name="La Colina", state=AVAILABLE),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 11, 175, 44, STX, *b"Villa Nueva", ETX, LEAK])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 11]))
        with self.lock:
            self.assertEqual(
                self.stations[11],
                SimpleNamespace(id=11, x=175, y=44, name="Villa Nueva", state=LEAK),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 12, 66, 111, STX, *b"Puerto Sol", ETX, AVAILABLE])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 12]))
        with self.lock:
            self.assertEqual(
                self.stations[12],
                SimpleNamespace(id=12, x=66, y=111, name="Puerto Sol", state=AVAILABLE),
            )

        response = self.client_interaction(
            bytes([WS_REGISTER, 13, 99, 5, STX, *b"Monte Alto", ETX, WATERING])
        )
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 13]))
        with self.lock:
            self.assertEqual(
                self.stations[13],
                SimpleNamespace(id=13, x=99, y=5, name="Monte Alto", state=WATERING),
            )


class TestWatchdog(unittest.TestCase):
    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.q: Queue[bytes]
        self.shutdown: threading.Event
        self.thread: threading.Thread
        self.db: sqlite3.Connection

    @override
    @classmethod
    def setUpClass(cls) -> None:
        cls.db_path: Path = DB_PATH

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        DB_PATH.unlink(missing_ok=True)

    @override
    def setUp(self) -> None:
        if self.db_path.exists():
            os.remove(str(self.db_path))
        _ = os.environ.pop("DOCKER_VOLUME", None)
        _ = os.environ.pop("LOG_DIR", None)
        self.q = Queue()
        self.shutdown = threading.Event()
        self.thread = threading.Thread(
            target=watchdog,
            name="test-watchdog",
            args=(self.q, self.shutdown),
            daemon=True,
        )
        self.thread.start()

    @override
    def tearDown(self) -> None:
        self.shutdown.set()
        self.q.put(bytes([EXIT]))
        try:
            self.thread.join(timeout=3)
        except TimeoutError:
            print("Thread is still alive")
        if hasattr(self, "db") and self.db:
            try:
                self.db.close()
            except sqlite3.ProgrammingError:
                print("The database was not even open")

    def flush(self) -> None:
        self.q.put(bytes([FLUSH_DB]))
        time.sleep(0.3)

    def query(
        self, sql: str, params: tuple[int | str, ...] = ()
    ) -> list[tuple[int | str, ...]]:
        self.db = sqlite3.connect(self.db_path)
        try:
            return self.db.execute(sql, params).fetchall()
        finally:
            self.db.close()

    def station(self, i: int) -> tuple[int | str, ...] | None:
        r = self.query("SELECT id, x, y, name, state FROM stations WHERE id = ?", (i,))
        return r[0] if r else None

    def operator(self, i: int) -> tuple[int | str, ...] | None:
        r = self.query(
            "SELECT id, x, y, name, cur_station FROM operators WHERE id = ?", (i,)
        )
        return r[0] if r else None

    @staticmethod
    def ws(opcode: int, id: int, x: int, y: int, name: str, state: int) -> bytes:
        return bytes([opcode, id, x, y, STX]) + name.encode() + bytes([ETX, state])

    @staticmethod
    def op(id: int, x: int, y: int, name: str, cur_station: int) -> bytes:
        return (
            bytes([OP_I_AM, id, x, y, STX]) + name.encode() + bytes([ETX, cur_station])
        )

    def test_01_exit_instruction_stops_thread(self):
        self.q.put(bytes([EXIT]))
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())

    def test_02_shutdown_event_stops_thread(self):
        self.shutdown.set()
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())

    def test_03_unknown_instruction_does_not_crash(self):
        self.q.put(bytes([0xFF, 0x01, 0x02]))
        time.sleep(0.3)
        self.assertTrue(self.thread.is_alive())
        self.q.put(bytes([EXIT]))
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())

    def test_04_periodic_commit(self):
        time.sleep(1)
        self.assertTrue(self.thread.is_alive())
        self.q.put(bytes([EXIT]))
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())

    def test_05_register_inserts_station(self):
        self.q.put(self.ws(WS_REGISTER, 7, 10, 20, "Norte", AVAILABLE))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.station(7), (7, 10, 20, "Norte", AVAILABLE))

    def test_06_register_updates_station(self):
        self.q.put(self.ws(WS_REGISTER, 7, 10, 20, "Norte", AVAILABLE))
        self.q.put(self.ws(WS_REGISTER, 7, 11, 21, "Norte 2", LEAK))
        self.flush()
        self.assertEqual(self.station(7), (7, 11, 21, "Norte 2", LEAK))
        self.assertEqual(len(self.query("SELECT * FROM stations")), 1)

    def test_07_ws_i_am_inserts_and_updates(self):
        self.q.put(self.ws(WS_I_AM, 3, 1, 2, "Sur", WATERING))
        self.q.put(self.ws(WS_I_AM, 3, 1, 2, "Sur", OUT_OF_SERVICE))
        self.flush()
        self.assertEqual(self.station(3), (3, 1, 2, "Sur", OUT_OF_SERVICE))

    def test_08_login_unknown_station_does_not_crash(self):
        self.q.put(bytes([WS_LOGIN, 99]))
        time.sleep(0.3)
        self.assertTrue(self.thread.is_alive())
        self.assertIsNone(self.station(99))

    def test_09_login_known_station_keeps_data(self):
        self.q.put(self.ws(WS_REGISTER, 4, 5, 6, "Este", AVAILABLE))
        self.q.put(bytes([WS_LOGIN, 4]))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.station(4), (4, 5, 6, "Este", AVAILABLE))

    def test_10_publish_state_updates_station(self):
        self.q.put(self.ws(WS_REGISTER, 2, 0, 0, "Oeste", AVAILABLE))
        self.q.put(bytes([PUBLISH_STATE, 2, LEAK]))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.station(2), (2, 0, 0, "Oeste", LEAK))

    def test_11_publish_state_unknown_station_does_not_crash(self):
        self.q.put(bytes([PUBLISH_STATE, 50, LEAK]))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertIsNone(self.station(50))

    def test_12_operator_i_am_updates_existing(self):
        self.q.put(self.op(1, 30, 40, FIELD_OPERATORS[0], 9))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.operator(1), (1, 30, 40, FIELD_OPERATORS[0], 9))

    def test_13_operator_i_am_inserts_new(self):
        self.q.put(self.op(20, 1, 1, "Nuevo", 3))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.operator(20), (20, 1, 1, "Nuevo", 3))

    def test_14_malformed_instructions_do_not_crash(self):
        for ins in (
            bytes([WS_REGISTER, 1, 2]),  # too short
            bytes([WS_REGISTER, 1, 2, 3, 0x00, 65, ETX, AVAILABLE]),  # no STX
            bytes([WS_REGISTER, 1, 2, 3, STX, 65, 66, AVAILABLE]),  # no ETX
            bytes([WS_REGISTER, 1, 2, 3, STX, 65, ETX, 0xEE]),  # bad state
            bytes([WS_REGISTER, 1, 2, 3, STX, 0xFF, ETX, AVAILABLE]),  # bad utf-8
            bytes([WS_LOGIN]),
            bytes([PUBLISH_STATE, 1]),
            bytes([PUBLISH_STATE, 1, 0xEE]),
        ):
            self.q.put(ins)
        time.sleep(0.3)
        self.assertTrue(self.thread.is_alive())
        self.flush()
        self.assertEqual(self.query("SELECT * FROM stations"), [])

    def test_15_exit_commits_pending_changes(self):
        self.q.put(self.ws(WS_REGISTER, 8, 1, 1, "Final", AVAILABLE))
        self.q.put(bytes([EXIT]))
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())
        self.assertEqual(self.station(8), (8, 1, 1, "Final", AVAILABLE))


KAFKA_BROKER = os.environ.get("WM_KAFKA", "localhost:9092")
KAFKA_TIMEOUT = 20.0  # first message waits for the consumer group to join


class TestKafka(unittest.TestCase):
    """Runs the run_kafka thread against a real broker ($WM_KAFKA or localhost:9092)

    Every test gets its own topics, so leftovers from other runs (or a real
    CENTRAL sharing the broker) never reach the thread under test.

    ui_out is deliberately never checked: the UI protocol will change. Effects
    are observed through the in-memory entities, the watchdog queue and the
    control topics (what operators and stations receive).
    """

    TOPIC_ATTRS: tuple[str, ...] = (
        "T_WATERING_REQUESTS",
        "T_OP_CONTROL",
        "T_WS_CONTROL",
        "T_WS_CHANNEL",
        "T_OP_CHANNEL",
    )

    # Markers sent after instructions that should have no effect. Topics have one
    # partition, so once the marker's effect shows up, everything sent before it
    # on that topic was already processed (see assert_ignored).
    # operator 200 announces itself -> reaches the watchdog
    OP_MARKER: Final = bytes([OP_I_AM, 200, 0, 0, STX, *b"marker", ETX, NO_STATION])
    # unknown station 200 publishes a state -> reaches the watchdog only
    WS_MARKER: Final = bytes([PUBLISH_STATE, 200, AVAILABLE])
    # operator 1 asks for unknown station 200 -> NON_EXISTENT_STATION on op-control
    REQ_MARKER: Final = bytes([REQ_WATERING, 1, 200])

    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.topics: dict[str, str]
        self.stations: dict[int, SimpleNamespace]
        self.operators: dict[int, SimpleNamespace]
        self.lock: threading.Lock
        self.wq: Queue[bytes]
        self.ui_out: Queue[bytes]
        self.ui_in: Queue[bytes]
        self.shutdown: threading.Event
        self.thread: threading.Thread
        self.control: Consumer

    @override
    @classmethod
    def setUpClass(cls) -> None:
        cls.admin: AdminClient = AdminClient({"bootstrap.servers": KAFKA_BROKER})
        try:
            _ = cls.admin.list_topics(timeout=5)
        except KafkaException as err:
            raise unittest.SkipTest(f"no Kafka broker at {KAFKA_BROKER}: {err}")
        cls.producer: Producer = Producer({"bootstrap.servers": KAFKA_BROKER})

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        _ = cls.producer.flush(5)

    @override
    def setUp(self) -> None:
        suffix = f"-test-{uuid.uuid4().hex[:8]}"
        self.topics = {
            attr: getattr(wm_central, attr) + suffix for attr in self.TOPIC_ATTRS
        }
        futures = self.admin.create_topics(
            [
                NewTopic(t, num_partitions=1, replication_factor=1)
                for t in self.topics.values()
            ]
        )
        for f in futures.values():
            f.result(timeout=10)
        for attr, topic in self.topics.items():
            patcher = mock.patch.object(wm_central, attr, topic)
            _ = patcher.start()
            self.addCleanup(patcher.stop)

        # Reads what CENTRAL sends to operators and stations
        self.control = Consumer(
            {
                "bootstrap.servers": KAFKA_BROKER,
                "group.id": "wm-central-tests" + suffix,
                "enable.auto.commit": False,
            }
        )
        self.control.assign(
            [
                TopicPartition(self.topics["T_OP_CONTROL"], 0, OFFSET_BEGINNING),
                TopicPartition(self.topics["T_WS_CONTROL"], 0, OFFSET_BEGINNING),
            ]
        )

        self.stations = {
            1: SimpleNamespace(id=1, x=10, y=10, name="Norte", state=AVAILABLE),
            2: SimpleNamespace(id=2, x=20, y=20, name="Sur", state=LEAK),
            3: SimpleNamespace(id=3, x=30, y=30, name="Este", state=AVAILABLE),
        }
        self.operators = {
            1: SimpleNamespace(id=1, x=0, y=0, name="Jeffrey", cur_station=None),
            2: SimpleNamespace(id=2, x=5, y=5, name="Donald", cur_station=1),
            3: SimpleNamespace(id=3, x=9, y=9, name="Charlie", cur_station=NO_STATION),
        }
        self.lock = threading.Lock()
        self.wq = Queue()
        self.ui_out = Queue()  # required by run_kafka, never checked
        self.ui_in = Queue()
        self.shutdown = threading.Event()
        self.thread = threading.Thread(
            target=run_kafka,
            name="test-kafka",
            args=(
                KAFKA_BROKER,
                self.stations,
                self.operators,
                self.lock,
                self.wq,
                self.ui_out,
                self.ui_in,
                self.shutdown,
            ),
            daemon=True,
        )
        self.thread.start()

    @override
    def tearDown(self) -> None:
        self.shutdown.set()
        self.thread.join(timeout=10)
        self.control.close()
        futures = self.admin.delete_topics(list(self.topics.values()))
        for f in futures.values():
            try:
                f.result(timeout=10)
            except KafkaException:
                pass
        self.assertFalse(self.thread.is_alive(), "run_kafka did not stop")

    # --- helpers ---------------------------------------------------------------
    def send(self, attr: str, raw: bytes, key: bytes | None = None) -> None:
        self.producer.produce(self.topics[attr], raw, key)
        _ = self.producer.flush(5)

    def next_watchdog(self, timeout: float = KAFKA_TIMEOUT) -> bytes:
        try:
            return self.wq.get(timeout=timeout)
        except Empty:
            self.fail(f"nothing reached the watchdog queue in {timeout}s")

    def next_control(self, timeout: float = KAFKA_TIMEOUT) -> tuple[str, bytes, bytes]:
        """(topic, key, value) of the next message CENTRAL produced"""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = self.control.poll(0.2)
            if msg is None or msg.error():
                continue
            topic, key, value = (msg.topic(), msg.key(), msg.value())
            assert topic is not None
            assert key is not None
            assert value is not None
            return topic, key, value
        self.fail(f"CENTRAL produced nothing in {timeout}s")

    def assert_no_control(self, wait: float = 1.5) -> None:
        msg = self.control.poll(wait)
        self.assertIsNone(msg, f"unexpected message: {msg and msg.value()!r}")

    def assert_ignored(self, attr: str) -> None:
        """What was sent before through `attr` reached neither the db nor Kafka

        The marker's effect must be the first one observed: nothing earlier was
        queued for the watchdog or produced to the control topics.
        """
        if attr == "T_WATERING_REQUESTS":
            self.send(attr, self.REQ_MARKER)
            self.assertEqual(
                self.next_control(), self.op_control(1, 200, NON_EXISTENT_STATION)
            )
            self.assertTrue(self.wq.empty(), f"watchdog got {list(self.wq.queue)!r}")
        else:
            marker = self.OP_MARKER if attr == "T_OP_CHANNEL" else self.WS_MARKER
            self.send(attr, marker)
            self.assertEqual(self.next_watchdog(), marker)
            _ = self.operators.pop(200, None)  # forget the marker operator
        self.assertTrue(self.thread.is_alive())

    @staticmethod
    def entity(opcode: int, id: int, x: int, y: int, name: str, last: int) -> bytes:
        return bytes([opcode, id, x, y, STX]) + name.encode() + bytes([ETX, last])

    def op_control(
        self, op_id: int, ws_id: int, reason: int
    ) -> tuple[str, bytes, bytes]:
        return (
            self.topics["T_OP_CONTROL"],
            bytes([op_id]),
            bytes([ANS_WATERING, op_id, ws_id, reason]),
        )

    def assign_watering(self, op_id: int, ws_id: int) -> None:
        """Ask for watering and check CENTRAL forwards it to the station"""
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, op_id, ws_id]))
        self.assertEqual(
            self.next_control(),
            (
                self.topics["T_WS_CONTROL"],
                bytes([op_id]),
                bytes([WATERING_ASSIGN, ws_id, op_id]),
            ),
        )

    # --- operators channel -----------------------------------------------------
    def test_01_tolerate_new_operator(self):
        raw = self.entity(OP_I_AM, 9, 3, 4, "Nuevo", NO_STATION)
        self.send("T_OP_CHANNEL", raw)
        self.assertEqual(self.next_watchdog(), raw)
        self.assertEqual(
            self.operators[9],
            SimpleNamespace(id=9, x=3, y=4, name="Nuevo", cur_station=NO_STATION),
        )

    def test_02_tolerate_operator_update(self):
        raw = self.entity(OP_I_AM, 1, 50, 60, "Jeffrey Jr", 3)
        self.send("T_OP_CHANNEL", raw)
        self.assertEqual(self.next_watchdog(), raw)
        self.assertEqual(
            self.operators[1],
            SimpleNamespace(id=1, x=50, y=60, name="Jeffrey Jr", cur_station=3),
        )
        self.assertEqual(len(self.operators), 3)

    def test_03_malformed_operator_instructions_ignored(self):
        before = {k: SimpleNamespace(**vars(v)) for k, v in self.operators.items()}
        for raw in (
            bytes([OP_I_AM, 1, 2, 3]),  # too short
            bytes([OP_I_AM, 1, 2, 3, 0x00, 65, ETX, 0]),  # no STX
            bytes([OP_I_AM, 1, 2, 3, STX, 65, 66, 0]),  # no ETX
            bytes([OP_GOODBYE, 1, 2]),  # wrong length
            bytes([0xFE, 1]),  # unknown opcode
        ):
            self.send("T_OP_CHANNEL", raw)
        self.assert_ignored("T_OP_CHANNEL")
        self.assertEqual(self.operators, before)

    def test_04_operator_goodbye_tolerated(self):
        before = {k: SimpleNamespace(**vars(v)) for k, v in self.operators.items()}
        self.send("T_OP_CHANNEL", bytes([OP_GOODBYE, 1]))
        self.assert_ignored("T_OP_CHANNEL")
        self.assertEqual(self.operators, before)

    # --- stations channel ------------------------------------------------------
    def test_05_station_i_am_inserts_and_updates(self):
        new = self.entity(WS_I_AM, 5, 1, 2, "Oeste", WATERING)
        self.send("T_WS_CHANNEL", new)
        self.assertEqual(self.next_watchdog(), new)
        upd = self.entity(WS_I_AM, 1, 11, 12, "Norte 2", OUT_OF_SERVICE)
        self.send("T_WS_CHANNEL", upd)
        self.assertEqual(self.next_watchdog(), upd)
        with self.lock:
            self.assertEqual(
                self.stations[5],
                SimpleNamespace(id=5, x=1, y=2, name="Oeste", state=WATERING),
            )
            self.assertEqual(
                self.stations[1],
                SimpleNamespace(id=1, x=11, y=12, name="Norte 2", state=OUT_OF_SERVICE),
            )

    def test_06_publish_state(self):
        raw = bytes([PUBLISH_STATE, 2, AVAILABLE])
        self.send("T_WS_CHANNEL", raw)
        self.assertEqual(self.next_watchdog(), raw)
        with self.lock:
            self.assertEqual(self.stations[2].state, AVAILABLE)

    def test_07_station_goodbye(self):
        self.send("T_WS_CHANNEL", bytes([WS_GOODBYE, 1]))
        disconnected = bytes([PUBLISH_STATE, 1, DISCONNECTED])
        self.assertEqual(self.next_watchdog(), disconnected)
        with self.lock:
            self.assertEqual(self.stations[1].state, DISCONNECTED)

    def test_08_unknown_station_goodbye_ignored(self):
        self.send("T_WS_CHANNEL", bytes([WS_GOODBYE, 99]))
        self.assert_ignored("T_WS_CHANNEL")
        with self.lock:
            self.assertNotIn(99, self.stations)

    def test_09_waterinfo_tolerated(self):
        with self.lock:
            before = {k: SimpleNamespace(**vars(v)) for k, v in self.stations.items()}
        self.send("T_WS_CHANNEL", bytes([WS_WATERINFO, 1, 12, 34]))
        self.assert_ignored("T_WS_CHANNEL")
        with self.lock:
            self.assertEqual(self.stations, before)

    def test_10_malformed_station_instructions_ignored(self):
        with self.lock:
            before = {k: SimpleNamespace(**vars(v)) for k, v in self.stations.items()}
        for raw in (
            bytes([PUBLISH_STATE, 1]),  # too short
            bytes([PUBLISH_STATE, 1, 0xEE]),  # unknown state
            bytes([WS_I_AM, 1, 2, 3]),  # too short
            bytes([WS_I_AM, 1, 2, 3, STX, 65, 66, AVAILABLE]),  # no ETX
            bytes([WS_I_AM, 1, 2, 3, STX, 65, ETX, 0xEE]),  # unknown state
            bytes([WS_GOODBYE, 1, 2]),  # wrong length
            bytes([WS_WATERINFO, 1, 2]),  # wrong length
            bytes([0xFE, 1]),  # unknown opcode
        ):
            self.send("T_WS_CHANNEL", raw)
        self.assert_ignored("T_WS_CHANNEL")
        with self.lock:
            self.assertEqual(self.stations, before)

    # --- watering requests -----------------------------------------------------
    def test_11_request_nonexistent_station(self):
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 1, 99]))
        self.assertEqual(
            self.next_control(), self.op_control(1, 99, NON_EXISTENT_STATION)
        )

    def test_12_request_nonexistent_operator(self):
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 50, 1]))
        # Left for the UI to resolve: nothing is sent to the operator
        self.assert_ignored("T_WATERING_REQUESTS")

    def test_13_request_operator_busy(self):
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 2, 3]))
        self.assertEqual(self.next_control(), self.op_control(2, 3, OPERATOR_IS_BUSY))

    def test_14_request_station_unavailable(self):
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 1, 2]))
        self.assertEqual(
            self.next_control(), self.op_control(1, 2, STATION_UNAVAILABLE)
        )
        self.assert_ignored("T_WATERING_REQUESTS")

    def test_15_malformed_request_ignored(self):
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 1]))
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 1, 3, 4]))
        self.assert_ignored("T_WATERING_REQUESTS")

    def test_16_watering_accepted_by_station(self):
        self.assign_watering(1, 3)
        state = bytes([PUBLISH_STATE, 3, WATERING])
        self.send("T_WS_CHANNEL", state)
        self.assertEqual(self.next_control(), self.op_control(1, 3, WATERING_OK))
        # The station's answer is still a regular state update
        self.assertEqual(self.next_watchdog(), state)
        with self.lock:
            self.assertEqual(self.stations[3].state, WATERING)

    def test_17_watering_rejected_by_station(self):
        self.assign_watering(1, 3)
        self.send("T_WS_CHANNEL", bytes([PUBLISH_STATE, 3, OUT_OF_SERVICE]))
        self.assertEqual(
            self.next_control(), self.op_control(1, 3, STATION_UNAVAILABLE)
        )
        self.assertEqual(
            self.next_watchdog(), bytes([PUBLISH_STATE, 3, OUT_OF_SERVICE])
        )
        with self.lock:
            self.assertEqual(self.stations[3].state, OUT_OF_SERVICE)

    def test_18_station_busy_while_pending(self):
        self.assign_watering(1, 3)
        # Operator 3 has cur_station == NO_STATION, so it is free
        self.send("T_WATERING_REQUESTS", bytes([REQ_WATERING, 3, 3]))
        self.assertEqual(
            self.next_control(), self.op_control(3, 3, STATION_UNAVAILABLE)
        )

    def test_19_watering_timeout(self):
        with mock.patch.object(wm_central, "PENDING_LIFETIME", 1.0):
            self.assign_watering(1, 3)
            # The station never answers
            self.assertEqual(
                self.next_control(timeout=5), self.op_control(1, 3, STATION_UNAVAILABLE)
            )
            # A late answer is only a state update, the operator was already told
            late = bytes([PUBLISH_STATE, 3, WATERING])
            self.send("T_WS_CHANNEL", late)
            self.assertEqual(self.next_watchdog(), late)
            self.assert_no_control()

    def test_20_announced_operator_without_station_is_free(self):
        raw = self.entity(OP_I_AM, 2, 5, 5, "Donald", NO_STATION)
        self.send("T_OP_CHANNEL", raw)
        self.assertEqual(self.next_watchdog(), raw)
        self.assign_watering(2, 3)

    # --- thread lifecycle ------------------------------------------------------
    def test_21_ui_commands_do_not_crash(self):
        self.ui_in.put(b"\x01")
        self.ui_in.put(b"\x01\x02")
        self.assert_ignored("T_OP_CHANNEL")  # the loop is running
        deadline = time.monotonic() + 2
        while not self.ui_in.empty() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(self.ui_in.empty())
        self.assertTrue(self.thread.is_alive())

    def test_22_shutdown_stops_thread_and_watchdog(self):
        self.shutdown.set()
        self.thread.join(timeout=10)
        self.assertFalse(self.thread.is_alive())
        self.assertEqual(self.next_watchdog(), bytes([EXIT]))
