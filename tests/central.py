import os
import shutil
import socket
import sqlite3
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from queue import Empty, Queue
from types import SimpleNamespace
from typing import override
from unittest import mock

import psutil

import WM_Central as wm_central
from tests import DOCKER_VOLUME, ENV_LOG_DIR, LOG_DIR
from WM_Central import (
    ACK,
    ANS_WATERING,
    ASK_BUSY,
    AVAILABLE,
    CUR_STATION,
    DISCONNECTED,
    ETX,
    EXIT,
    FIELD_OPERATORS,
    FLUSH_DB,
    INSTRUCTION_FORMATS,
    LEAK,
    NACK,
    NO_STATION,
    NON_EXISTENT_STATION,
    OP_GOODBYE,
    OP_I_AM,
    OP_LOGOUT_PLEASE,
    OP_LS,
    OP_PING,
    OPERATOR_IS_BUSY,
    OUT_OF_SERVICE,
    PING_OP,
    PUBLISH_STATE,
    REQ_WATERING,
    SERVER_ACK_WS_LOGIN,
    SERVER_ACK_WS_REGISTER,
    STATION_UNAVAILABLE,
    STX,
    T_OP_CHANNEL,
    T_OP_CONTROL,
    T_WATERING_REQUESTS,
    T_WS_CHANNEL,
    T_WS_CONTROL,
    WATERING,
    WATERING_ASSIGN,
    WATERING_OK,
    WS_GOODBYE,
    WS_I_AM,
    WS_LOGIN,
    WS_LOGOUT_PLEASE,
    WS_LS,
    WS_PING,
    WS_REGISTER,
    WS_WATERINFO,
    InsFmtError,
    compress_namespace,
    decompress_instruction,
    get_netparams,
    getdb,
    load_entities,
    login_server,
    main,
    reset_entities,
    run_kafka,
    watchdog,
)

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

    def test_03_reset_entities(self):
        _ = self.db.executescript(
            f"""INSERT INTO stations VALUES (1, 2, 3, 'regando', {WATERING});
            INSERT INTO stations VALUES (2, 4, 5, 'fuga', {LEAK});
            UPDATE operators SET cur_station = 1 WHERE id = 1;"""
        )
        self.db.commit()
        reset_entities(self.db)
        stations, operators = load_entities(self.db)
        self.assertEqual([s.state for s in stations.values()], [DISCONNECTED] * 2)
        self.assertEqual([o.cur_station for o in operators.values()], [NO_STATION] * 4)
        # Positions and names are kept
        self.assertEqual(
            (stations[1].x, stations[1].y, stations[1].name), (2, 3, "regando")
        )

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
        msg = bytes([WS_REGISTER, 3, 50, 50, STX, *list(b"Six Seven"), ETX, AVAILABLE])
        response = self.client_interaction(msg)
        self.assertEqual(response, bytes([SERVER_ACK_WS_REGISTER, 3]))
        with self.lock:
            self.assertTrue(3 in self.stations)
        # Accepted instructions are saved by the watchdog
        self.assertEqual(self.q.get(timeout=1), msg)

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
        # Rejected instructions never reach the watchdog
        self.assertTrue(self.q.empty())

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

    def test_09_register_name_taken(self):
        # "Sample Park" belongs to station 2
        response = self.client_interaction(
            bytes([WS_REGISTER, 3, 1, 1, STX, *b"Sample Park", ETX, AVAILABLE])
        )
        self.assertEqual(response, bytes([NACK]))
        with self.lock:
            self.assertNotIn(3, self.stations)
        self.assertTrue(self.q.empty())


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

    def test_16_operator_goodbye_frees_operator(self):
        self.q.put(self.op(1, 30, 40, FIELD_OPERATORS[0], 9))
        self.q.put(bytes([OP_GOODBYE, 1]))
        self.q.put(bytes([OP_GOODBYE, 77]))  # unknown operator
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.operator(1), (1, 30, 40, FIELD_OPERATORS[0], NO_STATION))
        self.assertIsNone(self.operator(77))

    def test_17_duplicated_names_do_not_crash(self):
        self.q.put(self.ws(WS_REGISTER, 1, 0, 0, "Norte", AVAILABLE))
        self.q.put(self.ws(WS_REGISTER, 2, 0, 0, "Norte", AVAILABLE))
        self.q.put(self.op(9, 0, 0, FIELD_OPERATORS[0], NO_STATION))
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.station(1), (1, 0, 0, "Norte", AVAILABLE))
        self.assertIsNone(self.station(2))
        self.assertIsNone(self.operator(9))

    def test_18_watering_assign_moves_operator(self):
        self.q.put(self.op(1, 30, 40, FIELD_OPERATORS[0], NO_STATION))
        self.q.put(bytes([WATERING_ASSIGN, 5, 1]))
        self.q.put(bytes([WATERING_ASSIGN, 5, 77]))  # unknown operator
        self.flush()
        self.assertTrue(self.thread.is_alive())
        self.assertEqual(self.operator(1), (1, 30, 40, FIELD_OPERATORS[0], 5))
        self.q.put(bytes([WATERING_ASSIGN, NO_STATION, 1]))
        self.flush()
        self.assertEqual(self.operator(1), (1, 30, 40, FIELD_OPERATORS[0], NO_STATION))


class TestInstructions(unittest.TestCase):
    def test_01_decompress_entities(self):
        ws = decompress_instruction(
            bytes([WS_REGISTER, 1, 2, 3, STX, *b"Norte", ETX, LEAK])
        )
        self.assertEqual(ws, SimpleNamespace(id=1, x=2, y=3, name="Norte", state=LEAK))
        op = decompress_instruction(bytes([OP_I_AM, 4, 5, 6, STX, *b"Jeff", ETX, 9]))
        self.assertEqual(
            op, SimpleNamespace(id=4, x=5, y=6, name="Jeff", cur_station=9)
        )
        empty_name = decompress_instruction(
            bytes([WS_I_AM, 1, 2, 3, STX, ETX, AVAILABLE])
        )
        self.assertEqual(empty_name.name, "")

    def test_02_decompress_short_instructions(self):
        self.assertEqual(
            decompress_instruction(bytes([WS_LOGIN, 7])), SimpleNamespace(id=7)
        )
        self.assertEqual(
            decompress_instruction(bytes([OP_GOODBYE, 7])), SimpleNamespace(id=7)
        )
        self.assertEqual(
            decompress_instruction(bytes([REQ_WATERING, 1, 2])),
            SimpleNamespace(op_id=1, ws_id=2),
        )
        self.assertEqual(
            decompress_instruction(bytes([ANS_WATERING, ACK, 1, 2])),
            SimpleNamespace(ack=ACK, op_id=1, ws_id=2),
        )
        self.assertEqual(
            decompress_instruction(bytes([PUBLISH_STATE, 3, WATERING])),
            SimpleNamespace(id=3, state=WATERING),
        )
        self.assertEqual(
            decompress_instruction(bytes([WATERING_ASSIGN, 3, 1])),
            SimpleNamespace(ws_id=3, op_id=1),
        )
        # Single byte instructions without parameters
        self.assertEqual(
            decompress_instruction(bytes([FLUSH_DB])), SimpleNamespace(opcode=FLUSH_DB)
        )

    def test_03_decompress_errors(self):
        for raw in (
            b"",
            bytes([0xFE, 1]),  # unknown opcode with parameters
            bytes([WS_REGISTER, 1, 2, 3]),
            bytes([WS_REGISTER, 1, 2, 3, 0x00, 65, ETX, AVAILABLE]),
            bytes([WS_REGISTER, 1, 2, 3, STX, 65, 66, AVAILABLE]),
            bytes([WS_REGISTER, 1, 2, 3, STX, 0xFF, ETX, AVAILABLE]),
            bytes([WS_REGISTER, 1, 2, 3, STX, 65, ETX, 0xEE]),
            bytes([WS_LOGIN, 1, 2]),
            bytes([REQ_WATERING, 1]),
            bytes([ANS_WATERING, 1, 2]),
            bytes([PUBLISH_STATE, 1, 0xEE]),
            bytes([PUBLISH_STATE, 1]),
        ):
            with self.subTest(raw=raw):
                self.assertRaises(InsFmtError, decompress_instruction, raw)

    def test_04_compress_roundtrip(self):
        ws = SimpleNamespace(id=1, x=2, y=3, name="Norte", state=AVAILABLE)
        for opcode in (WS_REGISTER, SERVER_ACK_WS_LOGIN):
            raw = compress_namespace(opcode, ws)
            self.assertEqual(
                raw, bytes([opcode, 1, 2, 3, STX, *b"Norte", ETX, AVAILABLE])
            )
            self.assertEqual(decompress_instruction(raw), ws)
        for opcode in (WS_LOGIN, SERVER_ACK_WS_REGISTER):
            self.assertEqual(compress_namespace(opcode, ws), bytes([opcode, 1]))

    def test_05_compress_errors(self):
        self.assertRaises(
            InsFmtError, compress_namespace, PUBLISH_STATE, SimpleNamespace(id=1)
        )
        self.assertRaises(
            InsFmtError, compress_namespace, WS_REGISTER, SimpleNamespace(id=1)
        )
        self.assertRaises(
            InsFmtError,
            compress_namespace,
            WS_LOGIN,
            SimpleNamespace(id=300),  # does not fit in a byte
        )

    def test_06_format_error_message(self):
        err = InsFmtError(bytes([REQ_WATERING, 1]), "falta ws_id", expected_bytes=3)
        self.assertEqual(err.format, INSTRUCTION_FORMATS[REQ_WATERING])
        self.assertIn("esperaba 3 bytes y tiene 2 bytes", str(err))
        self.assertIn("falta ws_id", str(err))
        self.assertIn("REQ_WATERING [op_id, ws_id]", str(err))
        # Unknown opcodes and empty instructions have no format to show
        self.assertIsNone(InsFmtError(bytes([0xFE])).format)
        self.assertIn("opcode: None", str(InsFmtError(b"")))

    def test_07_every_opcode_has_a_format(self):
        opcodes = (
            EXIT, NACK, ACK, WS_REGISTER, WS_LOGIN, SERVER_ACK_WS_LOGIN,
            SERVER_ACK_WS_REGISTER, OP_PING, OP_LS, OP_LOGOUT_PLEASE, ANS_WATERING,
            PING_OP, REQ_WATERING, CUR_STATION, OP_I_AM, OP_GOODBYE, WS_PING, WS_LS,
            WS_LOGOUT_PLEASE, WATERING_ASSIGN, ASK_BUSY, PUBLISH_STATE, WS_I_AM,
            WS_GOODBYE, WS_WATERINFO, FLUSH_DB,
        )  # fmt: skip
        self.assertEqual(len(set(opcodes)), len(opcodes), "repeated opcodes")
        for opcode in opcodes:
            self.assertIn(opcode, INSTRUCTION_FORMATS)


class FakeMessage:
    def __init__(self, topic: str, value: bytes | None, error: str | None = None):
        self._topic: str = topic
        self._value: bytes | None = value
        self._error: str | None = error

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes | None:
        return self._value

    def error(self) -> str | None:
        return self._error


class FakeKafka:
    """In-memory stand-in for the confluent_kafka Consumer and Producer

    deliver() feeds messages to run_kafka's consumer in order. run_kafka only
    polls again after it has handled the previous message, so wait_handled()
    knows when every delivered message has been processed.
    """

    def __init__(self) -> None:
        self.cond: threading.Condition = threading.Condition()
        self.inbox: Queue[FakeMessage] = Queue()
        self.produced: list[tuple[str, bytes, bytes | None]] = []
        self.subscribed: list[str] = []
        self.delivered: int = 0
        self.handled: int = 0
        self.handling: bool = False
        self.consumer_closed: bool = False
        self.flushed: bool = False

    # Factories patched over WM_Central.Consumer / WM_Central.Producer
    def Consumer(self, _conf: dict[str, str]) -> "FakeKafka":
        return self

    def Producer(self, _conf: dict[str, str]) -> "FakeKafka":
        return self

    # --- consumer side ---
    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = list(topics)

    def poll(self, timeout: float = 0) -> FakeMessage | None | int:
        if timeout == 0:  # Producer.poll(0)
            return 0
        with self.cond:
            if self.handling:
                self.handled += 1
                self.handling = False
                self.cond.notify_all()
        try:
            msg = self.inbox.get(timeout=timeout)
        except Empty:
            return None
        self.handling = True
        return msg

    def close(self) -> None:
        self.consumer_closed = True

    # --- producer side ---
    def produce(self, topic: str, value: bytes, key: bytes | None = None) -> None:
        with self.cond:
            self.produced.append((topic, value, key))
            self.cond.notify_all()

    def flush(self, _timeout: float = 0) -> int:
        self.flushed = True
        return 0

    # --- test side ---
    def deliver(self, topic: str, value: bytes | None, error: str | None = None):
        with self.cond:
            self.delivered += 1
        self.inbox.put(FakeMessage(topic, value, error))

    def wait_handled(self, timeout: float = 5) -> bool:
        with self.cond:
            return self.cond.wait_for(lambda: self.handled == self.delivered, timeout)

    def take_produced(self) -> list[tuple[str, bytes, bytes | None]]:
        with self.cond:
            produced, self.produced = self.produced, []
        return produced


def with_constants(**values: float):
    """Override WM_Central timing constants for one TestKafka test"""

    def decorator(test: Callable[..., None]) -> Callable[..., None]:
        test.constants = values  # pyright: ignore[reportFunctionMemberAccess]
        return test

    return decorator


class TestKafka(unittest.TestCase):
    """Unit tests of the run_kafka thread with an in-memory Kafka (FakeKafka)

    ui_out and ui_input are passed because run_kafka needs them, but the UI
    protocol is not tested: it will change.
    """

    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.kafka: FakeKafka
        self.stations: dict[int, SimpleNamespace]
        self.operators: dict[int, SimpleNamespace]
        self.lock: threading.Lock
        self.wq: Queue[bytes]
        self.shutdown: threading.Event
        self.thread: threading.Thread
        self.startup: list[tuple[str, bytes, bytes | None]]
        self.ui_in: Queue[bytes]
        self.ui_out: Queue[bytes]

    @override
    def setUp(self) -> None:
        self.kafka = FakeKafka()
        constants = {
            # No heartbeat or timeouts unless a test asks for them
            "HEARTBEAT_PERIOD": 3600.0,
            "HEARTBEAT_TIMEOUT": 3600.0,
            "PENDING_LIFETIME": 3600.0,
            **getattr(getattr(self, self._testMethodName), "constants", {}),
        }
        patches = {"Consumer": self.kafka.Consumer, "Producer": self.kafka.Producer}
        for name, value in {**patches, **constants}.items():
            patcher = mock.patch.object(wm_central, name, value)
            _ = patcher.start()
            self.addCleanup(patcher.stop)

        self.stations = {
            1: SimpleNamespace(id=1, x=10, y=10, name="Norte", state=AVAILABLE),
            2: SimpleNamespace(id=2, x=20, y=20, name="Sur", state=LEAK),
            3: SimpleNamespace(id=3, x=30, y=30, name="Este", state=AVAILABLE),
            4: SimpleNamespace(id=4, x=40, y=40, name="Oeste", state=DISCONNECTED),
        }
        self.operators = {
            1: SimpleNamespace(id=1, x=0, y=0, name="Jeffrey", cur_station=None),
            2: SimpleNamespace(id=2, x=5, y=5, name="Donald", cur_station=1),
            3: SimpleNamespace(id=3, x=9, y=9, name="Charlie", cur_station=NO_STATION),
        }
        self.lock = threading.Lock()
        self.wq = Queue()
        self.shutdown = threading.Event()
        self.ui_in = Queue()
        self.ui_out = Queue()
        self.thread = threading.Thread(
            target=run_kafka,
            name="test-kafka",
            args=(
                "fake:9092",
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
        self.wait_until(lambda: len(self.kafka.produced) >= 2, "no roll call")
        self.startup = self.kafka.take_produced()

    @override
    def tearDown(self) -> None:
        self.shutdown.set()
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive(), "run_kafka did not stop")

    # --- helpers ---------------------------------------------------------------
    def wait_until(self, condition: Callable[[], bool], msg: str, timeout: float = 5):
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                self.fail(msg)
            time.sleep(0.01)

    def send(
        self, topic: str, *messages: bytes
    ) -> list[tuple[str, bytes, bytes | None]]:
        """Deliver the messages, wait for run_kafka to handle them and return
        what it produced meanwhile"""
        for raw in messages:
            self.kafka.deliver(topic, raw)
        self.assertTrue(self.kafka.wait_handled(), "run_kafka did not handle it")
        self.assertTrue(self.thread.is_alive())
        return self.kafka.take_produced()

    def watchdog(self) -> list[bytes]:
        """Everything queued for the watchdog so far"""
        items: list[bytes] = []
        while not self.wq.empty():
            items.append(self.wq.get_nowait())
        return items

    @staticmethod
    def entity(opcode: int, id: int, x: int, y: int, name: str, last: int) -> bytes:
        return bytes([opcode, id, x, y, STX]) + name.encode() + bytes([ETX, last])

    @staticmethod
    def answer(op_id: int, ws_id: int, reason: int) -> tuple[str, bytes, bytes]:
        return (
            T_OP_CONTROL,
            bytes([ANS_WATERING, op_id, ws_id, reason]),
            bytes([op_id]),
        )

    def snapshot(self) -> tuple[dict[int, SimpleNamespace], ...]:
        with self.lock:
            return tuple(
                {k: SimpleNamespace(**vars(v)) for k, v in d.items()}
                for d in (self.stations, self.operators)
            )

    def assign_watering(self, op_id: int, ws_id: int) -> None:
        self.assertEqual(
            self.send(T_WATERING_REQUESTS, bytes([REQ_WATERING, op_id, ws_id])),
            [(T_WS_CONTROL, bytes([WATERING_ASSIGN, ws_id, op_id]), bytes([op_id]))],
        )

    # --- startup ---------------------------------------------------------------
    def test_01_roll_call_on_startup(self):
        self.assertEqual(
            self.kafka.subscribed, [T_WATERING_REQUESTS, T_WS_CHANNEL, T_OP_CHANNEL]
        )
        self.assertEqual(
            self.startup,
            [
                (T_OP_CONTROL, bytes([OP_LS]), None),
                (T_WS_CONTROL, bytes([WS_LS]), None),
            ],
        )

    # --- operators channel -----------------------------------------------------
    def test_02_new_operator(self):
        raw = self.entity(OP_I_AM, 9, 3, 4, "Nuevo", NO_STATION)
        self.assertEqual(self.send(T_OP_CHANNEL, raw), [])
        self.assertEqual(self.watchdog(), [raw])
        self.assertEqual(
            self.operators[9],
            SimpleNamespace(id=9, x=3, y=4, name="Nuevo", cur_station=NO_STATION),
        )

    def test_03_operator_update(self):
        raw = self.entity(OP_I_AM, 1, 50, 60, "Jeffrey Jr", 3)
        self.assertEqual(self.send(T_OP_CHANNEL, raw), [])
        self.assertEqual(self.watchdog(), [raw])
        self.assertEqual(
            self.operators[1],
            SimpleNamespace(id=1, x=50, y=60, name="Jeffrey Jr", cur_station=3),
        )
        self.assertEqual(len(self.operators), 3)

    def test_04_operator_name_taken(self):
        before = self.snapshot()
        produced = self.send(T_OP_CHANNEL, self.entity(OP_I_AM, 9, 1, 1, "Jeffrey", 0))
        self.assertEqual(
            produced, [(T_OP_CONTROL, bytes([OP_LOGOUT_PLEASE, 9]), bytes([9]))]
        )
        self.assertEqual(self.watchdog(), [])
        self.assertEqual(self.snapshot(), before)

    def test_05_operator_goodbye_frees_operator(self):
        self.assertEqual(self.send(T_OP_CHANNEL, bytes([OP_GOODBYE, 2])), [])
        self.assertEqual(self.operators[2].cur_station, NO_STATION)
        self.assertEqual(self.watchdog(), [bytes([OP_GOODBYE, 2])])

    def test_06_cur_station(self):
        self.assertEqual(
            self.send(T_OP_CHANNEL, bytes([CUR_STATION, 2]), bytes([CUR_STATION, 1])),
            [
                (T_OP_CONTROL, bytes([CUR_STATION, 2, 1]), bytes([2])),
                (T_OP_CONTROL, bytes([CUR_STATION, 1, NO_STATION]), bytes([1])),
            ],
        )
        self.assertEqual(self.watchdog(), [])

    def test_07_invalid_operator_instructions_ignored(self):
        before = self.snapshot()
        produced = self.send(
            T_OP_CHANNEL,
            bytes([OP_I_AM, 1, 2, 3]),  # too short
            bytes([OP_I_AM, 1, 2, 3, 0x00, 65, ETX, 0]),  # no STX
            bytes([OP_I_AM, 1, 2, 3, STX, 65, 66, 0]),  # no ETX
            bytes([OP_GOODBYE, 1, 2]),  # wrong length
            bytes([OP_GOODBYE, 50]),  # unknown operator
            bytes([CUR_STATION, 1, 2]),  # wrong length
            bytes([CUR_STATION, 50]),  # unknown operator
            bytes([PING_OP, 1, 2]),  # wrong length
            bytes([PING_OP, 1]),  # operator 1 didn't announce itself
            bytes([REQ_WATERING, 1, 3]),  # wrong topic
            bytes([0xFE, 1]),  # unknown opcode
        )
        self.assertEqual(produced, [])
        self.assertEqual(self.watchdog(), [])
        self.assertEqual(self.snapshot(), before)

    # --- stations channel ------------------------------------------------------
    def test_08_station_i_am_inserts_and_updates(self):
        new = self.entity(WS_I_AM, 5, 1, 2, "Nueva", WATERING)
        upd = self.entity(WS_I_AM, 1, 11, 12, "Norte 2", OUT_OF_SERVICE)
        self.assertEqual(self.send(T_WS_CHANNEL, new, upd), [])
        self.assertEqual(self.watchdog(), [new, upd])
        with self.lock:
            self.assertEqual(
                self.stations[5],
                SimpleNamespace(id=5, x=1, y=2, name="Nueva", state=WATERING),
            )
            self.assertEqual(
                self.stations[1],
                SimpleNamespace(id=1, x=11, y=12, name="Norte 2", state=OUT_OF_SERVICE),
            )

    def test_09_station_name_taken(self):
        before = self.snapshot()
        produced = self.send(
            T_WS_CHANNEL, self.entity(WS_I_AM, 9, 1, 1, "Norte", AVAILABLE)
        )
        self.assertEqual(
            produced, [(T_WS_CONTROL, bytes([WS_LOGOUT_PLEASE, 9]), bytes([9]))]
        )
        self.assertEqual(self.watchdog(), [])
        self.assertEqual(self.snapshot(), before)

    def test_10_publish_state(self):
        raw = bytes([PUBLISH_STATE, 2, AVAILABLE])
        unknown = bytes([PUBLISH_STATE, 50, AVAILABLE])
        self.assertEqual(self.send(T_WS_CHANNEL, raw, unknown), [])
        # Unknown stations are left to the watchdog, which only logs them
        self.assertEqual(self.watchdog(), [raw, unknown])
        with self.lock:
            self.assertEqual(self.stations[2].state, AVAILABLE)
            self.assertNotIn(50, self.stations)

    def test_11_station_goodbye(self):
        self.assertEqual(self.send(T_WS_CHANNEL, bytes([WS_GOODBYE, 1])), [])
        # Operator 2 was at station 1, it is free now
        self.assertEqual(
            self.watchdog(),
            [
                bytes([WATERING_ASSIGN, NO_STATION, 2]),
                bytes([PUBLISH_STATE, 1, DISCONNECTED]),
            ],
        )
        with self.lock:
            self.assertEqual(self.stations[1].state, DISCONNECTED)
        self.assertEqual(self.operators[2].cur_station, NO_STATION)

    def test_12_waterinfo_while_watering(self):
        state = bytes([PUBLISH_STATE, 3, WATERING])
        info = bytes([WS_WATERINFO, 3, 12, 34])
        self.assertEqual(self.send(T_WS_CHANNEL, state, info), [])
        self.assertEqual(self.watchdog(), [state])

    def test_13_waterinfo_when_not_watering_asks_state(self):
        produced = self.send(T_WS_CHANNEL, bytes([WS_WATERINFO, 1, 12, 34]))
        self.assertEqual(produced, [(T_WS_CONTROL, bytes([ASK_BUSY, 1]), bytes([1]))])
        self.assertEqual(self.watchdog(), [])
        # The station's answer corrects CENTRAL
        self.assertEqual(
            self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 1, WATERING])), []
        )
        with self.lock:
            self.assertEqual(self.stations[1].state, WATERING)

    def test_14_invalid_station_instructions_ignored(self):
        before = self.snapshot()
        produced = self.send(
            T_WS_CHANNEL,
            bytes([PUBLISH_STATE, 1]),  # too short
            bytes([PUBLISH_STATE, 1, 0xEE]),  # unknown state
            bytes([WS_I_AM, 1, 2, 3]),  # too short
            bytes([WS_I_AM, 1, 2, 3, STX, 65, 66, AVAILABLE]),  # no ETX
            bytes([WS_I_AM, 1, 2, 3, STX, 65, ETX, 0xEE]),  # unknown state
            bytes([WS_GOODBYE, 1, 2]),  # wrong length
            bytes([WS_GOODBYE, 99]),  # unknown station
            bytes([WS_WATERINFO, 1, 2]),  # wrong length
            bytes([WS_WATERINFO, 99, 1, 2]),  # unknown station
            bytes([0xFE, 1]),  # unknown opcode
        )
        self.assertEqual(produced, [])
        self.assertEqual(self.watchdog(), [])
        self.assertEqual(self.snapshot(), before)

    # --- watering requests -----------------------------------------------------
    def test_15_request_nonexistent_station(self):
        produced = self.send(T_WATERING_REQUESTS, bytes([REQ_WATERING, 1, 99]))
        self.assertEqual(produced, [self.answer(1, 99, NON_EXISTENT_STATION)])

    def test_16_request_operator_busy(self):
        produced = self.send(T_WATERING_REQUESTS, bytes([REQ_WATERING, 2, 3]))
        self.assertEqual(produced, [self.answer(2, 3, OPERATOR_IS_BUSY)])

    def test_17_request_station_unavailable(self):
        produced = self.send(
            T_WATERING_REQUESTS,
            bytes([REQ_WATERING, 1, 2]),  # LEAK
            bytes([REQ_WATERING, 1, 4]),  # DISCONNECTED
        )
        self.assertEqual(
            produced,
            [
                self.answer(1, 2, STATION_UNAVAILABLE),
                self.answer(1, 4, STATION_UNAVAILABLE),
            ],
        )

    def test_18_invalid_requests_ignored(self):
        produced = self.send(
            T_WATERING_REQUESTS,
            bytes([REQ_WATERING, 1]),
            bytes([REQ_WATERING, 1, 3, 4]),
            bytes([PUBLISH_STATE, 3, WATERING]),  # wrong topic
        )
        self.assertEqual(produced, [])
        self.assertEqual(self.watchdog(), [])

    def test_19_watering_accepted_by_station(self):
        self.assign_watering(1, 3)
        state = bytes([PUBLISH_STATE, 3, WATERING])
        self.assertEqual(
            self.send(T_WS_CHANNEL, state), [self.answer(1, 3, WATERING_OK)]
        )
        # The operator is now at the station, and the answer is still a
        # regular state update
        self.assertEqual(self.watchdog(), [bytes([WATERING_ASSIGN, 3, 1]), state])
        self.assertEqual(self.operators[1].cur_station, 3)
        with self.lock:
            self.assertEqual(self.stations[3].state, WATERING)
        # Answered only once
        self.assertEqual(
            self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 3, AVAILABLE])), []
        )

    def test_19b_watering_operator_busy_until_station_finishes(self):
        self.assign_watering(1, 3)
        _ = self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 3, WATERING]))
        _ = self.watchdog()
        # While the station waters, the operator can't take another one
        self.assertEqual(
            self.send(T_WATERING_REQUESTS, bytes([REQ_WATERING, 1, 1])),
            [self.answer(1, 1, OPERATOR_IS_BUSY)],
        )
        self.assertEqual(
            self.send(T_OP_CHANNEL, bytes([CUR_STATION, 1])),
            [(T_OP_CONTROL, bytes([CUR_STATION, 1, 3]), bytes([1]))],
        )
        # Watering again does not release anyone
        _ = self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 3, WATERING]))
        self.assertEqual(self.operators[1].cur_station, 3)
        # The station is done: the operator is free and can water station 1
        done = bytes([PUBLISH_STATE, 3, AVAILABLE])
        self.assertEqual(self.send(T_WS_CHANNEL, done), [])
        self.assertEqual(
            self.watchdog(),
            [bytes([PUBLISH_STATE, 3, WATERING]), bytes([WATERING_ASSIGN, NO_STATION, 1]), done],
        )
        self.assertEqual(self.operators[1].cur_station, NO_STATION)
        self.assign_watering(1, 1)

    def test_19c_station_reannouncing_releases_operator(self):
        self.assign_watering(1, 3)
        _ = self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 3, WATERING]))
        _ = self.watchdog()
        _ = self.send(T_WS_CHANNEL, self.entity(WS_I_AM, 3, 0, 0, "Este", AVAILABLE))
        self.assertEqual(self.operators[1].cur_station, NO_STATION)

    def test_20_watering_rejected_by_station(self):
        self.assign_watering(1, 3)
        produced = self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 3, OUT_OF_SERVICE]))
        self.assertEqual(produced, [self.answer(1, 3, STATION_UNAVAILABLE)])
        with self.lock:
            self.assertEqual(self.stations[3].state, OUT_OF_SERVICE)

    def test_21_station_busy_while_pending(self):
        self.assign_watering(1, 3)
        # Operator 3 has cur_station == NO_STATION, so it is free
        produced = self.send(T_WATERING_REQUESTS, bytes([REQ_WATERING, 3, 3]))
        self.assertEqual(produced, [self.answer(3, 3, STATION_UNAVAILABLE)])

    @with_constants(PENDING_LIFETIME=0.2)
    def test_22_watering_timeout(self):
        self.assign_watering(1, 3)
        # The station never answers
        self.wait_until(lambda: len(self.kafka.produced) > 0, "no timeout answer")
        self.assertEqual(
            self.kafka.take_produced(), [self.answer(1, 3, STATION_UNAVAILABLE)]
        )
        # A late answer is only a state update, the operator was already told
        late = bytes([PUBLISH_STATE, 3, WATERING])
        self.assertEqual(self.send(T_WS_CHANNEL, late), [])
        self.assertEqual(self.watchdog(), [late])

    def test_23_announced_operator_without_station_is_free(self):
        _ = self.send(T_OP_CHANNEL, self.entity(OP_I_AM, 2, 5, 5, "Donald", NO_STATION))
        self.assign_watering(2, 3)

    # --- heartbeat -------------------------------------------------------------
    @with_constants(HEARTBEAT_PERIOD=0.1)
    def test_24_heartbeat_pings_live_entities(self):
        _ = self.send(
            T_OP_CHANNEL, self.entity(OP_I_AM, 3, 9, 9, "Charlie", NO_STATION)
        )
        self.wait_until(lambda: len(self.kafka.produced) >= 4, "no pings")
        pings = set(self.kafka.take_produced())
        # Disconnected stations and operators that didn't announce are not pinged
        self.assertEqual(
            pings,
            {
                (T_WS_CONTROL, bytes([WS_PING, 1]), bytes([1])),
                (T_WS_CONTROL, bytes([WS_PING, 2]), bytes([2])),
                (T_WS_CONTROL, bytes([WS_PING, 3]), bytes([3])),
                (T_OP_CONTROL, bytes([OP_PING, 3]), bytes([3])),
            },
        )

    @with_constants(HEARTBEAT_PERIOD=0.05, HEARTBEAT_TIMEOUT=0.3)
    def test_25_silent_stations_disconnected(self):
        def disconnected() -> bool:
            with self.lock:
                return all(s.state == DISCONNECTED for s in self.stations.values())

        self.wait_until(disconnected, "silent stations still connected")
        self.assertEqual(
            sorted(self.watchdog()),
            [bytes([WATERING_ASSIGN, NO_STATION, 2])]  # operator 2 was at 1
            + [bytes([PUBLISH_STATE, i, DISCONNECTED]) for i in (1, 2, 3)],
        )

    @with_constants(HEARTBEAT_PERIOD=0.05, HEARTBEAT_TIMEOUT=0.4)
    def test_26_answering_station_stays_connected(self):
        deadline = time.monotonic() + 1.2
        while time.monotonic() < deadline:
            _ = self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 1, AVAILABLE]))
            time.sleep(0.05)
        with self.lock:
            self.assertEqual(self.stations[1].state, AVAILABLE)
            self.assertEqual(self.stations[3].state, DISCONNECTED)

    @with_constants(HEARTBEAT_PERIOD=0.05, HEARTBEAT_TIMEOUT=0.3)
    def test_27_silent_operator_freed(self):
        _ = self.send(T_OP_CHANNEL, self.entity(OP_I_AM, 1, 0, 0, "Jeffrey", 3))
        _ = self.watchdog()
        self.wait_until(
            lambda: self.operators[1].cur_station == NO_STATION, "operator not freed"
        )
        self.assertIn(bytes([OP_GOODBYE, 1]), self.watchdog())
        # Freed operators are no longer pinged
        _ = self.kafka.take_produced()
        time.sleep(0.2)
        self.assertNotIn(
            (T_OP_CONTROL, bytes([OP_PING, 1]), bytes([1])), self.kafka.take_produced()
        )

    @with_constants(HEARTBEAT_PERIOD=0.05, HEARTBEAT_TIMEOUT=0.4)
    def test_28_ping_op_keeps_operator_online(self):
        _ = self.send(T_OP_CHANNEL, self.entity(OP_I_AM, 1, 0, 0, "Jeffrey", 3))
        deadline = time.monotonic() + 1.2
        while time.monotonic() < deadline:
            _ = self.send(T_OP_CHANNEL, bytes([PING_OP, 1]))
            time.sleep(0.05)
        self.assertNotIn(bytes([OP_GOODBYE, 1]), self.watchdog())
        # Still online: the heartbeat keeps pinging it
        _ = self.kafka.take_produced()
        ping = (T_OP_CONTROL, bytes([OP_PING, 1]), bytes([1]))
        self.wait_until(lambda: ping in self.kafka.produced, "operator not pinged")

    # --- thread lifecycle ------------------------------------------------------
    def test_29_kafka_errors_and_empty_messages_ignored(self):
        self.kafka.deliver(T_WS_CHANNEL, None, error="broker went away")
        self.kafka.deliver(T_WS_CHANNEL, b"")
        self.kafka.deliver(T_WS_CHANNEL, None)
        self.assertEqual(
            self.send(T_WS_CHANNEL, bytes([PUBLISH_STATE, 2, AVAILABLE])), []
        )
        self.assertEqual(self.watchdog(), [bytes([PUBLISH_STATE, 2, AVAILABLE])])

    def test_30_shutdown(self):
        self.shutdown.set()
        self.thread.join(timeout=3)
        self.assertFalse(self.thread.is_alive())
        self.assertEqual(self.watchdog(), [bytes([EXIT])])
        self.assertTrue(self.kafka.consumer_closed)
        self.assertTrue(self.kafka.flushed)


class TestMain(unittest.TestCase):
    @override
    def setUp(self) -> None:
        DB_PATH.unlink(missing_ok=True)
        db = getdb()
        _ = db.executescript(
            f"""INSERT INTO stations VALUES (1, 2, 3, 'Norte', {WATERING});
            UPDATE operators SET cur_station = 1 WHERE id = 2;"""
        )
        db.commit()
        db.close()

    @override
    def tearDown(self) -> None:
        DB_PATH.unlink(missing_ok=True)

    def test_01_main_wires_everything(self):
        with (
            mock.patch.object(wm_central, "login_server") as login,
            mock.patch.object(wm_central, "watchdog") as dog,
            mock.patch.object(wm_central, "run_kafka") as kafka,
        ):
            main("6000", "broker:9092")
            deadline = time.monotonic() + 3
            while not (login.called and dog.called) and time.monotonic() < deadline:
                time.sleep(0.01)

        port, stations, lock, login_q, shutdown = login.call_args.args
        self.assertEqual(port, 6000)
        self.assertEqual(dog.call_args.args, (login_q, shutdown))
        k_args = kafka.call_args.args
        self.assertEqual(k_args[0], "broker:9092")
        # Every thread shares the same entities, lock, watchdog queue and event
        self.assertIs(k_args[1], stations)
        self.assertIs(k_args[3], lock)
        self.assertIs(k_args[4], login_q)
        self.assertIs(k_args[7], shutdown)
        # The previous execution's runtime state was reset
        self.assertEqual(stations[1].state, DISCONNECTED)
        self.assertEqual(k_args[2][2].cur_station, NO_STATION)

    def test_02_main_wrong_args(self):
        with mock.patch.object(wm_central, "run_kafka") as kafka:
            self.assertRaises(SystemExit, main, "nope")
        kafka.assert_not_called()
