import os
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, override
from unittest import mock

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

import WM_Central as wm_central
from tests import PROJECT_DIR
from tests.central import with_constants
from WM_Central import (
    ACK,
    ANS_WATERING,
    ASK_BUSY,
    AVAILABLE,
    CUR_STATION,
    DISCONNECTED,
    ETX,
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
    getdb,
    main,
)

KAFKA = "localhost:9092"
BROKER_START_TIMEOUT = 60.0
BROKER_STOP_TIMEOUT = 30.0
TOPIC_NAMES = (
    "T_WATERING_REQUESTS",
    "T_OP_CONTROL",
    "T_WS_CONTROL",
    "T_WS_CHANNEL",
    "T_OP_CHANNEL",
)

Message = tuple[str, bytes, bytes | None]  # (topic, value, key)


def devtools(command: str) -> subprocess.CompletedProcess[str]:
    """Run a devtools command (e.g. 'kafka start') in a bash that sourced it"""
    return subprocess.run(
        ["bash", "-c", f"source ./devtools >/dev/null && {command}"],
        cwd=PROJECT_DIR,
        capture_output=True,
        text=True,
        timeout=120,
    )


def broker_ready() -> bool:
    try:
        _ = AdminClient({"bootstrap.servers": KAFKA}).list_topics(timeout=2)
        return True
    except KafkaException:
        return False


def broker_port_open() -> bool:
    with socket.socket() as s:
        return s.connect_ex(("localhost", int(KAFKA.split(":")[1]))) == 0


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def entity(opcode: int, id: int, x: int, y: int, name: str, last: int) -> bytes:
    """WS_I_AM, OP_I_AM, WS_REGISTER... [opcode, id, x, y, STX, name, ETX, last]"""
    return bytes([opcode, id, x, y, STX]) + name.encode() + bytes([ETX, last])


def seeded(sql: str):
    """Run some SQL in the test's database before CENTRAL starts"""

    def decorator(test: Callable[..., None]) -> Callable[..., None]:
        test.seed = sql  # pyright: ignore[reportFunctionMemberAccess]
        return test

    return decorator


class TestCentralBackend(unittest.TestCase):
    """CENTRAL's backend running for real: main(), Kafka and the login server"""

    started_broker: bool = False
    admin: AdminClient

    @override
    @classmethod
    def setUpClass(cls) -> None:
        if not broker_ready():
            out = devtools("kafka start")
            if out.returncode != 0:
                raise unittest.SkipTest(f"kafka start failed: {out.stdout}{out.stderr}")
            cls.started_broker = True
            deadline = time.monotonic() + BROKER_START_TIMEOUT
            while not broker_ready():
                if time.monotonic() > deadline:
                    _ = devtools("kafka stop")
                    raise unittest.SkipTest(
                        "the Kafka broker did not start, see kafka/logs/server.log"
                    )
                time.sleep(0.5)
        cls.admin = AdminClient({"bootstrap.servers": KAFKA})

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        if not cls.started_broker:
            return
        _ = devtools("kafka stop")
        deadline = time.monotonic() + BROKER_STOP_TIMEOUT
        while broker_port_open() and time.monotonic() < deadline:
            time.sleep(0.5)

    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.t: SimpleNamespace  # topic names of this test
        self.log_dir: Path
        self.login_port: int
        self.central: threading.Thread
        self.run_kafka: mock.MagicMock
        self.producer: Producer
        self.consumer: Consumer
        self.inbox: list[Message]

    # --- fixture -----------------------------------------------------------------
    @override
    def setUp(self) -> None:
        test = getattr(self, self._testMethodName)
        suffix = uuid.uuid4().hex[:8]
        topics = {name: f"{getattr(wm_central, name)}-{suffix}" for name in TOPIC_NAMES}
        constants = {
            "HEARTBEAT_PERIOD": 3600.0,
            "HEARTBEAT_TIMEOUT": 3600.0,
            **getattr(test, "constants", {}),
        }
        for name, value in {**topics, **constants}.items():
            patcher = mock.patch.object(wm_central, name, value)
            _ = patcher.start()
            self.addCleanup(patcher.stop)
        self.t = SimpleNamespace(
            requests=topics["T_WATERING_REQUESTS"],
            op_control=topics["T_OP_CONTROL"],
            ws_control=topics["T_WS_CONTROL"],
            ws_channel=topics["T_WS_CHANNEL"],
            op_channel=topics["T_OP_CHANNEL"],
        )
        self.create_topics(list(topics.values()))
        self.addCleanup(self.delete_topics, list(topics.values()))

        self.log_dir = Path(tempfile.mkdtemp(prefix="wm-integration-"))
        self.addCleanup(shutil.rmtree, self.log_dir, ignore_errors=True)
        env = mock.patch.dict(os.environ, {"LOG_DIR": str(self.log_dir)})
        _ = env.start()
        self.addCleanup(env.stop)
        _ = os.environ.pop("DOCKER_VOLUME", None)
        if (seed := getattr(test, "seed", None)) is not None:
            db = getdb()
            _ = db.executescript(seed)
            db.commit()
            db.close()

        self.producer = Producer({"bootstrap.servers": KAFKA})
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA,
                "group.id": f"wm-test-{suffix}",
                "enable.auto.commit": False,
            }
        )
        self.addCleanup(self.producer.flush, 5)
        self.addCleanup(self.consumer.close)
        self.consumer.assign(
            [
                TopicPartition(t, 0, OFFSET_BEGINNING)
                for t in (self.t.op_control, self.t.ws_control)
            ]
        )
        self.inbox = []

        self.run_kafka = mock.MagicMock(wraps=wm_central.run_kafka)
        patcher = mock.patch.object(wm_central, "run_kafka", self.run_kafka)
        _ = patcher.start()
        self.addCleanup(patcher.stop)
        self.login_port = free_port()
        self.central = threading.Thread(
            target=main,
            name="test-central",
            args=(str(self.login_port), KAFKA),
            daemon=True,
        )
        self.central.start()
        self.addCleanup(self.stop_central)
        self.wait_until(lambda: self.run_kafka.called, "run_kafka never started")
        # The roll call goes out right after subscribing, but CENTRAL reads
        # nothing until the consumer group is joined: wait for an answer
        _ = self.expect(self.t.op_control, bytes([OP_LS]))
        _ = self.expect(self.t.ws_control, bytes([WS_LS]))
        started = time.monotonic()
        self.cur_station(1, NO_STATION)
        self.startup_time = time.monotonic() - started

    def create_topics(self, topics: list[str]) -> None:
        futures = self.admin.create_topics([NewTopic(t, 1, 1) for t in topics])
        for f in futures.values():
            f.result(timeout=10)

    def delete_topics(self, topics: list[str]) -> None:
        for f in self.admin.delete_topics(topics).values():
            try:
                f.result(timeout=10)
            except KafkaException:
                pass

    def stop_central(self) -> None:
        if not self.central.is_alive():
            return
        self.wait_until(lambda: self.run_kafka.called, "run_kafka never started")
        self.kafka_args.shutdown.set()
        self.central.join(timeout=15)
        self.assertFalse(self.central.is_alive(), "CENTRAL did not stop")
        for t in threading.enumerate():
            if t.name in ("wm-login", "wm-dbwatchdog"):
                t.join(timeout=5)
                self.assertFalse(t.is_alive(), f"{t.name} did not stop")

    # --- helpers -------------------------------------------------------------------
    @property
    def kafka_args(self) -> SimpleNamespace:
        """The shared objects main() handed to run_kafka"""
        _, stations, operators, lock, _, _, _, shutdown = self.run_kafka.call_args.args
        return SimpleNamespace(
            stations=stations, operators=operators, lock=lock, shutdown=shutdown
        )

    def wait_until(
        self, condition: Callable[[], Any], msg: str, timeout: float = 10
    ) -> Any:
        deadline = time.monotonic() + timeout
        while not (result := condition()):
            if time.monotonic() > deadline:
                self.fail(msg)
            time.sleep(0.05)
        return result

    def send(self, topic: str, *values: bytes) -> None:
        for v in values:
            self.producer.produce(topic, v)
        _ = self.producer.flush(5)

    def receive(self, timeout: float) -> Message | None:
        msg = self.consumer.poll(timeout)
        if msg is None or msg.error():
            return None
        received: Message = (msg.topic(), msg.value(), msg.key())
        self.inbox.append(received)
        return received

    def expect(
        self, topic: str, value: bytes, key: bytes | None = None, timeout: float = 10
    ) -> Message:
        """Wait until CENTRAL sends value on topic (with key, if given)"""

        def matches(m: Message) -> bool:
            return m[:2] == (topic, value) and (key is None or m[2] == key)

        for i, m in enumerate(self.inbox):
            if matches(m):
                return self.inbox.pop(i)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if (m := self.receive(0.2)) is not None and matches(m):
                return self.inbox.pop()
        self.fail(f"never received {value!r} on {topic}, got {self.inbox}")

    def expect_nothing(self, topic: str, opcode: int, wait: float = 1.5) -> None:
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            _ = self.receive(0.2)
        unexpected = [
            m for m in self.inbox if m[0] == topic and m[1][:1] == bytes([opcode])
        ]
        self.assertEqual(unexpected, [])

    def query(self, sql: str, *params: Any) -> list[tuple[Any, ...]]:
        db = sqlite3.connect(self.log_dir / "wm.db", timeout=5)
        try:
            return db.execute(sql, params).fetchall()
        finally:
            db.close()

    def wait_db(
        self, sql: str, params: tuple[Any, ...], expected: list[tuple[Any, ...]]
    ):
        """The watchdog commits in batches, wait for the database to agree"""
        deadline = time.monotonic() + 10
        while (rows := self.query(sql, *params)) != expected:
            if time.monotonic() > deadline:
                self.assertEqual(rows, expected, "database not updated")
            time.sleep(0.1)

    def station_in_db(self, ws_id: int, expected: tuple[Any, ...] | None) -> None:
        self.wait_db(
            "SELECT * FROM stations WHERE id = ?",
            (ws_id,),
            [] if expected is None else [expected],
        )

    def operator_at(self, op_id: int, cur_station: int) -> None:
        self.wait_db(
            "SELECT cur_station FROM operators WHERE id = ?", (op_id,), [(cur_station,)]
        )

    def login_server(self, request: bytes) -> bytes:
        with socket.create_connection(("localhost", self.login_port), timeout=5) as s:
            s.sendall(request)
            return s.recv(512)

    def station(self, ws_id: int, name: str, state: int = AVAILABLE) -> bytes:
        i_am = entity(WS_I_AM, ws_id, ws_id, ws_id, name, state)
        self.send(self.t.ws_channel, i_am)
        self.station_in_db(ws_id, (ws_id, ws_id, ws_id, name, state))
        return i_am

    def operator(self, op_id: int, name: str, cur_station: int = NO_STATION) -> bytes:
        i_am = entity(OP_I_AM, op_id, 1, 2, name, cur_station)
        self.send(self.t.op_channel, i_am)
        self.wait_db(
            "SELECT * FROM operators WHERE id = ?",
            (op_id,),
            [(op_id, 1, 2, name, cur_station)],
        )
        return i_am

    def answer(self, op_id: int, ws_id: int, reason: int) -> None:
        _ = self.expect(
            self.t.op_control,
            bytes([ANS_WATERING, op_id, ws_id, reason]),
            bytes([op_id]),
        )

    def request_watering(self, op_id: int, ws_id: int) -> None:
        self.send(self.t.requests, bytes([REQ_WATERING, op_id, ws_id]))

    def cur_station(self, op_id: int, expected: int) -> None:
        self.send(self.t.op_channel, bytes([CUR_STATION, op_id]))
        _ = self.expect(
            self.t.op_control, bytes([CUR_STATION, op_id, expected]), bytes([op_id])
        )

    # --- startup -------------------------------------------------------------------
    @seeded(
        """INSERT INTO stations VALUES (1, 1, 1, 'Norte', 2), (2, 2, 2, 'Sur', 3);
        UPDATE operators SET cur_station = 1 WHERE id = 2;"""
    )
    def test_01_startup_resets_the_previous_state(self):
        # The roll call was sent (setUp) and the database was reset
        self.assertEqual(
            self.query("SELECT id, state FROM stations"),
            [(1, DISCONNECTED), (2, DISCONNECTED)],
        )
        self.assertEqual(
            self.query("SELECT DISTINCT cur_station FROM operators"), [(NO_STATION,)]
        )
        args = self.kafka_args
        with args.lock:
            self.assertEqual(
                {i: s.state for i, s in args.stations.items()},
                {1: DISCONNECTED, 2: DISCONNECTED},
            )
        self.assertEqual(len(args.operators), len(wm_central.FIELD_OPERATORS))
        self.assertTrue(
            all(o.cur_station == NO_STATION for o in args.operators.values())
        )

    # --- login server --------------------------------------------------------------
    def test_02_station_registers_and_logs_in(self):
        register = entity(WS_REGISTER, 1, 10, 20, "Norte", AVAILABLE)
        self.assertEqual(
            self.login_server(register), bytes([SERVER_ACK_WS_REGISTER, 1])
        )
        self.station_in_db(1, (1, 10, 20, "Norte", AVAILABLE))
        self.assertEqual(
            self.login_server(bytes([WS_LOGIN, 1])),
            entity(SERVER_ACK_WS_LOGIN, 1, 10, 20, "Norte", AVAILABLE),
        )
        # Errors
        self.assertEqual(self.login_server(bytes([WS_LOGIN, 9])), bytes([NACK]))
        taken = entity(WS_REGISTER, 2, 0, 0, "Norte", AVAILABLE)
        self.assertEqual(self.login_server(taken), bytes([NACK]))
        self.assertEqual(self.login_server(bytes([ACK])), bytes([NACK]))
        self.station_in_db(2, None)

    def test_03_logged_station_appears_on_kafka(self):
        register = entity(WS_REGISTER, 1, 10, 20, "Norte", AVAILABLE)
        _ = self.login_server(register)
        self.operator(1, wm_central.FIELD_OPERATORS[0])
        # The login server and the Kafka thread share the stations
        self.request_watering(1, 1)
        _ = self.expect(self.t.ws_control, bytes([WATERING_ASSIGN, 1, 1]), bytes([1]))

    # --- stations ------------------------------------------------------------------
    def test_04_station_announces_and_publishes_state(self):
        _ = self.station(1, "Norte")
        self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 1, LEAK]))
        self.station_in_db(1, (1, 1, 1, "Norte", LEAK))
        # Same station, new data
        _ = self.station(1, "Norte Nueva", OUT_OF_SERVICE)

    def test_05_station_name_taken(self):
        _ = self.station(1, "Norte")
        self.send(self.t.ws_channel, entity(WS_I_AM, 2, 0, 0, "Norte", AVAILABLE))
        _ = self.expect(self.t.ws_control, bytes([WS_LOGOUT_PLEASE, 2]), bytes([2]))
        self.station_in_db(2, None)

    def test_06_station_goodbye(self):
        _ = self.station(1, "Norte")
        self.send(self.t.ws_channel, bytes([WS_GOODBYE, 1]))
        self.station_in_db(1, (1, 1, 1, "Norte", DISCONNECTED))

    def test_07_waterinfo_when_not_watering_asks_state(self):
        _ = self.station(1, "Norte")
        self.send(self.t.ws_channel, bytes([WS_WATERINFO, 1, 12, 34]))
        _ = self.expect(self.t.ws_control, bytes([ASK_BUSY, 1]), bytes([1]))

    # --- operators -----------------------------------------------------------------
    def test_08_operator_announces_and_asks_station(self):
        self.operator(1, "Jeffrey Jr", 7)
        self.cur_station(1, 7)
        self.operator(9, "Nuevo")
        self.cur_station(9, NO_STATION)

    def test_09_operator_name_taken(self):
        self.send(self.t.op_channel, entity(OP_I_AM, 9, 0, 0, "Donald", NO_STATION))
        _ = self.expect(self.t.op_control, bytes([OP_LOGOUT_PLEASE, 9]), bytes([9]))
        self.assertEqual(self.query("SELECT * FROM operators WHERE id = 9"), [])

    def test_10_operator_goodbye(self):
        self.operator(1, "Jeffrey", 7)
        self.send(self.t.op_channel, bytes([OP_GOODBYE, 1]))
        self.operator_at(1, NO_STATION)
        self.cur_station(1, NO_STATION)

    # --- watering ------------------------------------------------------------------
    def test_11_watering_accepted(self):
        _ = self.station(1, "Norte")
        _ = self.station(2, "Sur")
        self.operator(1, "Jeffrey")
        self.request_watering(1, 1)
        _ = self.expect(self.t.ws_control, bytes([WATERING_ASSIGN, 1, 1]), bytes([1]))
        self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 1, WATERING]))
        self.answer(1, 1, WATERING_OK)
        self.station_in_db(1, (1, 1, 1, "Norte", WATERING))
        self.operator_at(1, 1)
        self.cur_station(1, 1)
        # The report is accepted, CENTRAL does not ask anything
        self.send(self.t.ws_channel, bytes([WS_WATERINFO, 1, 12, 34]))
        self.expect_nothing(self.t.ws_control, ASK_BUSY)
        # The operator is busy until the station is done
        self.request_watering(1, 2)
        self.answer(1, 2, OPERATOR_IS_BUSY)
        self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 1, AVAILABLE]))
        self.operator_at(1, NO_STATION)
        self.cur_station(1, NO_STATION)
        self.request_watering(1, 2)
        _ = self.expect(self.t.ws_control, bytes([WATERING_ASSIGN, 2, 1]), bytes([1]))

    def test_12_watering_rejected(self):
        _ = self.station(1, "Norte")
        self.operator(1, "Jeffrey")
        self.request_watering(1, 1)
        _ = self.expect(self.t.ws_control, bytes([WATERING_ASSIGN, 1, 1]), bytes([1]))
        self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 1, OUT_OF_SERVICE]))
        self.answer(1, 1, STATION_UNAVAILABLE)
        self.station_in_db(1, (1, 1, 1, "Norte", OUT_OF_SERVICE))
        self.cur_station(1, NO_STATION)

    @with_constants(PENDING_LIFETIME=1.0)
    def test_13_watering_timeout(self):
        _ = self.station(1, "Norte")
        self.operator(1, "Jeffrey")
        self.request_watering(1, 1)
        _ = self.expect(self.t.ws_control, bytes([WATERING_ASSIGN, 1, 1]), bytes([1]))
        # The station never answers
        self.answer(1, 1, STATION_UNAVAILABLE)
        self.cur_station(1, NO_STATION)

    def test_14_watering_refused(self):
        _ = self.station(1, "Norte")
        _ = self.station(2, "Sur", LEAK)
        self.operator(1, "Jeffrey")
        self.operator(2, "Donald")
        self.operator(3, "Charlie", 1)
        self.request_watering(1, 99)
        self.answer(1, 99, NON_EXISTENT_STATION)
        self.request_watering(1, 2)
        self.answer(1, 2, STATION_UNAVAILABLE)
        self.request_watering(3, 1)
        self.answer(3, 1, OPERATOR_IS_BUSY)
        # A station waiting for an answer can't take another operator
        self.request_watering(1, 1)
        _ = self.expect(self.t.ws_control, bytes([WATERING_ASSIGN, 1, 1]), bytes([1]))
        self.request_watering(2, 1)
        self.answer(2, 1, STATION_UNAVAILABLE)

    # --- heartbeat -----------------------------------------------------------------
    @with_constants(HEARTBEAT_PERIOD=0.3, HEARTBEAT_TIMEOUT=2.0)
    def test_15_heartbeat(self):
        # Everyone announces at once: waiting for the database here would
        # leave them silent for too long
        self.send(
            self.t.ws_channel,
            entity(WS_I_AM, 1, 1, 1, "Silenciosa", AVAILABLE),
            entity(WS_I_AM, 2, 2, 2, "Atenta", AVAILABLE),
        )
        self.send(
            self.t.op_channel,
            entity(OP_I_AM, 1, 1, 2, "Jeffrey", 7),  # answers
            entity(OP_I_AM, 2, 1, 2, "Donald", 8),  # silent
        )
        args = self.kafka_args

        def announced() -> bool:
            with args.lock:
                stations_in = {1, 2} <= args.stations.keys()
            return stations_in and args.operators[2].cur_station == 8

        self.wait_until(announced, "the announcements were not processed", 5)

        def silent_ones_dropped() -> bool:
            with args.lock:
                station_gone = args.stations[1].state == DISCONNECTED
            return station_gone and args.operators[2].cur_station == NO_STATION

        # Answer the pings of station 2 and operator 1 until the others drop,
        # and for longer than HEARTBEAT_TIMEOUT since everyone announced
        pinged: set[bytes] = set()
        long_enough = time.monotonic() + 2.5
        deadline = time.monotonic() + 10
        while not silent_ones_dropped() or time.monotonic() < long_enough:
            self.assertLess(time.monotonic(), deadline, "nobody was dropped")
            if self.receive(0.1) is None:
                continue
            topic, value, _ = self.inbox.pop()
            pinged.add(value)
            if (topic, value) == (self.t.ws_control, bytes([WS_PING, 2])):
                self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 2, AVAILABLE]))
            elif (topic, value) == (self.t.op_control, bytes([OP_PING, 1])):
                self.send(self.t.op_channel, bytes([PING_OP, 1]))
        self.assertLessEqual(
            {bytes([WS_PING, i]) for i in (1, 2)}
            | {bytes([OP_PING, i]) for i in (1, 2)},
            pinged,
        )
        # The ones answering were heard less than a ping ago: still connected
        with args.lock:
            self.assertEqual(args.stations[2].state, AVAILABLE)
        self.assertEqual(args.operators[1].cur_station, 7)
        self.station_in_db(1, (1, 1, 1, "Silenciosa", DISCONNECTED))
        self.operator_at(2, NO_STATION)

    # --- robustness and shutdown ---------------------------------------------------
    def test_16_malformed_messages_ignored(self):
        _ = self.station(1, "Norte")
        self.send(self.t.requests, b"", bytes([REQ_WATERING, 1]), bytes([OP_I_AM]))
        self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 1, 99]), bytes([0xFF, 1]))
        self.send(self.t.op_channel, bytes([OP_I_AM, 1, 2]), bytes([PING_OP, 50]))
        self.send(
            self.t.ws_channel, bytes([WS_GOODBYE, 77]), bytes([WS_WATERINFO, 77, 1, 1])
        )
        # CENTRAL is still alive and the station unchanged
        self.send(self.t.op_channel, bytes([CUR_STATION, 1]))
        _ = self.expect(
            self.t.op_control, bytes([CUR_STATION, 1, NO_STATION]), bytes([1])
        )
        self.assertTrue(self.central.is_alive())
        self.station_in_db(1, (1, 1, 1, "Norte", AVAILABLE))

    def test_17_shutdown_saves_everything(self):
        _ = self.station(1, "Norte")
        self.send(self.t.ws_channel, bytes([PUBLISH_STATE, 1, LEAK]))
        args = self.kafka_args

        def updated() -> bool:
            with args.lock:
                return args.stations[1].state == LEAK

        self.wait_until(updated, "the station was never updated")
        self.stop_central()
        # Saved right away by the watchdog when quitting, no batching wait
        self.assertEqual(
            self.query("SELECT state FROM stations WHERE id = 1"), [(LEAK,)]
        )
        with self.assertRaises(OSError):
            _ = self.login_server(bytes([WS_LOGIN, 1]))
