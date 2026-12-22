import os
import shutil
import unittest
from typing import override
from unittest import mock

from tests import DOCKER_VOLUME, ENV_LOG_DIR, LOG_DIR
from WM_Central import *


def setUpModule() -> None:
    pass


def tearDownModule() -> None:
    pass


class TestParams(unittest.TestCase):
    @override
    def setUp(self) -> None:
        env = mock.patch.dict(os.environ)
        _ = env.start()
        self.addCleanup(env.stop)
        _ = os.environ.pop("PORT", None)

    def test_01_noparams(self):
        self.assertRaises(SystemExit, get_netparams, ())

    def test_02_wrongparams(self):
        for args in (
            ("not_here",),
            ("not_a_port", "localhost:8000"),
            ("5000", "not_a_broker"),
            ("5000", "broker.domain:"),
            ("5000", ":8000"),
            ("5000", ":"),
            ("5000", "broker.domain:not_a_port"),
            ("5000", "localhost:8000", "not_a_port"),
        ):
            with self.subTest(args=args):
                self.assertRaises(SystemExit, get_netparams, args)

    def test_03_lessparams(self):
        self.assertRaises(SystemExit, get_netparams, ("5000",))
        self.assertRaises(SystemExit, get_netparams, ("localhost:8000",))

    def test_04_toomanyparams(self):
        self.assertRaises(
            SystemExit, get_netparams, ("5000", "localhost:8000", "8080", "unrelated")
        )

    def test_05_correctparams(self):
        self.assertEqual(
            get_netparams(("2000", "localhost:3000")),
            (2000, "localhost:3000", UI_PORT),
        )
        self.assertEqual(
            get_netparams(("2000", "localhost:3000", "9000")),
            (2000, "localhost:3000", 9000),
        )
        self.assertEqual(get_netparams(("here",)), (5000, "localhost:8000", UI_PORT))

    def test_06_port_env_var(self):
        # Railway tells the public HTTP port with $PORT
        os.environ["PORT"] = "7777"
        self.assertEqual(
            get_netparams(("2000", "localhost:3000")), (2000, "localhost:3000", 7777)
        )
        self.assertEqual(
            get_netparams(("2000", "localhost:3000", "9000")),
            (2000, "localhost:3000", 9000),
        )


class TestDBIntegrity(unittest.TestCase):
    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.db: DB

    def test_01_no_env(self):
        self.db = DB()
        self.assertTrue(LOG_DIR.exists())
        self.check_datadefaults()

    def test_02_env_vars(self):
        with mock.patch.dict(os.environ, {"DOCKER_VOLUME": str(DOCKER_VOLUME)}):
            self.db = DB()
        self.assertTrue(DOCKER_VOLUME.exists())
        self.check_datadefaults()

        with mock.patch.dict(os.environ, {"LOG_DIR": str(ENV_LOG_DIR)}):
            self.db = DB()
        self.assertTrue(ENV_LOG_DIR.exists())
        self.check_datadefaults()

    def test_03_new_watering_stations(self):
        self.db = DB()
        for guid, name in self.template_stations:
            ws = self.db.create(WateringStation, name, guid)
            self.assertEqual(ws.guid, guid)
            self.assertEqual(ws.name, name)
            self.assertEqual(ws.state, WateringStation.disconnected)

    def test_04_get_stations(self):
        self.db = DB()
        stations = self.db.table(WateringStation)
        for guid, name in self.template_stations:
            self.assertEqual(stations[guid].name, name)
            self.assertEqual(stations[guid].state, WateringStation.disconnected)
            self.assertEqual(stations[guid].accum, 0)

    def test_05_create_and_fetch_entities(self):
        self.db = DB()
        fo_guid = self.db.create(FieldOperator, "Jean").guid
        ws_guid = self.db.create(WateringStation, "New Jerk").guid
        fo = self.db.entity(fo_guid, FieldOperator)
        assert fo is not None
        self.assertIsNotNone(fo)
        ws = self.db.entity(ws_guid, WateringStation)
        self.assertIsNotNone(ws)

    def test_06_crud(self):
        pass

    @override
    @classmethod
    def setUpClass(cls) -> None:
        cls.template_stations: enumerate[str] = enumerate(
            ["Central Park", "The Middle", "Equator", "Randomland"],
            start=len(DB.OPERATORS) + 1,
        )

    @override
    def setUp(self) -> None:
        pass

    @override
    def tearDown(self):
        pass

    def check_datadefaults(self):
        assert self.db.conn is not None
        cursor = self.db.conn.execute(
            f"SELECT guid, name, current_ws FROM {Entity.table_name} JOIN {FieldOperator.table_name} USING (guid)"
        )
        ops: dict[int, tuple[int, str, None]] = {}
        for guid, name in enumerate(DB.OPERATORS, 1):
            ops[guid] = (guid, name, None)

        print(ops)
        for op in cursor.fetchall():
            print(op)
            self.assertTrue(op[0] in ops)
            self.assertEqual(op, ops[op[0]])

        self.assertEqual(len(ops), len(DB.OPERATORS))

        self.assertEqual(
            len(
                self.db.conn.execute(
                    f"SELECT 1 FROM {WateringStation.table_name} LIMIT 1"
                ).fetchall()
            ),
            0,
        )

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(LOG_DIR, ignore_errors=True)
        shutil.rmtree(DOCKER_VOLUME, ignore_errors=True)
        shutil.rmtree(ENV_LOG_DIR, ignore_errors=True)
