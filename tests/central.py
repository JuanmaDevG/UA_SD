import os
import shutil
import sqlite3
import unittest
from typing import Any, override
from unittest import mock

import WM_Central as wm_central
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
        DEFAULT_HTTP_PORT = 3000
        self.assertEqual(
            get_netparams(("2000", "localhost:3000")),
            (2000, "localhost:3000", DEFAULT_HTTP_PORT),
        )
        self.assertEqual(
            get_netparams(("2000", "localhost:3000", "9000")),
            (2000, "localhost:3000", 9000),
        )
        self.assertEqual(
            get_netparams(("here",)), (5000, "localhost:8000", DEFAULT_HTTP_PORT)
        )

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
        self.db: sqlite3.Connection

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
        pass

    @override
    def setUp(self) -> None:
        pass

    @override
    def tearDown(self):
        pass

    def check_data(self, db: sqlite3.Connection):
        pass

    @override
    @classmethod
    def tearDownClass(cls) -> None:
        # DB_PATH.unlink(missing_ok=True)
        shutil.rmtree(DOCKER_VOLUME, ignore_errors=True)
        shutil.rmtree(ENV_LOG_DIR, ignore_errors=True)


class TestEntities(unittest.TestCase):
    @override
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)

    def test_01_load_entities(self):
        pass

    def test_02_load_with_station(self):
        pass

    def test_03_reset_entities(self):
        pass
