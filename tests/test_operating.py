"""Small, model-free tests of one prospective release and its immutable past."""

import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from aai.fleet import continuation, controller, extension, legacy
from aai.journal import encode
from aai.lineage import digest


class OperatingTest(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.db.row_factory = sqlite3.Row
        db = self.db
        db.executescript(controller.SCHEMA)
        db.executescript("""
          create table continuation(id,identity);
          create table allocation(id,body,mac);
          create table captures(token,size,body,mac);
          insert into events(at,event,detail) values(1,'paused','{}');
          insert into control values('paused','production','v2',null,1);
          insert into allocation values('installation','{"through":1}','mac');
          insert into allocation values('b','{}','mac');
          insert into captures values('b',1,'{}','mac');
          insert into handoff values('b',1,5,'previous transfer');
        """)
        db.execute("insert into continuation values(1,?)", (digest("v1"),))
        self.keys = [f"closed-{i}" for i in range(22)]
        db.executemany(
            "insert into tasks values(?,'accepted',1,1,'[]',null)",
            ((k,) for k in self.keys),
        )
        self.task = {
            "family": "original",
            "unit": "member",
            "groups": [1, 2, 3],
            "exclusive": False,
        }
        db.execute("insert into tasks values('t','ready',2,1,'[3]',null)")
        self.append("a", 1, "v1", 10, "interrupted")
        self.v1 = legacy.row_seal(db.execute("select * from attempts"))
        self.append("b", 2, "v2", 20, "continued")
        db.commit()

    def append(self, token, generation, code, at, status):
        grant = {
            "code": code,
            "issued_ns": at,
            "decision_until": at + 1,
            "collect_until": at + 6,
            "stop": at + 4,
            "token": token,
            "generation": generation,
            "lane": "x",
            "task": self.task,
            "namespace": "production",
        }
        receipt = {
            "grant": digest(grant),
            "generation": generation,
            "token": token,
            "at": at + 1,
            "written_ns": at + 2,
            "error": False,
        }
        out = {str(k): digest(k) for k in range(1, generation + 1)}
        self.db.execute(
            """insert into attempts values(?,'t',?,'x',?,?,?,?,
                        null,?,?,null,?)""",
            (
                token,
                generation,
                encode(grant),
                at,
                at + 4,
                status,
                encode(receipt),
                encode(out),
                at + 3,
            ),
        )

    def proposal(self):
        return {
            "epoch": extension.boundary(self.db, self.keys, "v2"),
            "predecessor": "v2",
            "code": "v3",
            "prior": digest("old lanes"),
            "issued_ns": 30,
        }

    def test_incomplete_or_open_boundary(self):
        db = self.db
        good = self.proposal()
        for sql in (
            "update control set mode='drain'",
            "update attempts set ended=null where token='b'",
            "update attempts set status='captured' where token='b'",
            "delete from allocation where id='b'",
            "update tasks set state='ready' where id='closed-1'",
            "insert into requests(sequence,state) values(1,'approved')",
            "update tasks set state='unresolved' where id='t'",
        ):
            with self.subTest(sql=sql):
                db.execute(sql)
                with self.assertRaises(ValueError):
                    self.proposal()
                db.rollback()
        self.assertEqual(self.proposal(), good)

    def test_commit_and_three_generations(self):
        db = self.db
        p = self.proposal()
        db.execute("begin immediate")
        extension._commit(db, p)
        db.rollback()
        self.assertEqual(self.proposal(), p)
        with db:
            db.execute("begin immediate")
            extension._commit(db, p)
        with TemporaryDirectory() as name:
            with self.assertRaisesRegex(ValueError, "partial operating"):
                extension.epoch(db, Path(name))
            (Path(name) / extension.FILE).touch()
            with self.assertRaisesRegex(ValueError, "incomplete operating"):
                extension.epoch(db, Path(name))
        with self.assertRaises(ValueError):
            self.proposal()
        with self.assertRaises(ValueError):
            extension.check_epoch(db, p | {"prior": digest("another release")})
        self.append("c", 3, "v3", 31, "accepted")
        db.execute(
            "update tasks set generation=3,state='accepted',remaining='[]' where id='t'"
        )
        db.commit()
        transition = {
            "namespace": "production",
            "code": "v2",
            "prior": {
                "code": "v1",
                "done": [],
                "generations": {"t": 1},
                "tables": {"attempts": self.v1},
                "comparison": {"member": {"groups": [[1, digest(1), None]]}},
            },
        }
        extension.check_epoch(db, p)
        positions, _ = continuation._positions(db, transition, {"t": self.task}, p)
        self.assertEqual(positions, {"member": {i: digest(i) for i in (1, 2, 3)}})
        with self.assertRaises(ValueError):
            continuation._positions(db, transition, {"t": self.task})
        for sql in (
            "update attempts set started=29 where token='c'",
            """update attempts set grant='{"code":"v2"}' where token='c'""",
            "update attempts set reason='altered' where token='b'",
        ):
            db.execute(sql)
            with self.assertRaises(ValueError):
                extension.check_epoch(db, p)
            db.rollback()

    def test_partial_then_ordinary_same_executable(self):
        db = self.db
        db.execute("update tasks set state='ready' where id='closed-1'")
        p = {
            "predecessor": "v2",
            "code": "v3",
            "prior": digest("old lanes"),
            "issued_ns": 30,
            "epoch": extension.boundary(db, self.keys, "v2", phase="ax"),
        }
        self.assertEqual(p["epoch"]["completed"], 21)
        with db:
            extension._commit(db, p)
            db.execute("update operating set published=1")
        with self.assertRaises(ValueError):
            extension.boundary(db, self.keys, "v3", phase="au", parent=p)
        self.append("c", 3, "v3", 31, "accepted")
        db.execute("insert into allocation values('c','{}','mac')")
        db.execute("update tasks set state='accepted' where id='closed-1'")
        second = extension.boundary(db, self.keys, "v3", phase="au", parent=p)
        q = p | {"issued_ns": 40, "epoch": second, "prior": digest("new lanes")}
        self.assertEqual((second["release_row"], second["first_row"]), (3, 4))
        with db:
            extension._commit(db, q)
            db.execute("update operating set published=1 where id=2")
        extension.check_epoch(db, q)
        for action in (
            lambda: extension._commit(db, q),
            lambda: extension.check_epoch(db, p),
            lambda: extension.boundary(db, self.keys, "v3", phase="au", parent=p),
        ):
            with self.assertRaises(ValueError):
                action()
        db.execute("update attempts set reason='mutated' where token='c'")
        with self.assertRaises(ValueError):
            extension.check_epoch(db, q)

    def test_settlement_and_capacity(self):
        p = {
            "volume": {"protected": 12},
            "code": "new",
            "clock": {"start_ns": 1},
            "issued_ns": 17,
            "limit": 100,
        }
        report = {
            "inventory": digest("disk"),
            "assessment": digest("assessment"),
            "at": 18,
            "nominal": {"controller": 25},
            "volumes": {"controller": {"allocated": 30, "free": 70}},
        }
        doc = {
            "purpose": "wave",
            "code": "new",
            "allocation": digest(p),
            "issued_ns": 20,
            "storage": {
                "controller": {
                    "initial": 30,
                    "protected": 12,
                    "settlement": report,
                    "limit": 100,
                }
            },
            "bounded": {},
            "scope": {"clock": p["clock"], "stage": "recovery"},
            "slots": {},
            "cut": {
                "assessment": report["assessment"],
                "settlement": digest(report),
                "diagnostic_nominal": report["nominal"],
                "retained": {"controller": 27},
            },
        }
        extension.capacity(p, doc)
        bounded = p | {"expires_ns": 50, "binding": digest("inventory")}
        cap = {
            "purpose": "capacity",
            "binding": bounded["binding"],
            "pricing": "bounded",
            "code": "new",
            "clock": p["clock"],
            "allocation": digest(bounded),
            "issued_ns": 20,
            "expires_ns": 45,
            "storage": doc["storage"],
        }
        extension.capacity(bounded, cap)
        with self.assertRaises(ValueError):
            extension.capacity(bounded, cap | {"expires_ns": 51})
        doc["storage"]["controller"]["limit"] = 101
        with self.assertRaises(ValueError):
            extension.capacity(p, doc)
        doc["storage"]["controller"]["limit"] = 100
        doc["cut"]["retained"]["controller"] = 24
        with self.assertRaises(ValueError):
            extension.capacity(p, doc)
