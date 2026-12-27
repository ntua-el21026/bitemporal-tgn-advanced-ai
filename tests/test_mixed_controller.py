"""Versioned full-controller observation and disposition regressions."""

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from aai.admission import generated
from aai.design import read_design
from aai.fleet import bridge, capsule, continuation, controller, legacy
from aai.journal import Journal
from aai.lineage import digest

# These are executed only after importing the actual predecessor release.
_EXPORT = """
from aai.admission import generated
from aai.fleet import capsule
from aai.plan import plan
from aai.worker import Worker
study=read_design()
j=Journal(root,"development",create=True)
reports={}
for dataset in ("collegemsg","mooc"):
    case=generated("M1",dataset)
    reader=Worker(study,case,j)
    member=dataset+"/M1/27611"
    units=[u for u in plan(study).values() if u.member==member]
    if dataset=="collegemsg":
        needed={next(u.key for u in units if u.family==family and
                     u.regime=="independent/lower" and u.arrival_seed==7614)
                for family in ("isolated","dense")}
        capsule.seal(root,case)
    else:
        needed={next(u.key for u in units if u.family==family)
                for family in ("one_factor","catalog","intervention")}
    for u in reversed(units):
        if u.key in needed:
            needed.update(u.parents)
    cache={}
    for u in units:
        if u.key not in needed:
            continue
        if u.family=="isolated":
            reader.execute(u,[1])
        else:
            reader.execute(u)
        series=reader.read(u,cache,partial=True)
        reports[u.key]=export(reader,u,series.pins,cache)
print(json.dumps(reports))
"""


def _records(work):
    base = os.getenv("AAI_V1_RELEASE")
    if base:
        source = Path(base)
    else:
        source = work / "source"
        source.mkdir(mode=0o700)
        revision = "87343cad965e7bab721b1bc1536d5b0b245f7fa2"
        data = subprocess.check_output(
            ["git", "archive", revision, "--", "src/aai", "design"]
        )
        subprocess.run(["tar", "-xf", "-", "-C", source], input=data, check=True)
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("PYTHON", "AAI_SCAN_")) or k == "PYTHONHASHSEED"
    }
    out = work / "previous"
    out.mkdir(mode=0o700)
    harness = """
from pathlib import Path
import sys
source,root=map(Path,sys.argv[1:])
sys.path.insert(0,str(source/"src"))
__package__="aai.fleet"
"""
    data = subprocess.run(
        [sys.executable, "-sPB", "-", source, out],
        input=(harness + Path(legacy.__file__).read_text() + _EXPORT).encode(),
        env=env,
        cwd=source,
        stdout=subprocess.PIPE,
        timeout=120,
        check=True,
    )
    return out, json.loads(data.stdout)


class Mixed(unittest.TestCase):
    def test_registered_families(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            old, records = _records(work)
            journal = Journal(work, "development", create=True)
            prior = {"comparison": records, "records": digest(records)}
            study = read_design()
            readers = {}
            for dataset in ("collegemsg", "mooc"):
                case = generated("M1", dataset)
                readers[dataset + "/M1/27611"] = bridge.BridgeWorker(
                    study, case, journal, old, records
                )
            proof = bridge.qualify(prior, readers)
            doc = {"prior": prior, "namespace": "development", "bridge": proof}
            # Re-envelope the old volumes under the new authority exactly once.
            from aai.fleet.transport import ledger, relay

            source = Journal(old, "development")
            for key, record in records.items():
                unit = readers[record["member"]].units[key]
                relay(source, journal, "immutable/" + record["admission"])
                ledger(source, journal, unit)
                for i, _, _ in record["groups"]:
                    relay(
                        source, journal, source.path(unit, i).relative_to(source.base)
                    )
            seen = set()
            for old_reader in readers.values():
                case = old_reader.case
                worker = bridge.BridgeWorker(
                    study, case, journal, work, records, transition=doc
                )
                journal.seed(case, create=True)
                cache = {}
                for key in worker.original:
                    unit = worker.units[key]
                    seen.add(unit.family)
                    result = worker.read(unit, cache, partial=True)
                    self.assertEqual(records[key]["seal"], result.seal)
                    if unit.family == "isolated":
                        worker.execute(unit, [2])
                        combined = worker.read(unit, partial=True)
                        self.assertEqual(list(combined.pins), [1, 2])
                        self.assertEqual(combined.pins[1], result.pins[1])
                        with self.assertRaisesRegex(ValueError, "already owned"):
                            worker.execute(unit, [1])
            self.assertEqual(
                seen,
                {
                    "controls",
                    "original",
                    "isolated",
                    "dense",
                    "catalog",
                    "one_factor",
                    "intervention",
                },
            )
            pin = next(
                r["admission"]
                for r in records.values()
                if r["member"].startswith("collegemsg/")
            )
            row = capsule.manifest(source, pin)
            restored = capsule._restore(
                source, pin, row, new_clock={"development": True}
            )
            self.assertEqual(
                digest(restored.decision["live"]), digest(row["decision"]["live"])
            )
            self.assertNotEqual(restored.key, pin)
            print("native comparisons", len(records), "families", sorted(seen))

    def test_terminal_variants(self):
        base = {
            "started": 1,
            "expires": 5,
            "ended": 8,
            "output": b"null",
            "beat": None,
            "receipt": None,
            "status": "expired",
            "reason": "lease lapsed before start",
        }
        grant = {"stop": 9, "collect_until": 12}
        wave = {"issued_ns": 1, "expires_ns": 8}
        self.assertEqual(legacy._disposition(base, grant, wave), {})
        transfer = base | {
            "status": "interrupted",
            "reason": "transfer stopped before issue",
        }
        self.assertEqual(legacy._disposition(transfer, grant, wave), {})
        result = {1: digest("position")}
        lost = transfer | {
            "receipt": json.dumps(
                {"error": "lease lost", "interruption": True, "fence_ns": 5}
            ),
            "output": json.dumps(result),
            "reason": None,
        }
        self.assertEqual(legacy._disposition(lost, grant, wave), result)
        for row in (
            base | {"output": json.dumps(result)},
            lost | {"expires": 6},
            transfer | {"beat": b"x"},
        ):
            with self.assertRaises(ValueError):
                legacy._disposition(row, grant, wave)

    def test_retirement(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.executescript(controller.SCHEMA)
            with db:
                db.execute(
                    "insert into control values('paused','development','old',null,1)"
                )
            doc = {"anchor": digest(legacy._tables(db)), "prior": {"code": "old"}}
            with db:
                continuation._fence(db, doc)
            with db:
                continuation._fence(db, doc)
            self.assertEqual(digest(legacy._tables(db)), doc["anchor"])
            with self.assertRaisesRegex(sqlite3.IntegrityError, "retired"), db:
                db.execute("update control set mode='running'")
            with (
                self.assertRaisesRegex(ValueError, "different committed successor"),
                db,
            ):
                continuation._fence(db, doc | {"candidate": "other"})

    def test_positions(self):
        from aai.fleet import graph
        from aai.journal import encode

        jobs = graph.compile_plan(True)
        isolated = next(t for t in jobs.values() if t["family"] == "isolated")
        k = isolated["key"]
        original = isolated["unit"]
        keys = {key: t for key, t in jobs.items() if not t["exclusive"]}
        old = {
            t["unit"]: {
                "groups": [
                    [i, digest([key, i]), digest(i)]
                    for i in (t["groups"][:1] if key == k else t["groups"])
                ]
            }
            for key, t in keys.items()
        }
        prior = {
            "comparison": old,
            "generations": dict.fromkeys(keys, 1),
            "done": {name: digest(name) for name in keys if name != k},
        }
        group = isolated["groups"][-1]
        doc = {"prior": prior, "namespace": "development", "code": "current"}
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.executescript(controller.SCHEMA)
            with db:
                for key in keys:
                    db.execute(
                        "insert into tasks values(?,'accepted',?,0,?,null)",
                        (key, 2 if key == k else 1, encode([])),
                    )
                grant = {
                    "token": "child",
                    "generation": 2,
                    "task": isolated | {"groups": [group]},
                    "code": "current",
                    "namespace": "development",
                    "lane": "L",
                    "stop": 7,
                    "collect_until": 9,
                    "decision_until": 7,
                }
                receipt = {
                    "grant": digest(grant),
                    "token": "child",
                    "generation": 2,
                    "at": 3,
                    "written_ns": 4,
                    "error": None,
                    "interruption": False,
                }
                db.execute(
                    "insert into attempts values(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        "child",
                        k,
                        2,
                        "L",
                        encode(grant),
                        2,
                        7,
                        "accepted",
                        None,
                        encode(receipt),
                        encode({group: digest("new")}),
                        None,
                        8,
                    ),
                )
            positions, _ = continuation._positions(db, doc, jobs)
            self.assertEqual(len(positions[original]), 2)
            with self.assertRaisesRegex(ValueError, "noncontiguous"), db:
                db.execute(
                    "update attempts set output=?", (encode({1: digest("overlap")}),)
                )
                continuation._positions(db, doc, jobs)

    def test_detached_placements(self):
        from hashlib import sha256
        from types import SimpleNamespace
        from unittest.mock import patch

        from test_successor import machines

        from aai.fleet import authority, policy, transport
        from aai.journal import encode
        from aai.recovery import detached

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            journal = Journal(root, "development", True)
            primary = SimpleNamespace(root=root, journal=journal)
            keys = {}
            public = {}
            for role in ("operator", "policy"):
                key = root / role
                subprocess.run(
                    ["openssl", "genpkey", "-algorithm", "ED25519", "-out", key],
                    check=True,
                )
                public[role] = subprocess.check_output(
                    ["openssl", "pkey", "-pubout", "-in", key]
                )
                keys[role + "_sha256"] = sha256(public[role]).hexdigest()

            def placement(folder, permit, proof, cap):
                folder.mkdir(parents=True, mode=0o700)
                for role, raw in public.items():
                    (folder / (role + ".pem")).write_bytes(raw)

                def sign(name, doc, role="operator"):
                    path = folder / (name + ".json")
                    path.parent.mkdir(exist_ok=True)
                    path.write_bytes(encode(doc))
                    path.with_suffix(".sig").write_bytes(
                        subprocess.check_output(
                            [
                                "openssl",
                                "pkeyutl",
                                "-sign",
                                "-inkey",
                                root / role,
                                "-rawin",
                                "-in",
                                path,
                            ]
                        )
                    )

                lanes = policy._lanes(permit, proof, cap)
                sign("activation", permit)
                sign("binding", proof)
                sign("measurements/" + digest(cap), cap)
                sign("placements/" + digest(lanes), lanes, "policy")
                sample = {
                    "phase": "approval",
                    "placement": digest(lanes),
                    "evidence": digest(cap),
                }
                transport.send(
                    journal.base / "approval" / digest(cap), journal.secret, sample
                )
                return sample

            old, proof, cap, _ = machines(digest("cpu"), digest("accepted"), keys)
            sample = placement(journal.base / "predecessor", old, proof, cap)
            prior = {
                "clock": proof["clock"],
                "code": old["code"],
                "activation": digest(old),
                "proof": digest(proof),
                "versions": [digest(cap)],
                "placements": {digest(cap): digest(sample)},
            }
            successor = old | {
                "code": digest("successor"),
                "continuation": {
                    "previous_clock": proof["clock"],
                    "milestone_ns": proof["clock"]["deadline_ns"],
                    "issued_ns": proof["clock"]["start_ns"],
                    "funding_until_ns": old["hard_ns"],
                    "protection_until_ns": old["hard_ns"],
                    "evidence": digest("renewed"),
                    "predecessor_code": old["code"],
                },
            }
            clock = authority.amended_clock(successor)
            new = proof | authority.binding(successor) | {"clock": clock}
            current = (
                cap
                | authority.binding(successor)
                | {"clock": clock, "binding": digest(new)}
            )
            sample2 = placement(root / "fleet", successor, new, current)
            with closing(sqlite3.connect(root / "fleet/control.sqlite")) as db, db:
                db.execute("create table attempts(grant)")
                db.executemany(
                    "insert into attempts values(?)",
                    [(encode({}),), (encode({"standing": sample2["placement"]}),)],
                )
            with patch.object(
                continuation, "load", return_value={"prior": prior, "clock": clock}
            ):
                restored = detached._placements(primary, clock, {digest(cap)})
                self.assertEqual(
                    restored, prior["placements"] | {digest(current): digest(sample2)}
                )
                prior["placements"][digest(cap)] = digest("substituted")
                with self.assertRaisesRegex(
                    ValueError, "changed historical placement samples"
                ):
                    detached._placements(primary, clock, {digest(cap)})
