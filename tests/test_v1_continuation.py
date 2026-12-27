"""Cross-version development evidence. Use the actual v1 source release."""

import json
import os
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing
from copy import deepcopy
from pathlib import Path

from aai.admission import generated
from aai.design import read_design
from aai.fleet import bridge, graph
from aai.journal import Journal
from aai.lineage import digest


def fixture(work):
    from legacy_fixture import generate

    if "AAI_COMPARISON" in os.environ:
        path = Path(os.environ["AAI_COMPARISON"])
        return (
            path / "release-87343ca",
            path / "legacy-input",
            json.loads((path / "legacy-output.json").read_bytes()),
        )
    source = work / "release"
    source.mkdir(mode=0o700)
    revision = "87343cad965e7bab721b1bc1536d5b0b245f7fa2"
    with subprocess.Popen(
        ["git", "archive", revision, "--", "src/aai", "design"], stdout=subprocess.PIPE
    ) as archive:
        subprocess.run(
            ["tar", "-xf", "-", "-C", source], stdin=archive.stdout, check=True
        )
        if archive.wait() != 0:
            raise RuntimeError("v1 archive unavailable")
    root = work / "previous"
    return source, root, generate(source, root)


class Versions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        cls.work = Path(temp.name)
        cls.source, cls.old, cls.data = fixture(cls.work)

    def test_interrupted_prefix(self):
        study = read_design()
        journal = Journal(self.work, "development", create=True)
        for model in ("M1", "M2"):
            case = generated(model, "mooc")
            key = f"mooc/{model}/27611:controls:no_delay:-:-"
            reader = bridge.BridgeWorker(
                study, case, journal, self.old, self.data["units"]
            )
            u = reader.units[key]
            series = reader.read(u, partial=True)
            record = reader.original[key]
            self.assertEqual(len(series.pins), 1)
            self.assertNotEqual(case.key, record["admission"])
            self.assertNotEqual(reader.version, record["version"])
            print(
                model,
                "verified old prefix",
                series.seal,
                "new proof",
                reader.proofs[key],
                "next group and operands",
                record["next"],
            )
            bad = deepcopy(self.data["units"])
            bad[key]["groups"][0][2] = digest("corrupt")
            changed = bridge.BridgeWorker(study, case, journal, self.old, bad)
            with self.assertRaisesRegex(ValueError, "native operands"):
                changed.read(u, partial=True)

    def test_delivery(self):
        import secrets
        import shutil
        import time
        from contextlib import contextmanager
        from unittest.mock import patch

        import test_successor as fixture

        from aai.fleet import (
            authority,
            budget,
            controller,
            handoff,
            legacy,
            packages,
            policy,
            storage,
        )
        from aai.journal import encode

        old = self.work / "archive"
        target = self.work / "controller"
        lane = self.work / "lane"
        service = self.work / "delegate"
        for root in (old, target, lane, service):
            root.mkdir(mode=0o700)
        shutil.copytree(self.old / "n03", old / "n03")
        folder = old / "fleet"
        folder.mkdir(mode=0o700)
        (folder / "controller.lock").touch()
        keys = {}

        def openssl(*cmd):
            return subprocess.check_output(["openssl", *cmd], stderr=subprocess.PIPE)

        def sign(name, doc, role="operator"):
            path = folder / f"{name}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(encode(doc))
            signature = openssl(
                "pkeyutl", "-sign", "-rawin", "-inkey", keys[role], "-in", path
            )
            path.with_suffix(".sig").write_bytes(signature)
            return encode(doc), signature

        from hashlib import sha256

        keypins = {}
        for role in ("operator", "policy"):
            path = keys[role] = (service if role == "policy" else self.work) / (
                role + ".key"
            )
            openssl("genpkey", "-algorithm", "ED25519", "-out", path)
            pub = openssl("pkey", "-in", path, "-pubout")
            (folder / f"{role}.pem").write_bytes(pub)
            keypins[role + "_sha256"] = sha256(pub).hexdigest()
        from aai.fleet import transport
        from aai.recovery.host import _boot

        jobs = graph.compile_plan(True)
        case = generated("M1", "collegemsg")
        study = read_design()
        records = {
            k: row
            for k, row in self.data["units"].items()
            if row["member"] == fixture.MEMBER
        }
        source = records[fixture.FIRST["key"]]
        t = time.time_ns() - 100 * fixture.N
        n = fixture.N
        with (
            patch.object(fixture, "T", t),
            patch.object(fixture, "END", t + 3600 * n),
            patch.object(fixture, "BOOTS", fixture.BOOTS | {fixture.WORKER: _boot()}),
        ):
            permit, proof, cap, res = fixture.machines(
                source["runtime"], source["admission"], keypins, self.data["code"]
            )
        self.assertNotEqual(case.key, source["admission"])
        slot = cap["slots"]["legacy"]
        env = next(iter(slot["envelopes"].values()))
        slot["envelopes"] = {jobs[k]["profile"]: env for k in records}
        sign("activation", permit)
        sign("binding", proof)
        sign("capacity", cap)
        lanes = policy._lanes(permit, proof, cap)
        sign("lanes", lanes, "policy")
        j = Journal(old, "development")
        clock = encode(proof["clock"])
        (j.base / "clock").write_bytes(j.sign(clock) + clock)
        with closing(sqlite3.connect(folder / "control.sqlite")) as db:
            db.executescript(controller.SCHEMA)
            with db:
                db.execute(
                    "insert into control values(?,?,?,?,?)",
                    ("paused", "development", permit["code"], None, t),
                )
                for k, task in jobs.items():
                    db.execute(
                        "insert into tasks values(?,?,?,?,?,null)",
                        (
                            k,
                            "waiting" if task["parents"] else "ready",
                            0,
                            t,
                            encode(task["groups"]),
                        ),
                    )
            attempts = [next(iter(records.items())), *records.items()]
            for seq, (key, rec) in enumerate(attempts, 1):
                generation = 2 if seq == 2 else 1
                task = jobs[key]
                issued = t + (4 + seq * 13) * n
                stop = issued + 10 * n
                with controller.readonly(
                    folder / "control.sqlite", lanes, jobs
                ) as old_view:
                    cut = old_view.cut()
                offer = {
                    "key": key,
                    "work_ns": 10 * n,
                    "stop": stop,
                    "collection_ns": 3 * n,
                }
                wave = dict(
                    **authority.binding(permit),
                    purpose="wave",
                    sequence=seq,
                    units="ns",
                    approved=True,
                    cut=cut,
                    cut_id=digest(cut),
                    issued_ns=issued,
                    expires_ns=stop,
                    evidence=digest(cap),
                    reserve_ns=n,
                    scope={
                        "clock": proof["clock"],
                        "stage": "diagnosis",
                        "namespace": "development",
                        "version": permit["code"],
                    },
                    bounded={"keys": [key], "stop_ns": stop},
                    wave={"legacy": offer},
                    **{
                        k: cap[k]
                        for k in ("slots", "overheads", "admissions", "storage")
                    },
                )
                identity = digest(wave)
                sign("decisions/" + identity, wave, "policy")
                grant = dict(
                    token=str(seq),
                    generation=generation,
                    namespace="development",
                    code=permit["code"],
                    task=task,
                    lane="legacy",
                    decision=identity,
                    authority=identity,
                    sequence=seq,
                    cut_id=digest(cut),
                    decision_until=stop,
                    admission=source["admission"],
                    placement=controller._placement(slot),
                    charge=storage.charge(slot, task),
                    stop=stop,
                    collect_until=stop + 3 * n,
                    **{k: slot[k] for k in ("cpu", "boot", "runtime", "lease_ns")},
                )
                receipt = {
                    "token": str(seq),
                    "generation": generation,
                    "grant": digest(grant),
                    "at": issued + 2 * n,
                    "written_ns": issued + 2 * n + 1,
                    "error": None,
                    "interruption": False,
                }
                output = {row[0]: row[1] for row in rec["groups"]}
                if seq == 1:
                    receipt.update(error="interrupted", interruption=True)
                    output = dict(list(output.items())[:1])
                remaining = [i for i in task["groups"] if i not in output]
                with db:
                    db.execute(
                        "insert into approvals values(?,?,?)",
                        (seq, identity, encode(wave)),
                    )
                    db.execute(
                        "update tasks set state=?,generation=?,remaining=? where id=?",
                        (
                            "ready" if remaining else "accepted",
                            generation,
                            encode(remaining),
                            key,
                        ),
                    )
                    db.execute(
                        "insert into attempts values(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(seq),
                            key,
                            generation,
                            "legacy",
                            encode(grant),
                            issued + n,
                            stop,
                            "interrupted" if remaining else "accepted",
                            None,
                            encode(receipt),
                            encode(output),
                            None,
                            issued + 3 * n,
                        ),
                    )
        prior = legacy.predecessor(
            old, self.source, self.data["source"], 60, compare=True
        )
        self.assertEqual(prior["comparison"], records)
        self.assertEqual(prior["generations"][attempts[0][0]], 2)
        reader = bridge.BridgeWorker(
            study, case, Journal(target, "development", create=True), old, records
        )
        readers = {fixture.MEMBER: reader}
        proof2 = bridge.qualify(prior, readers)
        key = next(k for k, t in jobs.items() if t["family"] == "isolated")
        profile = jobs[key]["profile"]
        res["slots"] = {"legacy": deepcopy(slot)}
        res["storage"].pop(fixture.BOOTS[fixture.PREP])
        res["admissions"] = proof2["admissions"]
        res["retained"] = prior["retained"]
        res["issued_ns"] = time.time_ns()
        res["recovery"] = [{"controller": {"retained": 1024, "temporary": 1024}}]
        res["windows"] = {
            profile: {"work_ns": 60 * n, "collection_ns": 15 * n, "transfer_ns": 20 * n}
        }
        settings = res["slots"]["legacy"]
        settings["envelopes"] = {
            profile: {
                **env,
                "worker": {"retained": 16 << 20, "temporary": 8 << 20},
                "controller": {"retained": 16 << 20, "temporary": 8 << 20},
            }
        }
        settings["root"] = str(lane)
        settings["isolation"]["uid"] = os.getuid()
        res["isolation_probes"] = [
            str(service / "policy.key"),
            str(target / "v2.sqlite"),
            str(keys["operator"]),
        ]
        secret = secrets.token_bytes(32)
        settings["isolation"]["credential"] = sha256(secret).hexdigest()
        (lane / "link.key").write_bytes(secret)
        (lane / "link.key").chmod(0o600)
        statement = {
            "namespace": "development",
            "run": permit["run"],
            "code": budget.code(),
            "prior": prior,
            "bridge": proof2,
            "resources": res,
            "predecessor_source": self.data["source"],
            "approved": True,
            "paid": False,
            "purpose": "n03-transition-v2",
        }
        raw, sig = sign("successor", statement)
        trusted = service / "fleet"
        trusted.mkdir(mode=0o700)
        for k in (*authority.CHAIN, "capacity.json", "capacity.sig"):
            shutil.copyfile(folder / k, trusted / k)
        shutil.copytree(trusted, lane / "fleet")
        response = json.loads(
            subprocess.check_output(
                [os.sys.executable, "-B", "-m", "aai.fleet.handoff", service],
                input=encode({"statement": raw.hex(), "signature": sig.hex()}),
                timeout=30,
            )
        )
        auth = (
            raw,
            sig,
            bytes.fromhex(response["approval"]),
            bytes.fromhex(response["decision"]),
        )

        @contextmanager
        def start():
            with handoff.controller(
                old,
                target,
                auth,
                readers,
                {"legacy": (lane, secret)},
                source=self.source,
                timeout=60,
            ) as writer:
                yield writer

        with self.assertRaisesRegex(RuntimeError, "crash"), start():
            raise RuntimeError("crash after writer fence")
        frame = reader.frame(reader.units[jobs[key]["unit"]])
        queries = {g: len(frame.groups[g]) for g in jobs[key]["groups"]}
        (package,) = packages.partition(jobs, {key: 1}, queries)
        with self.assertRaisesRegex(RuntimeError, "delivery"), start() as writer:
            now = time.time_ns()
            limits = packages.Limits(
                now + 57 * n,
                now + 57 * n,
                now + 70 * n,
                n,
                n,
                2**30,
                1024,
                16 << 20,
                2 << 20,
                8 << 20,
                100,
            )
            grants = writer.reserve({"legacy": (package, limits)}, queries)
            token = grants["legacy"]
            raise RuntimeError("interrupted delivery")
        with start() as writer:
            self.assertEqual(len(writer.accounting()[1]), 1)
            writer.deliver(token)
            writer.deliver(token)
            job = lane / token
            subprocess.run(
                [
                    os.sys.executable,
                    "-B",
                    "-m",
                    "aai.fleet.isolated_lane",
                    "legacy",
                    lane,
                    token,
                ],
                check=True,
                timeout=35,
                env=dict(os.environ, TMPDIR=str(job)),
            )
            receipt = transport.receive(job / "receipt", secret)
            self.assertEqual(len(receipt["result"]["committed"]), 2)
            self.assertNotEqual(
                Journal(job, "development").secret, reader.journal.secret
            )
            self.assertTrue(writer.capture(token))
            self.assertTrue(writer.commit(token, reader))
            head = writer.log.head()
        with start() as writer:
            self.assertEqual(writer.log.head(), head)
            self.assertFalse(writer.commit(token, reader))
            self.assertEqual(
                writer.db.execute("select count(*) from publication").fetchone()[0], 2
            )
            self.assertEqual(
                writer.accounting()[0]["controller"],
                prior["retained"]["controller"] + (16 << 20),
            )
            self.assertTrue(writer.db.execute("select beat from grants").fetchone()[0])
            with self.assertRaisesRegex(ValueError, "publication differs"), writer.db:
                writer.db.execute("update publication set generation=generation+1")
                writer._audit()
            review, summary = bridge.consumption(writer, readers.__getitem__)
            self.assertEqual(len(review.tables), 4)
            self.assertEqual(len(summary["controls"]), 2)
            self.assertEqual(summary["history"], [head[0], head[1].hex()])
            self.assertEqual(len(review.finished), 11)
            print(
                "combined reduction",
                summary["verified"],
                len(review.finished),
                "positions",
            )
            print(
                "old code",
                prior["code"],
                "new code",
                statement["code"],
                "old/new admissions",
                source["admission"],
                case.key,
                "verified imported units",
                len(proof2["records"]),
                "accepted positions",
                receipt["result"]["committed"],
                "retained",
                writer.accounting(),
            )
