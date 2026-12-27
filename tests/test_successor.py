"""Fresh development trust anchors, a single interrupted group and a two-core host."""

import shutil
import sqlite3
import subprocess
import unittest
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from aai.design import read_design
from aai.fleet import (
    authority,
    budget,
    controller,
    graph,
    legacy,
    policy,
    storage,
    successor,
)
from aai.journal import Journal, encode
from aai.lineage import digest

N = 10**9
T = 1600000000 * N
END = T + 3600 * N
NS = "development"
WORKER, PREP, CONTROL, CUSTODY, RESTORE = map(digest, range(5))
BOOTS = {h: digest([h]) for h in (WORKER, PREP, CONTROL)}
JOBS = graph.compile_plan(True)
FIRST = next(iter(JOBS.values()))
MEMBER = FIRST["member"]
PRICE = {"memory": 2**30, "scratch": 2**28, "bandwidth": 10000}


def machines(runtime, admission, keys, code=None):
    hosts = {}
    for identity, role in zip(
        (WORKER, PREP, CONTROL, CUSTODY, RESTORE),
        ("worker", "preparer", "controller", "custody", "restore"),
    ):
        h = hosts[identity] = {
            "role": role,
            "provider": "oracle" if role == "controller" else "google",
            "protected": True,
            "paid": False,
            "held": False,
            "until_ns": END,
            "storage": 2**33,
            "funding": digest("grant"),
            "protection": digest("stop"),
        }
        if role in ("preparer", "worker", "restore"):
            h.update(
                width=2, runtimes=[runtime], **{k: 2 * v for k, v in PRICE.items()}
            )
        if role == "preparer":
            h.update(root="/example/prepare", runtimes=[runtime, digest("other build")])
    permit = dict(
        purpose="activation",
        stage="preparation",
        profile=authority.PROFILE,
        policy=authority.POLICY,
        approved=True,
        paid=False,
        stops_verified=True,
        run=digest("generated"),
        plan=digest(JOBS),
        code=code or digest("old-release"),
        namespace=NS,
        from_ns=T - 1,
        until_ns=T + 100 * N,
        prepare_until_ns=END - 1,
        hard_ns=END,
        close_ns=N,
        rpc_ns=N,
        max_work_ns=100 * N,
        max_collection_ns=20 * N,
        max_lease_ns=30 * N,
        dispatcher_uid=4001,
        policy_uid=4002,
        hosts=hosts,
        **keys,
    )
    binding = authority.binding(permit)
    clock = dict(
        design="AAI-A-1.0",
        activation=digest(permit),
        start_ns=T,
        deadline_ns=T + 120 * 3600 * N,
        **{k: permit[k] for k in ("profile", "policy", "run", "hard_ns", "close_ns")},
    )
    proof = dict(
        **binding, purpose="binding", clock=clock, inventory=digest("test"), boots=BOOTS
    )
    volumes = {
        b: {"initial": 1000, "protected": 1000, "limit": 2**32}
        for b in ["controller", *BOOTS.values()]
    }

    def slot(identity, cpu):
        trial = dict(
            namespace=NS,
            boot=BOOTS[identity],
            start_ns=T + 1,
            end_ns=T + N,
            combined_peak_bytes=10,
            width=1,
            **PRICE,
            limits=PRICE,
        )
        charge = {"retained": 512, "temporary": 2048}
        env = dict(**PRICE, trial=digest(trial), controller=charge, worker=charge)
        isolation = {
            "uid": 5000 + cpu,
            "mount": digest([identity, cpu]),
            "dedicated": True,
            "services_visible": False,
            "credential": digest([cpu, identity]),
            "denial_test": digest("denied"),
        }
        return dict(
            **PRICE,
            host_id=identity,
            boot=BOOTS[identity],
            cpu=cpu,
            core=f"0/{cpu}",
            root=f"/lanes/{identity}/{cpu}",
            role="cpu",
            threads=1,
            provider=NS,
            protected=True,
            held=False,
            paid=False,
            lease_ns=30 * N,
            until_ns=END,
            runtime=runtime,
            members={MEMBER: runtime},
            envelopes={FIRST["profile"]: env},
            profiles={},
            releases={},
            stratum=None,
            trial=trial,
            isolation=isolation,
        )

    overheads = {
        "close": {
            "phase": "close",
            "namespace": NS,
            "pending": 1,
            "slower_ppm": 1200000,
            "observed_ns": N,
            "start_ns": T + N,
            "end_ns": T + 2 * N,
        }
    }
    cap = dict(
        **binding,
        purpose="capacity",
        clock=clock,
        binding=digest(proof),
        protected=True,
        paid=False,
        issued_ns=T + 3 * N,
        expires_ns=END - 1,
        pricing="bounded",
        admissions={MEMBER: admission},
        slots={"legacy": slot(WORKER, 0)},
        storage={k: volumes[k] for k in ("controller", BOOTS[WORKER])},
        overheads=overheads,
        measurements=digest("assay"),
        protection=digest("stops"),
    )
    facts = {}
    for h, boot in BOOTS.items():
        facts[h] = {
            "boot": boot,
            "protected": True,
            "paid": False,
            "held": False,
            "until_ns": END,
            "protection": hosts[h]["protection"],
            "funding": hosts[h]["funding"],
            "trial": digest("capacity"),
            "observed_ns": T + 8 * N,
            "affinity": [0, 1, 2, 3],
            "quota_milli": 2000,
            "cores": {str(i): [0, i % 2, [i % 2, i % 2 + 2]] for i in range(4)},
            "limits": {k: 2 * v for k, v in PRICE.items()},
            "reserve": PRICE,
            "services": [1],
            "sizing_resume_ns": END - 2 * N,
        }
    resources = {
        "phase": "diagnosis",
        "approved": True,
        "paid": False,
        "protected": True,
        "issued_ns": T + 10 * N,
        "until_ns": END - 5 * N,
        "slots": dict(**cap["slots"], side=slot(PREP, 0)),
        "hosts": facts,
        "overheads": overheads,
        "admissions": cap["admissions"],
        "storage": {k: v for k, v in volumes.items() if k != BOOTS[CONTROL]},
        "retained": {},
        "verification": dict(
            **PRICE,
            readonly=True,
            writer=False,
            signing=False,
            threads=1,
            denial_test=digest("mount"),
            cores=[0],
            retained=65536,
            temporary=65536,
        ),
    }
    for seat in resources["slots"].values():
        facts[seat["host_id"]]["trial"] = digest(seat["trial"])
    facts[CONTROL]["trial"] = digest(resources["verification"])
    resources["windows"] = {
        FIRST["profile"]: {"work_ns": 10 * N, "collection_ns": 3 * N, "transfer_ns": N}
    }
    return permit, proof, cap, resources


class Transition(unittest.TestCase):
    def test_isolation(self):
        p, b, c, r = machines(digest("cpu"), digest("case"), {})

        def place(res):
            return successor.placement(p, b, c, res, T + 11 * N)

        layout = place(r)
        self.assertEqual(layout["affinity"]["side"], (0,))
        self.assertEqual(layout["verification"]["cores"], (0,))
        for key, value in (
            ("services", [2]),
            ("services", [0, 1, 2, 3]),
            ("quota_milli", 1000),
        ):
            bad = deepcopy(r)
            bad["hosts"][PREP][key] = value
            with self.assertRaises(ValueError):
                place(bad)
        bad = deepcopy(r)
        bad["hosts"][CONTROL]["services"] = [0, 1, 2, 3]
        with self.assertRaises(ValueError):
            place(bad)
        bad = deepcopy(r)
        bad["slots"]["side"]["isolation"]["uid"] = p["dispatcher_uid"]
        with self.assertRaises(ValueError):
            place(bad)
        bad = deepcopy(r)
        bad["slots"]["side"]["members"][MEMBER] = digest("other build")
        with self.assertRaises(ValueError):
            place(bad)
        bad = deepcopy(r)
        bad["storage"]["controller"]["protected"] -= 1
        with self.assertRaises(ValueError):
            place(bad)
        with self.assertRaises(ValueError):
            policy.check_slots(p, b, r["slots"])
        # Place the same admission on a second executor whose old permit
        # only listed a different build. The unsigned plan needs explicit
        # measurements for the additional runtime on this particular boot.
        alt, boot = digest("other executor"), digest("other boot")
        future, single = deepcopy(p), deepcopy(r)
        future["hosts"][alt] = {
            **p["hosts"][WORKER],
            "runtimes": [digest("other build")],
        }
        future_proof = {
            **b,
            "activation": digest(future),
            "clock": {**b["clock"], "activation": digest(future)},
            "boots": {**b["boots"], alt: boot},
        }
        original = {
            **c,
            "activation": digest(future),
            "clock": future_proof["clock"],
            "binding": digest(future_proof),
        }
        extra = deepcopy(single["slots"]["legacy"])
        extra.update(host_id=alt, boot=boot, root="/other")
        extra["isolation"].update(
            credential=digest("new cred"), mount=digest("new mount")
        )
        extra["trial"]["boot"] = boot
        pin = digest(extra["trial"])
        extra["envelopes"][FIRST["profile"]]["trial"] = pin
        single["slots"]["more"] = extra
        single["hosts"][alt] = {**single["hosts"][WORKER], "boot": boot, "trial": pin}
        single["storage"][boot] = single["storage"][BOOTS[WORKER]]
        with self.assertRaisesRegex(ValueError, "additional runtime"):
            successor.placement(future, future_proof, original, single, T + 11 * N)
        single["hosts"][alt]["builds"] = {
            extra["runtime"]: {
                "boot": boot,
                "runtime": extra["runtime"],
                "trial": pin,
                "qualified": True,
                "approved": True,
                "executable": digest(1),
                "environment": digest(2),
                "readback": digest(3),
            }
        }
        more = successor.placement(future, future_proof, original, single, T + 11 * N)
        self.assertIn("more", more["slots"])
        dual = deepcopy(r)
        side = dual["slots"]["side"]
        extra = deepcopy(side)
        extra.update(cpu=1, core="0/1", root="/lanes/second")
        extra["isolation"].update(
            uid=5002, credential=digest("unique-key"), mount=digest("unique-root")
        )
        dual["slots"]["extra"] = extra
        for slot in (side, extra):
            trial = slot["trial"]
            trial.update(width=2, **{k: 2 * v for k, v in PRICE.items()})
            trial["limits"] = {k: 2 * v for k, v in PRICE.items()}
            slot["envelopes"][FIRST["profile"]]["trial"] = digest(trial)
        facts = dual["hosts"][PREP]
        facts.update(
            services=[], admission_fence=digest("drained"), trial=digest(trial)
        )
        facts["reserve"] = {k: 1 for k in PRICE}
        # Even with admissions fenced, a full-memory allocation leaves no
        # service headroom. The second owner needs a smaller measured partition.
        with self.assertRaises(ValueError):
            place(dual)
        for k in PRICE:
            extra[k] -= 1
            extra["envelopes"][FIRST["profile"]][k] -= 1
        self.assertEqual(len(place(dual)["slots"]), 3)
        dual["hosts"][PREP]["sizing_resume_ns"] = dual["until_ns"]
        with self.assertRaises(ValueError):
            place(dual)

    def test_archive(self):
        from aai.admission import generated
        from aai.worker import Worker

        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        folder = root / "fleet"
        folder.mkdir(mode=0o700)
        keypins = {}

        def openssl(*cmd):
            return subprocess.check_output(["openssl", *cmd], stderr=subprocess.PIPE)

        for k in ("operator", "policy"):
            openssl("genpkey", "-algorithm", "ED25519", "-out", root / k)
            pub = openssl("pkey", "-in", root / k, "-pubout")
            (folder / f"{k}.pem").write_bytes(pub)
            keypins[k + "_sha256"] = sha256(pub).hexdigest()

        def sign(name, doc, k="operator"):
            path = folder / f"{name}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(encode(doc))
            signature = openssl(
                "pkeyutl", "-sign", "-rawin", "-inkey", root / k, "-in", path
            )
            path.with_suffix(".sig").write_bytes(signature)
            return encode(doc), signature

        # A separate development release omits the transition adapter itself.
        # Its scientific code is identical, but its signed execution hash differs.
        release = root / "predecessor"
        shutil.copytree(
            "src/aai",
            release / "src/aai",
            ignore=shutil.ignore_patterns("__pycache__", "legacy.py", "successor.py"),
        )
        shutil.copytree("design", release / "design")
        source = release / "src/aai"
        old = digest(
            [
                budget.producer(),
                {
                    str(p.relative_to(source)): sha256(p.read_bytes()).hexdigest()
                    for p in source.rglob("*.py")
                },
            ]
        )
        (folder / "controller.lock").touch()
        case = generated("M1", "collegemsg")
        p, b, c, r = machines(digest(case.decision["runtime"]), case.key, keypins, old)
        lanes = policy._lanes(p, b, c)
        sign("activation", p)
        sign("binding", b)
        sign("capacity", c)
        sign("lanes", lanes, "policy")
        j = Journal(root, NS, create=True)
        clock = encode(b["clock"])
        (j.base / "clock").write_bytes(j.sign(clock) + clock)
        reader = Worker(read_design(), case, j)
        key = FIRST["key"]
        u = reader.units[key]
        pin = {}
        save = j.save

        def interrupt(unit, group, *args, **kwargs):
            pin[group] = save(unit, group, *args, **kwargs)
            raise KeyboardInterrupt

        with patch.object(j, "save", interrupt), self.assertRaises(KeyboardInterrupt):
            reader.execute(u)
        self.assertEqual(list(pin), FIRST["groups"][:1])
        db = sqlite3.connect(folder / "control.sqlite")
        self.addCleanup(db.close)
        db.executescript(controller.SCHEMA)
        db.execute(
            "insert into control values(?,?,?,?,?)", ("paused", NS, p["code"], None, T)
        )
        for k, t in JOBS.items():
            db.execute(
                "insert into tasks values(?,?,?,?,?,null)",
                (k, "waiting" if t["parents"] else "ready", 0, T, encode(t["groups"])),
            )
        db.commit()
        with controller.readonly(folder / "control.sqlite", lanes, JOBS) as view:
            cut = view.cut()
        slot = c["slots"]["legacy"]
        offer = {
            "key": key,
            "work_ns": 10 * N,
            "stop": T + 14 * N,
            "collection_ns": 3 * N,
        }
        wave = dict(
            **authority.binding(p),
            purpose="wave",
            sequence=1,
            units="ns",
            approved=True,
            cut=cut,
            cut_id=digest(cut),
            issued_ns=T + 4 * N,
            expires_ns=T + 14 * N,
            evidence=digest(c),
            reserve_ns=N,
            scope={
                "clock": b["clock"],
                "stage": "diagnosis",
                "namespace": NS,
                "version": p["code"],
            },
            bounded={"keys": [key], "stop_ns": offer["stop"]},
            wave={"legacy": offer},
            **{k: c[k] for k in ("slots", "overheads", "admissions", "storage")},
        )
        identity = digest(wave)
        sign("decisions/" + identity, wave, "policy")
        grant = dict(
            token="trial",
            generation=1,
            namespace=NS,
            code=p["code"],
            task=FIRST,
            lane="legacy",
            decision=identity,
            authority=identity,
            sequence=1,
            cut_id=digest(cut),
            decision_until=wave["expires_ns"],
            admission=case.key,
            placement=controller._placement(slot),
            charge=storage.charge(slot, FIRST),
            stop=offer["stop"],
            collect_until=T + 17 * N,
            **{k: slot[k] for k in ("cpu", "boot", "runtime", "lease_ns")},
        )
        receipt = {
            "token": "trial",
            "generation": 1,
            "grant": digest(grant),
            "at": T + 6 * N,
            "written_ns": T + 6 * N + 1,
            "error": "KeyboardInterrupt",
            "interruption": True,
        }
        with db:
            db.execute(
                "insert into approvals values(?,?,?)", (1, identity, encode(wave))
            )
            db.execute(
                "update tasks set generation=1,remaining=? where id=?",
                (encode(FIRST["groups"][1:]), key),
            )
            db.execute(
                "insert into attempts values(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "trial",
                    key,
                    1,
                    "legacy",
                    encode(grant),
                    T + 5 * N,
                    T + 14 * N,
                    "interrupted",
                    None,
                    encode(receipt),
                    encode(pin),
                    None,
                    T + 7 * N,
                ),
            )
        with patch("aai.admission.generated", return_value=case):
            prior = legacy.snapshot(root)[3]
            self.assertEqual(prior["retained"]["controller"], 2560)
            r["retained"] = prior["retained"]
            new = {
                "namespace": NS,
                "run": p["run"],
                "code": budget.code(),
                "prior": prior,
                "resources": r,
                "predecessor_source": legacy.source_pin(release),
                "approved": True,
                "paid": False,
                "purpose": "n03-transition-v2",
            }
            one = sign("successor", new)
            two = sign(
                "placement",
                {
                    "approved": True,
                    "purpose": "n03-placement-v2",
                    "transition": digest(new),
                    "code": new["code"],
                    "namespace": NS,
                    "run": p["run"],
                    "placement": digest(r),
                },
                "policy",
            )
            with patch.object(successor.time, "time_ns", return_value=T + 11 * N):
                result = successor.authorize(
                    root, *one, *two, source=release, timeout=30
                )
                self.assertEqual(len(result["slots"]), 2)
                with self.assertRaises(ValueError):
                    successor.authorize(root, *one, two[0], one[1])
                with db:
                    db.execute("update tasks set generation=2 where id=?", (key,))
                with self.assertRaisesRegex(ValueError, "obligation"):
                    successor.authorize(root, *one, *two)
        packet = j.path(u, 0)
        data = packet.read_bytes()
        packet.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        with self.assertRaisesRegex(ValueError, "authentication"):
            legacy.readback(reader, u, pin, {})
