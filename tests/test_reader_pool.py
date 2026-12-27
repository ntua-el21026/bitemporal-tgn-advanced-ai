"""Independent generated returns through the durable production capture path."""

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from aai import admission
from aai.fleet import capsule, capture, standing
from aai.fleet.__main__ import enroll
from aai.fleet.agent import Agent
from aai.fleet.controller import Controller
from aai.fleet.rehearsal import rehearsal_slots
from aai.fleet.verification import _core
from aai.journal import atomic, encode
from aai.lineage import digest
from aai.recovery.host import _ENV
from aai.recovery.store import Store


class CapturedReaders(unittest.TestCase):
    def test_overlap_restart_and_stale_result(self):
        affinity = os.sched_getaffinity(0)
        cpus = list({_core(i): i for i in sorted(affinity)}.values())
        if len(cpus) < 3:
            self.skipTest("writer and two isolated physical cores required")
        self.addCleanup(os.sched_setaffinity, 0, affinity)
        os.sched_setaffinity(0, {cpus[0]})
        self.enterContext(patch.dict(os.environ, _ENV))
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        root, lane = folder / "controller", folder / "lane"
        root.mkdir(mode=0o700)
        lane.mkdir(mode=0o700)
        Store(root, "development", create=True)
        member = admission.generated("M1", "collegemsg")
        capsule.seal(root, member)
        cfg = rehearsal_slots([lane], digest(member.decision["runtime"]))
        slot = cfg["slots"]["lane"]
        bound = {"retained": 2**26, "temporary": 2**26}
        slot.update(
            chunk=1,
            envelopes={
                k: dict(**v, worker=bound, controller=bound)
                for k, v in slot["profiles"].items()
            },
        )
        atomic(root / "fleet/lanes.json", encode(cfg))
        enroll(root, lane.name, True)
        agent = Agent(lane, True)
        self.addCleanup(agent.lock.close)
        volumes = {
            k: {"initial": 0, "limit": 2**31, "protected": 2**20}
            for k in ("controller", slot["boot"])
        }
        terms = {
            "capacity": {"storage": volumes},
            "capture": {
                "memory": 4 << 30,
                "bytes": 2**26,
                "depth": 2,
                "reserve": 2**20,
                "reader_cpus": cpus[1:3],
            },
            "outside": dict.fromkeys(volumes, 0),
        }
        self.enterContext(
            patch.object(
                standing,
                "proposal",
                lambda c, jobs, now: {
                    "wave": {lane: {"key": k} for lane, k in jobs.items()}
                },
            )
        )
        self.enterContext(
            patch.object(
                standing,
                "bind",
                lambda c, g, doc: g.update(
                    stop=slot["until_ns"] - 10**10, collect_until=slot["until_ns"]
                ),
            )
        )

        def controller(create=False):
            c = Controller(root, True, create=create)
            self.addCleanup(c.db.close)
            self.addCleanup(capture.shutdown, c)
            c.standing = terms
            self.enterContext(patch.object(c, "configure"))
            return c

        def events(name):
            return [
                json.loads(d)
                for (d,) in c.db.execute(
                    "select detail from events where event=? order by seq", (name,)
                )
            ]

        def run():
            self.assertTrue(c.schedule())
            self.assertTrue(agent.once())
            c.reconcile()

        def complete():
            end = time.monotonic() + 12
            while c.readback.active and time.monotonic() < end:
                c.readback.epoll.poll(0.1)
                capture.supervise(c)
                if all(ch.response is not None for ch in c.readback.active.values()):
                    break
            self.assertTrue(
                all(ch.response is not None for ch in c.readback.active.values())
            )

        c = controller(True)
        run()
        run()
        self.assertEqual([r["status"] for r in c._pending()], ["captured"] * 2)
        capture.drain(c)
        self.assertEqual(len(c.readback.active), 2, events("reader unavailable"))
        capture.shutdown(c)
        c.db.close()
        c = controller()
        capture.drain(c)
        complete()
        self.assertEqual(len(c.readback.active), 2, events("verification lost"))
        first, second = c._pending()
        self.assertEqual(len({ch.ready for ch in c.readback.active.values()}), 2)
        ch = c.readback.active[first["token"]]
        # A forged pin quarantines this reader. The original observation
        # remains captured and can be reopened by the other reader.
        ch.response["output"] = {k: "a" * 64 for k in ch.response["output"]}
        capture.drain(c)
        self.assertEqual(len(c._pending()), 1)
        self.assertEqual(c._pending()[0]["status"], "captured")
        self.assertTrue(events("verification lost")[-1]["isolation"])
        capture.drain(c)
        complete()
        capture.drain(c)
        self.assertFalse(c._pending())
        results = events("verification")
        self.assertEqual(
            {r["token"] for r in results}, {first["token"], second["token"]}
        )
        self.assertTrue(all(r["detached"] for r in results))
        self.assertEqual(len(events("commit")), 2)
        run()
        capture.drain(c)
        complete()
        self.assertEqual(len(c.readback.active), 1, events("verification lost"))
        capture.drain(c)
        self.assertGreater(events("verification")[-1]["reused_bytes"], 0)
        # A dropped channel neither accepts the result nor disables its peer.
        capture.shutdown(c)
        run()
        capture.drain(c)
        (lost,) = c.readback.active.values()
        lost.child.kill()
        lost.child.wait()
        capture.supervise(c)
        self.assertTrue(events("verification lost"))
        self.assertFalse(c.readback.active)
        self.assertEqual(c._pending()[0]["status"], "captured")
        capture.drain(c)
        complete()
        self.assertEqual(len(c.readback.active), 1)
        capture.drain(c)
        self.assertNotEqual(events("verification")[-1]["reader"], lost.spec["name"])
        self.assertFalse(c._pending())
        run()
        capture.drain(c)
        complete()
        (stale,) = c.readback.active.values()
        stale.response["binding"] = "previous generation"
        capture.drain(c)
        self.assertTrue(events("verification lost")[-1]["isolation"])
        self.assertEqual(c._pending()[0]["status"], "captured")
        print("Generated independent reads", events("verification"))

    def test_authentic_negatives(self):
        expected = {1: "a" * 64, 2: "b" * 64}
        rejected = {"3": "transport"}
        answer = {
            "output": {"1": "a" * 64},
            "failed": {"2": "read failure", **rejected},
        }
        result = capture._claims(answer, expected, [1, 2, 3], rejected)
        self.assertEqual(result, ({1: "a" * 64}, {2: "read failure", 3: "transport"}))
        del answer["failed"]["3"]
        with self.assertRaisesRegex(ValueError, "claims"):
            capture._claims(answer, expected, [1, 2, 3], rejected)
