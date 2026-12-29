"""Reader-local history, competing eligibility, and protected collection windows."""

import unittest
from types import SimpleNamespace
from unittest.mock import patch

from aai.fleet import capture
from aai.fleet.readback_cache import route_keys


class ReaderAffinity(unittest.TestCase):
    def setUp(self):
        self.c = SimpleNamespace(
            graph={
                key: {"groups": list(range(31)), "parents": []}
                for key in ("first", "second")
            }
        )
        self.pool = SimpleNamespace(
            active={},
            idle={},
            service={},
            prices={},
            failures={},
            blocked=set(),
            available=lambda _, g: g["readers"],
        )
        self.grant = {
            "namespace": "production",
            "readers": ["a", "b"],
            "stop": 100,
            "collect_until": 1500,
            "standing": "epoch",
            "admission": "admission",
            "runtime": "runtime",
            "task": {
                "member": "mooc/M1/1",
                "family": "original",
                "unit": "one",
                "parents": ["first", "second"],
                "groups": list(range(31)),
            },
            "accepted_prefix": 0,
            "chunk": 9,
            "generation": 1,
        }
        self.enterContext(patch.object(capture, "time_ns", return_value=101))

    def observe(self, grant, *, parents=True, prefix=True, removed=()):
        channel = self.pool.idle.setdefault(
            "b",
            SimpleNamespace(
                spec={"name": "b"},
                commitments={},
                index={},
            ),
        )
        channel.response = {
            "elapsed_ns": 710,
            "reconstruction": {
                "removed": list(removed),
                "prefix_groups": 0,
                "parent_groups": 0,
                "parent_retained": parents,
                "prefix_retained": prefix,
            },
        }
        capture._observe(self.pool, self.c, grant, channel, range(9), 750)
        return channel

    def test_intervening_requests_and_retirement(self):
        g = self.grant
        self.observe(g)
        # Another member's activity keeps the reader alive. It does not
        # invalidate the first member's actual commitment.
        other = g | {
            "task": g["task"] | {"unit": "other", "family": "controls", "parents": []}
        }
        ch = self.observe(other, parents=False)
        nxt = g | {"generation": 2, "accepted_prefix": 9, "chunk": 8}
        self.assertEqual(capture._estimate(self.pool, self.c, nxt, "b", ch), (130, 70))
        self.assertEqual(
            capture._matching(self.pool, self.c, {"next": nxt}), {"next": "b"}
        )
        sibling = g | {"task": g["task"] | {"unit": "sibling"}}
        self.assertEqual(
            capture._estimate(self.pool, self.c, sibling, "b", ch), (130, 62)
        )
        self.assertEqual(
            capture._estimate(self.pool, self.c, nxt | {"generation": 3}, "b", ch),
            (210, 62),
        )
        self.observe(other, parents=False, removed=route_keys(g["task"]))
        self.assertEqual(capture._estimate(self.pool, self.c, nxt, "b", ch), (830, 0))

    def test_deadline_and_subset_pressure(self):
        g = self.grant
        self.observe(g)
        urgent = g | {
            "generation": 2,
            "accepted_prefix": 9,
            "chunk": 8,
            "collect_until": 300,
        }
        # Only b can verify the first return in time. Later work must not
        # push that urgent return onto the cold process.
        jobs = {"urgent": urgent, "later": g | {"readers": ["b"]}}
        self.assertEqual(capture._matching(self.pool, self.c, jobs), {"urgent": "b"})
        flexible = g | {"readers": ["a", "b", "c"]}
        jobs = {"free": flexible, "left": g, "right": g}
        plan = capture._matching(self.pool, self.c, jobs)
        self.assertEqual(plan["free"], "c")
        self.assertEqual(set(plan.values()), {"a", "b", "c"})


class ReaderProgress(unittest.TestCase):
    def test_epoll_deadlines_and_free_capacity(self):
        import json

        from aai.fleet.controller import Controller

        second = 10**9
        grant = json.dumps(
            {
                "namespace": "production",
                "stop": 10 * second,
                "collect_until": 20 * second,
            }
        )
        rows = [
            {"grant": grant, "status": "captured", "token": t, "next_ns": None}
            for t in ("a", "b")
        ]
        busy = SimpleNamespace(spec={"name": "r1"}, until=4 * second, response=None)
        pool = SimpleNamespace(
            active={"a": busy}, retry={}, available=lambda *_: ["r1"]
        )
        c = SimpleNamespace(readback=pool, standing={}, _pending=lambda: rows)
        self.assertEqual(Controller.wakeup(c, second, 30 * second), busy.until)
        pool.retry["r2"] = 2 * second
        self.assertEqual(Controller.wakeup(c, second, 30 * second), 2 * second)
        c.standing["renewed_until"] = second + 400_000_000
        self.assertEqual(
            Controller.wakeup(c, second, 30 * second), second + 400_000_000
        )
        pool.available = lambda *_: ["r1", "r2"]
        self.assertEqual(
            Controller.wakeup(c, second, 30 * second), second + 100_000_000
        )
        pool.active.clear()
        self.assertEqual(
            Controller.wakeup(c, second, 30 * second), second + 100_000_000
        )

    def test_transfer_yields_at_lease_or_lost_channel(self):
        now = 10**9
        calls = []
        ch = SimpleNamespace(response=None, until=now + 20_000_000, pending=True)
        pool = SimpleNamespace(
            active={"t": ch},
            epoll=SimpleNamespace(poll=lambda t: calls.append(t) or True),
        )
        c = SimpleNamespace(
            dev=False,
            readback=pool,
            standing={
                "renewed_until": now + 30_000_000,
                "capacity": {"expires_ns": now + 40_000_000},
            },
        )
        row = {"token": "t", "status": "issued", "expires": now, "next_ns": None}
        grants = {"t": {"stop": now + 50_000_000}}
        with (
            patch.object(capture, "time_ns", return_value=now),
            patch.object(
                capture, "supervise", side_effect=lambda _: pool.active.clear()
            ) as supervise,
        ):
            capture._pump(c, pool, [row], grants, now + 50_000_000)
            self.assertFalse(calls)
            row["expires"] += 500_000
            capture._pump(c, pool, [row], grants, now + 50_000_000)
            self.assertEqual(calls, [0.0005])
            supervise.assert_called_once_with(c)
            self.assertEqual(ch.until, now + 20_000_000)


class ReaderScale(unittest.TestCase):
    def test_intersecting_scopes_and_producer_exclusions(self):
        names = [f"r{i}" for i in range(12)]
        pool = capture._Readers.__new__(capture._Readers)
        pool.active, pool.blocked, pool.failures = {}, set(), {}
        pool.idle, pool.service, pool.retry, pool.prices = {}, {}, {}, {}
        pool.positions = {
            name: {"host_id": i, "boot": i, "profiles": ["shared", str(i // 4)]}
            for i, name in enumerate(names)
        }
        c = SimpleNamespace(dev=False, slots={})
        grants = {}
        for i in range(23):
            lane = f"worker{i}"
            c.slots[lane] = {"host_id": i}
            grants[lane] = {
                "lane": lane,
                "boot": i,
                "namespace": "production",
                "admission": "a",
                "stop": 1,
                "collect_until": 2**62,
                "task": {"profile": str(i % 3) if i < 9 else "shared"},
            }
        plan = capture._matching(pool, c, grants)
        self.assertEqual(len(plan), len(set(plan.values())))
        self.assertEqual(set(plan.values()), set(names))
        for lane, name in plan.items():
            self.assertNotEqual(
                c.slots[lane]["host_id"], pool.positions[name]["host_id"]
            )
            self.assertIn(
                grants[lane]["task"]["profile"], pool.positions[name]["profiles"]
            )
