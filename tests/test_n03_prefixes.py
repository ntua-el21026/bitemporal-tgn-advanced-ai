"""Small adversarial checks of history and state reuse on generated CPU data."""

import unittest
from collections import Counter
from dataclasses import replace
from types import SimpleNamespace

from aai.acquire import cold
from aai.operators import Event, generated
from aai.operators.live import session
from aai.prefixes import Prefixes
from aai.readback import Event as Physical


class CanonicalReuse(unittest.TestCase):
    def test_interior_and_live_change(self):
        op = generated("M1", "collegemsg", 27611, 8, tuple(range(8)))
        for i in [1, 2]:
            op.step(Event(i, 0, 1, i, i, (0.0,)))
        direct = op.identity()
        events = tuple(
            Physical(i, "a", str(i), 0, i, i, 8 if i == 4 else i, (0.0,))
            for i in (3, 4, 5, 6)
        )
        frame = SimpleNamespace(
            unit=SimpleNamespace(key="development"),
            by_id={e.eid: e for e in events},
            ordered=events,
            groups=events,
            mapping=lambda n: "generated",
        )
        metrics = Counter()
        with session(op.op, metrics, warm=True, fork=True):
            self.assertEqual(op.identity(), direct)
            detached = op.fork()
            detached.events._by_id[1] = replace(detached.events[1], feature=(-0.0,))
            changed = detached.identity()
            self.assertNotEqual(changed, direct)
            case = SimpleNamespace(key="fixture", op=op)
            cache = Prefixes(case, frame, "generated", metrics)
            first = events[:1] + (replace(events[1], available=4),) + events[2:]
            live, *_ = cache.prepare("CH", first, phase="post", tick=7)
            self.assertEqual(live.identity(), cold(case, first)[0].identity())
            # The two lists have equal lengths and identical final events.
            corrected, *_ = cache.prepare("CH", events, phase="post", tick=8)
            self.assertEqual(corrected.identity(), cold(case, events)[0].identity())
            self.assertEqual(metrics["post_CH_incompatible"], 1)
            self.assertEqual(metrics["post_CH_reused"], 1)
            corrupt = replace(events[1], feature=(-0.0,))
            with self.assertRaisesRegex(ValueError, "effective input"):
                cache.prepare("CA", events[:1] + (corrupt,), phase="pre", tick=8)
            corrected.op.loader.neighbors[0, 0] = 7
            with self.assertRaisesRegex(ValueError, "active neighbor"):
                cache.prepare("CH", events, phase="post", tick=8)
        self.assertEqual(changed, detached.identity())
        self.assertEqual(direct, op.identity())
