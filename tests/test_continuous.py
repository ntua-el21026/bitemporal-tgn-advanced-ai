"""Generated continuous decision checks, using no historical operands."""

import unittest
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from aai import acquire
from aai.admission import generated
from aai.assignment import Frame
from aai.canonical import Continuous
from aai.design import read_design
from aai.journal import Journal
from aai.lineage import digest
from aai.outcomes import Warmup
from aai.plan import Unit
from aai.worker import Worker


class ContinuousReplay(unittest.TestCase):
    def test_dense_suffix(self):
        study = read_design()
        case = generated("M1", "collegemsg")
        # A development calendar with overlapping gaps. Of the tied events
        # at group 9, only ID 19 is visible at 12. ID 18 appears at 13.
        study.spec["streams"]["collegemsg"]["lower"]["p"] = [1, 2]
        unit = Unit("collegemsg", "M1", 27611, 7611, "independent/lower", "dense")
        frame = Frame(study, unit, case)
        frame.positions = (9, 12, 13, 14, 21)
        warm = Warmup(case.warmup)
        initial = case.op.identity()
        stats = Counter()
        cache = Continuous(case, frame, "dense", stats, None)
        left = acquire.restore(case, None, None)
        right = acquire.restore(case, None, None)
        for group in frame.positions:
            before, prior = left.cursor, left.reference.copy()
            reference = acquire.request(case, frame, group, left, warm)
            actual = acquire.request(case, frame, group, right, warm, canonical=cache)
            self.assertEqual(digest(actual), digest(reference))
            self.assertEqual(right.identity(), left.identity())
            acquire.read_request(case, frame, group, before, actual, warm, prior)
            owners = [p.owner for slots in cache.arms.values() for p in slots]
            self.assertEqual(len(set(map(id, owners))), len(owners))
            self.assertEqual(case.op.identity(), initial)
            if group == 12:
                self.assertIn(19, left.cursor.processed)
                self.assertNotIn(18, left.cursor.processed)
                previous = stats.copy()
            if group == 13:
                self.assertIn(18, left.cursor.processed)
                # The first changed row is ID 18. Retain all 11 earlier
                # physical rows in each independent affected role.
                for role in ("post_CP", "post_CA", "pre_CA", "post_CH", "pre_CH"):
                    self.assertEqual((stats - previous)[role + "_reused"], 11)
                previous = stats.copy()
            if group == 14:
                self.assertEqual((stats - previous)["pre_CP_reused"], 11)

        counter = cache.arms["post", "CA"][-1].reads
        cache.park("authenticated")
        counter["0"] += 1
        reopened = Continuous(case, frame, "dense", stats, "authenticated")
        with self.assertRaisesRegex(ValueError, "changed canonical prefix"):
            reopened.prepare("CA", [], phase="post", tick=frame.tick(21))

    def test_mooc_resume(self):
        case = generated("M2", "mooc")
        study = read_design()
        unit = Unit("mooc", "M2", 27611, None, "no_delay", "controls")
        records = []
        for enabled in (False, True):
            with TemporaryDirectory() as root:
                journal = Journal(Path(root), "development", True)

                def worker(journal=journal, enabled=enabled):
                    return Worker(
                        study,
                        case,
                        journal,
                        prefixes=enabled,
                        warm_words=enabled,
                        fast_fork=enabled,
                    )

                first = worker()
                walk = first._walk

                def interrupt(*args, walk=walk, **kwargs):
                    # The group was durable before the attempt could close.
                    walk(*args, **kwargs)
                    raise KeyboardInterrupt

                with (
                    patch.object(first, "_walk", side_effect=interrupt),
                    self.assertRaises(KeyboardInterrupt),
                ):
                    first.execute(unit, limit=2)
                self.assertEqual(journal.attempts(unit)[-1]["stage"], "interrupted")
                following = worker()
                self.assertEqual(following.execute(unit), 3)
                self.assertEqual(following.depths, [1])
                self.assertEqual(following.metrics["continuous_resumes"], int(enabled))
                if enabled:
                    self.assertGreater(following.metrics["post_CA_reused"], 0)
                    self.assertEqual(following.metrics["audit_CA_calls"], 1)
                series = worker().read(unit)
                self.assertEqual(tuple(series.pins), (0, 12, 20))
                keys = "pre", "post", "boundary", "exposure", "midpoint", "terminal"
                rows = []
                for group, pin in series.pins.items():
                    record, _, actual = journal.load(unit, group)
                    self.assertEqual(actual, pin)
                    rows.append({k: record[k] for k in keys if k in record})
                records.append(digest(rows))
        self.assertEqual(*records)

    def test_cold_dense_restart(self):
        study = read_design()
        case = generated("M1", "collegemsg")
        seed = study.spec["diagnosis"]["tie_seed"]
        parent = Unit("collegemsg", "M1", 27611, seed, "tie_only", "controls")
        unit = Unit(
            "collegemsg", "M1", 27611, seed, "tie_only", "dense", parents=(parent.key,)
        )
        with TemporaryDirectory() as root:
            journal = Journal(Path(root), "development", True)
            first = Worker(study, case, journal)
            first.execute(parent)
            save = journal.save

            def interrupt(u, group, *args, **kwargs):
                pin = save(u, group, *args, **kwargs)
                if group == 2:
                    # No opportunity to park the in-memory owners.
                    raise KeyboardInterrupt
                return pin

            with (
                patch.object(journal, "save", side_effect=interrupt),
                self.assertRaises(KeyboardInterrupt),
            ):
                first.execute(unit)
            following = Worker(study, case, journal)
            self.assertEqual(following.execute(unit, limit=4), 4)
            self.assertEqual(following.depths, [2])
            self.assertEqual(following.metrics["continuous_resumes"], 0)
            self.assertEqual(following.metrics["audit_CA_calls"], 2)
            self.assertEqual(following.metrics["audit_CA_reused"], 1)
            reader = Worker(study, case, journal)
            cache = {}
            series = reader.read(unit, cache=cache, partial=True)
            self.assertEqual(tuple(series.pins), (0, 1, 2, 3))
            # The same case and calendar with an unrecognized predecessor
            # must start without any parked owner.
            binding = digest(
                [
                    case.key,
                    reader.version,
                    False,
                    series.mapping,
                    [cache[parent.key].seal],
                ]
            )
            other = Continuous(case, reader.frame(unit), binding, reader.metrics, None)
            self.assertEqual(reader.metrics["continuous_misses"], 1)
            self.assertFalse(other.arms)
