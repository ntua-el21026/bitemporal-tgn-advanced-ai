"""Inject dispatch events without creating model, score or measurement evidence."""

import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aai.lineage import digest
from aai.recovery import commands, host, workload
from aai.recovery.store import Store


class Dispatch(unittest.TestCase):
    def test_external_replacement_and_intrinsic_failure(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)
            store = Store(path, "development", create=True)
            q = host.qualify(
                path,
                "development",
                (min(os.sched_getaffinity(0)),),
                readings=[(100, 300)] * 15,
            )
            w = SimpleNamespace(key="development")
            issued = workload.blocks()
            launches = []

            def dispatch(request):
                ticket = store.get(request["path"] + "/ticket")
                launches.append(ticket["slot"])
                if ticket["slot"].endswith("/2/A"):
                    raise RuntimeError("intrinsic failure")
                return {"ticket": digest(ticket), "stratum": q["stratum"]}

            def attempt(key):
                with host.reserve(path, q) as owner:
                    post = owner.post
                    with (
                        patch.object(owner, "post", side_effect=lambda: post(316)),
                        patch.object(owner, "launch", side_effect=dispatch),
                    ):
                        return commands._run(
                            store, key, issued[key], (w, 1, q, "development"), owner
                        )

            self.assertEqual(
                [attempt("R08/1") for _ in range(4)], [True, True, False, False]
            )
            self.assertEqual(launches, 3 * [s.key for s in issued["R08/1"]])
            self.assertFalse(attempt("R08/2"))
            self.assertTrue(store.get("attempts/R08/2/0/end")["intrinsic"])
            self.assertFalse(attempt("R08/2"))
            self.assertEqual(launches[12:], [s.key for s in issued["R08/2"]])
            self.assertFalse(any(store.base.rglob("answers")))
