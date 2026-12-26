"""No development result or shared volume can satisfy physical recovery."""

import unittest
from types import SimpleNamespace
from unittest.mock import patch

from aai.recovery import independent


class Independent(unittest.TestCase):
    def test_namespace_and_storage_rejections(self):
        for ns, branch in (("development", "independent"), ("production", "primary")):
            with self.assertRaises(ValueError):
                independent.authorize(SimpleNamespace(namespace=ns, branch=branch))
        disk = "0" * 64
        proof = {"primary_disks": [disk], "restored_disks": [disk]}
        with self.assertRaises(ValueError):
            independent._media(proof, [])
        proof["restored_disks"] = ["1" * 64]
        with (
            patch.object(independent.Path, "iterdir", return_value=[disk, "1" * 64]),
            patch.object(independent, "_disk", side_effect=lambda x: x),
            self.assertRaises(ValueError),
        ):
            independent._media(proof, [])
