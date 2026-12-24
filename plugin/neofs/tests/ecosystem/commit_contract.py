"""Reject false publication and takeover evidence without installing Java connectors."""
from pathlib import Path
import tempfile
import unittest

from commit_faults import publication, verify_grant


class PublicationEvidence(unittest.TestCase):
    def test_fresh_ownership(self):
        verify_grant((17, 3), (18, 4))
        for grant in ((17, 4), (18, 3), (18, 2), (0, 4)):
            with self.subTest(grant=grant), self.assertRaises(RuntimeError):
                verify_grant((17, 3), grant)

    def test_publication_requires_the_interrupted_version(self):
        with tempfile.TemporaryDirectory() as folder:
            marker = Path(folder) / "after.cut"
            for suite, name in (("spark-iceberg", "db/events/metadata/v3.metadata.json"),
                                ("flink-paimon", "warehouse/db.db/events/snapshot/snapshot-2")):
                target = f"neofs://7401-1-17/{suite}/after/{name}"
                src = target.rsplit("/", 1)[0] + "/.pending"
                marker.write_text(f"65539\n{src}\n{target}\n")
                self.assertEqual(publication(marker, suite, "after"), (65539, 3, target))
                for fields in ((65540, src, target), (0, src, target), (65539, target, target),
                               (65539, src, target + ".tmp"), (65539, src, target.replace("after", "before")),
                               (65539, "file:///tmp/part", target), (65539, src)):
                    marker.write_text("\n".join(str(f) for f in fields))
                    with self.subTest(fields=fields), self.assertRaises(RuntimeError):
                        publication(marker, suite, "after")


if __name__ == "__main__":
    unittest.main()
