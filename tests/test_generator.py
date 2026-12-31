"""Run with: python -m unittest discover tests"""

import json
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from generator.deliveries import Dataset, check_landed
from generator.settings import FAULTS, Settings

SMALL = Settings(contracts=400)


class GeneratorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = Dataset(SMALL)

    def events(self):
        for files in self.data.files.values():
            for path, text in files.items():
                if path.startswith("crm_events/"):
                    yield from (json.loads(line) for line in text.splitlines())

    def test_same_settings_give_identical_files(self):
        self.assertEqual(self.data.fingerprint, Dataset(SMALL).fingerprint)

    def test_another_seed_gives_other_files(self):
        self.assertNotEqual(self.data.fingerprint, Dataset(Settings(seed=1, contracts=400)).fingerprint)

    def test_every_rule_has_real_and_self_correcting_cases(self):
        for rule in FAULTS:
            self.assertGreater(self.data.planted[rule, True], 0, rule)
            self.assertGreater(self.data.planted[rule, False], 0, rule)

    def test_updates_carry_values_only_for_changed_fields(self):
        cleared = 0
        for event in self.events():
            header = event["ChangeEventHeader"]
            if header["changeType"] == "UPDATE":
                filled = {f for f, v in event.items() if v is not None} - {"ChangeEventHeader"}
                self.assertLessEqual(filled, set(header["changedFields"]))
                self.assertLessEqual(set(header["nulledFields"]), set(header["changedFields"]))
                cleared += len(header["nulledFields"])
            else:
                self.assertEqual(header["changedFields"], [])
        self.assertGreater(cleared, 0, "no field was ever cleared")

    def test_landing_twice_writes_nothing_new(self):
        with tempfile.TemporaryDirectory() as folder:
            days = self.data.land_until(folder, date(2026, 2, 15))
            self.assertEqual(len(days), 46)
            self.assertEqual(self.data.land_until(folder, date(2026, 2, 15)), [])
            self.assertEqual(check_landed(folder, days)[1], [])
            self.assertEqual(list(Path(folder).rglob("answer_key*")), [])

    def test_every_feed_folder_exists_from_the_start(self):
        with tempfile.TemporaryDirectory() as folder:
            self.data.land_until(folder, date(2026, 1, 1))
            for feed in self.data.rows:
                self.assertTrue((Path(folder) / feed).is_dir(), feed)

    def test_other_settings_cannot_mix_into_the_same_folder(self):
        with tempfile.TemporaryDirectory() as folder:
            self.data.land_until(folder, date(2026, 1, 3))
            with self.assertRaises(ValueError):
                Dataset(Settings(seed=1, contracts=400)).land_until(folder, date(2026, 1, 5))


if __name__ == "__main__":
    unittest.main()
