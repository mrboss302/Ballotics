import unittest
from datetime import datetime
from research import congress_at

class TransitionTests(unittest.TestCase):
    def test_boundaries(self):
        for stamp, expected in [('2025-01-03T16:59:59+00:00',118),('2025-01-03T17:00:00+00:00',119),('2027-01-01T12:00:00+00:00',119),('2027-01-03T16:59:59+00:00',119),('2027-01-03T17:00:00+00:00',120)]:
            with self.subTest(stamp=stamp):
                self.assertEqual(congress_at(datetime.fromisoformat(stamp)),expected)
