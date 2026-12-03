import random
import unittest
from datetime import datetime

from sensor_producer import PROFILES, make_reading


class SensorTests(unittest.TestCase):
    def test_ranges_identity_and_utc_timestamp(self):
        for profile, (temperatures, humidities) in PROFILES.items():
            rng = random.Random(42)
            for _ in range(1000):
                value = make_reading("same-id", rng, profile)
                self.assertEqual(value["id"], "same-id")
                self.assertTrue(temperatures[0] <= value["temperature"] <= temperatures[1])
                self.assertTrue(humidities[0] <= value["humidity"] <= humidities[1])
                self.assertEqual(datetime.fromisoformat(value["timestamp"]).utcoffset().total_seconds(), 0)


if __name__ == "__main__":
    unittest.main()
