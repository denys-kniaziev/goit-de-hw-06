import json
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession, functions as F
from streaming import aggregate_readings, match_alerts, read_conditions


ROOT = Path(__file__).resolve().parents[1]


class StreamingLogicTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]").appName("StreamingTests")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false").getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def averages(self, values):
        start, end = datetime(2026, 1, 1), datetime(2026, 1, 1, 0, 1)
        return self.spark.createDataFrame(
            [((start, end), float(t), float(h)) for t, h in values],
            "window struct<start:timestamp,end:timestamp>, t_avg double, h_avg double",
        )

    def test_csv_rules_and_strict_bounds(self):
        conditions = read_conditions(self.spark, ROOT / "alerts_conditions.csv")
        actual = match_alerts(
            self.averages([(43, 17), (27, 83), (35, 50), (40, 40), (30, 60)]),
            conditions,
        ).select("t_avg", "h_avg", "code").collect()
        self.assertEqual(
            {(row.t_avg, row.h_avg, row.code) for row in actual},
            {(43, 17, "101"), (43, 17, "104"), (27, 83, "102"), (27, 83, "103")},
        )

    def test_active_dimensions_are_combined_with_and(self):
        conditions = self.spark.createDataFrame(
            [(1, 10.0, 20.0, 41.0, 45.0, "both", "Both limits match")],
            "id int, humidity_min double, humidity_max double, "
            "temperature_min double, temperature_max double, code string, message string",
        )
        rows = match_alerts(
            self.averages([(43, 17), (43, 50), (35, 17)]), conditions,
        ).collect()
        self.assertEqual([(r.t_avg, r.h_avg) for r in rows], [(43, 17)])

    def test_rules_can_be_reloaded_from_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "rules.csv"
            original = (ROOT / "alerts_conditions.csv").read_text()
            path.write_text(original)
            before = match_alerts(
                self.averages([(40.5, 50)]), read_conditions(self.spark, path),
            ).select("code").collect()
            path.write_text(original.replace(",40,300,", ",41,300,"))
            after = match_alerts(
                self.averages([(40.5, 50)]), read_conditions(self.spark, path),
            ).select("code").collect()
            self.assertEqual([r.code for r in before], ["104"])
            self.assertEqual(after, [])

    def test_sliding_windows_and_late_record(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "input"
            source.mkdir()
            results = []
            readings = (
                self.spark.readStream
                .schema("id string, temperature double, humidity double, timestamp timestamp")
                .json(str(source))
            )
            query = (
                aggregate_readings(readings).writeStream.outputMode("append")
                .option("checkpointLocation", str(Path(directory) / "checkpoint"))
                .foreachBatch(lambda batch, _: results.extend(
                    batch.select(
                        F.date_format("window.start", "yyyy-MM-dd\'T\'HH:mm:ss").alias("start"),
                        "t_avg", "h_avg",
                    ).collect()
                )).start()
            )
            def publish(filename, records):
                with (source / filename).open("w") as file:
                    for seconds, temperature, humidity in records:
                        minute, second = divmod(seconds, 60)
                        file.write(json.dumps({
                            "id": "test", "temperature": temperature, "humidity": humidity,
                            "timestamp": f"2026-01-01T00:{minute:02d}:{second:02d}Z",
                        }) + "\n")
                query.processAllAvailable()

            try:
                publish("first.json", [(5, 42, 16), (35, 44, 18)])
                self.assertEqual(results, [])
                publish("advance.json", [(75, 44, 20)])
                first_results = {
                    r.start: (r.t_avg, r.h_avg)
                    for r in results
                }
                self.assertEqual(first_results, {
                    "2025-12-31T23:59:30": (42.0, 16.0),
                    "2026-01-01T00:00:00": (43.0, 17.0),
                })
                publish("late.json", [(5, 100, 100)])
                dropped = sum(
                    operator.get("numRowsDroppedByWatermark", 0)
                    for progress in query.recentProgress
                    for operator in progress.get("stateOperators", [])
                )
                self.assertGreater(dropped, 0)
                publish("advance_again.json", [(110, 42, 16)])
                final = {
                    r.start: (r.t_avg, r.h_avg)
                    for r in results
                }
                self.assertEqual(final, {
                    **first_results,
                    "2026-01-01T00:00:30": (44.0, 19.0),
                })
            finally:
                query.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
