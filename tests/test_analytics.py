import unittest

from pyspark.sql import SparkSession

from jobs.analytics.build_kpis import (
    build_airline,
    build_airport,
    build_causes,
    build_hour,
    build_monthly,
)


class AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("FlightDelayAnalyticsTests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.catalogImplementation", "in-memory")
                     .config("spark.sql.warehouse.dir", "file:/tmp/flight-delay-unit-test-warehouse")
                     .config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_airline_metrics_reconcile_eligibility_and_rate_denominators(self):
        df = self.spark.sql("""
          SELECT 'AA' airline, true is_delay_rate_eligible, 1 is_delayed,
                 0 cancelled, 0 diverted, 30 arrival_delay, 20 departure_delay,
                 true is_valid_scheduled_time, true is_valid_flight_date
          UNION ALL SELECT 'AA', true, 0, 0, 0, 15, 5, true, true
          UNION ALL SELECT 'AA', false, NULL, 1, 0, NULL, NULL, true, true
          UNION ALL SELECT 'AA', true, 1, 0, 1, 30, 40, true, true
        """)
        labels = self.spark.createDataFrame([("AA", "Example Air")], "iata_code string, airline string")
        row = build_airline(df, labels).first()
        self.assertEqual(row.total_flights, 4)
        self.assertEqual(row.eligible_flights, 3)
        self.assertEqual(row.delayed_flights, 2)
        self.assertEqual(row.non_delayed_flights, 1)
        self.assertEqual(row.cancelled_flights, 1)
        self.assertEqual(row.diverted_flights, 1)
        self.assertEqual(row.missing_arrival_delay_flights, 1)
        self.assertAlmostEqual(row.delay_rate_pct, 200 / 3)
        self.assertEqual(row.cancellation_rate_pct, 25.0)
        self.assertEqual(row.diversion_rate_pct, 25.0)
        self.assertEqual(row.avg_arrival_delay_minutes, 25.0)
        self.assertEqual(row.airline_name, "Example Air")

    def test_monthly_uses_flight_date_and_keeps_unknown_dates(self):
        df = self.spark.sql("""
          SELECT DATE'2015-01-02' flight_date, 2015 year, 1 month,
                 true is_delay_rate_eligible, 0 is_delayed, 0 cancelled,
                 0 diverted, 0 arrival_delay, 0 departure_delay,
                 true is_valid_scheduled_time, true is_valid_flight_date
          UNION ALL SELECT NULL, 2015, 2, false, NULL, 1, 0, NULL, NULL, false, false
        """)
        rows = {r.month: r for r in build_monthly(df).collect()}
        self.assertEqual(rows[1].year, 2015)
        self.assertEqual(rows[1].total_flights, 1)
        self.assertIsNone(rows[None].year)
        self.assertEqual(rows[None].invalid_flight_date_flights, 1)

    def test_invalid_hour_is_retained_in_null_group(self):
        df = self.spark.sql("""
          SELECT 9 scheduled_hour, true is_valid_scheduled_time,
                 true is_delay_rate_eligible, 1 is_delayed, 0 cancelled,
                 0 diverted, 20 arrival_delay, 10 departure_delay,
                 true is_valid_flight_date
          UNION ALL SELECT NULL, false, false, NULL, 1, 0, NULL, NULL, true
        """)
        rows = {r.scheduled_hour: r for r in build_hour(df).collect()}
        self.assertEqual(rows[9].delay_rate_pct, 100.0)
        self.assertEqual(rows[None].total_flights, 1)
        self.assertEqual(rows[None].invalid_scheduled_time_flights, 1)
        self.assertIsNone(rows[None].delay_rate_pct)

    def test_causes_distinguish_missing_zero_and_positive_without_double_count(self):
        df = self.spark.sql("""
          SELECT true is_delay_rate_eligible, 1 is_delayed,
                 5 air_system_delay, 7 weather_delay, 0 security_delay,
                 0 airline_delay, 0 late_aircraft_delay
          UNION ALL SELECT true, 0, 0, 0, 0, 0, 0
          UNION ALL SELECT true, 1, NULL, NULL, NULL, NULL, NULL
          UNION ALL SELECT false, NULL, NULL, NULL, NULL, NULL, NULL
        """)
        rows = {r.cause: r for r in build_causes(df).collect()}
        self.assertEqual(rows["nas_delay"].flights_with_positive_minutes, 1)
        self.assertEqual(rows["nas_delay"].flights_with_positive_cause, 1)
        self.assertEqual(rows["nas_delay"].flights_with_reported_cause_information, 2)
        self.assertEqual(rows["nas_delay"].flights_missing_all_cause_information, 1)
        self.assertEqual(rows["nas_delay"].flights_with_zero_reported_causes, 1)
        self.assertAlmostEqual(rows["nas_delay"].cause_minute_contribution_pct, 5 / 12 * 100)
        self.assertEqual(rows["nas_delay"].all_cause_minutes, 12)
        self.assertAlmostEqual(sum(r.cause_minute_contribution_pct for r in rows.values()), 100.0)

    def test_airport_mapping_preserves_both_roles_and_reports_null_and_unmatched(self):
        flights = self.spark.sql("""
          SELECT '100' origin_airport, 'AAA' destination_airport,
                 true is_delay_rate_eligible, 1 is_delayed, 0 cancelled,
                 0 diverted, 20 arrival_delay, 10 departure_delay,
                 true is_valid_scheduled_time, true is_valid_flight_date
          UNION ALL SELECT NULL, 'ZZZ', false, NULL, 1, 0, NULL, NULL, true, true
        """)
        mapping = self.spark.createDataFrame([(100, "AAA")], "airport_id int, iata_code string")
        airports = self.spark.createDataFrame([("AAA", "Airport A", "City", "ST", "US")], "iata_code string, airport string, city string, state string, country string")
        bts = self.spark.createDataFrame([(100, "AAA", "Airport A BTS", "City, ST", "ST", "US")], "airport_id int, airport string, display_airport_name string, display_airport_city_name_full string, airport_state_code string, airport_country_code_iso string")
        result, unmatched, bts_quality = build_airport(flights, mapping, airports, bts)
        self.assertEqual(result.columns[:4], [
            "airport_role", "airport_code", "airport_reference_found", "total_flights"
        ])
        self.assertEqual(result.count(), 4)
        self.assertEqual(result.filter("airport_role='origin'").agg({"total_flights": "sum"}).first()[0], 2)
        states = {(r.airport_role, r.match_status) for r in unmatched.collect()}
        self.assertIn(("origin", "null_code"), states)
        self.assertIn(("destination", "unmatched_code"), states)
        self.assertEqual(bts_quality.first().ids_with_conflicting_reference_variants, 0)

    def test_duplicate_airport_reference_key_fails_closed(self):
        flights = self.spark.sql("""
          SELECT '100' origin_airport, 'AAA' destination_airport,
                 true is_delay_rate_eligible, 1 is_delayed, 0 cancelled,
                 0 diverted, 20 arrival_delay, 10 departure_delay,
                 true is_valid_scheduled_time, true is_valid_flight_date
        """)
        mapping = self.spark.createDataFrame([(100, "AAA"), (100, "AAB")], "airport_id int, iata_code string")
        airports = self.spark.createDataFrame([
            ("AAA", "Airport A", "City", "ST", "US"),
            ("AAB", "Airport B", "City", "ST", "US"),
        ], "iata_code string, airport string, city string, state string, country string")
        bts = self.spark.createDataFrame([(100, "AAA", "Airport A BTS", "City, ST", "ST", "US")], "airport_id int, airport string, display_airport_name string, display_airport_city_name_full string, airport_state_code string, airport_country_code_iso string")
        with self.assertRaisesRegex(RuntimeError, "Ambiguous airport ID mapping IDs"):
            build_airport(flights, mapping, airports, bts)

    def test_bts_exact_duplicates_collapse_and_conflicting_variants_are_not_chosen(self):
        flights = self.spark.sql("""
          SELECT '100' origin_airport, '101' destination_airport,
                 true is_delay_rate_eligible, 1 is_delayed, 0 cancelled,
                 0 diverted, 20 arrival_delay, 10 departure_delay,
                 true is_valid_scheduled_time, true is_valid_flight_date
        """)
        mapping = self.spark.createDataFrame([(100, "AAA"), (101, "AAB")], "airport_id int, iata_code string")
        airports = self.spark.createDataFrame([
            ("AAA", "Airport A", "City", "ST", "US"),
            ("AAB", "Airport B", "City", "ST", "US"),
        ], "iata_code string, airport string, city string, state string, country string")
        bts = self.spark.createDataFrame([
            (100, "AAA", "Stable Name", "City, ST", "ST", "US"),
            (100, "AAA", "Stable Name", "City, ST", "ST", "US"),
            (101, "AAB", "Old Name", "City, ST", "ST", "US"),
            (101, "AAB", "New Name", "City, ST", "ST", "US"),
        ], "airport_id int, airport string, display_airport_name string, display_airport_city_name_full string, airport_state_code string, airport_country_code_iso string")
        result, _, quality = build_airport(flights, mapping, airports, bts)
        by_code = {r.airport_code: r for r in result.collect()}
        self.assertEqual(by_code["AAA"].bts_airport_name, "Stable Name")
        self.assertIsNone(by_code["AAB"].bts_airport_name)
        result_quality = quality.first()
        self.assertEqual(result_quality.ids_with_duplicate_rows, 2)
        self.assertEqual(result_quality.ids_with_conflicting_reference_variants, 1)
        self.assertEqual(result_quality.excess_bts_rows, 2)


if __name__ == "__main__":
    unittest.main()
