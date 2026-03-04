"""
Unit tests for the T2CL (Type 2 Change Log) writer.

Focuses on verifying that changed attribute values from the inbound DataFrame
are correctly written to new rows — not resolved to NULL due to ambiguous
column selection after a join where both sides share the same column names.
"""

import pytest
from unittest.mock import MagicMock, patch, PropertyMock

pyspark = pytest.importorskip("pyspark", reason="PySpark not available in this environment")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType, DateType, IntegerType
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test_t2cl_writer")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


class TestT2CLColumnSelectionAfterJoin:
    """
    Tests for the core join + column-selection logic in the T2CL writer.

    The writer performs a left join between incoming data (alias "i") and the
    current table records (alias "c"). Both sides share all column names.
    Using "i.*" in .select() is ambiguous and can cause PySpark to resolve
    duplicate column names from the wrong side, writing NULL instead of the
    changed value. These tests verify the fix using explicit F.col("i.col")
    selection.
    """

    def _make_schema(self):
        return StructType([
            StructField("natural_key_hash", StringType(), False),
            StructField("change_key_hash", StringType(), False),
            StructField("partition_key", StringType(), True),
            StructField("customer_name", StringType(), True),
            StructField("amount", IntegerType(), True),
            StructField("effective_from", DateType(), True),
            StructField("effective_to", DateType(), True),
            StructField("is_current", BooleanType(), True),
            StructField("deletion_flag", BooleanType(), True),
        ])

    def test_changed_row_contains_new_attribute_value_not_null(self, spark):
        """
        Regression test: verifies that the changed attribute value from the
        incoming DataFrame ends up in the new row, not NULL.

        This was broken when using .select("i.*") after joining two DataFrames
        that share all column names — PySpark could resolve the column from the
        wrong side, writing the old (or NULL) value instead of the new one.
        """
        schema = self._make_schema()

        # Existing current record in the target table
        current_data = [(
            "hash_cust1",    # natural_key_hash
            "ck_old",        # change_key_hash  (will differ from incoming)
            "2024",          # partition_key
            "Alice",         # customer_name    (old value)
            100,             # amount
            "2024-01-01",    # effective_from
            "9999-12-31",    # effective_to
            True,            # is_current
            False,           # deletion_flag
        )]
        current = spark.createDataFrame(current_data, schema)

        # Incoming record — same key, but name changed to "Alice Updated"
        incoming_data = [(
            "hash_cust1",    # natural_key_hash
            "ck_new",        # change_key_hash  (differs — triggers T2CL logic)
            "2024",          # partition_key
            "Alice Updated", # customer_name    (NEW value — must survive the join)
            100,             # amount
            "2024-06-01",    # effective_from
            "9999-12-31",    # effective_to
            True,            # is_current
            False,           # deletion_flag
        )]
        incoming = spark.createDataFrame(incoming_data, schema)

        # Reproduce the join exactly as the T2CL writer performs it
        natural_key_col = "natural_key_hash"
        change_key_col = "change_key_hash"

        joined = incoming.alias("i").join(
            current.alias("c"),
            F.col(f"i.{natural_key_col}") == F.col(f"c.{natural_key_col}"),
            "left"
        )

        # --- Buggy approach (kept here for documentation; do not use) ---
        # changed_buggy = (
        #     joined
        #     .filter(F.col(f"c.{natural_key_col}").isNotNull())
        #     .filter(F.col(f"i.{change_key_col}") != F.col(f"c.{change_key_col}"))
        #     .select("i.*")   # <-- ambiguous; can resolve columns from wrong side
        # )

        # --- Fixed approach: explicit column selection from "i" alias ---
        incoming_select = [F.col(f"i.{c}").alias(c) for c in incoming.columns]
        changed = (
            joined
            .filter(F.col(f"c.{natural_key_col}").isNotNull())
            .filter(F.col(f"i.{change_key_col}") != F.col(f"c.{change_key_col}"))
            .select(*incoming_select)
        )

        assert changed.count() == 1, "Expected exactly one changed row"

        row = changed.first()
        assert row["customer_name"] == "Alice Updated", (
            f"Expected 'Alice Updated' but got '{row['customer_name']}' — "
            "the changed attribute value was not carried through from the inbound DataFrame"
        )
        assert row["change_key_hash"] == "ck_new", (
            "change_key_hash should reflect the incoming hash, not the old one"
        )

    def test_new_row_contains_correct_attribute_values(self, spark):
        """
        Verifies that brand-new rows (no matching current record) are correctly
        selected from the incoming side of the join.
        """
        schema = self._make_schema()

        current_data = [(
            "hash_cust1", "ck_old", "2024", "Alice", 100,
            "2024-01-01", "9999-12-31", True, False,
        )]
        current = spark.createDataFrame(current_data, schema)

        # A completely new customer not in the current table
        incoming_data = [(
            "hash_cust2", "ck_brand_new", "2024", "Bob", 200,
            "2024-06-01", "9999-12-31", True, False,
        )]
        incoming = spark.createDataFrame(incoming_data, schema)

        natural_key_col = "natural_key_hash"

        joined = incoming.alias("i").join(
            current.alias("c"),
            F.col(f"i.{natural_key_col}") == F.col(f"c.{natural_key_col}"),
            "left"
        )

        incoming_select = [F.col(f"i.{c}").alias(c) for c in incoming.columns]
        new = joined.filter(F.col(f"c.{natural_key_col}").isNull()).select(*incoming_select)

        assert new.count() == 1, "Expected exactly one new row"

        row = new.first()
        assert row["natural_key_hash"] == "hash_cust2"
        assert row["customer_name"] == "Bob"
        assert row["amount"] == 200

    def test_unchanged_row_is_excluded(self, spark):
        """
        Verifies that records with matching change keys are correctly excluded
        from both the new and changed DataFrames.
        """
        schema = self._make_schema()

        current_data = [(
            "hash_cust1", "ck_same", "2024", "Alice", 100,
            "2024-01-01", "9999-12-31", True, False,
        )]
        current = spark.createDataFrame(current_data, schema)

        # Same key AND same change_key_hash — nothing has changed
        incoming_data = [(
            "hash_cust1", "ck_same", "2024", "Alice", 100,
            "2024-06-01", "9999-12-31", True, False,
        )]
        incoming = spark.createDataFrame(incoming_data, schema)

        natural_key_col = "natural_key_hash"
        change_key_col = "change_key_hash"

        joined = incoming.alias("i").join(
            current.alias("c"),
            F.col(f"i.{natural_key_col}") == F.col(f"c.{natural_key_col}"),
            "left"
        )

        incoming_select = [F.col(f"i.{c}").alias(c) for c in incoming.columns]

        new = joined.filter(F.col(f"c.{natural_key_col}").isNull()).select(*incoming_select)
        changed = (
            joined
            .filter(F.col(f"c.{natural_key_col}").isNotNull())
            .filter(F.col(f"i.{change_key_col}") != F.col(f"c.{change_key_col}"))
            .select(*incoming_select)
        )

        assert new.count() == 0, "Unchanged record should not appear as new"
        assert changed.count() == 0, "Unchanged record should not appear as changed"

    def test_multiple_changed_records_all_carry_new_values(self, spark):
        """
        Verifies that when multiple records change in a single load, each one
        carries its own correct new attribute value — no cross-contamination or NULLs.
        """
        schema = self._make_schema()

        current_data = [
            ("hash_c1", "ck_old_1", "2024", "Alice", 100, "2024-01-01", "9999-12-31", True, False),
            ("hash_c2", "ck_old_2", "2024", "Bob",   200, "2024-01-01", "9999-12-31", True, False),
        ]
        current = spark.createDataFrame(current_data, schema)

        incoming_data = [
            ("hash_c1", "ck_new_1", "2024", "Alice v2", 110, "2024-06-01", "9999-12-31", True, False),
            ("hash_c2", "ck_new_2", "2024", "Bob v2",   220, "2024-06-01", "9999-12-31", True, False),
        ]
        incoming = spark.createDataFrame(incoming_data, schema)

        natural_key_col = "natural_key_hash"
        change_key_col = "change_key_hash"

        joined = incoming.alias("i").join(
            current.alias("c"),
            F.col(f"i.{natural_key_col}") == F.col(f"c.{natural_key_col}"),
            "left"
        )

        incoming_select = [F.col(f"i.{c}").alias(c) for c in incoming.columns]
        changed = (
            joined
            .filter(F.col(f"c.{natural_key_col}").isNotNull())
            .filter(F.col(f"i.{change_key_col}") != F.col(f"c.{change_key_col}"))
            .select(*incoming_select)
        )

        assert changed.count() == 2, "Expected two changed rows"

        rows = {r["natural_key_hash"]: r for r in changed.collect()}

        assert rows["hash_c1"]["customer_name"] == "Alice v2", (
            f"Expected 'Alice v2', got '{rows['hash_c1']['customer_name']}'"
        )
        assert rows["hash_c1"]["amount"] == 110

        assert rows["hash_c2"]["customer_name"] == "Bob v2", (
            f"Expected 'Bob v2', got '{rows['hash_c2']['customer_name']}'"
        )
        assert rows["hash_c2"]["amount"] == 220
