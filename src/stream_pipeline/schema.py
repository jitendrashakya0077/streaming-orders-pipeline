"""The event schema, and the rules for reading the stream.

Two decisions live here.

1. The schema is explicit, not inferred. A streaming source cannot sample a
   whole dataset up front, and an inferred type (an amount that arrives as a
   string in one file) silently poisons every aggregate downstream. Declaring
   the types once turns that into a rejected row instead of a wrong number.

2. A bad row is rejected, not fatal, and not silently dropped. Spark fills
   `_corrupt_record` for a line that is not valid JSON; `split_valid` also
   rejects rows missing a field the pipeline depends on. Rejected rows go to
   their own dead-letter sink so the count is visible.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Timestamps are UTC, written as "YYYY-MM-DD HH:MM:SS" with no offset.
# A real feed would carry epoch millis or ISO-8601 with an offset; the tradeoff
# is written out in the README.
ORDER_EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), True),
        T.StructField("order_id", T.StringType(), True),
        T.StructField("event_type", T.StringType(), True),
        # Event time: when the thing happened. The only column the watermark
        # and the windows are allowed to use.
        T.StructField("event_time", T.TimestampType(), True),
        # Ingest time: when the loader first saw it. Never used for windows.
        T.StructField("ingested_at", T.TimestampType(), True),
        T.StructField("region", T.StringType(), True),
        T.StructField("amount", T.DoubleType(), True),
        T.StructField("quantity", T.IntegerType(), True),
        # Populated by Spark in PERMISSIVE mode for lines that are not valid JSON.
        T.StructField("_corrupt_record", T.StringType(), True),
    ]
)

# A row missing any of these cannot be placed in a window or aggregated.
REQUIRED_FIELDS = ("event_id", "order_id", "event_time", "region", "amount")


def read_event_stream(spark, path: str, max_files_per_trigger=None) -> DataFrame:
    """Read the landing zone as a stream with the explicit schema.

    `max_files_per_trigger` bounds how much one micro-batch takes. It is the
    knob that decides how often a watermark advances, so it is also what makes
    late-data behaviour reproducible in the tests.
    """
    reader = (
        spark.readStream.schema(ORDER_EVENT_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
    )
    if max_files_per_trigger:
        reader = reader.option("maxFilesPerTrigger", int(max_files_per_trigger))
    return reader.json(path)


def split_valid(df: DataFrame):
    """Split the raw stream into usable rows and rejected rows with a reason."""
    bad = F.col("_corrupt_record").isNotNull()
    for field in REQUIRED_FIELDS:
        bad = bad | F.col(field).isNull()

    payload = F.to_json(F.struct(*[c for c in df.columns if c != "_corrupt_record"]))
    rejected = df.filter(bad).select(
        F.coalesce(F.col("_corrupt_record"), payload).alias("raw"),
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("invalid_json"))
        .otherwise(
            F.concat_ws(
                ", ",
                *[
                    F.when(F.col(f).isNull(), F.lit(f"missing_{f}"))
                    for f in REQUIRED_FIELDS
                ],
            )
        )
        .alias("reason"),
        F.current_timestamp().alias("rejected_at"),
    )
    valid = df.filter(~bad).drop("_corrupt_record")
    return valid, rejected
