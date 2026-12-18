"""Kafka -> Delta, with the ordering rules from debezium.py expressed in SQL.

    spark-submit streaming_job.py \
        --brokers broker1:9092 --topic cdc.public.customers \
        --table silver.customers --checkpoint /checkpoints/customers

Credentials come from the environment. Nothing in this file should ever
need editing to point at a different environment.
"""

from __future__ import annotations

import argparse
import os

KEY_COLUMNS = ["customer_id"]
# The columns we've agreed to carry. Anything else in the stream gets logged
# and ignored until a human decides what it means -- see the README.
TRACKED = {
    "customer_id": "string",
    "email": "string",
    "full_name": "string",
    "status": "string",
    "country": "string",
    "updated_at": "timestamp",
}


def read_stream(spark, brokers: str, topic: str):
    options = {
        "kafka.bootstrap.servers": brokers,
        "subscribe": topic,
        "startingOffsets": "latest",
        # If we're down long enough for Kafka to expire offsets, I want the
        # job to fail rather than skip ahead and quietly miss deletes.
        "failOnDataLoss": "true",
        "maxOffsetsPerTrigger": "200000",
    }
    if os.environ.get("KAFKA_USERNAME"):
        options |= {
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f"username='{os.environ['KAFKA_USERNAME']}' "
                f"password='{os.environ['KAFKA_PASSWORD']}';"
            ),
        }
    return spark.readStream.format("kafka").options(**options).load()


def flatten(df):
    """Pull the envelope apart with get_json_object instead of a fixed schema.

    A StructType for 'after' would need changing every time the source table
    does, and from_json returns null for the whole struct when one field
    doesn't match. Reading fields individually means a new column upstream
    is a non-event, and a type change breaks one column instead of the row.
    """
    from pyspark.sql import functions as F

    value = F.col("value").cast("string")
    # Deletes carry the row in 'before'; everything else in 'after'.
    image = F.when(F.get_json_object(value, "$.op") == "d", F.get_json_object(value, "$.before")).otherwise(
        F.get_json_object(value, "$.after")
    )

    columns = [
        F.get_json_object(image, f"$.{name}").cast(dtype).alias(name) for name, dtype in TRACKED.items()
    ]
    return df.filter(F.col("value").isNotNull()).select(
        *columns,
        F.get_json_object(value, "$.op").alias("_op"),
        F.get_json_object(value, "$.source.lsn").cast("long").alias("_lsn"),
        F.get_json_object(value, "$.source.ts_ms").cast("long").alias("_source_ts_ms"),
        F.col("timestamp").alias("_kafka_ts"),
        value.alias("_raw"),
    )


def merge_batch(spark, batch_df, batch_id: int, table: str, dead_letter: str) -> None:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if batch_df.isEmpty():
        return

    # Events without a key or an LSN can't be ordered, so they can't be
    # applied safely. They go to a dead-letter table with the raw payload
    # rather than disappearing.
    ok = F.col("customer_id").isNotNull() & F.col("_lsn").isNotNull()
    usable, unusable = batch_df.filter(ok), batch_df.filter(~ok)
    if not unusable.isEmpty():
        unusable.write.format("delta").mode("append").saveAsTable(dead_letter)

    # Newest event per key within the micro-batch. Snapshot reads lose ties.
    window = Window.partitionBy(*KEY_COLUMNS).orderBy(
        F.col("_lsn").desc(), F.when(F.col("_op") == "r", 1).otherwise(0)
    )
    latest = (
        usable.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("_deleted", F.col("_op") == "d")
        .withColumn("_applied_at", F.current_timestamp())
        .drop("_raw")
    )

    if not spark.catalog.tableExists(table):
        latest.write.format("delta").saveAsTable(table)
        return

    latest.createOrReplaceTempView("cdc_batch")
    # `s._lsn > t._lsn` is the whole design. It's what makes a replayed topic,
    # a restarted connector, or a late event harmless. Deletes stay as
    # tombstone rows (_deleted = true) so an older update arriving afterwards
    # has something to lose against.
    spark.sql(
        f"""
        MERGE INTO {table} AS t
        USING cdc_batch AS s
        ON t.customer_id = s.customer_id
        WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    print(f"batch {batch_id}: applied {latest.count()} keys")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--table", default="silver.customers")
    parser.add_argument("--dead-letter", default="bronze.customers_cdc_dead_letter")
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--trigger-seconds", type=int, default=60)
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    stream = flatten(read_stream(spark, args.brokers, args.topic))

    # No watermark here, deliberately. Watermarks drop late data, which is
    # right for windowed aggregates and wrong for CDC: a delete that arrives
    # an hour late still has to delete something. Ordering is handled by the
    # LSN guard in the merge instead.
    query = (
        stream.writeStream.foreachBatch(
            lambda df, bid: merge_batch(spark, df, bid, args.table, args.dead_letter)
        )
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
