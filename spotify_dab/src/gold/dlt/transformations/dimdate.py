from pyspark import pipelines as dp


# Source: silver DimDate (append-only streaming Delta table)
@dp.temporary_view(name="dimdate_stg")
def dimdate_stg():
    return spark.readStream.table("spotifycat.silver.dimdate")


# Gold DimDate: SCD Type 1 (one current row per date_key)
dp.create_streaming_table(
    name="dimdate",
    comment="Gold date dimension, SCD Type 1 on date_key",
    expect_all_or_drop={"valid_date_key": "date_key IS NOT NULL"},
)

dp.create_auto_cdc_flow(
    target="dimdate",
    source="dimdate_stg",
    keys=["date_key"],
    sequence_by="date",
    stored_as_scd_type=1,
)
