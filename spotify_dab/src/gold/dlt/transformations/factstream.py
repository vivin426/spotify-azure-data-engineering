from pyspark import pipelines as dp


# Source: silver FactStream (append-only streaming Delta table)
@dp.temporary_view(name="factstream_stg")
def factstream_stg():
    return spark.readStream.table("spotifycat.silver.factstream")


# Gold FactStream: SCD Type 1 (one row per stream_id, latest version wins)
dp.create_streaming_table(
    name="factstream",
    comment="Gold stream fact, SCD Type 1 on stream_id",
    expect_all_or_drop={"valid_stream_id": "stream_id IS NOT NULL"},
)

dp.create_auto_cdc_flow(
    target="factstream",
    source="factstream_stg",
    keys=["stream_id"],
    sequence_by="stream_timestamp",
    stored_as_scd_type=1,
)
