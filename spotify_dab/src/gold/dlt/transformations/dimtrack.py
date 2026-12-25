from pyspark import pipelines as dp


# Source: silver DimTrack (append-only streaming Delta table)
@dp.temporary_view(name="dimtrack_stg")
def dimtrack_stg():
    return spark.readStream.table("spotifycat.silver.dimtrack")


# Gold DimTrack: SCD Type 2 (keeps history via __START_AT / __END_AT)
dp.create_streaming_table(
    name="dimtrack",
    comment="Gold track dimension, SCD Type 2 on track_id",
    expect_all_or_drop={"valid_track_id": "track_id IS NOT NULL"},
)

dp.create_auto_cdc_flow(
    target="dimtrack",
    source="dimtrack_stg",
    keys=["track_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
