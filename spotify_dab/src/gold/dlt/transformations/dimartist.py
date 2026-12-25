from pyspark import pipelines as dp


# Source: silver DimArtist (append-only streaming Delta table)
@dp.temporary_view(name="dimartist_stg")
def dimartist_stg():
    return spark.readStream.table("spotifycat.silver.dimartist")


# Gold DimArtist: SCD Type 2 (keeps history via __START_AT / __END_AT)
dp.create_streaming_table(
    name="dimartist",
    comment="Gold artist dimension, SCD Type 2 on artist_id",
    expect_all_or_drop={"valid_artist_id": "artist_id IS NOT NULL"},
)

dp.create_auto_cdc_flow(
    target="dimartist",
    source="dimartist_stg",
    keys=["artist_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
