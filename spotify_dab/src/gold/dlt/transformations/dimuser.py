from pyspark import pipelines as dp


# Source: silver DimUser (append-only streaming Delta table)
@dp.temporary_view(name="dimuser_stg")
def dimuser_stg():
    return spark.readStream.table("spotifycat.silver.dimuser")


# Gold DimUser: SCD Type 2 (keeps history via __START_AT / __END_AT)
dp.create_streaming_table(
    name="dimuser",
    comment="Gold user dimension, SCD Type 2 on user_id",
    expect_all_or_drop={"valid_user_id": "user_id IS NOT NULL"},
)

dp.create_auto_cdc_flow(
    target="dimuser",
    source="dimuser_stg",
    keys=["user_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
