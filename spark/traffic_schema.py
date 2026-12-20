from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# measurement ve window_end mesajları icin ortak spark şeması
raw_schema = StructType([
    StructField("schema_version", StringType()),
    StructField("message_id", StringType()),
    StructField("message_type", StringType()),
    StructField("run_id", StringType()),
    StructField("scenario_id", StringType()),
    StructField("control_mode", StringType()),
    StructField("seed", IntegerType()),
    StructField("junction_id", StringType()),
    StructField("tls_id", StringType()),
    StructField("approach_id", StringType()),
    StructField("lane_id", StringType()),
    StructField("window_id", IntegerType()),
    StructField("sim_time_s", DoubleType()),
    StructField("produced_at_utc", StringType()),
    StructField("vehicle_count", IntegerType()),
    StructField("queue_length", IntegerType()),
    StructField("waiting_time_s", DoubleType()),
    StructField("mean_speed_mps", DoubleType()),
    StructField("occupancy_pct", DoubleType()),
    StructField("active_plan_id", StringType()),
    StructField("pending_plan_id", StringType()),
    StructField("expected_records", IntegerType())
])