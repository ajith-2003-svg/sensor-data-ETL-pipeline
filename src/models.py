from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
)

metadata = MetaData()


dim_machine = Table(
    "dim_machine",
    metadata,

    Column(
        "machine_id",
        Integer,
        primary_key=True,
        autoincrement=False,
    ),

    Column(
        "machine_name",
        String(100),
        nullable=False,
    ),

    Column(
        "location",
        String(150),
        nullable=False,
    ),

    Column(
        "machine_type",
        String(50),
        nullable=False,
    ),
)


fact_sensor_reading = Table(
    "fact_sensor_reading",
    metadata,

    Column(
        "fact_id",
        BigInteger,
        primary_key=True,
        autoincrement=True,
    ),

    Column(
        "reading_id",
        BigInteger,
        nullable=False,
    ),

    Column(
        "machine_id",
        Integer,
        nullable=False,
        index=True,
    ),

    Column(
        "sensor_type",
        String(50),
        nullable=False,
        index=True,
    ),

    Column(
        "timestamp",
        DateTime,
        nullable=False,
        index=True,
    ),

    Column(
        "reading_date",
        Date,
        nullable=False,
        index=True,
    ),

    Column(
        "reading_hour",
        DateTime,
        nullable=False,
    ),

    Column(
        "value",
        Float,
        nullable=False,
    ),

    Column(
        "was_value_missing",
        Boolean,
        nullable=False,
        default=False,
    ),

    Column(
        "imputation_method",
        String(50),
        nullable=False,
    ),

    Column("rolling_avg_5", Float),
    Column("rolling_avg_15", Float),
    Column("rolling_avg_60", Float),

    Column("rolling_std_5", Float),
    Column("rolling_std_15", Float),
    Column("rolling_std_60", Float),

    Column("threshold_min", Float),
    Column("threshold_max", Float),

    Column(
        "threshold_anomaly",
        Boolean,
        nullable=False,
        default=False,
    ),

    Column(
        "statistical_anomaly",
        Boolean,
        nullable=False,
        default=False,
    ),

    Column("z_score", Float),

    Column(
        "is_anomaly",
        Boolean,
        nullable=False,
        default=False,
    ),

    Column(
        "anomaly_type",
        String(30),
        nullable=False,
    ),

    UniqueConstraint(
        "machine_id",
        "sensor_type",
        "timestamp",
        name="uq_sensor_event",
    ),
)


agg_machine_metrics = Table(
    "agg_machine_metrics",
    metadata,

    Column(
        "metric_id",
        BigInteger,
        primary_key=True,
        autoincrement=True,
    ),

    Column(
        "machine_id",
        Integer,
        nullable=False,
        index=True,
    ),

    Column(
        "sensor_type",
        String(50),
        nullable=False,
        index=True,
    ),

    Column(
        "metric_period",
        String(20),
        nullable=False,
    ),

    Column(
        "period_start",
        DateTime,
        nullable=False,
        index=True,
    ),

    Column("average_sensor_value", Float),
    Column("minimum_sensor_value", Float),
    Column("maximum_sensor_value", Float),

    Column(
        "reading_count",
        Integer,
        nullable=False,
    ),

    Column(
        "anomaly_count",
        Integer,
        nullable=False,
    ),

    Column(
        "missing_value_count",
        Integer,
        nullable=False,
    ),

    Column(
        "anomaly_rate",
        Float,
        nullable=False,
    ),

    Column(
        "missing_value_rate",
        Float,
        nullable=False,
    ),

    Column(
        "maintenance_required",
        Boolean,
        nullable=False,
        default=False,
    ),

    UniqueConstraint(
        "machine_id",
        "sensor_type",
        "metric_period",
        "period_start",
        name="uq_machine_metric_period",
    ),
)


etl_audit_log = Table(
    "etl_audit_log",
    metadata,

    Column(
        "run_id",
        BigInteger,
        primary_key=True,
        autoincrement=True,
    ),

    Column(
        "start_time",
        DateTime,
        nullable=False,
    ),

    Column(
        "end_time",
        DateTime,
        nullable=True,
    ),

    Column(
        "status",
        String(20),
        nullable=False,
    ),

    Column(
        "machine_rows_extracted",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "sensor_rows_extracted",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "sensor_rows_transformed",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "sensor_rows_loaded",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "missing_sensor_values",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "duplicate_readings_removed",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "orphan_sensor_readings",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "out_of_order_readings",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "total_anomalies",
        Integer,
        nullable=False,
        default=0,
    ),

    Column(
        "error_message",
        Text,
        nullable=True,
    ),
)