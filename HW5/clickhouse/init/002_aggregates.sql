CREATE TABLE movie.daily_metrics
(
    metric_date Date,
    metric_name String,
    dimension String,
    value Float64,
    computed_at DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY (metric_date, metric_name);

CREATE TABLE movie.retention_cohort
(
    cohort_date Date,
    day_number UInt8,
    cohort_size UInt64,
    retained_users UInt64,
    retention Float64,
    computed_at DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY (cohort_date, day_number);
