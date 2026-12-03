from prometheus_client import Counter, Gauge, Histogram

consumer_lag = Gauge("consumer_lag", "Latest offset minus committed offset", ["partition"])
events_processed = Counter("events_processed_total", "Processed events", ["event_type"])
event_processing_duration = Histogram("event_processing_duration_seconds", "Time to process one event")
cassandra_write_errors = Counter("cassandra_write_errors_total", "Failed writes to cassandra")
