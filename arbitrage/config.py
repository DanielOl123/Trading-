"""Configuration for the independent arbitrage bot."""
from decimal import Decimal

# Filters: strictly greater than these thresholds.
MIN_LIQUIDITY = Decimal("10000")
MIN_VOLUME24 = Decimal("10000")

# WebSocket pool and initial HTTP snapshots.
STREAM_SHARD = 800
STREAM_CONNECTIONS = 10
STREAM_DEFAULT = STREAM_SHARD * STREAM_CONNECTIONS
SUBSCRIBE_BATCH = 100
SUBSCRIBE_INTERVAL = .10
REPAIR_INTERVAL = 5
WARMUP_BATCH = 100
WARMUP_WORKERS = 4

# Strict quote freshness.
TTL_MS = 200
MAX_PAIR_SKEW_MS = 200
MAX_SOURCE_AGE_MS = 300

# Reporting and metadata.
REPORT_LIMIT = 10
METADATA_TTL = 180
SCAN_SECONDS = 45
REPORT_SECONDS = .05
STATS_SECONDS = 1
