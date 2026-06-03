"""Central settings for the Walmart streaming pipeline."""

from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_BOOTSTRAP_SERVERS_DOCKER = "kafka:29092"
TRANSACTIONS_TOPIC = "walmart_transactions"

METRICS_WINDOW_DURATION = "30 seconds"
METRICS_WATERMARK_DELAY = "30 seconds"

DELTA_BASE_PATH = PROJECT_ROOT / "data" / "delta"
CHECKPOINT_BASE_PATH = PROJECT_ROOT / "data" / "checkpoints"

RAW_TRANSACTIONS_PATH = DELTA_BASE_PATH / "raw_transactions"
ENRICHED_TRANSACTIONS_PATH = DELTA_BASE_PATH / "enriched_transactions"
SALES_METRICS_PATH = DELTA_BASE_PATH / "sales_metrics"

RAW_CHECKPOINT_PATH = CHECKPOINT_BASE_PATH / "raw_transactions"
ENRICHED_CHECKPOINT_PATH = CHECKPOINT_BASE_PATH / "enriched_transactions"
METRICS_CHECKPOINT_PATH = CHECKPOINT_BASE_PATH / "sales_metrics"
