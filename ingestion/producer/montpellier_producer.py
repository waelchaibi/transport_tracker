import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional, List

import requests
import yaml
from confluent_kafka import Producer as KafkaProducer
from google.transit import gtfs_realtime_pb2 as gtfsrt


def load_config(config_path: Path) -> Dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def create_producer(bootstrap_servers: list[str], linger_ms: int = 50, batch_size: int = 16384) -> KafkaProducer:
    # Map some semantics to confluent-kafka
    conf = {
        "bootstrap.servers": ",".join(bootstrap_servers),
        "queue.buffering.max.ms": linger_ms,
        # batch.size is in bytes; keep default. You can tune via "batch.size" if needed.
        "enable.idempotence": False,
        "message.timeout.ms": 5000,
    }
    return KafkaProducer(conf)


def fetch_api_json(url: str, params: Optional[Dict[str, Any]], headers: Optional[Dict[str, str]], timeout: int) -> tuple[int, Optional[dict], Optional[str]]:
    resp = requests.get(url, params=params or {}, headers=headers or {}, timeout=timeout)
    text = resp.text
    parsed: Optional[dict] = None
    try:
        parsed = resp.json()
    except Exception:
        parsed = None
    return resp.status_code, parsed, text


def fetch_api_gtfsrt(url: str, params: Optional[Dict[str, Any]], headers: Optional[Dict[str, str]], timeout: int) -> tuple[int, Optional[List[Dict[str, Any]]], Optional[bytes]]:
    resp = requests.get(url, params=params or {}, headers=headers or {}, timeout=timeout)
    feed = gtfsrt.FeedMessage()
    feed.ParseFromString(resp.content)
    vehicles: List[Dict[str, Any]] = []
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue
        v = entity.vehicle
        pos = v.position if v.HasField("position") else None
        trip = v.trip if v.HasField("trip") else None
        vehicle = v.vehicle if v.HasField("vehicle") else None
        vehicles.append({
            "entity_id": entity.id,
            "timestamp": int(v.timestamp) if v.timestamp else None,
            "vehicle": {
                "id": getattr(vehicle, "id", None),
                "label": getattr(vehicle, "label", None),
                "license_plate": getattr(vehicle, "license_plate", None),
            },
            "trip": {
                "trip_id": getattr(trip, "trip_id", None) if trip else None,
                "route_id": getattr(trip, "route_id", None) if trip else None,
                "direction_id": getattr(trip, "direction_id", None) if trip else None,
                "start_time": getattr(trip, "start_time", None) if trip else None,
                "start_date": getattr(trip, "start_date", None) if trip else None,
            },
            "position": {
                "latitude": getattr(pos, "latitude", None) if pos else None,
                "longitude": getattr(pos, "longitude", None) if pos else None,
                "bearing": getattr(pos, "bearing", None) if pos else None,
                "speed": getattr(pos, "speed", None) if pos else None,
            },
            "current_stop_sequence": getattr(v, "current_stop_sequence", None),
            "stop_id": getattr(v, "stop_id", None),
            "current_status": int(v.current_status) if hasattr(v, "current_status") else None,
            "congestion_level": int(v.congestion_level) if hasattr(v, "congestion_level") else None,
        })
    return resp.status_code, vehicles, resp.content


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    logger = logging.getLogger("producer")

    # Load config
    config_path = Path(__file__).with_name("config.yaml")
    if not config_path.exists():
        logger.error("Missing config.yaml at %s", config_path)
        sys.exit(1)
    cfg = load_config(config_path)

    api_cfg = cfg.get("api", {})
    kafka_cfg = cfg.get("kafka", {})
    producer_cfg = cfg.get("producer", {})
    message_cfg = cfg.get("message", {})

    url: str = api_cfg.get("url")
    if not url:
        logger.error("api.url is required in config.yaml")
        sys.exit(1)

    api_format: str = str(api_cfg.get("format", "json")).lower()
    params: Optional[Dict[str, Any]] = api_cfg.get("params")
    headers: Optional[Dict[str, str]] = api_cfg.get("headers")
    interval_seconds: int = int(api_cfg.get("interval_seconds", 30))
    timeout_seconds: int = int(api_cfg.get("timeout_seconds", 10))

    topic: str = kafka_cfg.get("topic", "transport.raw")
    bootstrap_servers = kafka_cfg.get("bootstrap_servers", ["localhost:9094"])  # host access

    linger_ms: int = int(producer_cfg.get("linger_ms", 50))
    batch_size: int = int(producer_cfg.get("batch_size", 16384))

    include_raw: bool = bool(message_cfg.get("include_raw", False))

    # Graceful shutdown flag
    running = True

    def handle_sigterm(_signo, _frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, handle_sigterm)
    signal.signal(signal.SIGTERM, handle_sigterm)

    producer = create_producer(bootstrap_servers, linger_ms=linger_ms, batch_size=batch_size)
    logger.info("Producer connected to %s, publishing to topic '%s'", bootstrap_servers, topic)

    backoff = 1.0
    max_backoff = 60.0

    while running:
        started = time.time()
        fetched_at = datetime.now(timezone.utc).isoformat()
        try:
            if api_format == "gtfs-rt":
                status, vehicles, raw_bytes = fetch_api_gtfsrt(url, params, headers, timeout_seconds)
                payload: Dict[str, Any] = {
                    "fetched_at": fetched_at,
                    "source_url": url,
                    "status_code": status,
                    "data_format": "gtfs-rt",
                    "vehicles": vehicles,
                }
                if include_raw and raw_bytes is not None:
                    payload["raw_hex"] = raw_bytes.hex()
                raw_size = len(raw_bytes or b"")
            else:
                status, parsed, text = fetch_api_json(url, params, headers, timeout_seconds)
                payload = {
                    "fetched_at": fetched_at,
                    "source_url": url,
                    "status_code": status,
                    "data_format": "json",
                    "data": parsed,
                }
                if include_raw or parsed is None:
                    payload["raw"] = text
                raw_size = len(text or "")

            serialized = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            producer.produce(topic, value=serialized)
            producer.poll(0)
            producer.flush(1.0)
            logger.info("Published message to %s (status=%s, size=%s)", topic, status, raw_size)
            backoff = 1.0  # reset backoff on success
        except Exception as e:
            logger.exception("Fetch/Publish failed: %s", e)
            # Exponential backoff on failure
            time.sleep(backoff)
            backoff = min(backoff * 2.0, max_backoff)

        # Sleep remaining time from interval
        elapsed = time.time() - started
        sleep_for = max(0.0, interval_seconds - elapsed)
        if sleep_for > 0 and running:
            time.sleep(sleep_for)

    try:
        producer.flush(2.0)
    except Exception:
        pass
    logger.info("Producer shut down")


if __name__ == "__main__":
    main()


