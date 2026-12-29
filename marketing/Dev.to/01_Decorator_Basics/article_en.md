---
title: "Stop writing raw Apache Kafka boilerplate in Python: decorator-driven consumers with WKafka"
published: false
tags:
  - python
  - kafka
  - dataengineering
  - opensource
---

Every Python Kafka microservice ends up with the same scaffolding: `while True` poll loops, manual `json.loads` / `cv2.imdecode` switches, heartbeat headaches on slow ML tasks, and missing `flush()` calls on shutdown.

## The Solution (`wkafka` v1.5.2, MIT)

`WKafka` wraps `kafka-python-ng ^2.2.2` into a declarative decorator API with 5 native serializers (`json`, `yaml`, `image`, `file`, `pydantic`) and context-managed producers.

### Install

```bash
pip install wkafka
```

### Runnable Example

```python
from wkafka import WKafka

kafka = WKafka(
    bootstrap_servers="localhost:9092",
    dynamic_group_id=True,
)

@kafka.consumer(topic="analytics", format="json")
def on_event(msg):
    print(f"Event key={msg.key} value={msg.value}")

with kafka.producer() as p:
    p.send(
        topic="analytics",
        key="sensor-01",
        value={"status": "ok", "cpu": 42.1},
        headers={"trace_id": "7b8f"},
        format="json",
    )

kafka.run_consumers()
```

## 4 Architectural Differentiators

1. **5 native payload serializers:** Send and receive JSON, YAML, OpenCV/Pillow images (`numpy.ndarray`), binary files (`PDF`/`ZIP`), and Pydantic v1/v2 models without custom codec boilerplate.
2. **Non-blocking ML execution (`background=True`):** Offloads slow inference handlers to a `ThreadPoolExecutor` so `max.poll.interval.ms` heartbeats stay healthy alongside `partition_scale=True`.
3. **Optional WRedis Claim-Check offloading:** Shrinks 1080p broker payloads from **106.0 KB to 166 bytes** (**99.85% reduction**), broker disk usage from **10.92 GB to 17.1 MB**, and P95 E2E latency from **35.83 ms to 27.84 ms** (documented in `README.md`).
4. **Honest scope & test environment note:** `WKafka` requires an Apache Kafka / KRaft broker (`enviroment/` includes Docker Compose), Claim-Check requires `wredis >= 1.1.0` + Redis, and running the unit suite requires `kafka-python-ng` and `poetry` (missing in bare global Python).

What is the first piece of Kafka boilerplate you would delete in your Python services?

**Repository (MIT, 17 example suites):** https://github.com/wisrovi/wkafka
