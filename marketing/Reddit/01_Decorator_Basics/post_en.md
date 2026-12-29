**Title:** [P] Stop writing raw Apache Kafka poll() loops in Python: decorator-driven consumers with WKafka (v1.5.2, MIT)

Writing manual `while True` poll loops, `json.loads` / `cv2.imdecode` switch blocks, heartbeat workarounds for slow ML tasks, and `flush()` teardown across every Python Kafka service gets repetitive fast.

I built `WKafka` on top of `kafka-python-ng ^2.2.2` so services declare handlers and formats instead of plumbing.

**Three architectural details:**
1. **5 native payload serializers:** Supports `json`, `yaml`, `image` (OpenCV/Pillow returning `numpy.ndarray`), `file` (PDF/ZIP/binary), and `pydantic` (v1 & v2).
2. **Non-blocking ML execution:** `background=True` dispatches handler execution to a `ThreadPoolExecutor` so `max.poll.interval.ms` heartbeats stay healthy, paired with `partition_scale=True`.
3. **Optional WRedis Claim-Check offloading:** Shrinks 1080p frames on the broker from 106.0 KB to 166 bytes (99.85% reduction), broker disk usage from 10.92 GB to 17.1 MB, and P95 E2E latency from 35.83 ms to 27.84 ms (documented in `README.md`).

```python
from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", dynamic_group_id=True)

@kafka.consumer(topic="analytics", format="json")
def on_event(msg):
    print(msg.value)

with kafka.producer() as p:
    p.send(topic="analytics", key="s1", value={"cpu": 42.1}, format="json")

kafka.run_consumers()
```

**Honest limitations:**
- Requires a running Apache Kafka or KRaft broker (Docker Compose included in `enviroment/`), and Claim-Check mode requires `wredis >= 1.1.0` + Redis.
- Running the local unit test suite requires `kafka-python-ng` and `poetry` installed (a bare global Python hits 4 pytest collection errors).

What Kafka boilerplate in Python annoys you most right now?

Repo (MIT, 17 example suites): https://github.com/wisrovi/wkafka
