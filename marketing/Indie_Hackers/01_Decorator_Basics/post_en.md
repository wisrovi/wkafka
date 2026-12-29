# Why I stopped writing raw Apache Kafka poll() loops in Python

When you are building an AI or data product as a small team, infrastructure boilerplate quietly eats your shipping week.

In Python Kafka services, every new consumer ends up repeating the same ceremony: an infinite `while True` `poll()` loop, manual `json.loads` or `cv2.imdecode` switches, heartbeat workarounds when an ML step takes longer than `max.poll.interval.ms`, and `flush()` teardown logic.

To eliminate that friction, I built `WKafka` (`v1.5.2`, MIT) on top of `kafka-python-ng ^2.2.2`. Instead of maintaining custom consumer loops per service, you declare a handler and payload format:

```python
from wkafka import WKafka

kafka = WKafka(bootstrap_servers="localhost:9092", dynamic_group_id=True)

@kafka.consumer(topic="events", format="json", background=True)
def handle_event(msg):
    print(msg.value)

with kafka.producer() as p:
    p.send(topic="events", key="job-1", value={"status": "ready"}, format="json")

kafka.run_consumers()
```

**What mattered most in practice:**
- **5 built-in serializers (`json`, `yaml`, `image`, `file`, `pydantic`):** No custom deserialization switches across OpenCV frames, files, or Pydantic v1/v2 models.
- **Non-blocking ML execution:** `background=True` dispatches work to a `ThreadPoolExecutor` so Kafka heartbeats stay alive, paired with `partition_scale=True`.
- **Optional WRedis Claim-Check:** For heavy payloads like 1080p frames, documented benchmarks in `README.md` show broker payload size dropping from 106.0 KB to 166 bytes (99.85% reduction) and P95 E2E latency dropping from 35.83 ms to 27.84 ms.

**The honest trade-off:** You still need an Apache Kafka or KRaft broker running (a Docker Compose setup is included in `enviroment/`), Claim-Check mode requires `wredis >= 1.1.0` + Redis, and running the unit tests locally requires `kafka-python-ng` and `poetry`.

For builders running Python workers on Kafka: what part of consumer orchestration still slows your team down?

https://github.com/wisrovi/wkafka
