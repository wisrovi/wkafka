**[ES — Comentario oficial del autor (`u/wisrovirodriguez`)]**

Versión en español para la comunidad hispanohablante:

Escribir bucles manuales `while True` con `poll()`, bloques `json.loads` / `cv2.imdecode`, workarounds de heartbeats en tareas ML lentas y llamadas `flush()` al cerrar cada servicio Kafka en Python se vuelve repetitivo muy rápido. Construí `WKafka` (`v1.5.2`, MIT) sobre `kafka-python-ng ^2.2.2` para declarar handlers y formatos en lugar de repetir fontanería.

**Tres detalles arquitectónicos:**
1. **5 serializadores nativos de payload:** Soporta `json`, `yaml`, `image` (OpenCV/Pillow devolviendo `numpy.ndarray`), `file` (PDF/ZIP/binarios) y `pydantic` (v1 y v2).
2. **Ejecución ML no bloqueante:** `background=True` despacha la ejecución a un `ThreadPoolExecutor` para mantener sanos los heartbeats `max.poll.interval.ms`, junto a `partition_scale=True`.
3. **Offloading opcional Claim-Check con WRedis:** Reduce frames 1080p en el bróker de 106.0 KB a 166 bytes (99.85% de reducción), disco de 10.92 GB a 17.1 MB y latencia P95 E2E de 35.83 ms a 27.84 ms (documentado en `README.md`).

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

**Limitaciones honestas:**
- Requiere un bróker Apache Kafka o KRaft en ejecución (Docker Compose incluido en `enviroment/`), y el modo Claim-Check requiere `wredis >= 1.1.0` + Redis.
- Ejecutar la suite de tests unitarios requiere `kafka-python-ng` y `poetry` instalados (un Python global sin ellos da 4 errores de colección en pytest).

¿Qué parte del boilerplate de Kafka en Python os resulta más pesada ahora mismo?

Repositorio (MIT, 17 suites de ejemplos): https://github.com/wisrovi/wkafka
