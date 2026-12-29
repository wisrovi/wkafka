---
title: "Deja de escribir boilerplate de Apache Kafka en Python: consumidores declarativos con WKafka"
published: false
tags:
  - python
  - kafka
  - opensource
  - spanish
---

Cada microservicio Kafka en Python acaba repitiendo el mismo andamiaje: bucles `while True` con `poll()`, bloques manuales `json.loads` / `cv2.imdecode`, problemas de heartbeat en tareas ML lentas y llamadas olvidadas a `flush()` al cerrar.

## La Solución (`wkafka` v1.5.2, MIT)

`WKafka` envuelve `kafka-python-ng ^2.2.2` en una API declarativa basada en decoradores con 5 serializadores nativos (`json`, `yaml`, `image`, `file`, `pydantic`) y productores con context manager.

### Instalación

```bash
pip install wkafka
```

### Ejemplo Ejecutable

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

## 4 Diferenciadores Arquitectónicos

1. **5 serializadores nativos de payload:** Envía y recibe JSON, YAML, imágenes OpenCV/Pillow (`numpy.ndarray`), archivos binarios (`PDF`/`ZIP`) y modelos Pydantic v1/v2 sin códecs manuales.
2. **Ejecución ML no bloqueante (`background=True`):** Despacha handlers de inferencia lentos a un `ThreadPoolExecutor` manteniendo vivos los heartbeats `max.poll.interval.ms` junto a `partition_scale=True`.
3. **Offloading opcional Claim-Check con WRedis:** Reduce payloads 1080p en el bróker de **106.0 KB a 166 bytes** (**99.85% de reducción**), el uso de disco de **10.92 GB a 17.1 MB** y la latencia P95 E2E de **35.83 ms a 27.84 ms** (documentado en `README.md`).
4. **Alcance y entorno de tests transparentes:** `WKafka` requiere un bróker Apache Kafka / KRaft (`enviroment/` incluye Docker Compose), Claim-Check requiere `wredis >= 1.1.0` + Redis, y ejecutar la suite unitaria requiere `kafka-python-ng` y `poetry` (ausentes en Python global).

¿Qué parte del boilerplate de Kafka eliminarías primero en tus servicios Python?

**Repositorio (MIT, 17 suites de ejemplos):** https://github.com/wisrovi/wkafka
