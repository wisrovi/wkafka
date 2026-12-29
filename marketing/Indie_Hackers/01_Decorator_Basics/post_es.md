# Por qué dejé de escribir bucles poll() manuales de Apache Kafka en Python

Cuando construyes un producto de IA o datos en un equipo pequeño, el boilerplate de infraestructura consume silenciosamente tu semana de entregas.

En servicios Python con Kafka, cada nuevo consumidor termina repitiendo la misma ceremonia: un bucle infinito `while True` con `poll()`, switches manuales de `json.loads` o `cv2.imdecode`, parches de heartbeat cuando una tarea ML supera `max.poll.interval.ms` y lógica de `flush()` al cerrar.

Para eliminar esa fricción, construí `WKafka` (`v1.5.2`, licencia MIT) sobre `kafka-python-ng ^2.2.2`. En lugar de mantener bucles manuales por servicio, declaras un handler y su formato de payload:

```bash
pip install wkafka
```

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

**Lo que más marcó la diferencia en producción:**
- **5 serializadores integrados (`json`, `yaml`, `image`, `file`, `pydantic`):** Sin switches manuales de deserialización entre frames OpenCV, archivos o modelos Pydantic v1/v2.
- **Ejecución ML no bloqueante:** `background=True` despacha la carga a un `ThreadPoolExecutor` para mantener vivos los heartbeats de Kafka, junto con `partition_scale=True`.
- **Claim-Check opcional con WRedis:** Para payloads pesados como frames 1080p, los benchmarks documentados en `README.md` muestran una reducción de tamaño en broker de 106.0 KB a 166 bytes (99.85%) y de latencia P95 E2E de 35.83 ms a 27.84 ms.

**El trade-off honesto:** Sigues necesitando un broker Apache Kafka o KRaft activo (se incluye Docker Compose en `enviroment/`), el modo Claim-Check requiere `wredis >= 1.1.0` + Redis, y ejecutar la suite de tests unitarios localmente exige `kafka-python-ng` y `poetry`.

Para quienes operan workers Python sobre Kafka: ¿qué parte de la orquestación de consumidores te hace perder más tiempo hoy?

https://github.com/wisrovi/wkafka
