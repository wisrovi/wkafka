# Deja de escribir boilerplate de Apache Kafka en Python: consumidores declarativos con WKafka

## Cómo envolver `kafka-python-ng` en una API basada en decoradores elimina bucles manuales con `poll()`, serializadores de bytes y caídas de heartbeat en 5 formatos nativos

Escribir microservicios Apache Kafka en Python suele obligar a repetir el mismo andamiaje: bucles `while True`, bloques `json.loads` / `cv2.imdecode`, gestión de heartbeats durante tareas lentas y llamadas manuales a `flush()` antes de cerrar el proceso.

Incluso cuando el cliente subyacente (`kafka-python-ng`) es sólido, duplicar esa fontanería en diez servicios convierte simples handlers de eventos en código frágil.

---

## 1. El Problema Técnico

En clientes Kafka crudos en Python aparecen tres puntos de fricción recurrentes en producción:

1. **Serialización dispersa:** Cada productor y consumidor reimplementa codificación JSON, YAML, archivos binarios o imágenes OpenCV/Pillow.
2. **Timeouts de heartbeat en tareas lentas:** Los handlers síncronos que ejecutan inferencia ML o I/O pesado dentro del bucle `poll()` pueden superar `max.poll.interval.ms` y provocar rebalanceos del grupo de consumidores.
3. **Fugas de sockets y mensajes sin flush:** Terminar un script o worker sin llamar explícitamente a `flush()` y `close()` puede descartar registros en búfer.

---

## 2. Decisiones Arquitectónicas

`WKafka` (`v1.5.2`, MIT, Python `>=3.9,<3.15`) envuelve `kafka-python-ng ^2.2.2` en una capa declarativa diseñada sobre cuatro decisiones:

- **Registro de consumidores con decoradores:** `@kafka.consumer(topic=..., format=...)` enlaza una función handler directamente con un tópico y su serializador.
- **Productores con context manager:** `with kafka.producer() as p:` garantiza `flush()` y cierre limpio al salir del bloque.
- **5 serializadores nativos de serie:** `json`, `yaml`, `image` (OpenCV `^4.9` / Pillow `^10.2`), `file` (PDF/ZIP/binarios) y `pydantic` (v1 y v2).
- **Ejecución no bloqueante y escalado:** `background=True` despacha mensajes a un `ThreadPoolExecutor` para mantener vivos los heartbeats, mientras `partition_scale=True` habilita escalado dinámico.

---

## 3. Implementación y Código Real

Instala el paquete (con soporte opcional para compresión Snappy o offloading Claim-Check con WRedis cuando lo necesites):

```bash
pip install wkafka
```

Ejemplo mínimo de consumidor y productor con context manager en `WKafka`:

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

# Inicia los consumidores registrados
kafka.run_consumers()
```

En pipelines de visión artificial o multimodales, cambiar `format="json"` a `format="image"` decodifica frames entrantes directamente en un `numpy.ndarray` sin código manual de `imencode`/`imdecode`.

---

## 4. Trade-offs y Límites Honestos

La claridad técnica exige indicar qué **no** sustituye la librería:

- **Dependencia de bróker:** `WKafka` es un wrapper cliente en Python; requiere un bróker Apache Kafka o KRaft en ejecución (se incluye configuración Docker Compose en `enviroment/`).
- **Dependencia opcional Claim-Check:** Descargar payloads pesados (como frames 1080p) mediante modo Claim-Check requiere `wredis >= 1.1.0` y una instancia Redis.
- **Nota sobre el entorno de tests:** Ejecutar la suite unitaria requiere `kafka-python-ng` y `poetry` instalados (un Python global sin esas dependencias produce 4 errores de colección en pytest).

---

## 5. Verificación y Resultados Observados

Todas las afirmaciones de este artículo enlazan con artefactos verificados del repositorio:

- **17 suites de ejemplos reproducibles** en `examples/` cubriendo JSON, YAML, imágenes OpenCV/Pillow, archivos binarios, validación Pydantic, commits manuales, reintentos con DLQ y handlers asíncronos.
- **Tipado estático estricto:** `mypy` configurado con `strict = true` en `pyproject.toml`.
- **Benchmark Claim-Check HD 1080p** (documentado en `README.md`): mover los frames a Redis reduce el tamaño del mensaje en el bróker de **106.0 KB a 166 bytes** (654x menor, **99.85% de reducción**), baja el uso de disco del bróker de **10.92 GB a 17.1 MB** (-99.8%) y reduce la latencia P95 E2E de **35.83 ms a 27.84 ms** (-22%).

---

## 6. Conclusiones

Si tus servicios Python dedican más líneas a cablear bucles `poll()` y códecs de bytes que a procesar eventos de dominio, un wrapper declarativo elimina esa carga conservando acceso completo a la configuración de `kafka-python-ng` vía `**extra_config`.

¿Qué parte del boilerplate de Kafka eliminarías primero en tu stack Python?

---

## Recursos

- **Repositorio GitHub (MIT, 17 suites de ejemplos):** https://github.com/wisrovi/wkafka
