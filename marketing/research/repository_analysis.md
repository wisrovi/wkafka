# Análisis Técnico y Ejecutivo del Repositorio — `wkafka` v1.5.2

## 1. Resumen Ejecutivo
`wkafka` (`v1.5.2`, licencia MIT, Python `>=3.9,<3.15`) es un framework declarativo basado en decoradores sobre Apache Kafka (`kafka-python-ng`) orientado a eliminar el boilerplate de productores, consumidores, serialización multimedia y escalado de particiones.

Su diferenciador principal frente a clientes Kafka tradicionales es la combinación de **5 serializadores nativos** (`json`, `yaml`, `image` OpenCV/Pillow, `file` binarios, `pydantic`) con un patrón **Claim-Check transparente en RAM (`WRedis`)** que reduce el payload en broker de `106.0 KB` a `166 bytes` (`654×`) en streaming HD 1080p.

## 2. Stack Tecnológico Verificado
- **Core:** `kafka-python-ng ^2.2.2`, `opencv-python ^4.9.0`, `numpy >=1.26.0,<3.0.0`, `loguru ^0.7.2`, `PyYAML ^6.0.1`, `Pillow ^10.2.0`.
- **Extras opcionales:** `python-snappy ^0.7.1` (`wkafka[snappy]`) y `wredis >=1.1.0` (`wkafka[redis]`).
- **Calidad y tooling:** `pytest ^8.0.0`, `pytest-cov`, `mypy` (`strict = true`), `ruff`, `tox`, `sphinx`.

## 3. Capacidades y Diferenciadores Clave
1. **Productores y consumidores declarativos:** `with kafka.producer() as p:` (auto-flush y cierre de sockets) y `@kafka.consumer(topic=..., format=...)`.
2. **Claim-Check RAM Offloading (`WRedis`):** Almacena frames 1080p/archivos pesados en Redis con TTL (`5s` por defecto, política `on_expired="drop"`) y envía solo un puntero JSON de `~166 bytes` por Kafka, evitando saturación de heap JVM y disco en el broker.
3. **Zero Heartbeat Dropouts (`background=True`):** Descarga tareas ML/AI largas a un `ThreadPoolExecutor` manteniendo el loop de `poll()` activo.
4. **Escalado automático de particiones (`partition_scale=True`):** Ajusta particiones vía `KafkaAdminClient` según el número de handlers registrados.
5. **Resiliencia y seguridad:** Commits manuales (`auto_commit=False`, `msg.commit()`), reintentos exponenciales con Dead Letter Queue (DLQ), `async def` nativo, Snappy/Gzip y SASL/SSL/SOCKS5.

## 4. Limitaciones y Riesgos Documentados
- Requiere un broker Apache Kafka (o KRaft en Docker Compose `enviroment/docker-compose.yml`) y, para el modo Claim-Check, Redis (`WRedis`).
- En el entorno Python global actual del host (sin entorno Poetry activo), `pytest` falla en colección (`4 errors`) por falta de `kafka-python-ng`.
- El modo Claim-Check con `on_expired="drop"` prioriza tiempo real (latencia cero en vídeo) sobre retención histórica de frames atrasados.
