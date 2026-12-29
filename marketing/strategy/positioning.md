# Estrategia de Posicionamiento — `wkafka` v1.5.2

## Problema Principal
Los clientes Apache Kafka tradicionales en Python exigen decenas de líneas de boilerplate para serialización, poll loops, commits manuales, reconexiones y backoff. Cuando se transmiten imágenes OpenCV 1080p o tareas ML de varios minutos, los brokers sufren saturación de heap JVM/disco y caídas de heartbeat por timeouts de `poll()`.

## Solución (`wkafka` v1.5.2, MIT)
Framework Python basado en decoradores (`@kafka.consumer`, `with kafka.producer() as p:`) sobre `kafka-python-ng` con 5 serializadores nativos (`json`, `yaml`, `image`, `file`, `pydantic`), offloading RAM transparente en `WRedis` (patrón Claim-Check), ejecución desacoplada en `ThreadPoolExecutor` (`background=True`), auto-escalado de particiones (`partition_scale=True`) y DLQ con reintentos exponenciales.

## Propuesta de Valor & Diferenciadores Verificados
1. **Claim-Check RAM Offloading (`WRedis`):** Reduce el payload de frames HD 1080p en el broker de `106.0 KB` a `166 bytes` (`654×` menor) y el disco en `99.8%` (`10.92 GB` -> `17.1 MB` por hora a 30 FPS), bajando la latencia media E2E de `24.89 ms` a `16.49 ms` (`-34%`).
2. **Zero Heartbeat Dropouts (`background=True`):** Mantiene activo el hilo de `poll()` mientras workers ML procesan tareas largas.
3. **5 Serializadores Nativos + Seguridad Enterprise:** JSON, YAML, imágenes OpenCV/Pillow, archivos binarios y Pydantic v1/v2 con SASL/SSL/SOCKS5.

## Objeciones y Trade-offs Honestos
- Requiere un broker Apache Kafka / KRaft y, para el modo Claim-Check, una instancia Redis (`WRedis`).
- Con `on_expired="drop"` (TTL 5s), los frames atrasados se descartan para garantizar latencia cero en tiempo real, no retención histórica.
