# Personas Objetivo — `wkafka` v1.5.2

## PERSONA A — Enterprise / CTO & Platform Architect
- **Intereses:** Estabilidad del clúster Kafka, reducción de disco/red (`99.8%` ahorro en vídeo), seguridad SASL/TLS/SOCKS5, mantenibilidad.
- **Conversión:** Evaluación técnica con `enviroment/docker-compose.yml` y `benchmark_offload.py`.

## PERSONA B — Computer Vision / ML Engineer
- **Intereses:** Transmisión de frames `numpy.ndarray` 1080p sin saturar Kafka, `on_expired="drop"` para inferencia en tiempo real, `background=True` para evitar rebalanceos en tareas de 10 minutos.
- **Conversión:** Prueba de `examples/03_multimedia/`, `examples/15_long_running_background_tasks/`, `examples/16_offload_basic/`.

## PERSONA C — Python Backend / Microservices Developer
- **Intereses:** Decoradores limpios, validación Pydantic v1/v2, headers JSON automáticos, commits manuales y DLQ.
- **Conversión:** `pip install wkafka` y estrella en `https://github.com/wisrovi/wkafka`.
