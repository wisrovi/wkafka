### Tweet 1/3
Deja de incrustar trace_id y tenant_id dentro del JSON de tus mensajes Kafka para enrutar eventos. Acopla metadatos de enrutamiento al esquema de negocio y rompe payloads binarios o Pydantic.

### Tweet 2/3
WKafka (v1.5.2, MIT) trata el enrutamiento y diagnóstico como primitivas nativas:
- headers={...} nativos en producer.send (Message.headers)
- Headers DLQ automáticos: x-error-message, x-original-topic, x-original-offset
- partition_scale=True (create_partitions())

### Tweet 3/3
Requiere un broker Kafka o KRaft activo (Compose en enviroment/); las particiones creadas no se pueden reducir. ¿Cómo enrutáis los trace_id en Kafka?

pip install wkafka
https://github.com/wisrovi/wkafka

#Python #ApacheKafka #OpenSource
