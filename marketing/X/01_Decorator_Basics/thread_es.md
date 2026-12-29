### Tweet 1/3
Escribir bucles while True con poll() de Apache Kafka, switches json.loads / cv2.imdecode y parches de heartbeat en cada servicio Python frena a los equipos.

Así reemplaza WKafka (v1.5.2, MIT) ese boilerplate con decoradores. 🧵

### Tweet 2/3
from wkafka import WKafka
kafka = WKafka(bootstrap_servers="localhost:9092")

@kafka.consumer(topic="events", format="json")
def on_msg(msg):
    print(msg.value)

kafka.run_consumers()

5 serializadores, background=True y Claim-Check con WRedis (106 KB -> 166 B).

### Tweet 3/3
Requiere un broker Kafka/KRaft (incluye Docker Compose en enviroment/; Claim-Check usa Redis).

pip install wkafka

¿Qué boilerplate de Kafka te quita más tiempo?
https://github.com/wisrovi/wkafka

#Python #ApacheKafka #WisroviSuite
