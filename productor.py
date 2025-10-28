# kafka_producer.py
# Envia datos simulados de ventas a Kafka en tiempo real
# ------------------------------------------

from kafka import KafkaProducer
import json
import time
import random

# Crear productor y conectar al servidor Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# Listas base para generar datos simulados
productos = ['Laptop', 'Celular', 'Tablet', 'Monitor', 'Teclado', 'Audífonos']
regiones = ['Norte', 'Sur', 'Este', 'Oeste']

print("Iniciando envío de datos a Kafka...")

# Enviar datos de forma continua
while True:
    # Crear un registro aleatorio
    data = {
        'id_cliente': random.randint(1000, 9999),
        'producto': random.choice(productos),
        'cantidad': random.randint(1, 5),
        'precio_unitario': round(random.uniform(500, 2000), 2),
        'region': random.choice(regiones),
        'timestamp': time.strftime('%Y-%m-%d %H:%M:%S')
    }

    # Enviar el registro al topic 'ventas_data'
    producer.send('ventas_data', value=data)

    # Mostrar el mensaje enviado en consola
    print(f"Enviado: {data}")

    # Esperar un segundo antes de enviar el siguiente mensaje
    time.sleep(1)
