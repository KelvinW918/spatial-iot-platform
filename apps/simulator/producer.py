import asyncio
import json
import random
import uuid
from datetime import datetime, timezone
from aiokafka import AIOKafkaProducer

# --- CONFIGURACIÓN ---
BOOTSTRAP_SERVERS = "localhost:19092"
TOPIC_NAME = "telemetry_spatial_stream"
NUM_VEHICLES = 10000
EMISSION_INTERVAL = 3.0 
NUM_WORKERS = 50  # Número balanceado de conexiones paralelas a Redpanda

BASE_LAT = 4.6097
BASE_LON = -74.0817

VEHICLE_IDS = [str(uuid.uuid4()) for _ in range(NUM_VEHICLES)]
VEHICLE_STATES = {
    v_id: {
        "lat": BASE_LAT + random.uniform(-0.05, 0.05),
        "lon": BASE_LON + random.uniform(-0.05, 0.05),
        "status": random.choice(["active", "delivering", "idle"])
    }
    for v_id in VEHICLE_IDS
}

# Cola asíncrona centralizada para comunicación interna
telemetry_queue = asyncio.Queue(maxsize=50000)

async def vehicle_generator(vehicle_id):
    """Ciclo independiente de cada vehículo. Genera datos y los encola en memoria."""
    state = VEHICLE_STATES[vehicle_id]
    
    # Desfase inicial para no saturar la cola en el segundo cero
    await asyncio.sleep(random.uniform(0.0, EMISSION_INTERVAL))
    
    while True:
        try:
            if state["status"] != "idle":
                state["lat"] += random.uniform(-0.0005, 0.0005)
                state["lon"] += random.uniform(-0.0005, 0.0005)
                speed = round(random.uniform(15.0, 60.0), 2)
            else:
                speed = 0.0
            
            if random.random() < 0.05:
                state["status"] = random.choice(["active", "delivering", "idle"])

            payload = {
                "vehicle_id": vehicle_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "latitude": round(state["lat"], 6),
                "longitude": round(state["lon"], 6),
                "speed": speed,
                "status": state["status"]
            }

            # Encolar datos. Si la cola está llena, espera un instante sin romper nada.
            await telemetry_queue.put(payload)
            
        except Exception as e:
            print(f"⚠️ Error generando datos del vehículo {vehicle_id[:8]}: {e}")
            
        await asyncio.sleep(EMISSION_INTERVAL)

async def kafka_worker(producer, worker_id):
    """Worker dedicado a vaciar la cola interna y transmitir los datos a Redpanda."""
    print(f"👷 Worker-{worker_id} operativo.")
    while True:
        payload = await telemetry_queue.get()
        try:
            v_id = payload["vehicle_id"]
            payload_bytes = json.dumps(payload).encode('utf-8')
            key_bytes = v_id.encode('utf-8')
            
            # Aquí sí hacemos await controlado por el worker, regulando el flujo de red nativamente
            await producer.send(TOPIC_NAME, value=payload_bytes, key=key_bytes)
        except Exception as e:
            # Si hay un fallo temporal de red, evitamos que rompa el script entero
            pass
        finally:
            telemetry_queue.task_done()

async def main():
    print(f"🚀 Iniciando Arquitectura de Ingesta por Colas ({NUM_VEHICLES} vehículos)...")
    
    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        linger_ms=50,
        max_batch_size=131072,
        acks=1
    )
    await producer.start()
    print("✅ Conexión con Redpanda establecida con éxito.")

    # 1. Arrancar los Workers de transmisión (Consumidores de nuestra cola interna)
    workers = [
        asyncio.create_task(kafka_worker(producer, i))
        for i in range(NUM_WORKERS)
    ]

    # 2. Arrancar las tareas generadoras de los vehículos
    vehicles = [
        asyncio.create_task(vehicle_generator(v_id))
        for v_id in VEHICLE_IDS
    ]

    try:
        # Mantener el script corriendo de forma indefinida
        await asyncio.gather(*vehicles)
    except asyncio.CancelledError:
        print("\n🛑 Deteniendo el simulador...")
    finally:
        # Cancelar workers de fondo al salir
        for w in workers:
            w.cancel()
        await producer.stop()
        print("🔌 Productor desconectado de forma segura.")

if __name__ == "__main__":
    asyncio.run(main())