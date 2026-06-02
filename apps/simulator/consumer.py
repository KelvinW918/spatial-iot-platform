import asyncio
import json
import socket
import traceback
import sys
from aiokafka import AIOKafkaConsumer
import psycopg
from psycopg_pool import AsyncConnectionPool

# --- CONFIGURACIÓN ---
BOOTSTRAP_SERVERS = "localhost:19092"
TOPIC_NAME = "telemetry_spatial_stream"
GROUP_ID = "spatial_iot_processor_group"

# DSN compatible con psycopg apuntando al puerto exclusivo mapeado en Docker
DB_DSN = "postgresql://postgres:supersecretpassword@127.0.0.1:5435/spatial_iot_db"

BATCH_SIZE = 1000      
BATCH_TIMEOUT = 1.0    

async def diagnose_network():
    """Prueba de bajo nivel para ver si el puerto responde a nivel de socket TCP"""
    print("\n🔍 --- INICIANDO DIAGNÓSTICO DE RED DE BAJO NIVEL ---")
    target_host = "127.0.0.1"
    target_port = 5435 # Ajustado al puerto exclusivo
    
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2.0)
        s.connect((target_host, target_port))
        print(f"📡 TCP Socket: ¡ÉXITO! El puerto {target_port} en {target_host} está ABIERTO y aceptando bytes.")
        s.close()
    except Exception as e:
        print(f"❌ TCP Socket: FALLÓ la conexión física al puerto {target_port}. Detalle: {e}")
        return

async def process_batch(db_pool, batch_messages):
    if not batch_messages:
        return
    
    # Mapeo plano de registros
    records = [
        (m["vehicle_id"], m["timestamp"], m["longitude"], m["latitude"], m["speed"], m["status"])
        for m in batch_messages
    ]
    
    # Query adaptada al formateo estándar de psycopg (%s)
    query = """
        INSERT INTO vehicle_telemetry_raw (vehicle_id, timestamp, geom, speed, status)
        VALUES (%s, %s, ST_SetSRID(ST_MakePoint(%s, %s), 4326), %s, %s);
    """
    try:
        # Adquirimos conexión del pool asíncrono de psycopg
        async with db_pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.executemany(query, records)
        print(f"📦 Lote de {len(batch_messages)} registros geoespaciales insertado con éxito en TimescaleDB.")
    except Exception as e:
        print(f"⚠️ Error crítico al insertar lote en la BD: {e}")

async def main():
    print(f"📥 Iniciando Consumidor de Telemetría Geoespacial de Alta Disponibilidad...")
    
    db_pool = None
    retries = 3  
    
    while retries > 0:
        try:
            print(f"🔌 Intentando conectar a: {DB_DSN} (Intentos restantes: {retries})...")
            
            # Inicializamos el pool asíncrono nativo de psycopg (Libpq nativa)
            # max_size optimizado a 3 para evitar saturación del socket e interrupciones del S.O.
            db_pool = AsyncConnectionPool(
                conninfo=DB_DSN,
                min_size=1,
                max_size=3,
                open=False # No abrir en frío todas las conexiones para evitar bloqueos del S.O.
            )
            await db_pool.open()
            print("✅ Pool de conexiones a PostgreSQL/PostGIS inicializado con éxito mediante LibPQ Nativa.")
            break
        except Exception as e:
            retries -= 1
            print(f"\n❌ Error de enlace detectado:")
            print("-" * 60)
            traceback.print_exc()  
            print("-" * 60)
            if retries > 0:
                print("Esperando 3 segundos para el próximo reintento...\n")
                await asyncio.sleep(3)
            
    if not db_pool:
        print("❌ No se pudo establecer comunicación con el cluster.")
        await diagnose_network()
        print("-----------------------------------------------------\n")
        return

    # 2. Inicializar el consumidor de Redpanda
    consumer = AIOKafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000
    )
    
    await consumer.start()
    print(f"🚀 Escuchando Redpanda en el tópico '{TOPIC_NAME}'...")

    current_batch = []
    last_flush_time = asyncio.get_event_loop().time()

    try:
        while True:
            try:
                result = await asyncio.wait_for(consumer.getone(), timeout=0.1)
                payload = json.loads(result.value.decode('utf-8'))
                current_batch.append(payload)
            except asyncio.TimeoutError:
                pass

            now = asyncio.get_event_loop().time()
            if len(current_batch) >= BATCH_SIZE or (now - last_flush_time >= BATCH_TIMEOUT and current_batch):
                await process_batch(db_pool, current_batch)
                current_batch = []
                last_flush_time = now

    except asyncio.CancelledError:
        print("\n🛑 Deteniendo el consumidor de forma controlada...")
    finally:
        await consumer.stop()
        if db_pool:
            await db_pool.close()
        print("🔌 Conexiones cerradas de forma segura.")

if __name__ == "__main__":
    if sys.platform == 'win32':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        print("🔧 Política de red ajustada a SelectorEventLoop para entornos Windows.")

    asyncio.run(main())