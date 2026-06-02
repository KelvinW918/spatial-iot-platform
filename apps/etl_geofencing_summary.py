import asyncio
import logging
import selectors
from datetime import datetime, timezone
import psycopg

# Configuración de logs
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("ETL_Geofencing")

# Conexión directa a TimescaleDB (Mapeado al puerto 5435 de tu Windows)
DB_CONN_STR = "host=localhost port=5435 dbname=spatial_iot_db user=postgres password=supersecretpassword"

async def run_batch_etl():
    logger.info("Iniciando pipeline ETL de agregación analítica...")
    
    # Fecha de procesamiento actual utilizando objetos aware de zona horaria (UTC)
    target_date = datetime.now(timezone.utc).date()
    
    try:
        async with await psycopg.AsyncConnection.connect(DB_CONN_STR) as conn:
            async with conn.cursor() as cur:
                
                # 1. TRANSFORMAR Y CARGAR (Insertar agregados de infracciones)
                # Cruzamos la telemetría bruta del día con los polígonos de geocercas
                logger.info(f"Procesando infracciones geoespaciales para la fecha: {target_date}")
                
                etl_query = """
                    INSERT INTO vehicle_alerts_summary (
                        vehicle_id, geofence_id, alert_date, total_violations, max_speed_recorded, avg_speed_recorded
                    )
                    SELECT 
                        t.vehicle_id,
                        g.geofence_id,
                        t.timestamp::date as alert_date,
                        COUNT(*) as total_violations,
                        MAX(t.speed) as max_speed_recorded,
                        AVG(t.speed) as avg_speed_recorded
                    FROM vehicle_telemetry_raw t
                    JOIN geofences g ON ST_Contains(g.geom, t.geom)
                    WHERE t.speed > g.max_allowed_speed 
                      AND t.timestamp::date = %s
                    GROUP BY t.vehicle_id, g.geofence_id, t.timestamp::date
                    ON CONFLICT (vehicle_id, geofence_id, alert_date) 
                    DO UPDATE SET 
                        total_violations = EXCLUDED.total_violations,
                        max_speed_recorded = GREATEST(vehicle_alerts_summary.max_speed_recorded, EXCLUDED.max_speed_recorded),
                        avg_speed_recorded = EXCLUDED.avg_speed_recorded;
                """
                
                await cur.execute(etl_query, (target_date,))
                rows_affected = cur.rowcount
                logger.info(f"¡Carga completada exitosamente! Resúmenes analíticos procesados.")
                
                # 2. POLÍTICA DE RETENCIÓN MANUAL (Data Pruning)
                # Para evitar que el volumen sature el almacenamiento de Docker,
                # limpiamos los datos raw que tengan más de 1 día de antigüedad.
                logger.info("Ejecutando limpieza preventiva de telemetría obsoleta (Data Pruning)...")
                
                prune_query = """
                    DELETE FROM vehicle_telemetry_raw 
                    WHERE timestamp < NOW() - INTERVAL '1 day';
                """
                await cur.execute(prune_query)
                deleted_rows = cur.rowcount
                logger.info(f"Limpieza finalizada. Se eliminaron {deleted_rows} registros brutos antiguos.")
                
                # Confirmar transacciones de forma segura
                await conn.commit()
                
    except Exception as e:
        logger.error(f"Fallo crítico en la ejecución del ETL: {e}")

if __name__ == "__main__":
    # Forzamos a asyncio a usar el SelectorEventLoop compatible con los sockets de psycopg en Windows
    selector_loop_factory = lambda: asyncio.SelectorEventLoop(selectors.SelectSelector())
    
    asyncio.run(run_batch_etl(), loop_factory=selector_loop_factory)