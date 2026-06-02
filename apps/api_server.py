import asyncio
import logging
import selectors
import sys
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import psycopg
from psycopg.rows import dict_row

# Configuración de logs
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("API_Server")

# Conexión a la base de datos
DB_CONN_STR = "host=localhost port=5435 dbname=spatial_iot_db user=postgres password=supersecretpassword"

app = FastAPI(
    title="Spatial IoT Platform API",
    description="API asíncrona de alto rendimiento para el control de telemetría y geofencing en tiempo real",
    version="1.0.0"
)

# Configuración de CORS: Permite que tu archivo index.html local consuma los datos sin bloqueos del navegador
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Permite peticiones desde cualquier origen local
    allow_credentials=True,
    allow_methods=["*"],  # Permite todos los métodos (GET, POST, etc.)
    allow_headers=["*"],  # Permite todos los headers
)

@app.get("/api/v1/alerts/summary")
async def get_alerts_summary():
    """Retorna el resumen consolidado de infracciones calculadas por el pipeline ETL"""
    try:
        async with await psycopg.AsyncConnection.connect(DB_CONN_STR, row_factory=dict_row) as conn:
            async with conn.cursor() as cur:
                query = """
                    SELECT 
                        s.summary_id, s.vehicle_id, s.alert_date, s.total_violations, 
                        s.max_speed_recorded, s.avg_speed_recorded, g.name as geofence_name, g.zone_type
                    FROM vehicle_alerts_summary s
                    JOIN geofences g ON s.geofence_id = g.geofence_id
                    ORDER BY s.total_violations DESC;
                """
                await cur.execute(query)
                results = await cur.fetchall()
                return {"status": "success", "count": len(results), "data": results}
    except Exception as e:
        logger.error(f"Error consultando alertas: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error")

@app.get("/api/v1/vehicles/latest")
async def get_latest_vehicles():
    """Retorna la última ubicación conocida de cada vehículo en formato GeoJSON estructurado"""
    try:
        async with await psycopg.AsyncConnection.connect(DB_CONN_STR, row_factory=dict_row) as conn:
            async with conn.cursor() as cur:
                # Usamos una query analítica temporal de TimescaleDB para extraer el último registro por vehículo
                query = """
                    SELECT 
                        vehicle_id,
                        timestamp,
                        speed,
                        ST_AsGeoJSON(geom)::json as geometry
                    FROM (
                        SELECT DISTINCT ON (vehicle_id) vehicle_id, timestamp, speed, geom
                        FROM vehicle_telemetry_raw
                        ORDER BY vehicle_id, timestamp DESC
                    ) t
                    LIMIT 100;
                """
                await cur.execute(query)
                rows = await cur.fetchall()
                
                # Estructuramos la respuesta bajo la especificación oficial de GeoJSON
                features = []
                for row in rows:
                    features.append({
                        "type": "Feature",
                        "geometry": row["geometry"],
                        "properties": {
                            "vehicle_id": str(row["vehicle_id"]),
                            "timestamp": row["timestamp"].isoformat(),
                            "speed": float(row["speed"])
                        }
                    })
                
                return {
                    "type": "FeatureCollection",
                    "count": len(features),
                    "features": features
                }
    except Exception as e:
        logger.error(f"Error consultando coordenadas GeoJSON: {e}")
        raise HTTPException(status_code=500, detail="Internal Server Error")

# Bypass para Windows: Forzar el SelectorEventLoop antes de arrancar Uvicorn
if __name__ == "__main__":
    import uvicorn
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    uvicorn.run("api_server:app", host="127.0.0.1", port=8000, reload=True)