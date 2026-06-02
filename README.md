Spatial & Real-Time IoT Data Platform
Plataforma de alta disponibilidad para la ingesta, procesamiento, análisis espacial y visualización en tiempo real de telemetría IoT vehicular, diseñada para soportar flujos masivos de datos concurrentes sobre un mapa interactivo.

🚀 Arquitectura del Sistema
El flujo de datos asíncrono está diseñado bajo principios de baja latencia y arquitectura "Data-First":

Generación / Ingesta: Scripts de simulación automatizados inyectan telemetría continua (coordenadas geográficas, velocidad, identificadores únicos y timestamps) recreando el comportamiento dinámico de una flota de vehículos en entornos urbanos reales.

Almacenamiento e Indexación Temporal: Uso de TimescaleDB para la gestión eficiente de series temporales combinada con la extensión PostGIS para el manejo e indexación de tipos de datos geométricos espaciales.

Pipeline Analítico (ETL): Procesos asíncronos en Python (psycopg3) que consumen ráfagas masivas de datos en memoria, evalúan las posiciones vivas contra capas de polígonos vectoriales mediante funciones espaciales como ST_Contains para detectar infracciones de velocidad/geofencing en tiempo real, y ejecutan políticas de depuración automática (Data Pruning) para optimizar el almacenamiento físico.

Capa de Distribución (API): Microservicio de alto rendimiento construido con FastAPI y Uvicorn que formatea, serializa y despacha las últimas posiciones del sistema bajo el estándar internacional GeoJSON.

Capa Visual (Frontend): Dashboard interactivo con interfaz optimizada en modo oscuro desarrollado sobre Leaflet.js. El cliente consume los endpoints de la API mediante polling asíncrono, actualizando reactivamente los marcadores en pantalla sin necesidad de recargar el navegador.

🛠️ Stack Tecnológico
Backend: Python 3.12, FastAPI, Uvicorn, Psycopg3.

Base de Datos: PostgreSQL 16+, PostGIS (Extensión Espacial), TimescaleDB (Manejo de Series Temporales).

Infraestructura: Docker & Docker Compose para aislamiento de servicios.

Frontend: HTML5, CSS3 (Custom Dark Theme), JavaScript (ES6+), Leaflet.js.

📁 Estructura del Proyecto
spatial-iot-platform/
├── apps/
│   ├── api_server.py             # Servidor API FastAPI (Distribución de GeoJSON)
│   ├── etl_geofencing_summary.py # Pipeline de datos, reglas espaciales y Data Pruning
│   ├── frontend/
│   │   └── index.html            # Dashboard visual e integración con Leaflet.js
│   └── simulator/
│       ├── consumer.py           # Consumidor analítico del flujo de telemetría
│       └── producer.py           # Simulador e inyector de eventos IoT concurrentes
├── database/
│   └── init.sql                  # Scripts de inicialización DDL, tablas e índices PostGIS
├── .gitignore                    # Exclusiones de Git (entornos virtuales, caches y temporales)
├── docker-compose.yml            # Orquestación del contenedor TimescaleDB + PostGIS
└── requirements.txt              # Manifiesto de dependencias congeladas del proyecto

🔧 Requisitos Previos y Ejecución
Asegúrate de contar con Docker / Docker Desktop y Python 3.12 configurados en tu entorno local.

1. Levantar la Infraestructura de Datos
Inicializa el contenedor con el motor de base de datos y sus extensiones espaciales en segundo plano:

docker-compose up -d

2. Instalar Dependencias del Entorno
Instala todas las librerías necesarias dentro de tu entorno virtual de Python:

pip install -r requirements.txt

3. Ejecutar el Pipeline de Datos y Servidores
Para ver el sistema operando en tiempo real, inicia los siguientes componentes en terminales dedicadas:

Paso A (Iniciar Simulación IoT): Envía coordenadas continuas a la base de datos.
python apps/simulator/producer.py

Paso B (Ejecutar Motor Analítico ETL): Procesa geofencing e infracciones.
python apps/etl_geofencing_summary.py

Paso C (Lanzar el Servidor API): Expone los datos listos para el mapa.
python apps/api_server.py

4. Visualización en Tiempo Real
Abre el archivo apps/frontend/index.html directamente en tu navegador web preferido para observar el flujo dinámico de los vehículos actualizándose asíncronamente en el mapa en modo oscuro.
