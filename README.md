# 🚕 NYC Taxi Data Pipeline

Pipeline de datos **end-to-end** que ingesta, transforma, sirve y visualiza los registros de viajes de taxis amarillos de la ciudad de Nueva York. El proyecto recrea un entorno de producción usando un stack local orquestado con Docker, aplicando una arquitectura por capas (Medallion) y buenas prácticas de ingeniería de datos.

> **Alcance:** viajes de Yellow Taxi de enero, febrero y marzo de 2024.
> Datos públicos de la [NYC Taxi & Limousine Commission (TLC)](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

---

## 📊 Arquitectura

El flujo de datos sigue una arquitectura Medallion (bronze → silver → gold), orquestada por Airflow y servida a Power BI a través de una capa relacional en MySQL.

![Arquitectura del pipeline](docs/01_arquitectura_NYC_Taxi.png)

- **Ingesta (PySpark):** descarga los Parquet de NYC TLC y los deja crudos en la capa bronze.
- **Transformación (PySpark):** limpieza y conformado (silver) y agregación de métricas de negocio (gold).
- **Data Lake (MinIO):** almacena las tres capas en formato Parquet.
- **Serving (MySQL):** la capa gold se carga en tablas relacionales, listas para consumo analítico.
- **Orquestación (Airflow):** un DAG ejecuta todo el pipeline de punta a punta vía SSH.
- **Visualización (Power BI):** dashboards conectados a MySQL.
- **Databricks:** módulo paralelo como vitrina (cloud, no conectado al stack local).

---

## 🛠️ Stack tecnológico

| Categoría | Herramienta |
|---|---|
| Orquestación | Apache Airflow |
| Procesamiento | Apache Spark (PySpark) |
| Data Lake | MinIO (S3-compatible) |
| Capa de servicio | MySQL |
| Visualización | Power BI |
| Contenedores | Docker / Docker Compose |
| Lenguajes | Python, SQL |
| Librerías | pandas, SQLAlchemy, boto3 |
| Control de versiones | Git / GitHub |

---

## 🗂️ Estructura del repositorio

![Estructura del repositorio](docs/02_estructura_repo_NYC_Taxi.png)

```
nyc-taxi-pipeline/
├── docker-compose.yml      # define y conecta todos los servicios
├── .env.example            # plantilla de variables (sin secretos reales)
├── requirements.txt        # dependencias de Python del proyecto
├── README.md
│
├── airflow/
│   ├── dags/               # DAG que orquesta el pipeline
│   └── Dockerfile          # imagen de Airflow con el provider SSH
│
├── src/
│   ├── ingestion/          # descarga de NYC Taxi → bronze
│   ├── transformations/    # lógica bronze → silver → gold
│   ├── load/               # carga de gold a MySQL
│   └── common/             # config, conexiones y utilidades compartidas
│
├── sql/
│   ├── create_tables.sql   # DDL de la capa de servicio
│   ├── analysis.sql        # consultas de análisis
│   └── seeds/              # datos de referencia (taxi zone lookup)
│
├── powerbi/                # dashboards (.pbix) e imágenes
├── notebooks/              # notebooks de verificación
└── docs/                   # diagramas y documentación
```

---

## 🔄 El pipeline por capas

### 🥉 Bronze — datos crudos
Los Parquet de NYC TLC se descargan y guardan **tal cual llegan**, sin modificar. Es la fuente de verdad auditable.

### 🥈 Silver — datos limpios
Con PySpark se aplican limpieza y validaciones: cálculo de duración del viaje, corrección de códigos inválidos, filtrado de filas fuera de rango (distancias, tarifas, duraciones y pasajeros imposibles), validación de fechas y estandarización de tipos.

### 🥇 Gold — métricas de negocio
Agregaciones listas para el análisis, en tres tablas:
- **`metrics_by_hour`** — métricas por hora del día (viajes, ingresos, propina y tarifa promedio).
- **`metrics_by_zone`** — métricas por zona de origen (viajes, ingresos, distancia promedio).
- **`metrics_by_day`** — métricas por fecha (viajes, ingresos, propina y tarifa promedio).

### 🔵 Serving — MySQL
La capa gold se carga en MySQL mediante un patrón **delete-then-insert** (idempotente por mes). Una tabla de referencia de zonas (`zones`) se relaciona con las métricas mediante una clave foránea, permitiendo enriquecer los `LocationID` con nombres de zona y borough.

---

## 📈 Principales hallazgos del análisis

- **Actividad creciente en el trimestre:** la actividad diaria promedio sube mes a mes (enero → febrero → marzo), incluso descontando la diferencia de días de cada mes.
- **El jueves es el día pico:** el patrón semanal sube de lunes a jueves y baja el fin de semana, consistente con una ciudad de negocios.
- **La tarde manda:** la franja de 15 a 19 hs concentra la mayor cantidad de viajes; la madrugada (2–5 hs) es la más tranquila.
- **Volumen ≠ rentabilidad:** los aeropuertos de Queens (JFK y LaGuardia) generan mucho más ingreso *por viaje* (~$80 y ~$67) que las zonas de Manhattan (~$20–24), aunque Manhattan domina en volumen total.
- **La propina depende de la hora:** cae al ~15 % en la madrugada (viajes funcionales al aeropuerto) y sube al ~20 % en la noche (viajes sociales). En cambio, se mantiene estable frente al día de la semana o el momento del mes.

---

## 📊 Dashboards

Dashboards construidos en Power BI, conectados a la capa de servicio MySQL.

### Análisis temporal
![Análisis Temporal](powerbi/01_analisis_temporal.png)

### Análisis geográfico
![Análisis Geográfico](powerbi/02_analisis_geografico.png)

### Ritmo del día
![Ritmo del Día](powerbi/03_ritmo_del_dia.png)

---

## 🚀 Cómo ejecutar el proyecto

### Requisitos previos
- Docker y Docker Compose
- Python 3.x
- Java 17 (para PySpark)

### Pasos

1. Clonar el repositorio:
   ```bash
   git clone https://github.com/FMauro17/nyc-taxi-pipeline.git
   cd nyc-taxi-pipeline
   ```

2. Crear el archivo `.env` a partir de la plantilla y completar las credenciales:
   ```bash
   cp .env.example .env
   ```

3. Levantar los servicios:
   ```bash
   docker compose up -d
   ```

4. Instalar las dependencias de Python:
   ```bash
   pip install -r requirements.txt
   ```

5. Ejecutar el pipeline manualmente o desde Airflow (`http://localhost:8080`):
   ```bash
   python src/ingestion/ingest_bronze.py --year 2024 --months 1 2 3
   python src/transformations/transform_silver.py --year 2024 --months 1 2 3
   python src/transformations/transform_gold.py --year 2024 --months 1 2 3
   python src/load/load_metrics.py --year 2024 --months 1 2 3
   ```

---

## 👤 Autor

**Mauro Filani**
[LinkedIn](https://www.linkedin.com/in/maurofilani) · [GitHub](https://github.com/FMauro17)