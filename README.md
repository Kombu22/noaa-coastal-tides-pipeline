# NOAA Coastal Tides Pipeline

Pipeline de datos de NOAA para comparar el nivel de agua observado con la marea prevista en San Francisco (Golden Gate, `9414290`) y Nueva York (The Battery, `8518750`).

**Estado actual.** Docker Compose levanta el entorno local. El DAG manual `tides_pipeline` ejecuta `warehouse_smoke` con Cosmos y dbt sobre PostgreSQL. La ingesta diaria y las capas Bronze, Silver y Gold forman parte del diseño previsto.

## Fuente y periodicidad

La API NOAA CO-OPS entrega `water_level` (observaciones) y `predictions` (predicciones). Para ambos productos se solicitarán alturas en metros, timestamps UTC y datum MLLW. Las observaciones tienen resolución de seis minutos y las predicciones se solicitarán con `interval=6`.

La ingesta prevista corre una vez al día y procesa el último día UTC completo. La fecha también se podrá indicar para reprocesar días históricos. La grilla de cada día va de 00:00 a 23:54 UTC y tiene 288 marcas esperadas por estación y producto. Con cobertura completa, se esperan **1.152 filas de origen por día** y hasta **576 filas comparables por día**. Los conteos reales dependen de la cobertura.

## Linaje previsto

```mermaid
flowchart TD
    NOAA["NOAA CO-OPS · observaciones y predicciones"] --> EX["Airflow · extracción diaria"]
    EX --> B["Bronze · Parquet por fecha UTC, estación y producto"]
    B --> PG["PostgreSQL · tablas de carga"]
    PG --> S["Silver · dbt valida y cruza por estación y timestamp UTC"]
    S --> G["Gold · dbt resume desvíos y cobertura por estación y día"]
```

| Capa | Grano | Columnas previstas |
|---|---|---|
| Bronze | Una fila de NOAA por estación, producto y timestamp | `station_id`, `product`, `t` (timestamp de origen), `v` (altura de origen), `datum`, `ingested_at_utc`. Se conservan los campos de calidad disponibles en las observaciones. |
| Silver | Una fila por estación y timestamp UTC de la grilla | `station_id`, `timestamp_utc`, `observed_m`, `predicted_m`, `deviation_m`. El desvío es observado menos previsto y queda nulo si falta alguna altura. |
| Gold | Una fila por estación y día UTC | `station_id`, `date_utc`, `expected_count`, `observed_count`, `predicted_count`, `paired_count`, `coverage_pct`, `mean_deviation_m`, `mean_absolute_deviation_m`. |

La carga usará estación, producto y timestamp UTC para evitar duplicados al reprocesar un día. Silver conservará los huecos de cada serie para que Gold mida cobertura como `paired_count / expected_count × 100`. Las métricas de desvío se calculan sobre pares válidos. Para comparar estaciones se usan los desvíos respecto de su propia predicción, porque MLLW es una referencia local.

## Por qué elegimos pandas

La ingesta diaria de hasta 1.152 filas cabe en memoria. Está previsto usar pandas para normalizar fechas y alturas y preparar los archivos Parquet. Spark añadiría tiempo de arranque y dependencias para un volumen que podemos procesar en un solo proceso. dbt se encarga del cruce y las agregaciones en SQL. PostgreSQL es el warehouse local y Redshift es el destino final previsto.

## Arranque en Windows

Con Docker Desktop en marcha, desde esta carpeta en PowerShell:

```powershell
Copy-Item .env.example .env
```

Completá las variables de `.env` con valores locales distintos. Para las contraseñas usá letras y números, porque la de Airflow se incluye en una URL. Usá valores aleatorios largos y distintos para el secreto JWT y la clave de firma de logs.

```powershell
docker compose up -d --build
docker compose ps -a
docker compose run --rm dbt debug
docker compose run --rm dbt build
```

Abrí http://localhost:8080. Habilitá el DAG `tides_pipeline` y ejecutalo manualmente. El servicio `airflow-init` debe terminar con código 0. La UI queda vinculada a localhost para esta práctica.

Consultá la vista que escribió dbt:

```powershell
docker compose exec warehouse psql -U tides -d tides -c "select * from dev_tides.warehouse_smoke;"
```

Esperamos una fila con `ready = 1`. Como la CLI y el DAG construyen la misma vista, para comprobar Airflow mirá también que la tarea de Cosmos haya terminado en verde.

`docker compose down` detiene el entorno y conserva los datos. Si el puerto 8080 está ocupado por la demo, podés detener esa demo o cambiar el puerto del host en `compose.yaml`.

## Tests unitarios

Desde la raíz del repo, ejecutá:

```bash
python -m unittest discover -s tests -v
```

Los tests verifican la grilla UTC y la detección de huecos, duplicados y marcas fuera de la grilla con datos de prueba. No requieren Docker, credenciales, dependencias externas ni acceso a NOAA. GitHub Actions ejecuta el mismo comando en cada pull request.

## Archivos

- `compose.yaml` levanta los servicios y define la red y los volúmenes.
- `Dockerfile` instala Cosmos con Airflow y dbt en un entorno virtual aparte.
- `dags/tides_pipeline.py` conecta inicio, grupo dbt y fin.
- `dbt/profiles.yml` configura el warehouse. `dbt/models/warehouse_smoke.sql` prueba que dbt puede escribir ahí.

El primer ejercicio del proyecto es consultar NOAA para un día histórico y revisar marcas de tiempo y alturas. Cuando funcione, agregamos la escritura de Parquet y la carga antes del grupo de dbt.
