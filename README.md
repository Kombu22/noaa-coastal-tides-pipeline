# NOAA Coastal Tides Pipeline

Comparamos el nivel de agua observado con la marea prevista en seis estaciones de NOAA. El pipeline guarda los datos en Parquet, los carga en PostgreSQL o Redshift y calcula la cobertura y el desvío por estación y día UTC.

| Costa | Estaciones NOAA |
|---|---|
| Oeste | San Francisco (`9414290`), San Diego (`9410170`), Seattle (`9447130`) |
| Este | Nueva York, The Battery (`8518750`), Boston (`8443970`), Miami, Virginia Key (`8723214`) |

## Arquitectura y linaje

```mermaid
flowchart TD
    NOAA["NOAA CO-OPS"]
    Bronze["Bronze · Parquet"]
    subgraph PG["PostgreSQL o Redshift"]
        Raw["Raw · noaa_tides"]
        Silver["Silver · silver_noaa_tides"]
        Gold["Gold · gold_noaa_tides_daily"]
        Raw -->|"Observaciones y predicciones"| Silver
        Silver -->|"Pares por timestamp UTC"| Gold
    end
    NOAA -->|Metadatos| Seed["CSV de estaciones"]
    Seed -->|dbt| Dim["dim_stations"]
    Dim -->|station_id| Demo["Consultas de cobertura"]
    Gold -->|Métricas| Demo
    Seed -->|Coordenadas| Clima["Open-Meteo"]
    Clima -->|JSON horario| MeteoBronze["Bronze · Parquet diario"]
    MeteoBronze --> MeteoRaw["Raw · open_meteo"]
    MeteoRaw --> MeteoSilver["Silver · silver_weather_hourly"]
    Gold -->|Día UTC y estación| Integrated["Gold · gold_tides_weather_daily"]
    Dim -->|Ciudad y costa| Integrated
    MeteoSilver -->|Resumen de 24 horas| Integrated
    Integrated --> Analysis["Desvío según viento y presión"]
    NOAA -->|"JSON por día UTC"| Bronze
    Bronze -->|"Doce archivos por día"| Raw
```

Airflow orquesta la extracción y la carga con Python. Cosmos arma el grupo `transform` a partir de las dependencias de dbt Core y muestra Silver y Gold como tareas separadas en Airflow. El grupo también carga el CSV de estaciones y valida la dimensión antes de crear el Gold integrado en el destino elegido.

## Fuente y periodicidad

La API NOAA CO-OPS entrega `water_level` (observaciones) y `predictions` (predicciones). Para ambos productos pedimos alturas en metros, timestamps UTC y datum MLLW. Las observaciones llegan cada seis minutos y pedimos predicciones con `interval=6`.

El DAG `tides_pipeline` está programado a las **00:00 UTC** y procesa el día UTC recién cerrado. La grilla abarca de 00:00 a 23:54 UTC, con 240 marcas esperadas por estación y producto. Con cobertura completa se esperan **2.880 registros de origen por día** (1.051.200 en 365 días) y **1.440 pares comparables por día**. Gold resume el día en **seis filas**, una por estación.

El DAG permite reprocesar una fecha con `date_utc` y cargar un rango histórico mediante un backfill de Airflow.

## Capas y columnas

| Capa | Una fila representa | Columnas y claves |
|---|---|---|
| Bronze | Un registro de NOAA para una estación, producto y timestamp | `t` (timestamp de origen), `v` (altura de origen), `datum`, `ingested_at_utc` y los campos de calidad que entrega NOAA. `date_utc`, `station_id` y `product` se guardan en la ruta. |
| Raw | Un registro cargado en PostgreSQL | `station_id`, `product`, `timestamp_utc` y `payload` (JSONB). La clave primaria combina los tres primeros campos. |
| Silver | Una marca de seis minutos para una estación y un día presente en Raw | `station_id`, `timestamp_utc`, `observed_m`, `predicted_m` y `deviation_m`. |
| Gold | El resumen de una estación en un día UTC | `station_id`, `date_utc`, `expected_count`, `observed_count`, `predicted_count`, `paired_count`, `coverage_pct`, `mean_deviation_m` y `mean_absolute_deviation_m`. |

Bronze guarda un `records.parquet` por fecha, estación y producto en `data/bronze/date_utc=YYYY-MM-DD/station_id=<id>/product=<producto>/`. Al reprocesar un día, se vuelven a escribir esos archivos y la carga actualiza en PostgreSQL los registros que comparten la clave primaria.

Silver conserva las marcas de la grilla aunque falte una altura. El desvío se calcula como **observado menos previsto** y queda nulo si falta alguno de los dos valores. Gold calcula la cobertura como **pares válidos / marcas esperadas × 100**. El desvío medio conserva el signo e indica cuánto quedó la observación por encima o por debajo de la predicción en promedio. El desvío absoluto medio mide la magnitud promedio de esas diferencias. Como MLLW es una referencia local, comparamos los desvíos de cada estación respecto de su propia predicción.

## Decisiones de implementación

La carga diaria cabe en memoria. Usamos pandas y PyArrow para convertir los registros de NOAA en Parquet en un solo proceso. Airflow corre localmente con Docker Compose. PostgreSQL local aplica una clave primaria y Redshift usa MERGE. dbt ejecuta las transformaciones SQL en el destino elegido.

## Arranque en Windows

Con Docker Desktop en marcha, abrí PowerShell en la raíz del repo. Si estás configurando el entorno por primera vez, creá `.env` y completalo con valores locales. Usá letras y números en la contraseña de la base de Airflow porque se incluye en una URL, y valores aleatorios largos y distintos para el secreto JWT y la clave de firma de logs.

```powershell
if (-not (Test-Path .env)) {
    Copy-Item .env.example .env
}
```

```powershell
docker compose up -d --build
docker compose ps -a
```

El servicio `airflow-init` debe terminar con código 0. Abrí [Airflow](http://localhost:8080), habilitá `tides_pipeline` y elegí una ejecución única con esta configuración JSON.

```json
{"date_utc": "2026-12-04"}
```

En el grafo del DAG, podés seguir `extraer_a_bronze`, `cargar_warehouse` y los modelos Silver y Gold dentro de `transform`. El log de la extracción muestra la fecha procesada, los doce Parquet y la cantidad de registros guardados.

Para comprobar el resultado, consultá Gold en PostgreSQL desde la raíz del repo.

```powershell
docker compose exec -T warehouse psql -U tides -d tides -v ON_ERROR_STOP=1 -c "
SELECT station_id, date_utc, paired_count, coverage_pct,
       mean_deviation_m, mean_absolute_deviation_m
FROM dev_tides.gold_noaa_tides_daily
WHERE date_utc = DATE '2026-12-04'
ORDER BY station_id;
"
```

Esperá una fila por estación. En la prueba con datos del 4 de diciembre vimos 240 pares válidos en Nueva York y 238 en San Francisco.

`docker compose down` detiene los servicios y conserva los datos de PostgreSQL y los Parquet locales.

## Histórico y consultas de demostración

El DAG ya construye la [dimensión de estaciones](#dimensión-de-estaciones). Si necesitás crearla por separado, usá el destino correspondiente. Para PostgreSQL local ejecutá `docker compose run --rm dbt build --target dev --select +dim_stations`.

El histórico original cubre San Francisco y Nueva York. Agregar estaciones a la dimensión no completa las fechas anteriores. Para incorporar las cuatro nuevas a días ya procesados, volvé a ejecutar el DAG para esas fechas incluyendo las ejecuciones exitosas. La carga requiere los doce archivos de cada día, por lo que hay que repetir también la extracción. Una estación con cero días cargados indica falta de carga en esa ventana.

Para la demo original pedimos un backfill del **9 de diciembre de 2025 al 8 de diciembre de 2026**, con ambas fechas incluidas. Para repetirlo desde Airflow, elegí **Backfill** al activar `tides_pipeline`, seleccioná el rango a medianoche UTC, limitá a una ejecución activa y elegí omitir las fechas ya procesadas. Dejá la configuración JSON vacía para que cada ejecución use la fecha de su intervalo.

Desde Git Bash, ejecutá [sql/consultas_demo.sql](sql/consultas_demo.sql) para consultar el último día del corte, un mes, seis meses y un año.

```bash
docker compose exec -T warehouse psql -U tides -d tides \
  -v ON_ERROR_STOP=1 < sql/consultas_demo.sql
```

La consulta devuelve 24 filas, una por estación y período. El corte es el 8 de diciembre de 2026. Compará `dias_cargados` con `dias_esperados` para verificar que cada ventana esté cargada. La cobertura del período divide los pares válidos por `240 × días esperados`, por lo que refleja tanto el avance de la carga como los huecos en las series.

## Ejecutar con Redshift

Completá las variables de Redshift del archivo local `.env` con los datos de la conexión y tu esquema asignado. El host lleva solo el nombre DNS. La imagen de Docker incluye los dos adaptadores de dbt. El target `dev` usa PostgreSQL para el warehouse local y `redshift` usa el esquema asignado para Raw, Silver y Gold.

Probá el target desde Docker antes de activar el DAG.

```bash
docker compose run --rm --no-deps --build dbt debug --target redshift
```

Agregá `TIDES_WAREHOUSE_TARGET=redshift` al `.env` y aplicá la configuración con `docker compose up -d --build`. Dispará el DAG para `{"date_utc": "2024-01-15"}`. En Redshift verificá que `noaa_tides` tenga 2.880 filas para el día y que `gold_noaa_tides_daily` tenga 240 pares por estación. Repetí el DAG para la misma fecha y comprobá los mismos conteos. La carga usa una tabla temporal y un `MERGE` por estación, producto y horario.

```sql
SELECT station_id, product, COUNT(*) AS registros
FROM noaa_tides
WHERE timestamp_utc >= TIMESTAMPTZ '2024-01-15 00:00:00+00'
  AND timestamp_utc < TIMESTAMPTZ '2024-01-16 00:00:00+00'
GROUP BY station_id, product
ORDER BY station_id, product;

SELECT station_id, paired_count, coverage_pct
FROM gold_noaa_tides_daily
WHERE date_utc = DATE '2024-01-15'
ORDER BY station_id;
```

Para la demo histórica, ejecutá `sql/consultas_demo_redshift.sql` en DBeaver con tu esquema asignado como esquema activo. Los conteos reflejan los días cargados en ese warehouse. Para volver a ejecutar el DAG contra PostgreSQL, usá `TIDES_WAREHOUSE_TARGET=dev` y volvé a aplicar la configuración.

## Comandos cortos con Make

Desde la raíz del repo, con el entorno virtual activo, se puede instalar GNU Make
en Windows y Ruff con `python -m pip install gnumake==4.4.1 ruff==0.14.10`.
Los comandos de Docker Compose siguen funcionando sin Make.

| Comando | Qué hace |
|---|---|
| `make up` | Levanta los servicios con `docker compose up -d`. |
| `make status` | Muestra los servicios, incluido el estado de la inicialización. |
| `make health` | Consulta la API local, la base de Airflow, el scheduler, el procesador de DAG y el estado de `tides_pipeline`. |
| `make demo` | Dispara una ejecución real para el 15/01/2024 UTC e imprime el enlace a Airflow. Escribe en el destino configurado. |
| `make demo-status` | Muestra el estado de las tareas de la última demo iniciada desde esta carpeta. |
| `make bronze` | Cuenta archivos y filas del día de prueba con los metadatos de Parquet. Requiere PyArrow local. |
| `make secrets` | Revisa los commits alcanzables desde HEAD con Gitleaks instalado en el PATH. |
| `make test` y `make lint` | Ejecutan los tests unitarios y Ruff por separado. |
| `make validate` | Ejecuta ambos controles y valida la configuración de Compose usando el archivo local `.env`. No ejecuta el DAG. |
| `make down` | Detiene y elimina los contenedores sin borrar los volúmenes. |

### Ejecución de ejemplo

Con la imagen construida, el entorno configurado y las dependencias de
`requirements-bronze.txt` instaladas localmente, ejecutá `make up` y `make health`.
Si Airflow aún está iniciando, repetí el segundo comando. Verificá el destino antes
de ejecutar `make demo`. Esta opción reemplaza el disparo manual en la interfaz.
Usa la API local de Airflow en el puerto 8080 y guarda el ID en `.demo-run-id`,
excluido de Git. Si hay una ejecución activa o en cola, esperá a que termine.

Consultá el avance con `make demo-status`. Una vez completadas las extracciones,
`make bronze` debería mostrar 12 archivos de mareas y uno de clima. El conteo
local puede incluir archivos de ejecuciones anteriores del mismo día. Verificá
el resultado final en el warehouse con `sql/analisis_mareas_clima.sql`.

### Concurrencia en Redshift

Al reconstruir vistas en paralelo vimos un error transitorio de Redshift
(`cache lookup failed for relation`). Para reducir el riesgo de superposición,
con este destino Airflow limita el DAG a una corrida y una tarea activa a la vez.
Las tareas de dbt tienen un reintento tras 30 segundos. Esto aumenta el tiempo
de ejecución, pero evita reconstrucciones simultáneas dentro del DAG.
En PostgreSQL las dos ramas pueden ejecutarse en paralelo.

## Tiempos de espera y duración de las consultas

Para cambiar el tiempo de espera de una API sin editar el DAG, creá o editá
estas variables en **Airflow → Admin → Variables**. Usá un número entero de
1 a 300 segundos. Si una variable no existe, se usa el valor de la tabla.

| Variable | Segundos | Tarea |
|---|---:|---|
| `noaa_timeout_seconds` | 30 | `extraer_a_bronze` |
| `weather_timeout_seconds` | 90 | `extraer_clima` |

Cada tarea consulta su variable cuando empieza y pasa el valor a su propio
script mediante `TIDES_API_TIMEOUT_SECONDS`. El límite se aplica a la espera
de red de cada consulta, no a la duración total de la tarea. Un valor inválido
frena la extracción. Si ejecutás el script fuera de Airflow podés usar la misma
variable de entorno.

El decorador `@medir_tiempo` registra cuánto tarda cada llamada a
`fetch_product` de NOAA y a `fetch` de Open-Meteo, incluso si falla.
En los logs de Airflow se ven el nombre de la función y los segundos que tardó.
Los errores se propagan para que Airflow aplique los reintentos configurados.

## Tests unitarios

Desde la raíz del repo, ejecutá:

```bash
python -m unittest discover -s tests -v
```

Los tests verifican la grilla UTC, los metadatos, las respuestas meteorológicas y el cruce diario con casos de prueba. Para el SQL local se usa SQLite con fechas UTC adaptadas. El DAG ejecuta los controles dbt en el warehouse. No requieren Docker, credenciales, dependencias externas ni acceso a NOAA. GitHub Actions ejecuta el mismo comando en cada pull request.

## Dimensión de estaciones

`dim_stations` tiene una fila por `station_id`. El nombre oficial, el estado y
las coordenadas vienen de [NOAA Metadata API](https://api.tidesandcurrents.noaa.gov/mdapi/prod/).
La ciudad y la costa son etiquetas del proyecto. Por ejemplo, The Battery es
la estación de Nueva York.

El CSV versionado en `dbt/seeds/noaa_stations.csv` permite construir la tabla
sin consultar NOAA en cada ejecución del DAG. Para actualizar los metadatos
ejecutar `python src/refresh_stations.py` y revisar los cambios del CSV.
Para construir solo la dimensión después de actualizar el CSV, ejecutar desde la raíz
del proyecto con Docker activo y las credenciales de Redshift en el entorno.

```bash
docker compose run --rm --no-deps dbt build --target redshift --select +dim_stations
```

Para PostgreSQL local usar el destino `dev` con el servicio `warehouse` activo.
Con el esquema de dbt seleccionado, esta consulta muestra los nombres junto
con los resultados diarios y permite detectar estaciones sin metadatos.

```sql
select g.date_utc, g.station_id, s.station_name, s.city, s.coast,
       g.paired_count, g.coverage_pct
from gold_noaa_tides_daily g
left join dim_stations s on s.station_id = g.station_id
where g.date_utc = date '2024-01-15'
order by g.station_id;
```

## Meteorología horaria

Airflow procesa las mareas y el clima para el mismo día UTC.
La rama meteorológica lee las coordenadas del CSV de estaciones y consulta
[Open-Meteo](https://open-meteo.com/) en una sola solicitud. Son datos de
modelos meteorológicos, con 24 horas por estación y 144 filas por día.
Para fechas de menos de cinco días de antigüedad usa Forecast API y para
las anteriores usa Historical Forecast API. Al reprocesar un día puede cambiar
la fuente o el valor. La carga actualiza la misma clave y conserva la fuente
actual en `model_source`. Datos de Open-Meteo bajo [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

Bronze escribe `data/bronze/open_meteo/date_utc=YYYY-MM-DD/records.parquet`.
Raw guarda el producto `hourly` en `open_meteo`. La vista de dbt
`silver_weather_hourly` conserva los valores faltantes como nulos.
El test de dbt valida 24 horas distintas por estación y día presente,
marcas a la hora exacta y valores no negativos de viento y precipitación.
El Gold original de mareas se conserva como entrada del análisis integrado.

Para verificar la carga con el esquema de dbt activo, reemplazá la fecha
por el día procesado. Se esperan seis filas de 24 horas cada una.

```sql
select station_id, count(*) as horas, count(temperature_c) as temperaturas,
       count(pressure_msl_hpa) as presiones, count(wind_speed_kmh) as vientos,
       count(precipitation_mm) as precipitaciones
from silver_weather_hourly
where timestamp_utc >= timestamptz '2024-01-15 00:00:00+00'
  and timestamp_utc < timestamptz '2024-01-16 00:00:00+00'
group by station_id
order by station_id;
```

## ¿Cómo varía el desvío de las mareas según el viento y la presión?

La vista `gold_tides_weather_daily` conserva una fila por estación y día UTC de
`gold_noaa_tides_daily`. Primero resume el clima horario y luego une los datos
por `station_id` y `date_utc`. La dimensión aporta ciudad y costa. Si falta
el clima de todo un día, las mareas se conservan y los contadores de horas valen cero.

| Columna | Interpretación |
|---|---|
| `weather_hours`, `complete_weather_hours` | Horas recibidas y horas con las cuatro variables disponibles |
| `mean_temperature_c`, `mean_pressure_hpa`, `mean_wind_kmh` | Medias diarias de temperatura a 2 m, presión a nivel del mar y viento a 10 m |
| `total_precipitation_mm` | Suma de las precipitaciones horarias del día |
| `mean_absolute_deviation_m` | Distancia media entre nivel observado y previsto, en metros |

Cada métrica meteorológica requiere 24 valores de esa variable. Por ejemplo,
si falta una medición de lluvia, el total queda en NULL y la media de viento
se puede calcular si sus 24 valores están presentes.

El DAG espera las dos cargas Raw antes de ejecutar el grupo de Cosmos.
Para reconstruir los modelos a partir de las tablas Raw ya cargadas, ejecutá
`docker compose run --rm --no-deps dbt build --target redshift --select +gold_tides_weather_daily`.
Para PostgreSQL usá el target `dev` con el warehouse iniciado.

Ejecutá [las dos consultas](sql/analisis_mareas_clima.sql) con el esquema de dbt activo.
La primera permite revisar el 15 de enero de 2024. La segunda compara, dentro
de cada estación, el desvío absoluto medio en centímetros en días por encima
de su promedio de viento o presión frente a los días iguales o inferiores.
Cada día pesa lo mismo. Solo entran días con 240 pares y 24 horas completas
entre el 9 de diciembre de 2025 y el 8 de diciembre de 2026.

El histórico original de dos estaciones carece de clima. Hasta completar la
carga conjunta, la segunda consulta puede devolver pocas filas o ninguna.
Revisá los tamaños de ambos grupos antes de comparar. El resultado describe
una asociación y puede variar según la temporada.

## Controles en cada pull request

GitHub Actions ejecuta tres trabajos independientes en cada PR. El resultado se ve en la pestaña **Checks**.

| Trabajo | Qué verifica |
|---|---|
| `unit-tests` | Ejecuta los tests de Python sin credenciales, Docker ni acceso a las APIs. |
| `lint` | Ruff 0.14.10 detecta, entre otros problemas, imports sin usar y nombres indefinidos. En `src` y `dags` exige docstrings de módulos y funciones públicas, comprueba que tengan contenido y que su primera línea termine en punto. Los tests también pasan por el linter, sin la exigencia de docstrings. |
| `secret-scan` | Gitleaks 8.28.0 examina los commits alcanzables desde el HEAD de la revisión, oculta los valores detectados y falla si hay hallazgos. El workflow verifica el SHA-256 del binario descargado. |

Para reproducir los controles desde la raíz con el entorno virtual activo y
[Gitleaks 8.28.0](https://github.com/gitleaks/gitleaks/releases/tag/v8.28.0) en el PATH:

```bash
python -m pip install ruff==0.14.10
python -m unittest discover -s tests -v
ruff check src dags tests
gitleaks git --redact --no-banner --log-opts="HEAD" .
```

El escaneo de Git revisa el historial confirmado. Antes del commit revisá también
`git diff --cached` y mantené las credenciales en el archivo local `.env`.
Si se publicó un secreto real, revocalo o rotalo antes de corregir el historial.

## Archivos

| Ruta | Responsabilidad |
|---|---|
| `Makefile` | Agrupa los comandos de Docker Compose y las validaciones locales. |
| `src/demo.py`, `tests/test_demo.py` | Ejecutan y prueban el seguimiento de la demo por ID de corrida. |
| `src/api_runtime.py`, `tests/test_api_runtime.py` | Configuran y prueban los tiempos de espera y el registro de duración de las consultas. |
| `compose.yaml`, `Dockerfile`, `requirements-bronze.txt` | Definen los servicios, la imagen de Airflow con dbt y las dependencias de ingesta. |
| `.env.example`, `.gitignore`, `.dockerignore` | Plantilla de configuración y exclusiones de Git y del contexto de construcción. |
| `dags/tides_pipeline.py` | Resuelve el día UTC, coordina las dos fuentes y ejecuta el grupo de dbt con Cosmos. |
| `src/extract_noaa.py` | Consulta las series y permite comparar su cobertura con la grilla esperada. |
| `src/write_bronze.py`, `src/write_weather.py` | Escriben las particiones de NOAA y Open-Meteo, respectivamente. |
| `src/refresh_stations.py`, `dbt/seeds/noaa_stations.csv` | Actualizan y conservan el catálogo de coordenadas que comparten la extracción y dbt. |
| `src/load_warehouse.py` | Carga ambas fuentes en Raw mediante COPY y ON CONFLICT en PostgreSQL o MERGE en Redshift. |
| `dbt/dbt_project.yml`, `dbt/profiles.yml`, `dbt/models/sources.yml` | Configuran los modelos, los destinos y las dos tablas de origen. |
| `dbt/models/dimensions/dim_stations.sql` y su YAML | Construyen la tabla de estaciones y definen los controles de sus columnas. |
| `dbt/models/silver/silver_noaa_tides.sql` | Alinea alturas observadas y previstas sobre la grilla de seis minutos. |
| `dbt/models/silver/silver_weather_hourly.sql`, `dbt/macros/weather_value.sql` | Extraen las variables horarias del JSON con la sintaxis de cada motor. |
| `dbt/models/gold/gold_noaa_tides_daily.sql` | Calcula cobertura y desvíos por estación y día. |
| `dbt/models/gold/gold_tides_weather_daily.sql` | Integra las métricas diarias con el clima y la dimensión de estaciones. |
| `dbt/models/warehouse_smoke.sql` | Comprueba la creación de una vista mínima de prueba. |
| `dbt/tests/weather_hourly_grid.sql`, `dbt/tests/gold_tides_weather_quality.sql` | Controlan la grilla horaria y la unicidad y coherencia del resumen diario dentro del DAG. |
| `sql/consultas_demo.sql`, `sql/consultas_demo_redshift.sql` | Comparan ventanas de cobertura en PostgreSQL y Redshift, respectivamente. |
| `sql/analisis_mareas_clima.sql` | Consulta el detalle diario y compara grupos según viento y presión. |
| `tests/test_extract_noaa.py`, `tests/test_refresh_stations.py` | Prueban la cobertura de mareas y la actualización del catálogo. |
| `tests/test_weather.py`, `tests/test_gold_weather.py` | Prueban la validación de la API meteorológica y el cruce diario con datos incompletos. |
| `ruff.toml`, `.github/workflows/tests.yml` | Definen las reglas de lint y los tres controles de CI. |
