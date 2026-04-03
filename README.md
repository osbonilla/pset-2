# PSet #2 — NY Taxi ELT Pipeline
## Fundamentos de Ciencia de Datos — Universidad San Francisco de Quito

---

## Tabla de Contenidos

1. Objetivo del Proyecto
2. Arquitectura General
3. Estructura del Repositorio
4. Stack Tecnologico
5. Configuracion y Secrets
6. Como Levantar el Entorno
7. Como Ejecutar los Pipelines
8. Como Acceder a pgAdmin
9. Como Validar Resultados en PostgreSQL
10. Modelo Dimensional
11. Descripcion de Schemas, Tablas y Relaciones
12. Decisiones de Diseno
13. Triggers y Automatizacion
14. Validaciones Aplicadas en Clean
15. Evidencia Visual

---

## 1. Objetivo del Proyecto

Este proyecto implementa una solucion ELT (Extract, Load, Transform) end-to-end para datos
historicos de viajes de taxi de Nueva York (NY Taxi) correspondientes al periodo 2015-2025.

El flujo esta completamente orquestado con Mage AI, utiliza PostgreSQL como Data Warehouse
y pgAdmin como herramienta de inspeccion. Todo el entorno es reproducible mediante
Docker Compose con un unico comando de arranque.

La solucion diferencia claramente entre:
  - Datos crudos e inmutables (schema raw)
  - Datos transformados y analiticos (schema clean)
  - Orquestacion automatizada de pipelines
  - Buenas practicas de configuracion y seguridad (secrets, sin hardcoding)

---

## 2. Arquitectura General

```
Fuente NY Taxi (CloudFront .parquet)
        |
        v  urllib · SSL · chunks 5 MB
[ Pipeline 1: raw_ingestion_pipeline ]   <- Mage AI :6789
        |
        |-- data_loader:    descarga .parquet → data-orquestador/orquestador/data_raw/
        |-- data_exporter:  tipado minimo · renombrado · idempotencia DELETE+INSERT
        |-- custom block:   trigger_pipeline() → encadena pipeline clean
        |
        v  Postgres connector · port 5432
[ PostgreSQL :5432 — db: warehouse — schema: raw ]
        |   tabla: ny_taxi_trips
        v  trigger encadenado automatico
[ Pipeline 2: clean_transformation_pipeline ]   <- Mage AI :6789
        |
        |-- data_loader:   COUNT(*) + DISTINCT para dimensiones desde raw
        |-- transformer:   construye dim_vendor · dim_payment_type · dim_pickup/dropoff
        |-- data_exporter: chunks 50k → validaciones → fact_trips
        |
        v  pandas · float64 · Postgres connector
[ PostgreSQL :5432 — db: warehouse — schema: clean ]
        |   fact_trips · dim_vendor · dim_payment_type
        |   dim_pickup_location · dim_dropoff_location
        v
[ pgAdmin :9000 ]  → inspeccion y validacion de resultados
```

Diagrama visual disponible en: docs/architecture_diagram.png

---

## 3. Estructura del Repositorio

La estructura sigue la organizacion del repositorio real, con data-orquestador/ como
directorio principal del proyecto Mage AI montado como volumen Docker.

```
hola-mundo-datos/                       # Raiz del repositorio
|
├── docker-compose.yaml                 # Orquestacion de los 3 servicios Docker
├── Dockerfile                          # Imagen personalizada del proyecto
├── requirements.txt                    # Dependencias Python (pandas, pyarrow, tqdm...)
├── README.md                           # Este archivo
|
├── data-orquestador/                   # Volumen local → montado en /home/src (Mage)
│   └── orquestador/                    # Proyecto Mage AI
│       ├── io_config.yaml              # Conexiones a PostgreSQL via secrets (sin credenciales)
│       ├── metadata.yaml               # Metadatos del proyecto Mage
│       │
│       ├── data_raw/                   # Landing zone: archivos .parquet descargados
│       │   └── yellow_YYYY_MM.parquet  # Generados automaticamente en ejecucion
│       │
│       └── pipelines/
│           │
│           ├── raw_ingestion_pipeline/
│           │   ├── metadata.yaml            # Definicion del pipeline y triggers
│           │   ├── raw_ingestion_pipeline.py
│           │   └── blocks/
│           │       ├── data_loader.py       # Descarga .parquet desde CloudFront NY Taxi
│           │       ├── data_exporter.py     # Carga a raw.ny_taxi_trips con idempotencia
│           │       └── custom.py            # Trigger encadenado → lanza pipeline clean
│           │
│           └── clean_transformation_pipeline/
│               ├── metadata.yaml            # Definicion del pipeline y triggers
│               ├── clean_transformation_pipeline.py
│               └── blocks/
│                   ├── data_loader.py       # COUNT(*) + DISTINCT desde raw
│                   ├── transformer.py       # Construye las 4 tablas de dimensiones
│                   └── data_exporter.py     # Exporta dims + fact_trips en chunks 50k
│
├── notebooks/                          # Exploracion y prototipado (no productivo)
│   └── exploracion_ny_taxi.ipynb       # EDA inicial del dataset NY Taxi
│
├── docs/
│   └── architecture_diagram.png        # Diagrama de arquitectura del sistema
│
└── screenshots/                        # Evidencia visual requerida por el PSet
    ├── 01_docker_services.png
    ├── 02_mage_pipelines.png
    ├── 03_raw_pipeline_run.png
    ├── 04_clean_pipeline_run.png
    ├── 05_triggers_configured.png
    ├── 06_pgadmin_raw_schema.png
    ├── 07_pgadmin_clean_schema.png
    ├── 08_pgadmin_query_facts.png
    └── 09_pgadmin_query_metrics.png
```

Notas importantes:
  - data-orquestador/ es el volumen local montado en /home/src dentro del contenedor
    de Mage. Todo lo que Mage genera o lee (pipelines, data_raw, configs) vive aqui.
  - El volumen warehouse-volume es gestionado internamente por Docker para PostgreSQL
    y NO aparece como carpeta en el repositorio.
  - notebooks/ contiene exploracion inicial pero NO forma parte del pipeline productivo.
  - La carpeta data_raw/ se crea automaticamente en la primera ejecucion del pipeline raw.
  - docker-compose.yaml (con extension .yaml, no .yml) es el archivo de orquestacion.

---

## 4. Stack Tecnologico

| Componente     | Herramienta              | Version / Imagen              |
|----------------|--------------------------|-------------------------------|
| Orquestador    | Mage AI                  | mageai/mageai (latest)        |
| Base de datos  | PostgreSQL               | postgres:13                   |
| UI de datos    | pgAdmin 4                | dpage/pgadmin4 (latest)       |
| Contenedores   | Docker + Docker Compose  | >= 3.8                        |
| Lenguaje       | Python                   | 3.10+                         |
| Formato fuente | Apache Parquet           | pyarrow                       |
| Librerias ELT  | pandas, pyarrow, tqdm    | ver requirements.txt          |

---

## 5. Configuracion y Secrets

### Variables definidas en docker-compose.yaml

Las credenciales de los servicios estan configuradas en docker-compose.yaml para el
entorno local de desarrollo:

  Servicio: data-warehouse (PostgreSQL)
    POSTGRES_USER=root
    POSTGRES_PASSWORD=root
    POSTGRES_DB=warehouse

  Servicio: warehouse-ui (pgAdmin)
    PGADMIN_DEFAULT_EMAIL=enaunay@gmail.com
    PGADMIN_DEFAULT_PASSWORD=root

  Servicio: orquestador (Mage AI)
    Proyecto: orquestador
    Volumen:  ./data-orquestador → /home/src

ADVERTENCIA: Credenciales validas solo para desarrollo local. No usar en produccion.

### Secrets en Mage AI

La conexion a PostgreSQL desde los pipelines se maneja EXCLUSIVAMENTE mediante secrets
de Mage AI. Ningun bloque de codigo contiene credenciales en texto plano.

Configurar los siguientes secrets en Mage antes de ejecutar cualquier pipeline:
  Mage UI → Settings → Secrets → New Secret

  Nombre secret         Valor
  ──────────────────    ─────────────────
  POSTGRES_USER       → root
  POSTGRES_PASSWORD   → root
  POSTGRES_HOST       → data-warehouse
  POSTGRES_PORT       → 5432
  POSTGRES_DB         → warehouse

Estos secrets se referencian en data-orquestador/orquestador/io_config.yaml:

```yaml
default:
  POSTGRES_DBNAME:   "{{ env_var('POSTGRES_DB') }}"
  POSTGRES_HOST:     "{{ env_var('POSTGRES_HOST') }}"
  POSTGRES_PORT:     "{{ env_var('POSTGRES_PORT') }}"
  POSTGRES_USER:     "{{ env_var('POSTGRES_USER') }}"
  POSTGRES_PASSWORD: "{{ env_var('POSTGRES_PASSWORD') }}"
```

CRITICO: El host debe ser data-warehouse (nombre del servicio en la red Docker interna),
NO localhost. Desde dentro de Docker Compose los contenedores se comunican por nombre
de servicio, no por IP.

---

## 6. Como Levantar el Entorno

### Pre-requisitos

  - Docker Desktop instalado y corriendo
  - Docker Compose v2 o superior
  - Al menos 8 GB de RAM disponibles para los contenedores
  - Conexion a internet para la descarga inicial de archivos NY Taxi

### Servicios que levanta docker-compose.yaml

  Servicio        Imagen              Puerto          Descripcion
  ─────────────   ─────────────────   ─────────────   ────────────────────────────────
  data-warehouse  postgres:13         5432:5432       Data warehouse PostgreSQL
  warehouse-ui    dpage/pgadmin4      9000:80         UI de inspeccion pgAdmin
  orquestador     mageai/mageai       6789:6789       Orquestador de pipelines Mage AI

### Pasos de arranque

1. Clonar el repositorio:

```
git clone https://github.com/ErickNaunay/hola-mundo-datos.git
cd hola-mundo-datos
```

2. Levantar todos los servicios con un solo comando:

```
docker compose up -d
```

   Nota: el archivo de compose se llama docker-compose.yaml (con .yaml).
   Docker Compose v2 lo detecta automaticamente.

3. Verificar que los tres contenedores esten activos:

```
docker compose ps
```

   Salida esperada:
     data-warehouse   running   0.0.0.0:5432->5432/tcp
     warehouse-ui     running   0.0.0.0:9000->80/tcp
     orquestador      running   0.0.0.0:6789->6789/tcp

4. Esperar el healthcheck de PostgreSQL:

   El servicio data-warehouse tiene un healthcheck via pg_isready cada 90 segundos
   con 5 reintentos. Mage tarda unos segundos adicionales en conectarse al arrancar.

5. Acceder a los servicios una vez corriendo:

   Mage AI:  http://localhost:6789
   pgAdmin:  http://localhost:9000

6. Ver logs en tiempo real (opcional):

```
docker compose logs -f orquestador
docker compose logs -f data-warehouse
```

### Detener el entorno

```
docker compose down
```

### Reset completo (elimina todos los datos persistidos):

```
docker compose down -v
```

---

## 7. Como Ejecutar los Pipelines

### Acceder a Mage AI

```
http://localhost:6789
```

Seleccionar el proyecto orquestador. Los pipelines estan en el menu lateral izquierdo.

### Configurar Secrets (solo la primera vez)

Antes de ejecutar cualquier pipeline:
  Settings (icono engranaje) → Secrets → New Secret

Agregar los 5 secrets listados en la seccion 5.

---

### Pipeline 1: raw_ingestion_pipeline

Responsabilidad: descargar archivos .parquet desde NY Taxi CloudFront y cargarlos
en raw.ny_taxi_trips aplicando solo transformaciones tecnicas minimas.

Ejecucion manual:
  1. Pipelines → raw_ingestion_pipeline
  2. Clic en "Run pipeline now"
  3. Monitorear el progreso bloque por bloque en el panel de logs

Bloques del pipeline y su funcion:

  [data_loader] — data-orquestador/orquestador/pipelines/raw_ingestion_pipeline/blocks/data_loader.py
    - Descarga yellow_tripdata_{year}-{month}.parquet desde CloudFront
    - Guarda en data-orquestador/orquestador/data_raw/
    - Omite la descarga si el archivo ya existe en disco (cache local)
    - URL base: https://d37ci6vzurychx.cloudfront.net/trip-data/
    - Parametros modificables directamente en el bloque:
        ANOS  = [2015]     → cambiar a list(range(2015, 2026)) para el periodo completo
        MESES = [1]        → cambiar a range(1, 13) para todos los meses del anio
    - Retorna lista de confirmacion (no los datos en memoria)

  [data_exporter] — .../blocks/data_exporter.py
    - Lee cada .parquet desde data_raw/ en chunks de 50.000 filas via pyarrow
    - Transformaciones minimas permitidas:
        · lowercase y strip de nombres de columna
        · renombrado tecnico consistente:
            vendorid      → vendor_id
            ratecodeid    → rate_code_id
            pulocationid  → pu_location_id
            dolocationid  → do_location_id
        · cast de tpep_pickup_datetime a datetime
        · agrega columnas year y month derivadas del pickup datetime
        · cast de todas las columnas numericas a float64
    - Idempotencia: DELETE FROM raw.ny_taxi_trips WHERE year=X AND month=Y
    - Crea automaticamente el schema raw si no existe
    - Hace append por chunks; registra errores por archivo

  [custom block] — .../blocks/custom.py
    - Se ejecuta al finalizar data_exporter con exito
    - Llama a trigger_pipeline('clean_transformation_pipeline')
    - check_status=True: espera a que el pipeline clean complete antes de terminar
    - error_on_failure=True: propaga errores del pipeline clean

Trigger configurado para raw_ingestion_pipeline:
  Tipo:     Schedule
  Nombre:   trigger_schedule_raw
  Proposito: ingesta periodica automatica sin intervencion manual
  Configurar en: Mage UI → raw_ingestion_pipeline → Triggers → New Trigger → Schedule

---

### Pipeline 2: clean_transformation_pipeline

Responsabilidad: leer desde raw.ny_taxi_trips, aplicar limpieza y validaciones,
construir el modelo dimensional y escribir en el schema clean.

Modos de ejecucion:
  a) Automatico: disparado por el custom block de raw al finalizar con exito
  b) Manual:     Pipelines → clean_transformation_pipeline → Run pipeline now

Bloques del pipeline y su funcion:

  [data_loader] — .../clean_transformation_pipeline/blocks/data_loader.py
    - Consulta 1: SELECT COUNT(*) FROM raw.ny_taxi_trips → total de filas para chunks
    - Consulta 2: SELECT DISTINCT vendor_id, payment_type, pu_location_id, do_location_id
                  FROM raw.ny_taxi_trips → valores unicos para construir dimensiones
    - Retorna diccionario: { 'total_rows': int, 'df_dims': DataFrame }

  [transformer] — .../blocks/transformer.py
    - Recibe el diccionario del data_loader
    - Construye en memoria las 4 tablas de dimensiones:
        dim_vendor:
          vendor_id (int), vendor_name (str)
          1 → 'Creative Mobile Technologies', 2 → 'VeriFone Inc.', resto → 'Unknown'
        dim_payment_type:
          payment_type_id (int), payment_name (str)
          1→Credit card, 2→Cash, 3→No charge, 4→Dispute, 5→Unknown, 6→Voided trip
          desconocidos → id=99, name='Other'
        dim_pickup_location:
          pu_location_id (float) — TLC Zone IDs de Nueva York
        dim_dropoff_location:
          do_location_id (float) — TLC Zone IDs de Nueva York
    - Retorna diccionario con total_rows + los 4 DataFrames listos

  [data_exporter] — .../blocks/data_exporter.py
    - Crea schema clean si no existe
    - Exporta las 4 dimensiones (DROP + INSERT unico, son livianas)
    - Ciclo de chunking para fact_trips:
        PASO A: SELECT columnas FROM raw.ny_taxi_trips LIMIT 50000 OFFSET i*50000
        PASO B: Aplicar validaciones analiticas (ver seccion 14)
        PASO C: Exportar chunk a clean.fact_trips (replace en chunk 0, append en rest)
    - Progreso visible con tqdm por chunk procesado

Trigger configurado para clean_transformation_pipeline:
  Tipo:     API Trigger encadenado (lanzado desde custom.py del pipeline raw)
  Nombre:   trigger_api_clean
  Tipo adicional: trigger manual para re-transformacion sin re-ingesta

---

## 8. Como Acceder a pgAdmin

1. Abrir en el navegador:

```
http://localhost:9000
```

   NOTA: pgAdmin usa el puerto 9000, no el 5050 que es el estandar de instalaciones locales.
   El mapeo en docker-compose.yaml es: 9000:80

2. Iniciar sesion con las credenciales de docker-compose.yaml:
   - Email:    enaunay@gmail.com
   - Password: root

3. Registrar el servidor PostgreSQL (solo la primera vez):

   Click derecho en "Servers" (panel izquierdo) → "Register" → "Server"

   Pestana General:
     Name: NY Taxi Local

   Pestana Connection:
     Host name/address:    data-warehouse
     Port:                 5432
     Maintenance database: warehouse
     Username:             root
     Password:             root

   Guardar con "Save".

   CRITICO: El host DEBE ser data-warehouse (nombre del servicio en la red Docker).
   Si escribes localhost o 127.0.0.1 la conexion fallara porque pgAdmin y PostgreSQL
   corren en contenedores distintos que se comunican por la red interna de Compose.

4. Navegar a los schemas y tablas:

   Servers
   └── NY Taxi Local
       └── Databases
           └── warehouse
               └── Schemas
                   ├── raw
                   │   └── Tables
                   │       └── ny_taxi_trips
                   └── clean
                       └── Tables
                           ├── fact_trips
                           ├── dim_vendor
                           ├── dim_payment_type
                           ├── dim_pickup_location
                           └── dim_dropoff_location

---

## 9. Como Validar Resultados en PostgreSQL

Abrir Query Tool: Tools → Query Tool (con la base de datos warehouse activa).

### Validar schema raw

```sql
-- Confirmar que hay datos cargados
SELECT COUNT(*) AS total_registros FROM raw.ny_taxi_trips;

-- Distribucion por anio y mes
SELECT year, month, COUNT(*) AS viajes
FROM raw.ny_taxi_trips
GROUP BY year, month
ORDER BY year, month;

-- Muestra de datos crudos
SELECT * FROM raw.ny_taxi_trips LIMIT 10;

-- Ver columnas del schema raw
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'raw' AND table_name = 'ny_taxi_trips'
ORDER BY ordinal_position;
```

### Validar dimensiones en schema clean

```sql
-- Dimension Vendor (2-3 filas esperadas)
SELECT * FROM clean.dim_vendor;

-- Dimension Tipo de Pago (5-7 filas esperadas)
SELECT * FROM clean.dim_payment_type;

-- Contar zonas unicas de origen y destino
SELECT
  (SELECT COUNT(*) FROM clean.dim_pickup_location)  AS zonas_origen,
  (SELECT COUNT(*) FROM clean.dim_dropoff_location) AS zonas_destino;
```

### Validar tabla de hechos y joins dimensionales

```sql
-- Total de viajes en fact_trips (debe ser menor que raw)
SELECT COUNT(*) AS total_viajes FROM clean.fact_trips;

-- Metricas globales del dataset
SELECT
    COUNT(*)                                         AS total_viajes,
    ROUND(AVG(trip_distance)::numeric, 2)            AS distancia_promedio_millas,
    ROUND(AVG(fare_amount)::numeric, 2)              AS tarifa_promedio_usd,
    ROUND(AVG(tip_amount)::numeric, 2)               AS propina_promedio_usd,
    ROUND(SUM(total_amount)::numeric, 2)             AS ingreso_total_usd
FROM clean.fact_trips;

-- Viajes por vendor con JOIN a dimension
SELECT dv.vendor_name, COUNT(*) AS total_viajes
FROM clean.fact_trips ft
JOIN clean.dim_vendor dv ON ft.vendor_id = dv.vendor_id
GROUP BY dv.vendor_name
ORDER BY total_viajes DESC;

-- Viajes por metodo de pago con JOIN a dimension
SELECT dp.payment_name, COUNT(*) AS total_viajes
FROM clean.fact_trips ft
JOIN clean.dim_payment_type dp ON ft.payment_type_id = dp.payment_type_id
GROUP BY dp.payment_name
ORDER BY total_viajes DESC;

-- Consulta combinada: vendor x metodo de pago
SELECT
    dv.vendor_name,
    dp.payment_name,
    COUNT(*)                                         AS total_viajes,
    ROUND(AVG(ft.trip_distance)::numeric, 2)         AS dist_promedio,
    ROUND(SUM(ft.total_amount)::numeric, 2)          AS ingreso_total
FROM clean.fact_trips ft
JOIN clean.dim_vendor       dv ON ft.vendor_id       = dv.vendor_id
JOIN clean.dim_payment_type dp ON ft.payment_type_id = dp.payment_type_id
GROUP BY dv.vendor_name, dp.payment_name
ORDER BY total_viajes DESC;
```

### Verificar calidad de datos en clean (todos deben ser 0)

```sql
SELECT
    COUNT(*) FILTER (WHERE trip_distance   <= 0)                          AS dist_invalida,
    COUNT(*) FILTER (WHERE passenger_count <= 0)                          AS pasajeros_invalidos,
    COUNT(*) FILTER (WHERE tpep_pickup_datetime IS NULL)                  AS pickup_nulo,
    COUNT(*) FILTER (WHERE tpep_dropoff_datetime <= tpep_pickup_datetime) AS orden_invalido
FROM clean.fact_trips;
```

---

## 10. Modelo Dimensional

### Granularidad de fact_trips

Un registro = un viaje de taxi completado.
Cada fila representa un unico evento transaccional con timestamps, origen, destino,
metricas economicas y condiciones del viaje.

### Diagrama Estrella

```
         dim_vendor
         (vendor_id PK)
              |
              | vendor_id FK
              |
dim_pickup_location ──pu_location_id FK──> fact_trips <──do_location_id FK── dim_dropoff_location
(pu_location_id PK)                             |                             (do_location_id PK)
                                                |
                                      payment_type_id FK
                                                |
                                        dim_payment_type
                                        (payment_type_id PK)
```

### Tabla de Hechos: clean.fact_trips

| Columna               | Tipo      | Rol     | Descripcion                              |
|-----------------------|-----------|---------|------------------------------------------|
| vendor_id             | FLOAT     | FK      | → dim_vendor.vendor_id                   |
| rate_code_id          | FLOAT     | —       | Codigo de tarifa aplicada                |
| pu_location_id        | FLOAT     | FK      | → dim_pickup_location.pu_location_id     |
| do_location_id        | FLOAT     | FK      | → dim_dropoff_location.do_location_id    |
| payment_type_id       | FLOAT     | FK      | → dim_payment_type.payment_type_id       |
| tpep_pickup_datetime  | TIMESTAMP | —       | Fecha y hora de inicio del viaje         |
| tpep_dropoff_datetime | TIMESTAMP | —       | Fecha y hora de fin del viaje            |
| passenger_count       | FLOAT     | Metrica | Numero de pasajeros en el viaje          |
| trip_distance         | FLOAT     | Metrica | Distancia recorrida en millas            |
| fare_amount           | FLOAT     | Metrica | Tarifa base en USD                       |
| tip_amount            | FLOAT     | Metrica | Propina del pasajero en USD              |
| tolls_amount          | FLOAT     | Metrica | Peajes cobrados en USD                   |
| total_amount          | FLOAT     | Metrica | Monto total cobrado al pasajero en USD   |

### Dimension: clean.dim_vendor

| Columna     | Tipo    | Descripcion                                       |
|-------------|---------|---------------------------------------------------|
| vendor_id   | INTEGER | PK — identificador del proveedor del servicio     |
| vendor_name | TEXT    | Creative Mobile Technologies / VeriFone Inc.      |

### Dimension: clean.dim_payment_type

| Columna         | Tipo    | Descripcion                                    |
|-----------------|---------|------------------------------------------------|
| payment_type_id | INTEGER | PK — identificador del metodo de pago          |
| payment_name    | TEXT    | Credit card / Cash / No charge / Dispute / ... |

### Dimension: clean.dim_pickup_location

| Columna        | Tipo  | Descripcion                                  |
|----------------|-------|----------------------------------------------|
| pu_location_id | FLOAT | PK — TLC Zone ID de zona de recogida en NYC  |

### Dimension: clean.dim_dropoff_location

| Columna        | Tipo  | Descripcion                                  |
|----------------|-------|----------------------------------------------|
| do_location_id | FLOAT | PK — TLC Zone ID de zona de destino en NYC   |

---

## 11. Descripcion de Schemas, Tablas y Relaciones

### Schema raw — datos crudos e inmutables

Proposito: preservar los datos lo mas cercanos posible a la fuente original.
Solo se aplican transformaciones tecnicas minimas necesarias para la carga.

Tabla: raw.ny_taxi_trips
  - Creada automaticamente en la primera ejecucion del pipeline raw
  - Idempotencia: DELETE por year+month antes de cada insercion
  - Columnas adicionales generadas: year, month (desde tpep_pickup_datetime)
  - Sin logica de negocio ni filtros de calidad aplicados
  - Es inmutable desde la perspectiva del pipeline clean

### Schema clean — modelo dimensional analitico

Proposito: datos limpios, validados y modelados para consumo analitico.

Tablas:
  clean.fact_trips           — 1 fila por viaje, metricas y claves foraneas
  clean.dim_vendor           — proveedores del servicio TLC (2-3 filas)
  clean.dim_payment_type     — metodos de pago reconocidos (5-7 filas)
  clean.dim_pickup_location  — zonas TLC de origen (hasta 265 zonas en NYC)
  clean.dim_dropoff_location — zonas TLC de destino (hasta 265 zonas en NYC)

Diferencias clave entre raw y clean:
  raw.ny_taxi_trips     → datos crudos, sin filtrar, con columnas originales
  clean.fact_trips      → menos filas (invalidos eliminados), tipos unificados,
                          columnas renombradas, modelo relacional dimensional

---

## 12. Decisiones de Diseno

### Por que ELT y no ETL?

Se eligio ELT para cargar primero los datos crudos en PostgreSQL sin transformarlos.
Beneficios directos:
  - Se puede rehacer la capa clean sin re-descargar los datos fuente
  - Es posible debuggear comparando raw vs clean directamente en SQL
  - Separa claramente las responsabilidades: ingesta vs transformacion

### Por que dos pipelines separados?

El PSet lo exige. Ademas aporta ventajas operativas reales:
  - Se puede re-ejecutar solo el pipeline clean sin tocar raw
  - Los errores de descarga no bloquean las transformaciones
  - Cada pipeline tiene su propio trigger y ciclo de vida independiente

### Por que chunking de 50.000 filas en el pipeline clean?

Los archivos NY Taxi contienen millones de registros. Cargar todo en un solo DataFrame
causa errores OOM en entornos locales con RAM limitada. El chunking de 50k garantiza:
  - Uso de memoria controlado y predecible
  - Progreso visible fila a fila con tqdm
  - Facilidad para identificar y saltear chunks con errores

### Por que FLOAT64 para columnas numericas?

Distintos anios del dataset NY Taxi cambian el tipo de algunas columnas (int vs float).
Al unificar a float64 se evitan errores de schema mismatch al hacer append en PostgreSQL
cuando se procesan multiples archivos de distintos anios.

### Por que no claves sustitutas (surrogate keys)?

Los IDs del dataset (vendor_id, payment_type_id, location_id) son estandarizados y
estables, definidos por el TLC de Nueva York. No hay riesgo de colision entre fuentes
distintas, por lo que las claves naturales son suficientes para este modelo.

### Idempotencia en el pipeline raw

Antes de insertar cualquier archivo, el pipeline elimina los registros del mismo
year+month si ya existen. Permite reejecucion segura ante fallos de red, cambios
en archivos fuente o re-ejecuciones manuales.

---

## 13. Triggers y Automatizacion

### Trigger 1 — Schedule en raw_ingestion_pipeline

  Tipo:       Schedule (ejecucion periodica automatica)
  Nombre:     trigger_schedule_raw
  Proposito:  ejecutar ingesta de datos raw sin intervencion manual
  Frecuencia: mensual (alineada con publicacion de datos TLC)
  Configurar: Mage UI → raw_ingestion_pipeline → Triggers → New Trigger → Schedule

### Trigger 2 — API Trigger encadenado (raw → clean)

  Tipo:       API Trigger via trigger_pipeline() en el custom block de raw
  Nombre:     trigger_api_clean
  Proposito:  garantizar que clean se ejecute SOLO despues de que raw termine con exito
  Ubicacion:  data-orquestador/orquestador/pipelines/
              raw_ingestion_pipeline/blocks/custom.py
  Parametros:
    pipeline_uuid:    'clean_transformation_pipeline'
    check_status:     True   (espera a que el pipeline clean termine antes de continuar)
    error_on_failure: True   (propaga cualquier error del pipeline clean)

### Trigger 3 — Manual en clean_transformation_pipeline

  Tipo:       Trigger manual (Run pipeline now desde Mage UI)
  Proposito:  re-transformacion de datos sin necesidad de re-ingerir raw
  Caso de uso: ajustar reglas de limpieza o logica dimensional sin re-descargar datos

Cadena logica de ejecucion completa:
  [Schedule periodico]
       → raw_ingestion_pipeline
           → data_loader (descarga)
           → data_exporter (carga a raw con idempotencia)
           → custom block [si exito]
               → trigger_api_clean
                   → clean_transformation_pipeline
                       → data_loader (lee desde raw)
                       → transformer (construye dims)
                       → data_exporter (escribe clean)

---

## 14. Validaciones Aplicadas en Clean

Las siguientes validaciones se aplican en data_exporter del pipeline clean
durante la construccion de fact_trips, chunk por chunk:

| Validacion                             | Implementacion en Python                              |
|----------------------------------------|-------------------------------------------------------|
| Nulos en timestamps                    | df.dropna(subset=['tpep_pickup_datetime',             |
|                                        |                   'tpep_dropoff_datetime'])            |
| Coherencia temporal pickup < dropoff   | df[df.tpep_dropoff_datetime > df.tpep_pickup_datetime]|
| Pasajeros validos (> 0)                | df[df.passenger_count > 0]                            |
| Distancia valida (> 0)                 | df[df.trip_distance > 0]                              |
| Tipado numerico uniforme               | col.astype('float64') para todas las cols numericas   |
| Nulos numericos → None                 | col.where(pd.notnull(col), None)                      |
| Nombres de columna estandarizados      | [c.lower().strip() for c in df.columns]               |
| Renombrado semantico                   | 'payment_type' → 'payment_type_id'                    |
| Vendor desconocido mapeado             | fillna('Unknown') en dim_vendor                       |
| Payment type desconocido mapeado       | fillna(99) → name='Other' en dim_payment_type         |

El COUNT(*) de clean.fact_trips sera menor al de raw.ny_taxi_trips.
La diferencia representa los registros invalidos descartados por las validaciones.

---

## 15. Evidencia Visual

Las capturas de pantalla estan en la carpeta screenshots/ del repositorio:

  01_docker_services.png      — Los 3 contenedores corriendo en Docker Desktop
  02_mage_pipelines.png       — Pipelines visibles en Mage UI (proyecto orquestador)
  03_raw_pipeline_run.png     — Ejecucion exitosa de raw_ingestion_pipeline
  04_clean_pipeline_run.png   — Ejecucion exitosa de clean_transformation_pipeline
  05_triggers_configured.png  — Triggers configurados en ambos pipelines
  06_pgadmin_raw_schema.png   — Tabla ny_taxi_trips en schema raw con datos
  07_pgadmin_clean_schema.png — Tablas dimensionales y fact_trips en schema clean
  08_pgadmin_query_facts.png  — Consulta JOIN entre fact_trips y dimensiones
  09_pgadmin_query_metrics.png— Validacion de calidad: contadores de invalidos = 0

---

## Autor

Oldrin Santiago Bonilla Caceres
Universidad San Francisco de Quito — 2026

Datos fuente: NYC Taxi and Limousine Commission (TLC)
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page