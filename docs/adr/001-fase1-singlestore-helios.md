# ADR 001 · Decisiones físicas de la Fase 1 en SingleStore Helios

- Estado: aceptada; **verificada el 2026-12-12 en Helios plan gratuito (shared tier, SingleStore 10.10)**.
- Fecha: 2026-12-12.

## Contexto
La especificación (docs/ARQUITECTURA_SINGLESTORE_HELIOS.md) pide generador reproducible, DDL e
ingesta de 10 mil filas, más CI/CD con GitHub. Varias capacidades del motor deben comprobarse.

## Decisiones
1. **Cuatro bases por entorno** `MATRICULA_{DEV|PROD}_{BRONZE|SILVER|GOLD|CONTROL}`, resueltas
   desde configuración con allowlist. En Fase 1 solo se crean tablas en CONTROL y BRONZE; SILVER
   y GOLD quedan vacías hasta la Fase 2.
2. **Migraciones SQL versionadas** (`sql/migraciones/VNNN__*.sql`) ejecutadas por Python, con
   checksum SHA-256 registrado en `CONTROL.CTL_MIGRACION`. Una migración aplicada no se edita.
   El DDL no es transaccional: toda sentencia es idempotente (`IF NOT EXISTS`,
   `ON DUPLICATE KEY UPDATE`). dbt y Terraform no se usan en Fase 1.
3. **Tipos de tabla**: todas columnstore distribuidas con PK = shard key (único tipo que acepta
   el plan gratuito; también válido en planes de pago). Las UK secundarias
   (`UKY_EJECUCION_COD_EJECUCION`, `UKY_PROCESO_COD_PROCESO`) no pueden declararse porque no
   contienen la shard key: se garantizan en la aplicación y en las pruebas.
   `BRONZE.STG_MATRICULA_CRUDA`: PK = shard key `(NOM_ARCHIVO, NUM_FILA)`, sort key
   `(CLV_EJECUCION, NUM_FILA)`.
4. **Nombres de restricciones**: en SingleStore la PK siempre se llama `PRIMARY`; los nombres
   `PKY_*` quedan como comentario en el DDL. Las UK sí llevan su nombre `UKY_*`. FK lógicas.
5. **Fila INICIAL (clave 0) — asignación explícita alternativa**: `CLV_EJECUCION` no usa
   `AUTO_INCREMENT` porque en tablas distribuidas insertar 0 genera un valor nuevo
   (observado: 2251799813685249) y `NO_AUTO_VALUE_ON_ZERO` no se aplica. La fila `INICIAL` se
   inserta con 0 y cada corrida usa `MAX(CLV_EJECUCION) + 1`; un choque concurrente lo detecta
   la PK y se reintenta. La CLI verifica la clave 0 tras cada `--ddl`. `AUD_BITACORA`,
   `CTL_CALIDAD` y `CTL_RECHAZO` sí usan `AUTO_INCREMENT` (valores únicos, no consecutivos).
6. **Herramienta de `carga_lote`**: `PYTHON` (antes `SNOWFLAKE`/`copy_into`).
7. **Identidad de archivo**: `NOM_ARCHIVO = <nombre>@<sha256[:16]>`, de modo que reintentar el
   mismo archivo reutiliza la identidad y no duplica filas. El UUID de corrida, el SHA-256
   completo, la semilla y el commit van al manifiesto `data/manifiestos/<uuid>.json`.
8. **TLS**: PyMySQL con `ssl_verify_cert=True` y `ssl_verify_identity` según
   `SINGLESTORE_SSL_MODE`. CA por defecto: almacén `certifi`; si Helios exige su bundle, se
   indica en `SINGLESTORE_SSL_CA` (ruta o PEM en el secret). Sin CA, PyMySQL no verificaría, por
   eso siempre se pasa una.
9. **Seed `lkp_carrera.csv`**: no venía en el paquete del docente; se creó un catálogo sintético
   de 33 carreras en 13 facultades, en mayúsculas sin tildes ni `ñ`.

10. **Plan gratuito con una sola base**: si se define `SINGLESTORE_DATABASE`, las cuatro capas
    usan esa base (los nombres de tabla no se repiten entre capas). No hay aislamiento DEV/PROD:
    en este modo solo se configura el environment `dev`.
11. **Zona horaria**: SingleStore acepta `SET time_zone` pero lo ignora (`@@session.time_zone`
    queda en `SYSTEM`). Se verifica el efecto real: `NOW()` = `UTC_TIMESTAMP()` (sistema en UTC).

12. **Carga en chunks paralelos** (a pedido del docente; reemplaza los lotes de 1000 de la
    especificación): chunks de 20 000 filas como INSERT multi-fila parametrizado (máx. 8 MB por
    sentencia), una transacción por chunk, 4 conexiones en paralelo y lectura en streaming con
    máximo 8 chunks en memoria. Si el archivo no tiene filas previas no se consulta nada por
    chunk; en un reintento se compara `SHA2(DES_CONTENIDO, 256)` por PK en lugar de descargar
    el texto. Configurable con `--tam-chunk` y `--hilos`.

## Verificado en Helios (shared tier, 2026-12-12)
TLS 1.3 con certificado y hostname validados usando `certifi`; migraciones V001 y V002
aplicadas y reaplicadas sin cambios; carga de 10 000 registros (10 093 líneas, 6 vacías) en
~6 s; reintento con 0 insertadas y 10 093 existentes; CONTROL con corridas 0, 1 y 2.
Millón (semilla 42, 1 010 878 líneas, 159 MB): con lotes secuenciales de 1000 la corrida 3
subió 745 000 líneas en ~4 min y se interrumpió a mano (registrada FALLIDO). Con chunks
paralelos la corrida 4 verificó esas 745 000 por hash e insertó las 265 878 restantes en
24,6 s (~41 000 líneas/s); total en BRONZE 1 010 878, igual a `_resumen.json`.

## Rechazado por el plan gratuito
`CREATE ROWSTORE TABLE`, `CREATE REFERENCE TABLE`, `UNIQUE KEY` sin la shard key y
`CREATE DATABASE` (no probado: la cuenta trae una sola base).

## Pendiente de comprobar en un plan de pago
Cuatro bases por entorno, `CREATE DATABASE` con `--crear-bases` y sintaxis de `GRANT` por base.
