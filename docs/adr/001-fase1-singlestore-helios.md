# ADR 001 · Decisiones físicas de la Fase 1 en SingleStore Helios

- Estado: aceptada para Fase 1; **pendiente de verificación en una cuenta Helios real**.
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
3. **Tipos de tabla**: `CTL_EJECUCION`, `CTL_PROCESO` y `CTL_MIGRACION` como *rowstore
   reference* (permiten PK y UK sin shard key). Resto de CONTROL como rowstore con shard key
   igual a la PK. `BRONZE.STG_MATRICULA_CRUDA` columnstore con PK = shard key
   `(NOM_ARCHIVO, NUM_FILA)` y sort key `(CLV_EJECUCION, NUM_FILA)`.
4. **Nombres de restricciones**: en SingleStore la PK siempre se llama `PRIMARY`; los nombres
   `PKY_*` quedan como comentario en el DDL. Las UK sí llevan su nombre `UKY_*`. FK lógicas.
5. **Fila INICIAL (clave 0)**: se inserta con `NO_AUTO_VALUE_ON_ZERO` en la sesión y la CLI
   verifica después que la clave sea 0; si no lo es, el despliegue falla (no se asume éxito).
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

## Pendiente de comprobar en Helios
`CREATE ROWSTORE REFERENCE TABLE`, `AUTO_INCREMENT` en tablas reference, `NO_AUTO_VALUE_ON_ZERO`,
`CONCAT_WS` en `SET sql_mode`, PK en columnstore, sintaxis de `GRANT` por base, y si el
certificado del endpoint valida con `certifi` y hostname.
