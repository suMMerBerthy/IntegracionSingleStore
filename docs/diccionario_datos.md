> Adaptación física propuesta. Los prefijos de capa son alias lógicos; usar bases MATRICULA_{ENTORNO}_{CAPA}. Los VARCHAR(255) son valores iniciales sujetos a perfilado; claves indexadas requieren longitud y shard key verificadas. FK documentales, no DDL. Las claves de auditoría usan AUTO_INCREMENT.

# Diccionario de datos

Nomenclatura: **Estándar de Modelamiento DW FISI-UNMSM**
([ADR 009](adr/009-estandar-fisi.md)).

- **Objetos:** prefijo de tres letras (`stg_`, `tmp_`, `err_`, `lkp_`, `dim_`, `agg_`,
  `ctl_`, `aud_`, `viw_`, `seq_`); los hechos usan `fact_`. Tablas de 25 caracteres como
  máximo.
- **Columnas:** prefijo de tipo (`clv_`, `cod_`, `nom_`, `des_`, `ann_`, `mes_`, `sem_`,
  `num_`, `fec_`, `mto_`, `cnt_`, `por_`, `ind_`). Columnas de 18 caracteres como máximo.
- **Restricciones:** `pky_<tabla>`, `uky_<tabla>_<atributo>`, `fky_[nn_]<tabla>_<referencia>`.
  PK/UK físicas cuando compatibles con shard key; FK lógicas verificadas por tests.
- SingleStore Helios muestra los identificadores en MAYÚSCULAS. Las fechas y horas están en **UTC**.

Leyenda de la columna **Clave**: PK primaria, UK única, FK foránea. **Nulo**: `No` indica
`NOT NULL` (forzado por SingleStore Helios o por el contrato dbt).

## Resumen de tablas

| Esquema | Objeto | Tipo | Grano | Carga | Frecuencia |
|---|---|---|---|---|---|
| BRONZE | `STG_MATRICULA_CRUDA` | Tabla | Una línea del CSV | lotes parametrizados, append-only | Por corrida |
| SILVER | `STG_MATRICULA` | Vista | Una línea del CSV, partida en campos | vista SQL / dbt validado | Por corrida |
| SILVER | `TMP_MATRICULA_VALIDADA` | Tabla | Una línea tipada con motivo de rechazo | tabla SQL / dbt validado | Por corrida |
| SILVER | `STG_MATRICULA_DEPURADA` | Tabla | Una matrícula válida (`COD_MATRICULA`) | dbt incremental (upsert) | Por corrida |
| SILVER | `ERR_MATRICULA` | Tabla | Una línea rechazada | tabla SQL / dbt validado | Por corrida |
| SILVER | `LKP_CARRERA` | Tabla | Una carrera | dbt seed | Al cambiar el catálogo |
| GOLD | `DIM_CARRERA` | Dimensión SCD 1 | Una carrera | tabla SQL / dbt validado | Por corrida |
| GOLD | `DIM_ESTUDIANTE` | Dimensión SCD 1 | Un estudiante | tabla SQL / dbt validado | Por corrida |
| GOLD | `DIM_TIEMPO` | Dimensión | Un día (2000-2035) | tabla SQL / dbt validado | Por corrida |
| GOLD | `FACT_MATRICULA` | Hecho transaccional | Una matrícula | tabla SQL / dbt validado | Por corrida |
| GOLD | `AGG_RESUMEN_CARRERA` | Agregado | Una carrera | tabla SQL / dbt validado | Por corrida |
| GOLD | `AGG_RESUMEN_SEMESTRE` | Agregado | Un ciclo y semestre | tabla SQL / dbt validado | Por corrida |
| GOLD | `AGG_MATRICULA_DIARIA` | Agregado | Un día de matrícula | tabla SQL / dbt validado | Por corrida |
| CONTROL | `CTL_EJECUCION` | Control | Una corrida | Python (upsert) | Por corrida |
| CONTROL | `CTL_PROCESO` | Control (catálogo) | Un paso del pipeline | DDL (upsert) | Al cambiar el pipeline |
| CONTROL | `CTL_EJECUCION_PROCESO` | Control | Un paso de una corrida | Python (upsert) | Por paso |
| CONTROL | `AUD_BITACORA` | Auditoría | Un cambio de estado de un proceso | Python (INSERT) | Por evento |
| CONTROL | `CTL_CALIDAD` | Control | Un test dbt de una corrida | Python (INSERT) | Por corrida |
| CONTROL | `CTL_RECHAZO` | Control | Un motivo de rechazo de una corrida | Python (INSERT) | Por corrida |
| CONTROL | `VIW_SECUENCIA_EJECUCION` | Vista | Un paso de una corrida | — | — |
| CONTROL | `VIW_RESUMEN_EJECUCION` | Vista | Una corrida | — | — |

**Retención:** BRONZE es append-only y no se trunca en PROD. Para reprocesar se filtra
por `CLV_EJECUCION`. SILVER y GOLD se reconstruyen desde BRONZE.

## Archivo de origen (`data/landing/matricula.csv`)

Separador `;`, con encabezado. El encabezado es el contrato del sistema fuente y no sigue
el estándar del DW; los nombres se estandarizan en `SILVER.STG_MATRICULA`:

| # | Campo origen | Columna estándar | # | Campo origen | Columna estándar |
|---|---|---|---|---|---|
| 1 | `ID_MATRICULA` | `COD_MATRICULA` | 9 | `CARRERA` | `NOM_CARRERA` |
| 2 | `COD_ESTUDIANTE` | `COD_ESTUDIANTE` | 10 | `SEMESTRE` | `NUM_SEMESTRE` |
| 3 | `DNI` | `COD_DNI` | 11 | `CICLO` | `COD_CICLO` |
| 4 | `NOMBRES` | `NOM_NOMBRES` | 12 | `CREDITOS` | `CNT_CREDITOS` |
| 5 | `APELLIDOS` | `NOM_APELLIDOS` | 13 | `PROMEDIO` | `NUM_PROMEDIO` |
| 6 | `SEXO` | `COD_SEXO` | 14 | `ESTADO` | `COD_ESTADO` |
| 7 | `FECHA_NACIMIENTO` | `FEC_NACIMIENTO` | 15 | `FECHA_MATRICULA` | `FEC_MATRICULA` |
| 8 | `FACULTAD` | `NOM_FACULTAD` | 16 | `MONTO_PAGO` | `MTO_PAGO` |

## BRONZE

### `BRONZE.STG_MATRICULA_CRUDA`
PK `PKY_MATRICULA_CRUDA (NOM_ARCHIVO, NUM_FILA)` · FK `FKY_MATRICULA_CRUDA_EJECUCION → CONTROL.CTL_EJECUCION`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `DES_CONTENIDO` | TEXT | Sí | | Línea completa del CSV, sin modificar. |
| `NOM_ARCHIVO` | VARCHAR(255) | No | PK | Identidad lógica del archivo (`nombre lógico asignado por Python`). |
| `NUM_FILA` | BIGINT | No | PK | Fila dentro del archivo (`ordinal físico asignado por Python`). |
| `COD_USU_MODIF` | VARCHAR(255) | No | | Usuario de SingleStore Helios que cargó la fila (por defecto `CURRENT_USER()`). |
| `FEC_CARGA` | DATETIME(6) | No | | Momento de la carga (UTC). |
| `COD_PIPELINE` | VARCHAR(30) | No | | `matricula_medallion`. |
| `CLV_EJECUCION` | BIGINT | No | FK | Corrida que cargó la fila. |

## SILVER

### `SILVER.STG_MATRICULA` (vista)

Los 16 campos del CSV como texto con `TRIM`, con los nombres estándar de la tabla anterior.
Agrega `CNT_CAMPOS` (NUMBER: `REGEXP_COUNT(';') + 1`, 0 si la línea es NULL) y conserva
`DES_CONTENIDO`, `NOM_ARCHIVO`, `NUM_FILA`, `CLV_EJECUCION` y `FEC_CARGA`. No tipa ni filtra.

### `SILVER.TMP_MATRICULA_VALIDADA`

Todas las líneas de BRONZE, válidas y rechazadas. Tiene las mismas columnas tipadas que
`STG_MATRICULA_DEPURADA`, más `COD_MOTIVO_RECHAZO` (VARCHAR(255), NULL si la fila es válida) y
`DES_CONTENIDO`.

### `SILVER.STG_MATRICULA_DEPURADA` · incremental (upsert por `COD_MATRICULA`)
PK `PKY_MATRICULA_DEPURADA (COD_MATRICULA)`

| Columna | Tipo | Nulo | Clave | Descripción / dominio |
|---|---|---|---|---|
| `COD_MATRICULA` | VARCHAR(255) | No | PK | Código de negocio de la matrícula. Único. |
| `COD_ESTUDIANTE` | VARCHAR(255) | Sí | | Código universitario. |
| `COD_DNI` | VARCHAR(255) | Sí | | 8 dígitos. Dato personal. |
| `NOM_NOMBRES` | VARCHAR(255) | Sí | | Formato título, sin espacios dobles. Dato personal. |
| `NOM_APELLIDOS` | VARCHAR(255) | Sí | | Formato título, sin espacios dobles. Dato personal. |
| `COD_SEXO` | VARCHAR(255) | Sí | | `M` o `F`. |
| `FEC_NACIMIENTO` | DATE | Sí | | Desde `DD/MM/YYYY` o `YYYY-MM-DD`. |
| `NOM_FACULTAD` | VARCHAR(255) | Sí | | Mayúsculas, sin espacios dobles. |
| `NOM_CARRERA` | VARCHAR(255) | Sí | | Mayúsculas; existe en `LKP_CARRERA`. |
| `NUM_SEMESTRE` | DECIMAL(2,0) | Sí | | 1 a 12. |
| `COD_CICLO` | VARCHAR(255) | Sí | | Ciclo académico (`2026-I`). |
| `CNT_CREDITOS` | BIGINT | Sí | | 0 a 30. |
| `NUM_PROMEDIO` | DECIMAL(5,2) | Sí | | 0 a 20; se acepta coma decimal en origen. Excepción al prefijo `num_`. |
| `COD_ESTADO` | VARCHAR(255) | Sí | | `MATRICULADO`, `RETIRADO` o `EGRESADO`. |
| `FEC_MATRICULA` | DATE | Sí | | Fecha de matrícula. |
| `MTO_PAGO` | DECIMAL(18,2) | Sí | | Soles, mayor o igual a 0. |
| `NUM_EDAD` | DECIMAL(3,0) | Sí | | Años cumplidos a la fecha de matrícula (15 a 70). |
| `NOM_ARCHIVO` | VARCHAR(255) | Sí | | Linaje hacia BRONZE. |
| `NUM_FILA` | BIGINT | Sí | | Linaje hacia BRONZE. |
| `CLV_EJECUCION` | BIGINT | Sí | | Corrida que cargó la fila en BRONZE. |
| `FEC_CARGA` | DATETIME(6) | Sí | | Momento de la carga en BRONZE; marca de agua del incremental. |

Ante duplicados de `COD_MATRICULA` se conserva la carga más reciente.

### `SILVER.ERR_MATRICULA`
PK `PKY_ERR_MATRICULA (NOM_ARCHIVO, NUM_FILA)`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `DES_CONTENIDO` | TEXT | Sí | | Línea original. |
| `COD_MOTIVO_RECHAZO` | VARCHAR(255) | No | | Primera regla incumplida (ver reglas de calidad). |
| `NOM_ARCHIVO` | VARCHAR(255) | No | PK | Archivo (lote) de origen. |
| `NUM_FILA` | BIGINT | No | PK | Fila dentro del archivo. |
| `CLV_EJECUCION` | BIGINT | Sí | | Corrida que cargó la línea. |
| `FEC_CARGA` | DATETIME(6) | Sí | | Momento de la carga en BRONZE. |

### `SILVER.LKP_CARRERA` (seed `transformaciones/seeds/lkp_carrera.csv`)

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `NOM_FACULTAD` | VARCHAR(255) | No | | Facultad en mayúsculas. |
| `NOM_CARRERA` | VARCHAR(255) | No | UK | Carrera en mayúsculas (clave natural). |

El generador usa el mismo archivo para producir carreras válidas.

### Reglas de calidad (`COD_MOTIVO_RECHAZO`, en orden de evaluación)

| Motivo | Regla |
|---|---|
| `ESTRUCTURA_INVALIDA` | `CNT_CAMPOS` distinto de 16 (incluye líneas vacías). |
| `ID_NULO` | `COD_MATRICULA` vacío. |
| `DNI_INVALIDO` | `COD_DNI` no tiene 8 dígitos. |
| `FECHA_NAC_INVALIDA` / `FECHA_MAT_INVALIDA` | No interpretable como `DD/MM/YYYY` ni `YYYY-MM-DD`. |
| `SEXO_INVALIDO` | Distinto de M o F tras normalizar. |
| `ESTADO_INVALIDO` | No es MATRICULADO, RETIRADO ni EGRESADO tras `TRIM` y `UPPER`. |
| `SEMESTRE_INVALIDO` | Fuera de 1 a 12 o no entero. |
| `CREDITOS_INVALIDOS` | Fuera de 0 a 30 o no entero. |
| `PROMEDIO_INVALIDO` | Fuera de 0 a 20 o no numérico. |
| `MONTO_INVALIDO` | Negativo, vacío o no numérico. |
| `EDAD_INVALIDA` | Menor de 15 o mayor de 70 años al matricularse. |

## GOLD

Esquema estrella. Todas las tablas terminan con las **columnas de auditoría**:

| Columna | Tipo | Descripción |
|---|---|---|
| `COD_USU_MODIF` | VARCHAR(255) | Usuario técnico que escribió la fila (`CURRENT_USER()`). |
| `FEC_MODIF` | DATETIME(6) | Última modificación (UTC). |
| `FEC_CARGA` | DATETIME(6) | Inserción de la fila (UTC). |
| `COD_PIPELINE` | VARCHAR(30) | `matricula_medallion`. |
| `CLV_EJECUCION` | BIGINT | Corrida que generó la fila. En el hecho y en `DIM_ESTUDIANTE` es la carga de BRONZE de la fila; en el resto, la corrida de dbt (0 = carga inicial desde el CD). No nulo. |

Cada dimensión tiene el **miembro desconocido** con clave `-1` y textos `DESCONOCIDO`.

### `GOLD.DIM_CARRERA` · SCD 1
PK `PKY_CARRERA (CLV_CARRERA)` · UK `UKY_CARRERA_NOM_CARRERA (NOM_CARRERA)`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_CARRERA` | BIGINT | No | PK | Clave sustituta: `SHA-256(NOM_CARRERA)`. -1 = desconocido. |
| `NOM_CARRERA` | VARCHAR(255) | No | UK | Clave natural. |
| `NOM_FACULTAD` | VARCHAR(255) | No | | Atributo desnormalizado (estrella, no copo de nieve). |

### `GOLD.DIM_ESTUDIANTE` · SCD 1
PK `PKY_ESTUDIANTE (CLV_ESTUDIANTE)` · UK `UKY_ESTUDIANTE_COD_ESTUDIANTE (COD_ESTUDIANTE)`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_ESTUDIANTE` | BIGINT | No | PK | Clave sustituta: `SHA-256(COD_ESTUDIANTE)`. -1 = desconocido. |
| `COD_ESTUDIANTE` | VARCHAR(255) | No | UK | Clave natural. |
| `COD_DNI` | VARCHAR(255) | Sí | | Dato personal. |
| `NOM_NOMBRES` | VARCHAR(255) | Sí | | Dato personal. |
| `NOM_APELLIDOS` | VARCHAR(255) | Sí | | Dato personal. |
| `COD_SEXO` | VARCHAR(255) | Sí | | `M` o `F`. |
| `FEC_NACIMIENTO` | DATE | Sí | | |

Atributos tomados de la matrícula válida más reciente del estudiante.

### `GOLD.DIM_TIEMPO`
PK `PKY_TIEMPO (CLV_TIEMPO)`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_TIEMPO` | BIGINT | No | PK | `AAAAMMDD` (determinista). -1 = desconocido (fecha `1000-01-01`). |
| `FEC_CALENDARIO` | DATE | No | | Día. |
| `ANN_CALENDARIO` | DECIMAL(4,0) | Sí | | Año. |
| `MES_CALENDARIO` | DECIMAL(2,0) | Sí | | Mes (1 a 12). |
| `SEM_CALENDARIO` | DECIMAL(2,0) | Sí | | Semana ISO del año. |
| `NUM_TRIMESTRE` | DECIMAL(1,0) | Sí | | 1 a 4. |
| `NOM_MES` | VARCHAR(255) | Sí | | En español (`SETIEMBRE`). |
| `NUM_DIA` | DECIMAL(2,0) | Sí | | Día del mes. |
| `NUM_DIA_SEMANA` | DECIMAL(1,0) | Sí | | Día ISO (1 = lunes). |
| `NOM_DIA` | VARCHAR(255) | Sí | | En español. |
| `IND_FIN_SEMANA` | VARCHAR(1) | Sí | | `1` sábado o domingo, `0` en otro caso. |

### `GOLD.FACT_MATRICULA` · hecho transaccional
PK `PKY_MATRICULA (COD_MATRICULA)` ·
FK `FKY_01_MATRICULA_ESTUDIANTE`, `FKY_02_MATRICULA_CARRERA`, `FKY_03_MATRICULA_TIEMPO`

**Grano:** una matrícula. **Unicidad de negocio:** `COD_MATRICULA`.
**Actualización:** reconstrucción completa desde `STG_MATRICULA_DEPURADA`.

| Columna | Tipo | Nulo | Clave | Descripción | Aditividad |
|---|---|---|---|---|---|
| `COD_MATRICULA` | VARCHAR(255) | No | PK | Dimensión degenerada. | — |
| `CLV_ESTUDIANTE` | BIGINT | No | FK | → `DIM_ESTUDIANTE`; -1 si no hay coincidencia. | — |
| `CLV_CARRERA` | BIGINT | No | FK | → `DIM_CARRERA`; -1 si no hay coincidencia. | — |
| `CLV_TIEMPO` | BIGINT | No | FK | Fecha de matrícula → `DIM_TIEMPO`; -1 si está fuera de rango. | — |
| `COD_CICLO` | VARCHAR(255) | Sí | | Ciclo académico. | — |
| `NUM_SEMESTRE` | DECIMAL(2,0) | Sí | | Semestre (1 a 12). | — |
| `COD_ESTADO` | VARCHAR(255) | Sí | | Estado de la matrícula. | — |
| `CNT_CREDITOS` | BIGINT | Sí | | Créditos matriculados. | Aditiva |
| `NUM_PROMEDIO` | DECIMAL(5,2) | Sí | | Promedio ponderado. | No aditiva (promediar) |
| `MTO_PAGO` | DECIMAL(18,2) | Sí | | Monto pagado en soles. | Aditiva |
| `NUM_EDAD` | DECIMAL(3,0) | Sí | | Edad a la fecha de matrícula. | No aditiva (promediar) |

### Agregados

| Tabla | PK | FK | Columnas |
|---|---|---|---|
| `AGG_RESUMEN_CARRERA` | `PKY_RESUMEN_CARRERA (CLV_CARRERA)` | `FKY_RESUMEN_CARRERA_CARRERA` | `NOM_FACULTAD`, `NOM_CARRERA`, `CNT_MATRICULAS`, `CNT_ACTIVOS`, `CNT_RETIRADOS`, `POR_RETIRO`, `NUM_PROMEDIO`, `MTO_INGRESOS` |
| `AGG_RESUMEN_SEMESTRE` | `PKY_RESUMEN_SEMESTRE (COD_CICLO, NUM_SEMESTRE)` | — | mismas métricas |
| `AGG_MATRICULA_DIARIA` | `PKY_MATRICULA_DIARIA (CLV_TIEMPO)` | `FKY_MATRICULA_DIARIA_TIEMPO` | `FEC_MATRICULA`, `CNT_MATRICULAS`, `MTO_INGRESOS` |

`CNT_ACTIVOS` cuenta las matrículas en estado `MATRICULADO`. `POR_RETIRO` es la proporción
de retirados (DECIMAL(9,6), de 0 a 1); se recalcula desde los conteos y no se suma.
`MTO_INGRESOS` es la suma de `MTO_PAGO`.

## CONTROL

Secuencias: `AUTO_INCREMENT`, `AUTO_INCREMENT`, `AUTO_INCREMENT` y `AUTO_INCREMENT` alimentan las
claves `CLV_` de sus tablas.

### `CONTROL.CTL_EJECUCION`
PK `PKY_EJECUCION (CLV_EJECUCION)` · UK `UKY_EJECUCION_COD_EJECUCION (COD_EJECUCION)`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_EJECUCION` | BIGINT | No | PK | Clave sustituta (`AUTO_INCREMENT`). 0 = `INICIAL`. |
| `COD_EJECUCION` | VARCHAR(64) | No | UK | Run id de Dagster o UUID de la CLI. |
| `COD_PIPELINE` | VARCHAR(30) | No | | `matricula_medallion`. |
| `COD_ESTADO` | VARCHAR(20) | No | | `INICIADO`, `EXITOSO` o `FALLIDO` (un `FALLIDO` no se sobrescribe). |
| `FEC_INICIO` | DATETIME(6) | No | | Inicio (UTC). |
| `FEC_FIN` | DATETIME(6) | Sí | | Último cambio de estado (UTC). |
| `CNT_LEIDAS` | BIGINT | Sí | | Filas cargadas en BRONZE por la corrida. |
| `CNT_INSERTADAS` | BIGINT | Sí | | Filas de la corrida en `STG_MATRICULA_DEPURADA`. |
| `CNT_ACTUALIZADAS` | BIGINT | Sí | | Reservada. |
| `CNT_RECHAZADAS` | BIGINT | Sí | | Filas de la corrida en `ERR_MATRICULA`. |
| `CNT_CONCILIADAS` | BIGINT | Sí | | `CNT_INSERTADAS + CNT_RECHAZADAS`. La diferencia con `CNT_LEIDAS` son duplicados y líneas vacías. |

### `CONTROL.CTL_PROCESO` · catálogo de pasos
PK `PKY_PROCESO (CLV_PROCESO)` · UK `UKY_PROCESO_COD_PROCESO (COD_PROCESO)` ·
FK `FKY_01_PROCESO_PROCESO` (padre), `FKY_02_PROCESO_PROCESO` (previo)

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_PROCESO` | BIGINT | No | PK | Clave del paso (fija en el DDL). |
| `COD_PROCESO` | VARCHAR(60) | No | UK | Nombre técnico: asset de Dagster o nodo dbt. |
| `DES_PROCESO` | VARCHAR(200) | No | | Qué hace el paso. |
| `COD_CAPA` | VARCHAR(20) | No | | `BRONZE`, `SILVER`, `GOLD` o `CONTROL`. |
| `COD_HERRAMIENTA` | VARCHAR(20) | No | | `DAGSTER`, `SNOWFLAKE`, `DBT` o `PYTHON`. |
| `NUM_ORDEN` | DECIMAL(3,0) | No | | Posición en la secuencia. |
| `CLV_PROCESO_PADRE` | BIGINT | Sí | FK | Paso que lo contiene (por ejemplo, cada modelo dbt dentro de `dbt_build`). |
| `CLV_PROCESO_PREVIO` | BIGINT | Sí | FK | Paso que debe terminar antes. |
| `IND_ACTIVO` | CHAR(1) | No | | `1` activo, `0` inactivo. |
| `FEC_CARGA` | DATETIME(6) | No | | Alta en el catálogo. |

Contenido del catálogo:

| Orden | `CLV_PROCESO` | `COD_PROCESO` | Padre | Previo | Herramienta |
|---|---|---|---|---|---|
| 1 | 10 | `bronze_matricula` | — | — | DAGSTER |
| 2 | 11 | `carga_lote` | `bronze_matricula` | — | SNOWFLAKE |
| 3 | 20 | `dbt_build` | — | `bronze_matricula` | DAGSTER |
| 4 | 21 | `lkp_carrera` | `dbt_build` | — | DBT |
| 5 | 22 | `stg_matricula` | `dbt_build` | — | DBT |
| 6 | 23 | `tmp_matricula_validada` | `dbt_build` | `stg_matricula` | DBT |
| 7 | 24 | `stg_matricula_depurada` | `dbt_build` | `tmp_matricula_validada` | DBT |
| 8 | 25 | `err_matricula` | `dbt_build` | `tmp_matricula_validada` | DBT |
| 9 | 26 | `dim_carrera` | `dbt_build` | `lkp_carrera` | DBT |
| 10 | 27 | `dim_estudiante` | `dbt_build` | `stg_matricula_depurada` | DBT |
| 11 | 28 | `dim_tiempo` | `dbt_build` | — | DBT |
| 12 | 29 | `fact_matricula` | `dbt_build` | `dim_estudiante` | DBT |
| 13 | 30 | `agg_resumen_carrera` | `dbt_build` | `fact_matricula` | DBT |
| 14 | 31 | `agg_resumen_semestre` | `dbt_build` | `fact_matricula` | DBT |
| 15 | 32 | `agg_matricula_diaria` | `dbt_build` | `fact_matricula` | DBT |
| 16 | 40 | `calidad_matricula` | — | `dbt_build` | DAGSTER |
| 1 | 50 | `carga_cli` | — | — | PYTHON |

`carga_cli` es la carga manual (`python -m ingesta.cargar_bronze`), fuera del job de Dagster.
El catálogo se mantiene en `sql/ddl_control.sql` con un `INSERT ... ON DUPLICATE KEY UPDATE` idempotente.

### `CONTROL.CTL_EJECUCION_PROCESO`
PK `PKY_EJECUCION_PROCESO (CLV_EJECUCION, CLV_PROCESO)` ·
FK `FKY_01_EJEC_PROCESO_EJECUCION`, `FKY_02_EJEC_PROCESO_PROCESO`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_EJECUCION` | BIGINT | No | PK, FK | Corrida. |
| `CLV_PROCESO` | BIGINT | No | PK, FK | Paso del catálogo. |
| `COD_ESTADO` | VARCHAR(20) | No | | `INICIADO`, `EXITOSO`, `FALLIDO` u `OMITIDO`. |
| `FEC_INICIO` | DATETIME(6) | No | | Inicio del paso (UTC). Para los modelos dbt, el `execute.started_at` de `run_results.json`. |
| `FEC_FIN` | DATETIME(6) | Sí | | Fin del paso (UTC); NULL mientras está `INICIADO`. |
| `CNT_DURACION_MS` | BIGINT | Sí | | Duración en milisegundos. |
| `CNT_FILAS` | BIGINT | Sí | | Filas cargadas o afectadas. |
| `DES_MENSAJE` | VARCHAR(4000) | Sí | | Detalle o error. |

### `CONTROL.AUD_BITACORA`
PK `PKY_BITACORA (CLV_BITACORA)` · FK `FKY_BITACORA_EJECUCION`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_BITACORA` | BIGINT | No | PK | `AUTO_INCREMENT`. |
| `CLV_EJECUCION` | BIGINT | No | FK | Corrida. |
| `COD_CAPA` | VARCHAR(20) | No | | `BRONZE`, `SILVER_GOLD` o `CONTROL`. |
| `COD_PROCESO` | VARCHAR(60) | No | | `COD_PROCESO` del catálogo. |
| `COD_ESTADO` | VARCHAR(20) | No | | `INICIADO`, `EXITOSO` o `FALLIDO`. |
| `CNT_FILAS` | BIGINT | Sí | | |
| `CNT_DURACION_MS` | BIGINT | Sí | | Duración en milisegundos. |
| `FEC_REGISTRO` | DATETIME(6) | No | | Momento del evento (UTC). |
| `DES_MENSAJE` | VARCHAR(4000) | Sí | | Detalle o error. Sin datos personales. |

### `CONTROL.CTL_CALIDAD`
PK `PKY_CALIDAD (CLV_CALIDAD)` · FK `FKY_CALIDAD_EJECUCION`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_CALIDAD` | BIGINT | No | PK | `AUTO_INCREMENT`. |
| `CLV_EJECUCION` | BIGINT | No | FK | Corrida. |
| `NOM_MODELO` | VARCHAR(100) | No | | Modelo o fuente probada. |
| `NOM_REGLA` | VARCHAR(200) | No | | Test, por ejemplo `unique(cod_matricula)`. |
| `COD_RESULTADO` | VARCHAR(10) | No | | `PASS`, `FAIL` o `WARN`. |
| `CNT_FILAS_FALLIDAS` | BIGINT | Sí | | Filas que incumplen la regla. |
| `FEC_REGISTRO` | DATETIME(6) | No | | UTC. |

### `CONTROL.CTL_RECHAZO`
PK `PKY_RECHAZO (CLV_RECHAZO)` · FK `FKY_RECHAZO_EJECUCION`

| Columna | Tipo | Nulo | Clave | Descripción |
|---|---|---|---|---|
| `CLV_RECHAZO` | BIGINT | No | PK | `AUTO_INCREMENT`. |
| `CLV_EJECUCION` | BIGINT | No | FK | Corrida. |
| `COD_MOTIVO_RECHAZO` | VARCHAR(30) | No | | Motivo (ver reglas de calidad). |
| `CNT_FILAS` | BIGINT | No | | Filas rechazadas por ese motivo. |
| `FEC_REGISTRO` | DATETIME(6) | No | | UTC. |

### `CONTROL.VIW_SECUENCIA_EJECUCION`

Una fila por paso de cada corrida, para leer la secuencia en orden (`ORDER BY NUM_ORDEN`):
`CLV_EJECUCION`, `COD_EJECUCION`, `NUM_ORDEN`, `CLV_PROCESO`, `COD_PROCESO`,
`COD_PROCESO_PADRE`, `COD_PROCESO_PREVIO`, `COD_CAPA`, `COD_HERRAMIENTA`, `COD_ESTADO`,
`FEC_INICIO`, `FEC_FIN`, `CNT_DURACION_MS`, `CNT_FILAS`, `DES_MENSAJE`.

```sql
SELECT NUM_ORDEN, COD_PROCESO, COD_PROCESO_PADRE, COD_ESTADO, FEC_INICIO, FEC_FIN, CNT_DURACION_MS, CNT_FILAS
FROM CONTROL.VIW_SECUENCIA_EJECUCION
WHERE CLV_EJECUCION = (SELECT MAX(CLV_EJECUCION) FROM CONTROL.CTL_EJECUCION)
ORDER BY NUM_ORDEN;
```

### `CONTROL.VIW_RESUMEN_EJECUCION`

Una fila por corrida (sin la fila 0): `CLV_EJECUCION`, `COD_EJECUCION`, `COD_PIPELINE`,
`FEC_INICIO`, `FEC_FIN`, `CNT_DURACION_SEG`, `COD_ESTADO`, `CNT_LEIDAS`, `CNT_INSERTADAS`,
`CNT_RECHAZADAS`, `CNT_CONCILIADAS`, y el último evento de la bitácora:
`COD_ULTIMA_CAPA`, `COD_ULTIMO_PROCESO`, `CNT_ULTIMAS_FILAS`, `DES_ULTIMO_MENSAJE`.
