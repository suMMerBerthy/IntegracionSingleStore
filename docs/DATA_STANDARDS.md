# Estándar DW FISI-UNMSM

## 3. Convención de nomenclatura: Estándar de Modelamiento DW FISI-UNMSM

Todo identificador sigue el **Estándar de Modelamiento DW FISI-UNMSM** (basado en Kimball y Ross, 2013): nombres de negocio en español, en singular, en snake_case, sin tildes ni `ñ`. En archivos SQL, las palabras clave y los identificadores van en MAYÚSCULAS (convención del proyecto). En YAML y en los nombres de archivo de dbt, en minúsculas. Documenta el estándar, sus excepciones y la tabla de equivalencias en `docs/adr/009-estandar-fisi.md` (reemplaza al `005-nomenclatura.md`).

**Objetos: `ppp_nombre`.** Prefijo de exactamente tres letras; los hechos son la única excepción y usan `fact_`. Tablas de 25 caracteres como máximo. Los esquemas conservan el nombre de la capa medallion (`BRONZE`, `SILVER`, `GOLD`, `CONTROL`).

| Prefijo | Objeto | En el proyecto |
|---|---|---|
| `stg_` | Staging (stage, tabla cruda, vistas y tablas de preparación) | `BRONZE.STG_ARCHIVO_MATRICULA`, `BRONZE.STG_MATRICULA_CRUDA`, `SILVER.STG_MATRICULA`, `SILVER.STG_MATRICULA_DEPURADA` |
| `tmp_` | Intermedio de cálculo | `SILVER.TMP_MATRICULA_VALIDADA` |
| `err_` | Rechazos con motivo, lote y ejecución | `SILVER.ERR_MATRICULA` |
| `lkp_` | Catálogo | `SILVER.LKP_CARRERA` (seed) |
| `dim_` | Dimensión | `GOLD.DIM_CARRERA`, `GOLD.DIM_ESTUDIANTE`, `GOLD.DIM_TIEMPO` |
| `fact_` | Hecho | `GOLD.FACT_MATRICULA` |
| `agg_` | Agregado | `GOLD.AGG_RESUMEN_CARRERA`, `GOLD.AGG_RESUMEN_SEMESTRE`, `GOLD.AGG_MATRICULA_DIARIA` |
| `ctl_` | Control | `CONTROL.CTL_EJECUCION`, `CTL_PROCESO`, `CTL_EJECUCION_PROCESO`, `CTL_CALIDAD`, `CTL_RECHAZO` |
| `aud_` | Auditoría | `CONTROL.AUD_BITACORA` |
| `viw_` | Vista | `CONTROL.VIW_RESUMEN_EJECUCION`, `CONTROL.VIW_SECUENCIA_EJECUCION` |
| `seq_` | Secuencia | AUTO_INCREMENT (sin secuencias) |

**Columnas: prefijo de tipo, 18 caracteres como máximo.**

| Prefijo | Tipo SingleStore Helios | Uso | Ejemplo |
|---|---|---|---|
| `clv_` | `BIGINT` | Clave técnica sustituta | `clv_carrera`, `clv_ejecucion` |
| `cod_` | `VARCHAR` | Código natural | `cod_matricula`, `cod_dni` |
| `nom_` / `des_` | `VARCHAR` | Nombre / descripción | `nom_carrera`, `des_contenido` |
| `ann_`, `mes_`, `sem_`, `num_` | `NUMBER(p,0)` | Año, mes, semana, ordinal | `ann_calendario`, `num_semestre` |
| `fec_` | `DATE` / `DATETIME(6)` | Fecha o auditoría | `fec_matricula`, `fec_carga` |
| `mto_` | `DECIMAL(18,2)` | Monto | `mto_pago` |
| `cnt_` | `BIGINT` | Conteo | `cnt_creditos`, `cnt_duracion_ms` |
| `por_` | `DECIMAL(9,6)` | Proporción de 0 a 1 | `por_retiro` |
| `ind_` | `CHAR(1)` | Indicador 0/1 | `ind_fin_semana`, `ind_activo` |

**Auditoría.** Toda tabla de GOLD termina con `cod_usu_modif`, `fec_modif`, `fec_carga`, `cod_pipeline` y `clv_ejecucion` (macro `columnas_auditoria`). `clv_ejecucion` referencia `CONTROL.CTL_EJECUCION`; la clave 0 (`INICIAL`) identifica lo que se construye fuera de Dagster (CD).

**Restricciones** (30 caracteres como máximo; el nombre base omite el prefijo de la tabla):

| Patrón | Ejemplo |
|---|---|
| `pky_<tabla>` | `pky_matricula`, `pky_ejecucion_proceso` |
| `uky_<tabla>_<atributo>` | `uky_carrera_nom_carrera`, `uky_ejecucion_cod_ejecucion` |
| `fky_[nn_]<tabla>_<referencia>` | `fky_01_matricula_estudiante`, `fky_bitacora_ejecucion` |

Abreviatura registrada: `ejec` = ejecución, solo en restricciones de más de 30 caracteres (`fky_01_ejec_proceso_ejecucion`).

Otros nombres: rol `ROL_TRANSFORMACION`, warehouse `WH_PRUEBAS`; job, schedule y sensor en snake_case descriptivo (`pipeline_matricula`, `programacion_semanal`, `sensor_archivo_nuevo`).

El encabezado del CSV conserva los nombres del sistema fuente (contrato externo). La estandarización empieza en `stg_matricula`.


Las FK son lógicas; PK/UK requieren shard key compatible. VARCHAR debe tener longitud explícita; TEXT para crudo. UTC en sesiones. Documentar excepciones existentes y nuevas en ADR 009. No cambiar nombres del contrato fuente.
