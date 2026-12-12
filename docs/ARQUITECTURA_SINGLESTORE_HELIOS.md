# Arquitectura SingleStore Helios — especificación de implementación

Estado: propuesta, no desplegada. Repositorio `matricula-singlestore`. Código y documentación en español; SQL en mayúsculas. Se conserva el contrato funcional del proyecto fuente. Las referencias a BRONZE/SILVER/GOLD/CONTROL son lógicas: resolver a `MATRICULA_{DEV|PROD}_{CAPA}` mediante configuración. Usar identificadores físicos con capitalización consistente y comprobar sensibilidad a mayúsculas. No usar credenciales reales en documentación.

## Plataforma y decisiones físicas
- Workspace Helios por entorno preferentemente; cuatro bases por entorno, sujetas a permisos y límites de cuenta. No almacenamiento externo. TLS con validación de certificado y hostname.
- Python 3.11, uv, PyMySQL, Dagster, Streamlit, pytest, ruff. dbt es objetivo condicionado a prueba del adaptador comunitario compatible con SingleStore/MySQL; fijar versiones tras probar parse, seed, build, tests, contratos y materialización incremental. Alternativa: SQL versionado ejecutado por Python, con pruebas equivalentes y artefactos JSON. Terraform condicionado a cobertura del proveedor; alternativa API de gestión o portal.
- Columnstore para hechos y datos masivos; rowstore para control pequeño; reference table para catálogos si la topología lo permite. PK/UK deben ser compatibles con shard key; FK lógicas verificadas por tests. No asumir DDL de Snowflake. Usar BIGINT firmado para claves, DECIMAL para montos, DATETIME(6) UTC, TEXT para línea cruda, VARCHAR acotado para códigos. Fecha desconocida: 1000-01-01, previa comprobación del motor; clave -1.
- Sesión `SET time_zone = '+00:00'` y verificación. Hash determinista: SHA-256 de UTF-8 normalizado, primeros 15 hex convertidos a entero positivo; comprobar colisiones y reservar -1. No se exige igualdad de claves físicas con Snowflake.

## 1. Objetivo

Construir un pipeline automático sobre matrícula universitaria sintética (1.000.000 de registros con basura intencional) que:

1. Genera el CSV de forma reproducible.
2. Lo carga a BRONZE en SingleStore Helios sin modificarlo.
3. Limpia, tipa, valida y deduplica en SILVER con dbt.
4. Construye en GOLD un **esquema estrella** (hecho y dimensiones) y agregados para reportes, con dbt.
5. Ejecuta tests de calidad como código y declara PK/FK con contratos dbt.
6. Registra ejecuciones, cada paso del pipeline en orden, la conciliación de conteos, la calidad y los rechazos en el esquema CONTROL.
7. Se ejecuta de forma programada con Dagster.
8. Se monitorea con un dashboard de Streamlit.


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
| `seq_` | Secuencia | No se crean; usar AUTO_INCREMENT |

**Columnas: prefijo de tipo, 18 caracteres como máximo.**

| Prefijo | Tipo objetivo | Uso | Ejemplo |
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


### 6.1 Generador (`generador/generar_matricula.py`)

- CLI con `argparse`: `--filas` (default 1000000), `--semilla` (default 42), `--salida` (default `data/landing/matricula.csv`). Expón también la función `generar(filas, semilla, salida) -> dict`.
- `--filas` es el número de **registros base**. Los duplicados y las líneas vacías se agregan como líneas extra.
- Escribe en streaming, sin cargar todo en memoria, con UTF-8 y saltos de línea `\n` (también en Windows).
- Reproducible: la misma semilla produce el mismo archivo byte a byte (`random.Random(semilla)`).
- El catálogo de facultades y carreras se lee del seed `transformaciones/seeds/lkp_carrera.csv` (columnas `nom_facultad`, `nom_carrera`), que es la única fuente de verdad. Usa nombres en MAYÚSCULAS sin tildes.
- Separador `;`, con encabezado y estas 16 columnas en este orden (nombres del sistema fuente):
  `ID_MATRICULA; COD_ESTUDIANTE; DNI; NOMBRES; APELLIDOS; SEXO; FECHA_NACIMIENTO; FACULTAD; CARRERA; SEMESTRE; CICLO; CREDITOS; PROMEDIO; ESTADO; FECHA_MATRICULA; MONTO_PAGO`
- Registros limpios:
  - `ID_MATRICULA` = `MAT` + 8 dígitos.
  - DNI de 8 dígitos.
  - Fechas `DD/MM/YYYY`. Nacimiento entre 1975 y 2008; matrícula entre el 05/01/2026 y el 31/03/2026.
  - Semestre de 1 a 10, créditos de 12 a 26, promedio entre 8 y 20 con punto decimal, monto entre 200 y 2500.
  - Ciclo `2026-I`.
  - Estado MATRICULADO, RETIRADO o EGRESADO (85/10/5 %).
- **Una** mutación de basura en aprox. 7 % de los registros, elegida al azar entre 11 tipos. Las marcadas como *válida* son recuperables en SILVER y no se rechazan:
  - Nombre y apellidos: mayúsculas, minúsculas, espacios extra, formato título (*válidas*).
  - Carrera: lo mismo (*válidas*).
  - Estado: `matriculado` y `RETIRADO ` (*válidas*); `M`, `Activo`, `??` y vacío (rechazo).
  - Sexo: `m` y `f` (*válidas*); `X` y vacío (rechazo).
  - DNI: vacío, corto o con letras (rechazo).
  - Fecha de nacimiento: formato ISO (*válida*); `31/02/2003`, vacía, `03-07-2002` (rechazo).
  - Fecha de matrícula: ISO (*válida*); `32/03/2026`, vacía (rechazo).
  - Promedio: `15,5` (*válida*); `25.0`, `-3`, vacío, `n/a` (rechazo).
  - Créditos: `-4`, `999`, `veinte`, vacío (rechazo).
  - Semestre: `0`, `15`, `III`, vacío (rechazo).
  - Monto: `S/ 1250`, `-80.00`, vacío, `1,250.50` (rechazo).
- Líneas problemáticas:
  - 1 % duplicados exactos (línea extra, inmediatamente después del original).
  - 0,5 % truncadas a 15 campos (reemplazan al registro).
  - 0,1 % líneas vacías (línea extra).
- Al terminar escribe `data/landing/_resumen.json` con: `archivo`, `semilla`, `filas_registros`, `lineas_totales` (sin encabezado), `lineas_no_vacias`, `duplicados_esperados`, `estructuras_invalidas`, `lineas_vacias`, `registros_mutados`, `mutaciones` (conteo por tipo), `lineas_invalidas_esperadas`, `tasa_rechazo_esperada` y `segundos_generacion`. La ingesta y el monitoreo lo usan para comparar. Resultado histórico del origen, no benchmark Helios: ~5,3 % de rechazo y ~12 s para 1.000.000 de registros.


## Ingesta y transformaciones
Python lee en streaming cada línea física UTF-8, excluye encabezado, conserva vacías y elimina únicamente terminador de línea. Identidad de archivo: UUID de corrida + nombre + SHA256 registrado en manifiesto local; ordinal desde 1 después del encabezado. Insertar lotes parametrizados de 1000 filas con transacciones; reintento verifica contenido existente por PK (NOM_ARCHIVO, NUM_FILA), nunca sobrescribe. Registrar conteos reales, no rowcount de upsert. LOAD DATA LOCAL INFILE queda como optimización opcional tras probar preservación exacta. No TRUNCATE PROD.

SILVER: separar 16 campos con SUBSTRING_INDEX anidado y contar delimitadores con CHAR_LENGTH y REPLACE. Validar fechas estrictamente con datetime.strptime y roundtrip, números con regex y Decimal antes de cast; publicar resultados tipados por ejecución en TMP, conservando texto original. SQL alternativo requiere pruebas de fechas imposibles y desbordes. Normalizar texto y calcular edad cumplida a fecha de matrícula. Deduplicar con ROW_NUMBER en subconsulta y filtro RN=1; orden FEC_CARGA DESC, NOM_ARCHIVO, NUM_FILA. Procesar por CLV_EJECUCION, no watermark de timestamp. Upsert solo si candidato gana orden global; reintentos no duplican. ERR conserva rechazos por identidad de línea. GOLD reconstruir desde SILVER acumulado, publicar solo tras validación, bloquear corridas concurrentes. No asumir atomicidad entre bases; dashboard muestra última ejecución publicada y durante reconstrucción indica mantenimiento.

**gold/** (tablas, esquema estrella; ver `docs/adr/006-modelo-estrella.md`). Todas terminan con las columnas de auditoría de `columnas_auditoria`:

| Modelo | Grano / PK | Columnas |
|---|---|---|
| `dim_carrera` | `clv_carrera` = hash SHA-256 definido arriba, `pky_carrera`; `uky_carrera_nom_carrera` | `nom_carrera`, `nom_facultad` (desnormalizada: estrella, no copo de nieve) |
| `dim_estudiante` | `clv_estudiante` = hash SHA-256 definido arriba, `pky_estudiante`; `uky_estudiante_cod_estudiante` | `cod_estudiante`, `cod_dni`, `nom_nombres`, `nom_apellidos`, `cod_sexo`, `fec_nacimiento`; SCD tipo 1 con la matrícula válida más reciente |
| `dim_tiempo` | `clv_tiempo` (`AAAAMMDD`), `pky_tiempo` | `fec_calendario`, `ann_calendario`, `mes_calendario`, `sem_calendario` (semana ISO), `num_trimestre`, `nom_mes`, `num_dia`, `num_dia_semana` (ISO), `nom_dia`, `ind_fin_semana` ('0'/'1'); calendario generado por Python o macro validada de 2000 a 2035 |
| `fact_matricula` | `cod_matricula` (dimensión degenerada), `pky_matricula` | FK `clv_estudiante` (`fky_01_matricula_estudiante`), `clv_carrera` (`fky_02_matricula_carrera`), `clv_tiempo` (`fky_03_matricula_tiempo`); `cod_ciclo`, `num_semestre`, `cod_estado`, `cnt_creditos`, `num_promedio`, `mto_pago`, `num_edad` |
| `agg_resumen_carrera` | `clv_carrera`, `pky_resumen_carrera`; `fky_resumen_carrera_carrera` | `nom_facultad`, `nom_carrera`, `cnt_matriculas`, `cnt_activos`, `cnt_retirados`, `por_retiro` (0-1), `num_promedio`, `mto_ingresos` |
| `agg_resumen_semestre` | `(cod_ciclo, num_semestre)`, `pky_resumen_semestre` | mismas métricas |
| `agg_matricula_diaria` | `clv_tiempo`, `pky_matricula_diaria`; `fky_matricula_diaria_tiempo` | `fec_matricula`, `cnt_matriculas`, `mto_ingresos` |

- Claves sustitutas `BIGINT`: SHA-256 determinista en `dim_carrera` y `dim_estudiante` (una secuencia cambiaría las claves en cada reconstrucción completa; excepción documentada en el ADR 009).
- Miembro desconocido `-1` en cada dimensión (`DESCONOCIDO`; en `dim_tiempo`, fecha `1000-01-01`). El hecho resuelve sus claves con `LEFT JOIN` y asigna `-1` cuando no encuentra la fila.
- `cnt_creditos` y `mto_pago` son aditivas; `num_promedio` y `num_edad` no lo son (se promedian).
- Los agregados se calculan sobre `fact_matricula` unido a sus dimensiones.
- Hay un solo hecho, así que no es galaxia. Si se agregan pagos o notas, pasa a ser constelación.


**Tests de calidad** (sintaxis `arguments:` de dbt ≥ 1.10):
- `stg_matricula_depurada`:
  - `cod_matricula`: `unique` y `not_null`.
  - `cod_sexo`: `accepted_values` M y F.
  - `cod_estado`: `accepted_values` MATRICULADO, RETIRADO y EGRESADO.
  - `num_promedio`: `dbt_utils.accepted_range` 0 a 20; `cnt_creditos` 0 a 30; `num_semestre` 1 a 12; `mto_pago` `min_value: 0`.
  - `nom_carrera`: `relationships` contra `ref('lkp_carrera')`, campo `nom_carrera`.
- `tmp_matricula_validada.cod_motivo_rechazo`: `accepted_values` con los 12 motivos.
- `err_matricula.cod_motivo_rechazo`: `not_null`.
- GOLD:
  - `unique` y `not_null` en cada PK; `unique` en las claves naturales de las dimensiones.
  - `relationships` en cada FK de `fact_matricula`.
  - `accepted_values` '0' y '1' en `dim_tiempo.ind_fin_semana`.
  - `not_null` en `clv_ejecucion`.
  - `dbt_utils.unique_combination_of_columns` en `agg_resumen_semestre`.
- `tests/assert_tasa_rechazo_menor_10.sql`: test singular que falla si más del 10 % de las filas de `tmp_matricula_validada` tienen motivo de rechazo.


## 7. Reglas de calidad de datos

`COD_MOTIVO_RECHAZO` reporta solo la **primera** regla incumplida, evaluadas en este orden:

| # | Motivo | Regla |
|---|---|---|
| 1 | ESTRUCTURA_INVALIDA | Número de campos (`CNT_CAMPOS`) distinto de 16 (incluye líneas vacías y NULL) |
| 2 | ID_NULO | `COD_MATRICULA` vacío |
| 3 | DNI_INVALIDO | No son exactamente 8 dígitos |
| 4 | FECHA_NAC_INVALIDA | Fecha de nacimiento no interpretable en DD/MM/YYYY ni YYYY-MM-DD |
| 5 | FECHA_MAT_INVALIDA | Fecha de matrícula no interpretable en DD/MM/YYYY ni YYYY-MM-DD |
| 6 | SEXO_INVALIDO | Distinto de M o F después de normalizar |
| 7 | ESTADO_INVALIDO | No es MATRICULADO, RETIRADO o EGRESADO tras `TRIM` y `UPPER` |
| 8 | SEMESTRE_INVALIDO | Fuera de 1 a 12 o no entero |
| 9 | CREDITOS_INVALIDOS | Fuera de 0 a 30 o no entero |
| 10 | PROMEDIO_INVALIDO | Fuera de 0 a 20 o no numérico (acepta coma decimal) |
| 11 | MONTO_INVALIDO | Negativo, vacío o no numérico (no acepta separador de miles) |
| 12 | EDAD_INVALIDA | Menor de 15 o mayor de 70 años al matricularse |

Duplicados por `COD_MATRICULA`: se conserva la carga más reciente (`FEC_CARGA DESC, NOM_ARCHIVO, NUM_FILA`).

Normalización: `NOM_NOMBRES` y `NOM_APELLIDOS` en formato título sin espacios dobles; `NOM_CARRERA` y `NOM_FACULTAD` en mayúsculas sin espacios dobles; `COD_ESTADO` en su forma canónica.


## CONTROL y operación
Conservar catálogo de 17 pasos (16 Dagster y CLI manual), renombrar copy_into a carga_lote. AUTO_INCREMENT para claves de auditoría; reservar fila INICIAL con clave 0 mediante modo SQL comprobado o asignación explícita alternativa documentada. CTL_EJECUCION debe tener COD_EJECUCION único; usar tabla rowstore con shard key compatible o reference table si admite el diseño. Registrar inicio, fin, duración, conteos, errores sanitizados; FALLIDO no se sobrescribe. Conciliar por corrida: leídas = rechazadas + válidas ganadoras + duplicadas descartadas; ganadoras = insertadas + actualizadas + sin cambio. Vacías se cuentan como ESTRUCTURA_INVALIDA, no dos veces. Dagster lunes 07:00 America/Lima, assets bronze_matricula → dbt_build (o SQL equivalente) → calidad_matricula. Streamlit solo lectura.

## Aceptación
Fase 1: generador reproducible, DDL e ingesta de 10 mil. Fase 2: transformaciones, tests, CI/CD. Fase 3: Dagster, Streamlit e infraestructura. Fase 4: ingesta externa solo futura. Ejecutar prueba de 1 millón, tasa esperada 3–8%, umbral máximo 10%, cero duplicados y FK huérfanas, conciliación exacta, reintento sin duplicar. Registrar tiempos reales. Ninguna prueba remota ejecutada.
