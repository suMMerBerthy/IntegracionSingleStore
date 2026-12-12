> Diseño objetivo. Cada capa representa una base por entorno. dbt sujeto a validación; SQL/Python es alternativa.

# Arquitectura

Pipeline medallion sobre SingleStore Helios para matrícula universitaria sintética.
Ingesta local con lotes parametrizados (sin S3), transformaciones con dbt, orquestación con
Dagster y monitoreo con Streamlit. Los nombres siguen el
[Estándar de Modelamiento DW FISI-UNMSM](adr/009-estandar-fisi.md).

## Flujo completo

```mermaid
flowchart LR
    subgraph LOCAL["Equipo local / runner"]
        GEN["generador/generar_matricula.py<br/>CSV 1.000.000 filas + _resumen.json"]
        CSV[("data/landing/matricula.csv")]
        GEN --> CSV
    end

    subgraph SF["SingleStore Helios · MATRICULA_DEV / MATRICULA_PROD"]
        STAGE[["BRONZE.Manifiesto local<br/>SHA256"]]
        RAW[("BRONZE.STG_MATRICULA_CRUDA<br/>append-only")]
        STG["SILVER.STG_MATRICULA<br/>vista: 16 campos"]
        TMP[("SILVER.TMP_MATRICULA_VALIDADA<br/>tipado + motivo")]
        MAT[("SILVER.STG_MATRICULA_DEPURADA<br/>incremental, sin duplicados")]
        ERR[("SILVER.ERR_MATRICULA<br/>rechazos")]
        LKP[("SILVER.LKP_CARRERA<br/>seed")]
        subgraph GOLD["GOLD · estrella"]
            DE[("DIM_ESTUDIANTE")]
            DC[("DIM_CARRERA")]
            DT[("DIM_TIEMPO")]
            FCT[("FACT_MATRICULA")]
            AGG[("AGG_RESUMEN_CARRERA<br/>AGG_RESUMEN_SEMESTRE<br/>AGG_MATRICULA_DIARIA")]
        end
        CTL[("CONTROL<br/>CTL_EJECUCION · CTL_PROCESO<br/>CTL_EJECUCION_PROCESO · AUD_BITACORA<br/>CTL_CALIDAD · CTL_RECHAZO")]
    end

    CSV -- "lectura" --> STAGE -- "INSERT por lotes" --> RAW --> STG --> TMP
    TMP --> MAT
    TMP --> ERR
    LKP --> DC
    MAT --> DE
    MAT --> FCT
    DE --> FCT
    DC --> FCT
    DT --> FCT
    FCT --> AGG

    DAG{{"Dagster<br/>lunes 07:00 America/Lima"}} -.-> GEN
    DAG -.-> RAW
    DAG -. "dbt build --vars cod_ejecucion" .-> MAT
    DAG -. "run_results.json" .-> CTL
    CTL --> ST["Streamlit<br/>monitoreo/app_streamlit.py"]
```

## Capas

| Capa | Objetos | Responsabilidad |
|---|---|---|
| BRONZE | `STG_ARCHIVO_MATRICULA` (stage), `STG_MATRICULA_CRUDA` | Copia fiel del archivo, una línea por fila, con columnas de auditoría (`NOM_ARCHIVO`, `NUM_FILA`, `CLV_EJECUCION`, `FEC_CARGA`, `COD_USU_MODIF`, `COD_PIPELINE`). Append-only. |
| SILVER | `STG_MATRICULA`, `TMP_MATRICULA_VALIDADA`, `STG_MATRICULA_DEPURADA`, `ERR_MATRICULA`, `LKP_CARRERA` | Parseo, tipado, normalización, reglas de calidad, deduplicación y rechazos. |
| GOLD | `DIM_*`, `FACT_MATRICULA`, `AGG_*` | Esquema estrella para análisis y agregados para reportes. Cada tabla termina con `COD_USU_MODIF`, `FEC_MODIF`, `FEC_CARGA`, `COD_PIPELINE` y `CLV_EJECUCION`. |
| CONTROL | `CTL_EJECUCION`, `CTL_PROCESO`, `CTL_EJECUCION_PROCESO`, `AUD_BITACORA`, `CTL_CALIDAD`, `CTL_RECHAZO`, `VIW_RESUMEN_EJECUCION`, `VIW_SECUENCIA_EJECUCION`, `AUTO_INCREMENT` | Trazabilidad de corridas y de cada paso, conciliación de conteos, calidad y rechazos. |

## Modelo GOLD: estrella

Un hecho (`FACT_MATRICULA`, grano = una matrícula, `COD_MATRICULA` como dimensión
degenerada) con tres dimensiones desnormalizadas. No es copo de nieve (la facultad vive
dentro de `DIM_CARRERA`) ni galaxia (hay un solo proceso de negocio). Ver
[ADR 006](adr/006-modelo-estrella.md).

- Claves sustitutas `CLV_` de tipo `BIGINT`: SHA-256 determinista en `DIM_CARRERA` y
  `DIM_ESTUDIANTE`, y `AAAAMMDD` en `DIM_TIEMPO`.
- Cada dimensión tiene el miembro desconocido `-1`. El hecho resuelve sus claves por
  búsqueda y asigna `-1` cuando no encuentra la fila.
- `CNT_CREDITOS` y `MTO_PAGO` son aditivas; `NUM_PROMEDIO` y `NUM_EDAD` no lo son (se
  promedian).

```mermaid
erDiagram
    DIM_ESTUDIANTE ||--o{ FACT_MATRICULA : "FKY_01_MATRICULA_ESTUDIANTE"
    DIM_CARRERA    ||--o{ FACT_MATRICULA : "FKY_02_MATRICULA_CARRERA"
    DIM_TIEMPO     ||--o{ FACT_MATRICULA : "FKY_03_MATRICULA_TIEMPO"
    DIM_CARRERA    ||--o| AGG_RESUMEN_CARRERA : "FKY_RESUMEN_CARRERA_CARRERA"
    DIM_TIEMPO     ||--o| AGG_MATRICULA_DIARIA : "FKY_MATRICULA_DIARIA_TIEMPO"

    FACT_MATRICULA {
        varchar COD_MATRICULA PK "PKY_MATRICULA"
        number CLV_ESTUDIANTE FK
        number CLV_CARRERA FK
        number CLV_TIEMPO FK
        varchar COD_CICLO
        number NUM_SEMESTRE
        varchar COD_ESTADO
        number CNT_CREDITOS
        number NUM_PROMEDIO
        number MTO_PAGO
        number NUM_EDAD
        number CLV_EJECUCION
    }
    DIM_ESTUDIANTE {
        number CLV_ESTUDIANTE PK "PKY_ESTUDIANTE"
        varchar COD_ESTUDIANTE UK "UKY_ESTUDIANTE_COD_ESTUDIANTE"
        varchar COD_DNI
        varchar NOM_NOMBRES
        varchar NOM_APELLIDOS
        varchar COD_SEXO
        date FEC_NACIMIENTO
    }
    DIM_CARRERA {
        number CLV_CARRERA PK "PKY_CARRERA"
        varchar NOM_CARRERA UK "UKY_CARRERA_NOM_CARRERA"
        varchar NOM_FACULTAD
    }
    DIM_TIEMPO {
        number CLV_TIEMPO PK "PKY_TIEMPO, AAAAMMDD"
        date FEC_CALENDARIO
        number ANN_CALENDARIO
        number MES_CALENDARIO
        number SEM_CALENDARIO
        number NUM_TRIMESTRE
        varchar NOM_MES
        number NUM_DIA
        number NUM_DIA_SEMANA
        varchar NOM_DIA
        varchar IND_FIN_SEMANA
    }
    AGG_RESUMEN_CARRERA {
        number CLV_CARRERA PK "PKY_RESUMEN_CARRERA"
        number CNT_MATRICULAS
        number POR_RETIRO
        number MTO_INGRESOS
    }
    AGG_MATRICULA_DIARIA {
        number CLV_TIEMPO PK "PKY_MATRICULA_DIARIA"
        date FEC_MATRICULA
        number CNT_MATRICULAS
        number MTO_INGRESOS
    }
```

`AGG_RESUMEN_SEMESTRE` tiene la PK compuesta `PKY_RESUMEN_SEMESTRE (COD_CICLO, NUM_SEMESTRE)`
y no referencia dimensiones. Las columnas de auditoría se omiten en el diagrama; el detalle
completo está en el [diccionario de datos](diccionario_datos.md).

## Modelo CONTROL

`CTL_EJECUCION` es la tabla maestra: una fila por corrida, con `CLV_EJECUCION` (de
`AUTO_INCREMENT`) y `COD_EJECUCION` (run id de Dagster o UUID de la CLI). La fila
`CLV_EJECUCION = 0` (`INICIAL`) identifica lo que se construye fuera de Dagster, por ejemplo
en el CD. `CTL_PROCESO` es el catálogo de los 17 pasos del pipeline (assets de Dagster, cada
modelo y seed de dbt, y `carga_cli`) con su orden, su paso padre y su predecesor.

```mermaid
erDiagram
    CTL_EJECUCION ||--o{ AUD_BITACORA : "FKY_BITACORA_EJECUCION"
    CTL_EJECUCION ||--o{ CTL_CALIDAD : "FKY_CALIDAD_EJECUCION"
    CTL_EJECUCION ||--o{ CTL_RECHAZO : "FKY_RECHAZO_EJECUCION"
    CTL_EJECUCION ||--o{ CTL_EJECUCION_PROCESO : "FKY_01_EJEC_PROCESO_EJECUCION"
    CTL_PROCESO   ||--o{ CTL_EJECUCION_PROCESO : "FKY_02_EJEC_PROCESO_PROCESO"
    CTL_PROCESO   |o--o{ CTL_PROCESO : "FKY_01 padre / FKY_02 previo"
    CTL_EJECUCION ||--o{ STG_MATRICULA_CRUDA : "FKY_MATRICULA_CRUDA_EJECUCION"

    CTL_EJECUCION {
        number CLV_EJECUCION PK "PKY_EJECUCION"
        varchar COD_EJECUCION UK "UKY_EJECUCION_COD_EJECUCION"
        varchar COD_PIPELINE
        varchar COD_ESTADO
        timestamp_ntz FEC_INICIO
        timestamp_ntz FEC_FIN
        number CNT_LEIDAS
        number CNT_INSERTADAS
        number CNT_ACTUALIZADAS
        number CNT_RECHAZADAS
        number CNT_CONCILIADAS
    }
    CTL_PROCESO {
        number CLV_PROCESO PK "PKY_PROCESO"
        varchar COD_PROCESO UK "UKY_PROCESO_COD_PROCESO"
        varchar DES_PROCESO
        varchar COD_CAPA
        varchar COD_HERRAMIENTA
        number NUM_ORDEN
        number CLV_PROCESO_PADRE FK
        number CLV_PROCESO_PREVIO FK
        char IND_ACTIVO
    }
    CTL_EJECUCION_PROCESO {
        number CLV_EJECUCION PK,FK "PKY_EJECUCION_PROCESO"
        number CLV_PROCESO PK,FK
        varchar COD_ESTADO
        timestamp_ntz FEC_INICIO
        timestamp_ntz FEC_FIN
        number CNT_DURACION_MS
        number CNT_FILAS
        varchar DES_MENSAJE
    }
    AUD_BITACORA {
        number CLV_BITACORA PK "PKY_BITACORA"
        number CLV_EJECUCION FK
        varchar COD_CAPA
        varchar COD_PROCESO
        varchar COD_ESTADO
        number CNT_FILAS
        number CNT_DURACION_MS
        timestamp_ntz FEC_REGISTRO
        varchar DES_MENSAJE
    }
    CTL_CALIDAD {
        number CLV_CALIDAD PK "PKY_CALIDAD"
        number CLV_EJECUCION FK
        varchar NOM_MODELO
        varchar NOM_REGLA
        varchar COD_RESULTADO
        number CNT_FILAS_FALLIDAS
    }
    CTL_RECHAZO {
        number CLV_RECHAZO PK "PKY_RECHAZO"
        number CLV_EJECUCION FK
        varchar COD_MOTIVO_RECHAZO
        number CNT_FILAS
    }
    STG_MATRICULA_CRUDA {
        varchar NOM_ARCHIVO PK "PKY_MATRICULA_CRUDA"
        number NUM_FILA PK
        number CLV_EJECUCION FK
    }
```

Vistas:
- `VIW_RESUMEN_EJECUCION`: una fila por corrida (excluye la clave 0) con estado, duración
  (`CNT_DURACION_SEG`), conteos de conciliación y el último evento de `AUD_BITACORA`.
- `VIW_SECUENCIA_EJECUCION`: los pasos de cada corrida en el orden de `CTL_PROCESO`, con su
  padre, su predecesor, estado, `FEC_INICIO`, `FEC_FIN`, `CNT_DURACION_MS` y `CNT_FILAS`.

Conciliación: `CNT_LEIDAS` (filas en BRONZE) = `CNT_INSERTADAS` (filas válidas en SILVER)
+ `CNT_RECHAZADAS` (filas en `ERR_MATRICULA`) + duplicados y líneas vacías.
`CNT_CONCILIADAS` = `CNT_INSERTADAS` + `CNT_RECHAZADAS`.

PK/UK físicas compatibles con shard key; FK lógicas verificadas por tests.

## Orquestación

`bronze_matricula` → modelos dbt (`@dbt_assets`) → `calidad_matricula`.

- **Schedule** `programacion_semanal`: `0 7 * * 1`, zona `America/Lima`, activo.
- **Sensor** `sensor_archivo_nuevo`: detecta un CSV nuevo en `data/landing/`. Viene apagado.
- El `COD_EJECUCION` es el `run_id` de Dagster (UUID) y se comparte entre los tres assets;
  `CLV_EJECUCION` es su clave sustituta en SingleStore Helios.
- Cada asset registra `INICIADO` y luego `EXITOSO` o `FALLIDO` en `CONTROL.AUD_BITACORA`,
  actualiza su paso en `CONTROL.CTL_EJECUCION_PROCESO` y el estado consolidado en
  `CONTROL.CTL_EJECUCION` (un `FALLIDO` no se sobrescribe).
- El asset dbt ejecuta `dbt build --vars '{"cod_ejecucion": "<run_id>"}'`, así las tablas de
  GOLD quedan con el `CLV_EJECUCION` de la corrida. Después registra cada modelo y seed como
  paso en `CTL_EJECUCION_PROCESO`, con los tiempos de `run_results.json`.
- `calidad_matricula` escribe los tests en `CTL_CALIDAD`, resume los rechazos de la última
  carga en `CTL_RECHAZO` y concilia los conteos en `CTL_EJECUCION`.
- Las sesiones de SingleStore Helios abiertas desde Python usan la zona horaria UTC.

## Despliegue

`cd.yml` (push a `main`) aplica `sql/ddl_control.sql` con
`python -m ingesta.cargar_bronze --ddl` y luego `dbt build --target prod` sobre
`MATRICULA_PROD`. Sin `--vars`, la macro `columnas_auditoria` usa la clave 0 (`INICIAL`).

## Reprocesamiento

BRONZE nunca se trunca. Para reprocesar una carga se filtra por `CLV_EJECUCION`. Para
reconstruir SILVER desde cero: `dbt build --full-refresh --select stg_matricula_depurada+`.
