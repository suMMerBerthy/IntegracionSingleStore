-- =====================================================================================
-- V001 · Capa CONTROL (docs/diccionario_datos.md, sección CONTROL)
-- Compatible con el plan gratuito (shared tier) de Helios, que solo admite tablas columnstore
-- distribuidas y exige que toda clave única contenga la shard key (ver ADR 001, decisión 10):
-- PK = shard key; las UK secundarias (UKY_*) se garantizan desde la aplicación y las pruebas.
-- Los nombres PKY_* son documentales: en SingleStore la PK siempre se llama PRIMARY.
-- FK lógicas (no DDL), verificadas por pruebas. Vistas VIW_* se crean en Fase 3.
-- =====================================================================================

-- PKY_EJECUCION (CLV_EJECUCION) · UKY_EJECUCION_COD_EJECUCION (COD_EJECUCION, por aplicación)
-- CLV_EJECUCION se asigna como MAX + 1 con reintento ante choque de PK (no AUTO_INCREMENT:
-- en tablas distribuidas no permite reservar la clave 0 ni da valores consecutivos).
CREATE TABLE IF NOT EXISTS `{{CONTROL}}`.CTL_EJECUCION (
    CLV_EJECUCION     BIGINT       NOT NULL,
    COD_EJECUCION     VARCHAR(64)  NOT NULL,
    COD_PIPELINE      VARCHAR(30)  NOT NULL,
    COD_ESTADO        VARCHAR(20)  NOT NULL,
    FEC_INICIO        DATETIME(6)  NOT NULL,
    FEC_FIN           DATETIME(6)  NULL,
    CNT_LEIDAS        BIGINT       NULL,
    CNT_INSERTADAS    BIGINT       NULL,
    CNT_ACTUALIZADAS  BIGINT       NULL,
    CNT_RECHAZADAS    BIGINT       NULL,
    CNT_CONCILIADAS   BIGINT       NULL,
    PRIMARY KEY (CLV_EJECUCION),
    SHARD KEY (CLV_EJECUCION),
    KEY (COD_EJECUCION)
);

-- Fila INICIAL con clave 0 (lo construido fuera de Dagster, p. ej. el CD).

INSERT INTO `{{CONTROL}}`.CTL_EJECUCION
    (CLV_EJECUCION, COD_EJECUCION, COD_PIPELINE, COD_ESTADO, FEC_INICIO, FEC_FIN)
VALUES
    (0, 'INICIAL', 'matricula_medallion', 'EXITOSO', NOW(6), NOW(6))
ON DUPLICATE KEY UPDATE COD_PIPELINE = VALUES(COD_PIPELINE);

-- PKY_PROCESO (CLV_PROCESO) · UKY_PROCESO_COD_PROCESO (COD_PROCESO, verificada por pruebas)
-- FKY_01_PROCESO_PROCESO (padre) y FKY_02_PROCESO_PROCESO (previo): lógicas.
CREATE TABLE IF NOT EXISTS `{{CONTROL}}`.CTL_PROCESO (
    CLV_PROCESO         BIGINT        NOT NULL,
    COD_PROCESO         VARCHAR(60)   NOT NULL,
    DES_PROCESO         VARCHAR(200)  NOT NULL,
    COD_CAPA            VARCHAR(20)   NOT NULL,
    COD_HERRAMIENTA     VARCHAR(20)   NOT NULL,
    NUM_ORDEN           DECIMAL(3,0)  NOT NULL,
    CLV_PROCESO_PADRE   BIGINT        NULL,
    CLV_PROCESO_PREVIO  BIGINT        NULL,
    IND_ACTIVO          CHAR(1)       NOT NULL,
    FEC_CARGA           DATETIME(6)   NOT NULL,
    PRIMARY KEY (CLV_PROCESO),
    SHARD KEY (CLV_PROCESO)
);

-- Catálogo de 17 pasos (16 del job + carga_cli). copy_into renombrado a carga_lote.
INSERT INTO `{{CONTROL}}`.CTL_PROCESO
    (CLV_PROCESO, COD_PROCESO, DES_PROCESO, COD_CAPA, COD_HERRAMIENTA, NUM_ORDEN,
     CLV_PROCESO_PADRE, CLV_PROCESO_PREVIO, IND_ACTIVO, FEC_CARGA)
VALUES
    (10, 'bronze_matricula',       'Asset Dagster: carga del CSV a BRONZE',              'BRONZE',  'DAGSTER', 1,  NULL, NULL, '1', NOW(6)),
    (11, 'carga_lote',             'Insercion por lotes parametrizados en BRONZE',        'BRONZE',  'PYTHON',  2,  10,   NULL, '1', NOW(6)),
    (20, 'dbt_build',              'Asset Dagster: transformaciones SILVER y GOLD',       'SILVER',  'DAGSTER', 3,  NULL, 10,   '1', NOW(6)),
    (21, 'lkp_carrera',            'Seed del catalogo de carreras',                       'SILVER',  'DBT',     4,  20,   NULL, '1', NOW(6)),
    (22, 'stg_matricula',          'Vista: linea partida en 16 campos',                   'SILVER',  'DBT',     5,  20,   NULL, '1', NOW(6)),
    (23, 'tmp_matricula_validada', 'Tipado y primer motivo de rechazo',                   'SILVER',  'DBT',     6,  20,   22,   '1', NOW(6)),
    (24, 'stg_matricula_depurada', 'Matriculas validas deduplicadas (upsert)',            'SILVER',  'DBT',     7,  20,   23,   '1', NOW(6)),
    (25, 'err_matricula',          'Lineas rechazadas con motivo',                        'SILVER',  'DBT',     8,  20,   23,   '1', NOW(6)),
    (26, 'dim_carrera',            'Dimension carrera SCD 1',                             'GOLD',    'DBT',     9,  20,   21,   '1', NOW(6)),
    (27, 'dim_estudiante',         'Dimension estudiante SCD 1',                          'GOLD',    'DBT',     10, 20,   24,   '1', NOW(6)),
    (28, 'dim_tiempo',             'Dimension tiempo 2000-2035',                          'GOLD',    'DBT',     11, 20,   NULL, '1', NOW(6)),
    (29, 'fact_matricula',         'Hecho transaccional de matricula',                    'GOLD',    'DBT',     12, 20,   27,   '1', NOW(6)),
    (30, 'agg_resumen_carrera',    'Agregado por carrera',                                'GOLD',    'DBT',     13, 20,   29,   '1', NOW(6)),
    (31, 'agg_resumen_semestre',   'Agregado por ciclo y semestre',                       'GOLD',    'DBT',     14, 20,   29,   '1', NOW(6)),
    (32, 'agg_matricula_diaria',   'Agregado diario',                                     'GOLD',    'DBT',     15, 20,   29,   '1', NOW(6)),
    (40, 'calidad_matricula',      'Asset Dagster: calidad, rechazos y conciliacion',     'CONTROL', 'DAGSTER', 16, NULL, 20,   '1', NOW(6)),
    (50, 'carga_cli',              'Carga manual: python -m ingesta.cargar_bronze',       'BRONZE',  'PYTHON',  1,  NULL, NULL, '1', NOW(6))
ON DUPLICATE KEY UPDATE
    COD_PROCESO = VALUES(COD_PROCESO),
    DES_PROCESO = VALUES(DES_PROCESO),
    COD_CAPA = VALUES(COD_CAPA),
    COD_HERRAMIENTA = VALUES(COD_HERRAMIENTA),
    NUM_ORDEN = VALUES(NUM_ORDEN),
    CLV_PROCESO_PADRE = VALUES(CLV_PROCESO_PADRE),
    CLV_PROCESO_PREVIO = VALUES(CLV_PROCESO_PREVIO),
    IND_ACTIVO = VALUES(IND_ACTIVO);

-- PKY_EJECUCION_PROCESO (CLV_EJECUCION, CLV_PROCESO)
-- FKY_01_EJEC_PROCESO_EJECUCION, FKY_02_EJEC_PROCESO_PROCESO: lógicas.
CREATE TABLE IF NOT EXISTS `{{CONTROL}}`.CTL_EJECUCION_PROCESO (
    CLV_EJECUCION    BIGINT         NOT NULL,
    CLV_PROCESO      BIGINT         NOT NULL,
    COD_ESTADO       VARCHAR(20)    NOT NULL,
    FEC_INICIO       DATETIME(6)    NOT NULL,
    FEC_FIN          DATETIME(6)    NULL,
    CNT_DURACION_MS  BIGINT         NULL,
    CNT_FILAS        BIGINT         NULL,
    DES_MENSAJE      VARCHAR(4000)  NULL,
    PRIMARY KEY (CLV_EJECUCION, CLV_PROCESO),
    SHARD KEY (CLV_EJECUCION)
);

-- PKY_BITACORA (CLV_BITACORA) · FKY_BITACORA_EJECUCION: lógica.
CREATE TABLE IF NOT EXISTS `{{CONTROL}}`.AUD_BITACORA (
    CLV_BITACORA     BIGINT         NOT NULL AUTO_INCREMENT,
    CLV_EJECUCION    BIGINT         NOT NULL,
    COD_CAPA         VARCHAR(20)    NOT NULL,
    COD_PROCESO      VARCHAR(60)    NOT NULL,
    COD_ESTADO       VARCHAR(20)    NOT NULL,
    CNT_FILAS        BIGINT         NULL,
    CNT_DURACION_MS  BIGINT         NULL,
    FEC_REGISTRO     DATETIME(6)    NOT NULL,
    DES_MENSAJE      VARCHAR(4000)  NULL,
    PRIMARY KEY (CLV_BITACORA),
    SHARD KEY (CLV_BITACORA),
    KEY (CLV_EJECUCION)
);

-- PKY_CALIDAD (CLV_CALIDAD) · FKY_CALIDAD_EJECUCION: lógica. Se usa desde la Fase 2.
CREATE TABLE IF NOT EXISTS `{{CONTROL}}`.CTL_CALIDAD (
    CLV_CALIDAD         BIGINT        NOT NULL AUTO_INCREMENT,
    CLV_EJECUCION       BIGINT        NOT NULL,
    NOM_MODELO          VARCHAR(100)  NOT NULL,
    NOM_REGLA           VARCHAR(200)  NOT NULL,
    COD_RESULTADO       VARCHAR(10)   NOT NULL,
    CNT_FILAS_FALLIDAS  BIGINT        NULL,
    FEC_REGISTRO        DATETIME(6)   NOT NULL,
    PRIMARY KEY (CLV_CALIDAD),
    SHARD KEY (CLV_CALIDAD),
    KEY (CLV_EJECUCION)
);

-- PKY_RECHAZO (CLV_RECHAZO) · FKY_RECHAZO_EJECUCION: lógica. Se usa desde la Fase 2.
CREATE TABLE IF NOT EXISTS `{{CONTROL}}`.CTL_RECHAZO (
    CLV_RECHAZO         BIGINT       NOT NULL AUTO_INCREMENT,
    CLV_EJECUCION       BIGINT       NOT NULL,
    COD_MOTIVO_RECHAZO  VARCHAR(30)  NOT NULL,
    CNT_FILAS           BIGINT       NOT NULL,
    FEC_REGISTRO        DATETIME(6)  NOT NULL,
    PRIMARY KEY (CLV_RECHAZO),
    SHARD KEY (CLV_RECHAZO),
    KEY (CLV_EJECUCION)
);
