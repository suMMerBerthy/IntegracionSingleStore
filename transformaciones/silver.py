"""Limpieza SILVER: tipado, 12 reglas de rechazo, normalización, deduplicación y calidad.

Todo el cálculo corre en SingleStore (INSERT ... SELECT); Python solo orquesta y registra en
CONTROL. Se procesa por corrida: cada línea de BRONZE se valida una sola vez y queda marcada con
la corrida de limpieza (CLV_EJEC_VALIDA). Especificación: docs/DATA_QUALITY.md y
docs/ARQUITECTURA_SINGLESTORE_HELIOS.md, sección "Ingesta y transformaciones".

    python -m transformaciones.silver [--tam-chunk 250000]
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path

from matricula import control
from matricula.config import Config, cargar_env, desde_entorno

RAIZ = Path(__file__).resolve().parent.parent
SEED_CARRERAS = RAIZ / "transformaciones" / "seeds" / "lkp_carrera.csv"
TAM_CHUNK = 250_000
UMBRAL_RECHAZO = 0.10

MOTIVOS = (
    "ESTRUCTURA_INVALIDA", "ID_NULO", "DNI_INVALIDO", "FECHA_NAC_INVALIDA",
    "FECHA_MAT_INVALIDA", "SEXO_INVALIDO", "ESTADO_INVALIDO", "SEMESTRE_INVALIDO",
    "CREDITOS_INVALIDOS", "PROMEDIO_INVALIDO", "MONTO_INVALIDO", "EDAD_INVALIDA",
)
ESTADOS = ("MATRICULADO", "RETIRADO", "EGRESADO")
COLUMNAS_TIPADAS = (
    "COD_MATRICULA", "COD_ESTUDIANTE", "COD_DNI", "NOM_NOMBRES", "NOM_APELLIDOS", "COD_SEXO",
    "FEC_NACIMIENTO", "NOM_FACULTAD", "NOM_CARRERA", "NUM_SEMESTRE", "COD_CICLO",
    "CNT_CREDITOS", "NUM_PROMEDIO", "COD_ESTADO", "FEC_MATRICULA", "MTO_PAGO", "NUM_EDAD",
)
COLUMNAS_LINAJE = ("NOM_ARCHIVO", "NUM_FILA", "CLV_EJECUCION", "FEC_CARGA")

# Claves del catálogo CTL_PROCESO
P_TRANSFORMACION, P_LKP, P_STG, P_TMP, P_DEPURADA, P_ERR, P_CALIDAD = 20, 21, 22, 23, 24, 25, 40


# ----------------------------------------------------------------------------- SQL

def _colapsar(expr: str) -> str:
    """TRIM + espacios múltiples a uno (REGEXP_REPLACE global con bandera 'g')."""
    return f"TRIM(REGEXP_REPLACE({expr}, ' +', ' ', 'g'))"


def _fecha_iso(expr: str) -> str:
    """Texto DD/MM/YYYY o YYYY-MM-DD a 'YYYY-MM-DD' (aún sin validar el calendario)."""
    return (
        f"CASE WHEN {expr} RLIKE '^[0-9]{{2}}/[0-9]{{2}}/[0-9]{{4}}$' "
        f"THEN CONCAT(SUBSTRING({expr}, 7, 4), '-', SUBSTRING({expr}, 4, 2), '-', "
        f"SUBSTRING({expr}, 1, 2)) "
        f"WHEN {expr} RLIKE '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' THEN {expr} END"
    )


def _fecha_estricta(iso: str) -> str:
    """DATE solo si mes 1-12 y día dentro del mes real (rechaza 31/02, 29/02 no bisiesto).

    No se usa STR_TO_DATE: en SingleStore devuelve fechas imposibles como 2003-02-31.
    Los CASE anidados garantizan que LAST_DAY solo reciba un mes válido.
    """
    anio = f"CAST(SUBSTRING({iso}, 1, 4) AS UNSIGNED)"
    mes = f"CAST(SUBSTRING({iso}, 6, 2) AS UNSIGNED)"
    dia = f"CAST(SUBSTRING({iso}, 9, 2) AS UNSIGNED)"
    return (
        f"CASE WHEN {iso} IS NOT NULL AND {anio} >= 1000 AND {mes} BETWEEN 1 AND 12 THEN "
        f"CASE WHEN {dia} BETWEEN 1 AND DAY(LAST_DAY(CONCAT(SUBSTRING({iso}, 1, 8), '01'))) "
        f"THEN CAST({iso} AS DATE) END END"
    )


def sql_validar_chunk(config: Config) -> str:
    """INSERT en TMP de las líneas de BRONZE aún no validadas, en un rango de NUM_FILA.

    Parámetros: (clv_ejec_valida, nom_archivo, desde, hasta).
    """
    silver = config.base("SILVER")
    estados = ", ".join(f"'{e}'" for e in ESTADOS)
    return f"""
INSERT INTO `{silver}`.TMP_MATRICULA_VALIDADA (
    {", ".join(COLUMNAS_TIPADAS)}, COD_MOTIVO_RECHAZO, DES_CONTENIDO,
    {", ".join(COLUMNAS_LINAJE)}, CLV_EJEC_VALIDA)
SELECT
    LEFT(V.COD_MATRICULA, 255), LEFT(V.COD_ESTUDIANTE, 255), LEFT(V.COD_DNI, 255),
    LEFT(INITCAP({_colapsar("V.NOM_NOMBRES")}), 255),
    LEFT(INITCAP({_colapsar("V.NOM_APELLIDOS")}), 255),
    LEFT(V.SEXO_N, 255), V.FEC_NAC,
    LEFT(UPPER({_colapsar("V.NOM_FACULTAD")}), 255),
    LEFT(UPPER({_colapsar("V.NOM_CARRERA")}), 255),
    V.SEMESTRE_N, LEFT(V.COD_CICLO, 255), V.CREDITOS_N, V.PROMEDIO_N, LEFT(V.ESTADO_N, 255),
    V.FEC_MAT, V.MONTO_N,
    CASE WHEN V.EDAD_N BETWEEN -99 AND 999 THEN V.EDAD_N END,
    CASE
        WHEN V.CNT_CAMPOS <> 16 THEN 'ESTRUCTURA_INVALIDA'
        WHEN V.COD_MATRICULA = '' THEN 'ID_NULO'
        WHEN NOT (V.COD_DNI RLIKE '^[0-9]{{8}}$') THEN 'DNI_INVALIDO'
        WHEN V.FEC_NAC IS NULL THEN 'FECHA_NAC_INVALIDA'
        WHEN V.FEC_MAT IS NULL THEN 'FECHA_MAT_INVALIDA'
        WHEN V.SEXO_N NOT IN ('M', 'F') THEN 'SEXO_INVALIDO'
        WHEN V.ESTADO_N NOT IN ({estados}) THEN 'ESTADO_INVALIDO'
        WHEN V.SEMESTRE_N IS NULL THEN 'SEMESTRE_INVALIDO'
        WHEN V.CREDITOS_N IS NULL THEN 'CREDITOS_INVALIDOS'
        WHEN V.PROMEDIO_N IS NULL THEN 'PROMEDIO_INVALIDO'
        WHEN V.MONTO_N IS NULL THEN 'MONTO_INVALIDO'
        WHEN V.EDAD_N IS NULL OR V.EDAD_N NOT BETWEEN 15 AND 70 THEN 'EDAD_INVALIDA'
    END,
    V.DES_CONTENIDO, V.NOM_ARCHIVO, V.NUM_FILA, V.CLV_EJECUCION, V.FEC_CARGA, %s
FROM (
    SELECT N.*, TIMESTAMPDIFF(YEAR, N.FEC_NAC, N.FEC_MAT) AS EDAD_N
    FROM (
        SELECT S.*,
            {_fecha_estricta("S.NAC_ISO")} AS FEC_NAC,
            {_fecha_estricta("S.MAT_ISO")} AS FEC_MAT,
            UPPER(S.COD_SEXO) AS SEXO_N,
            UPPER(S.COD_ESTADO) AS ESTADO_N,
            CASE WHEN S.NUM_SEMESTRE RLIKE '^[0-9]{{1,3}}$'
                  AND CAST(S.NUM_SEMESTRE AS UNSIGNED) BETWEEN 1 AND 12
                 THEN CAST(S.NUM_SEMESTRE AS DECIMAL(2,0)) END AS SEMESTRE_N,
            CASE WHEN S.CNT_CREDITOS RLIKE '^[0-9]{{1,3}}$'
                  AND CAST(S.CNT_CREDITOS AS UNSIGNED) BETWEEN 0 AND 30
                 THEN CAST(S.CNT_CREDITOS AS SIGNED) END AS CREDITOS_N,
            CASE WHEN S.NUM_PROMEDIO RLIKE '^-?[0-9]{{1,6}}([.,][0-9]{{1,6}})?$'
                  AND CAST(REPLACE(S.NUM_PROMEDIO, ',', '.') AS DECIMAL(18,6)) BETWEEN 0 AND 20
                 THEN CAST(REPLACE(S.NUM_PROMEDIO, ',', '.') AS DECIMAL(5,2)) END AS PROMEDIO_N,
            CASE WHEN S.MTO_PAGO RLIKE '^-?[0-9]{{1,15}}([.][0-9]{{1,6}})?$'
                  AND CAST(S.MTO_PAGO AS DECIMAL(24,6)) >= 0
                 THEN CAST(S.MTO_PAGO AS DECIMAL(18,2)) END AS MONTO_N
        FROM (
            SELECT STG.*,
                {_fecha_iso("STG.FEC_NACIMIENTO")} AS NAC_ISO,
                {_fecha_iso("STG.FEC_MATRICULA")} AS MAT_ISO
            FROM `{silver}`.STG_MATRICULA STG
            LEFT JOIN `{silver}`.TMP_MATRICULA_VALIDADA T
                   ON T.NOM_ARCHIVO = STG.NOM_ARCHIVO AND T.NUM_FILA = STG.NUM_FILA
            WHERE STG.NOM_ARCHIVO = %s AND STG.NUM_FILA BETWEEN %s AND %s
              AND T.NUM_FILA IS NULL
        ) S
    ) N
) V"""


def _ganadoras(silver: str) -> str:
    """Válidas de la corrida, una por COD_MATRICULA (FEC_CARGA DESC, NOM_ARCHIVO, NUM_FILA)."""
    columnas = ", ".join(COLUMNAS_TIPADAS + COLUMNAS_LINAJE)
    return f"""
SELECT {columnas} FROM (
    SELECT {columnas},
        ROW_NUMBER() OVER (PARTITION BY COD_MATRICULA
                           ORDER BY FEC_CARGA DESC, NOM_ARCHIVO, NUM_FILA) AS RN
    FROM `{silver}`.TMP_MATRICULA_VALIDADA
    WHERE CLV_EJEC_VALIDA = %s AND COD_MOTIVO_RECHAZO IS NULL
) C WHERE C.RN = 1"""


_GANA = ("(D.COD_MATRICULA IS NULL OR W.FEC_CARGA > D.FEC_CARGA OR (W.FEC_CARGA = D.FEC_CARGA "
         "AND (W.NOM_ARCHIVO < D.NOM_ARCHIVO OR (W.NOM_ARCHIVO = D.NOM_ARCHIVO "
         "AND W.NUM_FILA <= D.NUM_FILA))))")
_CAMBIA = "NOT (" + " AND ".join(f"W.{c} <=> D.{c}" for c in COLUMNAS_TIPADAS) + ")"


def sql_clasificar_ganadoras(config: Config) -> str:
    """Cuenta ganadoras: nuevas, actualizadas (ganan y cambian) y sin cambio. Param: clv."""
    silver = config.base("SILVER")
    return f"""
SELECT COUNT(*),
       COALESCE(SUM(D.COD_MATRICULA IS NULL), 0),
       COALESCE(SUM(D.COD_MATRICULA IS NOT NULL AND {_GANA} AND {_CAMBIA}), 0)
FROM ({_ganadoras(silver)}) W
LEFT JOIN `{silver}`.STG_MATRICULA_DEPURADA D ON D.COD_MATRICULA = W.COD_MATRICULA"""


def sql_upsert_depurada(config: Config) -> str:
    """Upsert solo de las candidatas que ganan el orden global (reintentos no duplican)."""
    silver = config.base("SILVER")
    columnas = COLUMNAS_TIPADAS + COLUMNAS_LINAJE
    actualizar = ", ".join(f"{c} = VALUES({c})" for c in columnas if c != "COD_MATRICULA")
    return f"""
INSERT INTO `{silver}`.STG_MATRICULA_DEPURADA ({", ".join(columnas)})
SELECT {", ".join("W." + c for c in columnas)}
FROM ({_ganadoras(silver)}) W
LEFT JOIN `{silver}`.STG_MATRICULA_DEPURADA D ON D.COD_MATRICULA = W.COD_MATRICULA
WHERE {_GANA}
ON DUPLICATE KEY UPDATE {actualizar}"""


def sql_insertar_err(config: Config) -> str:
    silver = config.base("SILVER")
    return f"""
INSERT INTO `{silver}`.ERR_MATRICULA
    (DES_CONTENIDO, COD_MOTIVO_RECHAZO, NOM_ARCHIVO, NUM_FILA, CLV_EJECUCION, FEC_CARGA)
SELECT DES_CONTENIDO, COD_MOTIVO_RECHAZO, NOM_ARCHIVO, NUM_FILA, CLV_EJECUCION, FEC_CARGA
FROM `{silver}`.TMP_MATRICULA_VALIDADA
WHERE CLV_EJEC_VALIDA = %s AND COD_MOTIVO_RECHAZO IS NOT NULL
ON DUPLICATE KEY UPDATE COD_MOTIVO_RECHAZO = VALUES(COD_MOTIVO_RECHAZO)"""


def pruebas_calidad(config: Config) -> list[tuple[str, str, str]]:
    """(modelo, regla, SQL que cuenta filas que incumplen). 0 = PASS."""
    s = config.base("SILVER")
    dep = f"`{s}`.STG_MATRICULA_DEPURADA"
    motivos = ", ".join(f"'{m}'" for m in MOTIVOS)
    estados = ", ".join(f"'{e}'" for e in ESTADOS)
    return [
        ("stg_matricula_depurada", "unique(cod_matricula)",
         f"SELECT COUNT(*) - COUNT(DISTINCT COD_MATRICULA) FROM {dep}"),
        ("stg_matricula_depurada", "not_null(cod_matricula)",
         f"SELECT COUNT(*) FROM {dep} WHERE COD_MATRICULA IS NULL OR COD_MATRICULA = ''"),
        ("stg_matricula_depurada", "accepted_values(cod_sexo: M, F)",
         f"SELECT COUNT(*) FROM {dep} WHERE BINARY COD_SEXO NOT IN ('M', 'F')"),
        ("stg_matricula_depurada", "accepted_values(cod_estado)",
         f"SELECT COUNT(*) FROM {dep} WHERE BINARY COD_ESTADO NOT IN ({estados})"),
        ("stg_matricula_depurada", "accepted_range(num_promedio, 0, 20)",
         f"SELECT COUNT(*) FROM {dep} WHERE NOT (NUM_PROMEDIO BETWEEN 0 AND 20)"),
        ("stg_matricula_depurada", "accepted_range(cnt_creditos, 0, 30)",
         f"SELECT COUNT(*) FROM {dep} WHERE NOT (CNT_CREDITOS BETWEEN 0 AND 30)"),
        ("stg_matricula_depurada", "accepted_range(num_semestre, 1, 12)",
         f"SELECT COUNT(*) FROM {dep} WHERE NOT (NUM_SEMESTRE BETWEEN 1 AND 12)"),
        ("stg_matricula_depurada", "accepted_range(mto_pago, min 0)",
         f"SELECT COUNT(*) FROM {dep} WHERE NOT (MTO_PAGO >= 0)"),
        ("stg_matricula_depurada", "accepted_range(num_edad, 15, 70)",
         f"SELECT COUNT(*) FROM {dep} WHERE NOT (NUM_EDAD BETWEEN 15 AND 70)"),
        ("stg_matricula_depurada", "relationships(nom_carrera -> lkp_carrera)",
         f"SELECT COUNT(*) FROM {dep} D LEFT JOIN `{s}`.LKP_CARRERA L "
         "ON L.NOM_CARRERA = D.NOM_CARRERA WHERE L.NOM_CARRERA IS NULL"),
        ("tmp_matricula_validada", "accepted_values(cod_motivo_rechazo)",
         f"SELECT COUNT(*) FROM `{s}`.TMP_MATRICULA_VALIDADA "
         f"WHERE COD_MOTIVO_RECHAZO IS NOT NULL AND COD_MOTIVO_RECHAZO NOT IN ({motivos})"),
        ("err_matricula", "not_null(cod_motivo_rechazo)",
         f"SELECT COUNT(*) FROM `{s}`.ERR_MATRICULA WHERE COD_MOTIVO_RECHAZO IS NULL"),
    ]


# ----------------------------------------------------------------------------- Lógica pura

@dataclass
class Conciliacion:
    leidas: int = 0
    rechazadas: int = 0
    validas: int = 0
    ganadoras: int = 0
    nuevas: int = 0
    actualizadas: int = 0
    rechazos: dict[str, int] = field(default_factory=dict)

    @property
    def duplicadas(self) -> int:
        return self.validas - self.ganadoras

    @property
    def sin_cambio(self) -> int:
        return self.ganadoras - self.nuevas - self.actualizadas

    @property
    def tasa_rechazo(self) -> float:
        return self.rechazadas / self.leidas if self.leidas else 0.0

    def errores(self) -> list[str]:
        """Reglas de conciliación de docs/DATA_QUALITY.md; lista vacía = cuadra."""
        problemas = []
        if self.leidas != self.rechazadas + self.duplicadas + self.ganadoras:
            problemas.append("leidas != rechazadas + duplicadas + ganadoras")
        if self.ganadoras != self.nuevas + self.actualizadas + self.sin_cambio:
            problemas.append("ganadoras != nuevas + actualizadas + sin cambio")
        if sum(self.rechazos.values()) != self.rechazadas:
            problemas.append("suma de motivos != rechazadas")
        if min(self.duplicadas, self.sin_cambio, self.nuevas, self.actualizadas) < 0:
            problemas.append("conteo negativo")
        return problemas


def rangos(maximo: int, tam: int) -> list[tuple[int, int]]:
    """Rangos [desde, hasta] de NUM_FILA de 1 a `maximo` en bloques de `tam`."""
    if tam < 1:
        raise ValueError("tam debe ser >= 1")
    return [(i, min(i + tam - 1, maximo)) for i in range(1, maximo + 1, tam)]


def leer_seed(ruta: Path = SEED_CARRERAS) -> list[tuple[str, str]]:
    with ruta.open(encoding="utf-8", newline="") as f:
        return [(fila["nom_carrera"], fila["nom_facultad"]) for fila in csv.DictReader(f)]


# ----------------------------------------------------------------------------- Ejecución

def _paso(conexion, config, clv, proceso, capa, nombre, funcion):
    """Ejecuta un paso registrando INICIADO y EXITOSO/FALLIDO en CONTROL."""
    inicio = control.ahora_utc()
    control.registrar_paso(conexion, config, clv, proceso, "INICIADO", inicio)
    control.bitacora(conexion, config, clv, capa, nombre, "INICIADO")
    try:
        filas, mensaje = funcion()
    except Exception as error:
        conexion.rollback()
        fin = control.ahora_utc()
        texto = control.sanitizar(error)
        control.registrar_paso(conexion, config, clv, proceso, "FALLIDO", inicio, fin,
                               mensaje=texto)
        control.bitacora(conexion, config, clv, capa, nombre, "FALLIDO",
                         dur_ms=control.duracion_ms(inicio, fin), mensaje=texto)
        raise
    fin = control.ahora_utc()
    control.registrar_paso(conexion, config, clv, proceso, "EXITOSO", inicio, fin, filas,
                           mensaje)
    control.bitacora(conexion, config, clv, capa, nombre, "EXITOSO", filas,
                     control.duracion_ms(inicio, fin), mensaje)
    return filas


def _uno(conexion, sql, parametros=None):
    with conexion.cursor() as cur:
        cur.execute(sql, parametros)
        return cur.fetchone()


def transformar_silver(config: Config, tam_chunk: int = TAM_CHUNK) -> dict:
    from matricula.conexion import conectar

    silver, bronze = config.base("SILVER"), config.base("BRONZE")
    ctl = config.base("CONTROL")
    cod_ejecucion = str(uuid.uuid4())
    conexion = conectar(config)
    conc = Conciliacion()
    calidad: list[dict] = []
    try:
        clv = control.iniciar_ejecucion(conexion, config, cod_ejecucion)
        inicio_total = control.ahora_utc()
        control.registrar_paso(conexion, config, clv, P_TRANSFORMACION, "INICIADO", inicio_total)
        try:
            def lkp():
                filas = leer_seed()
                with conexion.cursor() as cur:
                    cur.executemany(
                        f"INSERT INTO `{silver}`.LKP_CARRERA (NOM_CARRERA, NOM_FACULTAD, FEC_CARGA)"
                        " VALUES (%s, %s, NOW(6)) ON DUPLICATE KEY UPDATE "
                        "NOM_FACULTAD = VALUES(NOM_FACULTAD)", filas)
                conexion.commit()
                return len(filas), f"{len(filas)} carreras"

            def stg():
                pendientes = _uno(
                    conexion,
                    f"SELECT COUNT(*) FROM `{bronze}`.STG_MATRICULA_CRUDA B "
                    f"LEFT JOIN `{silver}`.TMP_MATRICULA_VALIDADA T ON "
                    "T.NOM_ARCHIVO = B.NOM_ARCHIVO AND T.NUM_FILA = B.NUM_FILA "
                    "WHERE T.NUM_FILA IS NULL")[0]
                return int(pendientes), "lineas de BRONZE pendientes de validar"

            def tmp():
                with conexion.cursor() as cur:
                    cur.execute(f"SELECT NOM_ARCHIVO, MAX(NUM_FILA) FROM "
                                 f"`{bronze}`.STG_MATRICULA_CRUDA GROUP BY NOM_ARCHIVO")
                    archivos = cur.fetchall()
                sql = sql_validar_chunk(config)
                total, chunks = 0, 0
                for nom_archivo, maximo in archivos:
                    for desde, hasta in rangos(int(maximo), tam_chunk):
                        with conexion.cursor() as cur:
                            total += cur.execute(sql, (clv, nom_archivo, desde, hasta))
                        conexion.commit()
                        chunks += 1
                conc.leidas = total
                with conexion.cursor() as cur:
                    cur.execute(f"SELECT COD_MOTIVO_RECHAZO, COUNT(*) FROM "
                                f"`{silver}`.TMP_MATRICULA_VALIDADA WHERE CLV_EJEC_VALIDA = %s "
                                "GROUP BY COD_MOTIVO_RECHAZO", (clv,))
                    for motivo, cantidad in cur.fetchall():
                        if motivo is None:
                            conc.validas = int(cantidad)
                        else:
                            conc.rechazos[motivo] = int(cantidad)
                conc.rechazadas = sum(conc.rechazos.values())
                return total, f"validadas={total} chunks={chunks} rechazadas={conc.rechazadas}"

            def err():
                with conexion.cursor() as cur:
                    cur.execute(sql_insertar_err(config), (clv,))
                conexion.commit()
                return conc.rechazadas, "lineas rechazadas registradas"

            def depurada():
                ganadoras, nuevas, actualizadas = _uno(conexion, sql_clasificar_ganadoras(config),
                                                       (clv,))
                conc.ganadoras, conc.nuevas = int(ganadoras), int(nuevas)
                conc.actualizadas = int(actualizadas)
                with conexion.cursor() as cur:
                    cur.execute(sql_upsert_depurada(config), (clv,))
                conexion.commit()
                return conc.ganadoras, (f"ganadoras={conc.ganadoras} nuevas={conc.nuevas} "
                                        f"actualizadas={conc.actualizadas} "
                                        f"sin_cambio={conc.sin_cambio} "
                                        f"duplicadas={conc.duplicadas}")

            def calidad_y_conciliacion():
                for modelo, regla, sql in pruebas_calidad(config):
                    incumplen = int(_uno(conexion, sql)[0])
                    calidad.append({"modelo": modelo, "regla": regla,
                                    "resultado": "PASS" if incumplen == 0 else "FAIL",
                                    "filas_fallidas": incumplen})
                tasa = conc.tasa_rechazo
                calidad.append({"modelo": "tmp_matricula_validada",
                                "regla": f"tasa_rechazo <= {UMBRAL_RECHAZO:.0%}",
                                "resultado": ("WARN" if conc.leidas == 0 else
                                              "PASS" if tasa <= UMBRAL_RECHAZO else "FAIL"),
                                "filas_fallidas": conc.rechazadas})
                problemas = conc.errores()
                calidad.append({"modelo": "ctl_ejecucion", "regla": "conciliacion exacta",
                                "resultado": "FAIL" if problemas else "PASS",
                                "filas_fallidas": len(problemas)})
                with conexion.cursor() as cur:
                    cur.executemany(
                        f"INSERT INTO `{ctl}`.CTL_CALIDAD (CLV_EJECUCION, NOM_MODELO, NOM_REGLA, "
                        "COD_RESULTADO, CNT_FILAS_FALLIDAS, FEC_REGISTRO) "
                        "VALUES (%s, %s, %s, %s, %s, NOW(6))",
                        [(clv, c["modelo"], c["regla"], c["resultado"], c["filas_fallidas"])
                         for c in calidad])
                    if conc.rechazos:
                        cur.executemany(
                            f"INSERT INTO `{ctl}`.CTL_RECHAZO (CLV_EJECUCION, COD_MOTIVO_RECHAZO, "
                            "CNT_FILAS, FEC_REGISTRO) VALUES (%s, %s, %s, NOW(6))",
                            [(clv, m, n) for m, n in sorted(conc.rechazos.items())])
                    cur.execute(
                        f"UPDATE `{ctl}`.CTL_EJECUCION SET CNT_LEIDAS = %s, CNT_INSERTADAS = %s, "
                        "CNT_ACTUALIZADAS = %s, CNT_RECHAZADAS = %s, CNT_CONCILIADAS = %s "
                        "WHERE CLV_EJECUCION = %s",
                        (conc.leidas, conc.nuevas, conc.actualizadas, conc.rechazadas,
                         conc.rechazadas + conc.duplicadas + conc.ganadoras, clv))
                conexion.commit()
                fallas = sum(1 for c in calidad if c["resultado"] == "FAIL")
                if fallas:
                    raise RuntimeError(f"{fallas} pruebas de calidad en FAIL: "
                                       + "; ".join(c["regla"] for c in calidad
                                                   if c["resultado"] == "FAIL"))
                return len(calidad), f"{len(calidad)} pruebas PASS; tasa_rechazo={tasa:.4%}"

            _paso(conexion, config, clv, P_LKP, "SILVER", "lkp_carrera", lkp)
            _paso(conexion, config, clv, P_STG, "SILVER", "stg_matricula", stg)
            _paso(conexion, config, clv, P_TMP, "SILVER", "tmp_matricula_validada", tmp)
            _paso(conexion, config, clv, P_ERR, "SILVER", "err_matricula", err)
            _paso(conexion, config, clv, P_DEPURADA, "SILVER", "stg_matricula_depurada", depurada)
            _paso(conexion, config, clv, P_CALIDAD, "CONTROL", "calidad_matricula",
                  calidad_y_conciliacion)
        except Exception as error:
            fin = control.ahora_utc()
            control.registrar_paso(conexion, config, clv, P_TRANSFORMACION, "FALLIDO",
                                   inicio_total, fin, mensaje=control.sanitizar(error))
            control.finalizar_ejecucion(conexion, config, clv, "FALLIDO")
            raise
        fin = control.ahora_utc()
        control.registrar_paso(conexion, config, clv, P_TRANSFORMACION, "EXITOSO", inicio_total,
                               fin, conc.ganadoras, "SILVER completo")
        control.finalizar_ejecucion(conexion, config, clv, "EXITOSO")
    finally:
        conexion.close()
    return {
        "cod_ejecucion": cod_ejecucion,
        "clv_ejecucion": clv,
        "segundos": round((fin - inicio_total).total_seconds(), 3),
        **{k: v for k, v in asdict(conc).items() if k != "rechazos"},
        "duplicadas": conc.duplicadas,
        "sin_cambio": conc.sin_cambio,
        "tasa_rechazo": round(conc.tasa_rechazo, 6),
        "rechazos": dict(sorted(conc.rechazos.items(), key=lambda x: -x[1])),
        "calidad": calidad,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Limpieza SILVER en SingleStore.")
    parser.add_argument("--tam-chunk", type=int, default=TAM_CHUNK,
                        help=f"líneas de BRONZE por INSERT ... SELECT (por defecto {TAM_CHUNK})")
    args = parser.parse_args(argv)
    cargar_env(RAIZ / ".env")
    try:
        resultado = transformar_silver(desde_entorno(), args.tam_chunk)
    except Exception as error:
        print(f"ERROR: {control.sanitizar(error)}", file=sys.stderr)
        return 1
    print(json.dumps(resultado, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
