"""CLI de carga a BRONZE.STG_MATRICULA_CRUDA y de despliegue de esquema.

Ejemplos:
    python -m ingesta.cargar_bronze --probar-conexion
    python -m ingesta.cargar_bronze --ddl [--crear-bases]
    python -m ingesta.cargar_bronze --archivo data/landing/matricula.csv

Reglas (docs/ARQUITECTURA_SINGLESTORE_HELIOS.md, "Ingesta y transformaciones"):
- Cada línea física UTF-8 se guarda tal cual (sin encabezado, con vacías), quitando solo
  el terminador de línea. NUM_FILA es el ordinal desde 1 después del encabezado.
- Identidad del archivo: nombre + SHA256, para que un reintento del mismo archivo reutilice
  la misma identidad. Lotes parametrizados de 1000 filas en transacción.
- Reintento: compara contra lo existente por PK (NOM_ARCHIVO, NUM_FILA) y nunca sobrescribe;
  si el contenido difiere, falla. Se cuentan filas realmente insertadas.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import uuid
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

from matricula import control
from matricula.config import COD_PIPELINE, Config, cargar_env, desde_entorno

RAIZ = Path(__file__).resolve().parent.parent
TAM_LOTE = 1000
CLV_PROCESO_CARGA_CLI = 50
DIR_MANIFIESTOS = RAIZ / "data" / "manifiestos"


class ConflictoContenido(RuntimeError):
    """Una fila ya existente en BRONZE tiene contenido distinto al del archivo."""


@dataclass
class ResultadoCarga:
    leidas: int = 0
    insertadas: int = 0
    existentes: int = 0


def sha256_archivo(ruta: Path) -> str:
    h = hashlib.sha256()
    with ruta.open("rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


def identidad_archivo(ruta: Path, sha256: str) -> str:
    return f"{ruta.name}@{sha256[:16]}"


def leer_lineas(ruta: Path) -> Iterator[tuple[int, str]]:
    """Genera (NUM_FILA, contenido) por línea física, excluyendo el encabezado."""
    with ruta.open("rb") as f:
        f.readline()  # encabezado
        for num, cruda in enumerate(f, start=1):
            if cruda.endswith(b"\r\n"):
                cruda = cruda[:-2]
            elif cruda.endswith(b"\n"):
                cruda = cruda[:-1]
            yield num, cruda.decode("utf-8")


def _lotes(lineas: Iterable[tuple[int, str]], tam: int) -> Iterator[list[tuple[int, str]]]:
    lote: list[tuple[int, str]] = []
    for item in lineas:
        lote.append(item)
        if len(lote) == tam:
            yield lote
            lote = []
    if lote:
        yield lote


class RepositorioBronze:
    """Acceso a BRONZE.STG_MATRICULA_CRUDA con SQL parametrizado."""

    def __init__(self, conexion, config: Config):
        self.conexion = conexion
        self.tabla = f"`{config.base('BRONZE')}`.STG_MATRICULA_CRUDA"
        with conexion.cursor() as cur:
            cur.execute("SELECT CURRENT_USER()")
            self.usuario = cur.fetchone()[0]

    def filas_existentes(self, nom_archivo: str, desde: int, hasta: int) -> dict[int, str]:
        with self.conexion.cursor() as cur:
            cur.execute(
                f"SELECT NUM_FILA, DES_CONTENIDO FROM {self.tabla} "
                "WHERE NOM_ARCHIVO = %s AND NUM_FILA BETWEEN %s AND %s",
                (nom_archivo, desde, hasta),
            )
            return {int(num): contenido for num, contenido in cur.fetchall()}

    def insertar_lote(self, nom_archivo: str, filas: list[tuple[int, str]],
                      clv_ejecucion: int, fec_carga: datetime) -> int:
        valores = [
            (contenido, nom_archivo, num, self.usuario, fec_carga, COD_PIPELINE, clv_ejecucion)
            for num, contenido in filas
        ]
        try:
            self.conexion.begin()
            with self.conexion.cursor() as cur:
                cur.executemany(
                    f"INSERT INTO {self.tabla} (DES_CONTENIDO, NOM_ARCHIVO, NUM_FILA, "
                    "COD_USU_MODIF, FEC_CARGA, COD_PIPELINE, CLV_EJECUCION) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    valores,
                )
            self.conexion.commit()
        except Exception:
            self.conexion.rollback()
            raise
        return len(valores)

    def contar_archivo(self, nom_archivo: str) -> int:
        with self.conexion.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {self.tabla} WHERE NOM_ARCHIVO = %s",
                        (nom_archivo,))
            return int(cur.fetchone()[0])


def cargar_lineas(repo, nom_archivo: str, lineas: Iterable[tuple[int, str]],
                  clv_ejecucion: int, fec_carga: datetime,
                  tam_lote: int = TAM_LOTE) -> ResultadoCarga:
    """Inserta las líneas faltantes por lotes; verifica las existentes sin sobrescribir."""
    resultado = ResultadoCarga()
    for lote in _lotes(lineas, tam_lote):
        resultado.leidas += len(lote)
        existentes = repo.filas_existentes(nom_archivo, lote[0][0], lote[-1][0])
        nuevas = []
        for num, contenido in lote:
            if num in existentes:
                if (existentes[num] or "") != contenido:
                    raise ConflictoContenido(
                        f"NUM_FILA {num} de {nom_archivo} ya existe con otro contenido"
                    )
                resultado.existentes += 1
            else:
                nuevas.append((num, contenido))
        if nuevas:
            resultado.insertadas += repo.insertar_lote(nom_archivo, nuevas, clv_ejecucion,
                                                       fec_carga)
    return resultado


def _commit_actual() -> str | None:
    if os.environ.get("GITHUB_SHA"):
        return os.environ["GITHUB_SHA"]
    try:
        return subprocess.run(  # noqa: S603
            ["git", "rev-parse", "HEAD"], cwd=RAIZ, capture_output=True, text=True,  # noqa: S607
            check=True, timeout=10,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _leer_resumen(archivo: Path) -> dict | None:
    ruta = archivo.parent / "_resumen.json"
    if not ruta.is_file():
        return None
    resumen = json.loads(ruta.read_text(encoding="utf-8"))
    return resumen if resumen.get("archivo") == archivo.name else None


def cargar_archivo(config: Config, archivo: Path) -> dict:
    """Carga completa con registro en CONTROL y manifiesto local. Devuelve el manifiesto."""
    from matricula.conexion import conectar

    if not archivo.is_file():
        raise FileNotFoundError(f"No existe el archivo {archivo}")
    sha256 = sha256_archivo(archivo)
    nom_archivo = identidad_archivo(archivo, sha256)
    cod_ejecucion = str(uuid.uuid4())
    resumen = _leer_resumen(archivo)

    conexion = conectar(config)
    try:
        clv = control.iniciar_ejecucion(conexion, config, cod_ejecucion)
        inicio = control.ahora_utc()
        control.registrar_paso(conexion, config, clv, CLV_PROCESO_CARGA_CLI, "INICIADO", inicio)
        control.bitacora(conexion, config, clv, "BRONZE", "carga_cli", "INICIADO")
        try:
            repo = RepositorioBronze(conexion, config)
            resultado = cargar_lineas(repo, nom_archivo, leer_lineas(archivo), clv, inicio)
            en_bronze = repo.contar_archivo(nom_archivo)
            if en_bronze != resultado.leidas:
                raise RuntimeError(
                    f"Conteo inconsistente: archivo {resultado.leidas}, BRONZE {en_bronze}"
                )
            if resumen and resumen["lineas_totales"] != resultado.leidas:
                raise RuntimeError(
                    f"El archivo no coincide con _resumen.json "
                    f"({resultado.leidas} vs {resumen['lineas_totales']})"
                )
        except Exception as error:
            fin = control.ahora_utc()
            mensaje = control.sanitizar(error)
            control.registrar_paso(conexion, config, clv, CLV_PROCESO_CARGA_CLI, "FALLIDO",
                                   inicio, fin, mensaje=mensaje)
            control.bitacora(conexion, config, clv, "BRONZE", "carga_cli", "FALLIDO",
                             dur_ms=control.duracion_ms(inicio, fin), mensaje=mensaje)
            control.finalizar_ejecucion(conexion, config, clv, "FALLIDO")
            raise
        fin = control.ahora_utc()
        mensaje = (f"leidas={resultado.leidas} insertadas={resultado.insertadas} "
                   f"existentes={resultado.existentes}")
        control.registrar_paso(conexion, config, clv, CLV_PROCESO_CARGA_CLI, "EXITOSO", inicio,
                               fin, filas=resultado.insertadas, mensaje=mensaje)
        control.bitacora(conexion, config, clv, "BRONZE", "carga_cli", "EXITOSO",
                         filas=resultado.insertadas, dur_ms=control.duracion_ms(inicio, fin),
                         mensaje=mensaje)
        control.finalizar_ejecucion(conexion, config, clv, "EXITOSO",
                                    cnt_leidas=resultado.insertadas)
    finally:
        conexion.close()

    manifiesto = {
        "cod_ejecucion": cod_ejecucion,
        "clv_ejecucion": clv,
        "entorno": config.entorno,
        "archivo": archivo.name,
        "nom_archivo": nom_archivo,
        "sha256": sha256,
        "semilla": resumen.get("semilla") if resumen else None,
        "commit": _commit_actual(),
        "fec_inicio_utc": inicio.isoformat(),
        "fec_fin_utc": fin.isoformat(),
        "segundos": round((fin - inicio).total_seconds(), 3),
        **asdict(resultado),
        "filas_en_bronze": en_bronze,
    }
    DIR_MANIFIESTOS.mkdir(parents=True, exist_ok=True)
    (DIR_MANIFIESTOS / f"{cod_ejecucion}.json").write_text(
        json.dumps(manifiesto, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return manifiesto


def desplegar_ddl(config: Config, crear_bases: bool) -> list[str]:
    from matricula import migraciones
    from matricula.conexion import conectar

    conexion = conectar(config)
    try:
        aplicadas = migraciones.aplicar(conexion, config, crear_bases=crear_bases)
        control.verificar_fila_inicial(conexion, config)
    finally:
        conexion.close()
    return aplicadas


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Carga a BRONZE y despliegue de esquema.")
    accion = parser.add_mutually_exclusive_group(required=True)
    accion.add_argument("--probar-conexion", action="store_true",
                        help="SELECT VERSION() con TLS verificado y sesión UTC")
    accion.add_argument("--ddl", action="store_true", help="aplica migraciones pendientes")
    accion.add_argument("--archivo", type=Path, help="CSV a cargar en BRONZE")
    parser.add_argument("--crear-bases", action="store_true",
                        help="con --ddl: CREATE DATABASE IF NOT EXISTS (requiere admin)")
    args = parser.parse_args(argv)

    cargar_env(RAIZ / ".env")
    try:
        config = desde_entorno()
        if args.probar_conexion:
            from matricula.conexion import probar_conexion

            resultado = probar_conexion(config)
            print(json.dumps({"entorno": config.entorno, **resultado}, indent=2))
        elif args.ddl:
            aplicadas = desplegar_ddl(config, args.crear_bases)
            print(json.dumps({"entorno": config.entorno, "bases": config.bases(),
                              "migraciones_aplicadas": aplicadas}, indent=2))
        else:
            print(json.dumps(cargar_archivo(config, args.archivo), ensure_ascii=False, indent=2))
    except Exception as error:  # mensaje sanitizado, sin traza con datos
        print(f"ERROR: {control.sanitizar(error)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
