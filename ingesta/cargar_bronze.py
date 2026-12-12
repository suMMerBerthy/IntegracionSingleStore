"""CLI de carga a BRONZE.STG_MATRICULA_CRUDA y de despliegue de esquema.

Ejemplos:
    python -m ingesta.cargar_bronze --probar-conexion
    python -m ingesta.cargar_bronze --ddl [--crear-bases]
    python -m ingesta.cargar_bronze --archivo data/landing/matricula.csv

Reglas (docs/ARQUITECTURA_SINGLESTORE_HELIOS.md, "Ingesta y transformaciones"):
- Cada línea física UTF-8 se guarda tal cual (sin encabezado, con vacías), quitando solo
  el terminador de línea. NUM_FILA es el ordinal desde 1 después del encabezado.
- Identidad del archivo: nombre + SHA256, para que un reintento del mismo archivo reutilice
  la misma identidad.
- Carga en chunks (por defecto 20 000 filas) enviados como INSERT multi-fila parametrizado,
  una transacción por chunk, con varias conexiones en paralelo (por defecto 4).
- Si el archivo aún no tiene filas en BRONZE, no se consulta nada por chunk (vía rápida).
  En un reintento se compara SHA-256 por PK (NOM_ARCHIVO, NUM_FILA) y nunca se sobrescribe;
  si el contenido difiere, falla. Se cuentan filas realmente insertadas.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import threading
import uuid
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

from matricula import control
from matricula.config import COD_PIPELINE, Config, cargar_env, desde_entorno

RAIZ = Path(__file__).resolve().parent.parent
TAM_CHUNK = 20_000
HILOS = 4
MAX_SENTENCIA = 8 * 1024 * 1024  # bytes por INSERT multi-fila (PyMySQL parte si se excede)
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


def _sha256_texto(texto: str) -> str:
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()


def _chunks(lineas: Iterable[tuple[int, str]], tam: int) -> Iterator[list[tuple[int, str]]]:
    chunk: list[tuple[int, str]] = []
    for item in lineas:
        chunk.append(item)
        if len(chunk) == tam:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


class RepositorioBronze:
    """Acceso a BRONZE.STG_MATRICULA_CRUDA con SQL parametrizado (una conexión por instancia)."""

    def __init__(self, conexion, config: Config):
        self.conexion = conexion
        self.tabla = f"`{config.base('BRONZE')}`.STG_MATRICULA_CRUDA"
        with conexion.cursor() as cur:
            cur.execute("SELECT CURRENT_USER()")
            self.usuario = cur.fetchone()[0]

    def hashes_existentes(self, nom_archivo: str, desde: int, hasta: int) -> dict[int, str]:
        """{NUM_FILA: sha256 hex del contenido} del rango, sin descargar el texto."""
        with self.conexion.cursor() as cur:
            cur.execute(
                f"SELECT NUM_FILA, SHA2(DES_CONTENIDO, 256) FROM {self.tabla} "
                "WHERE NOM_ARCHIVO = %s AND NUM_FILA BETWEEN %s AND %s",
                (nom_archivo, desde, hasta),
            )
            return {int(num): str(h).lower() for num, h in cur.fetchall()}

    def insertar_chunk(self, nom_archivo: str, filas: list[tuple[int, str]],
                       clv_ejecucion: int, fec_carga: datetime) -> int:
        valores = [
            (contenido, nom_archivo, num, self.usuario, fec_carga, COD_PIPELINE, clv_ejecucion)
            for num, contenido in filas
        ]
        try:
            self.conexion.begin()
            with self.conexion.cursor() as cur:
                cur.max_stmt_length = MAX_SENTENCIA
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

    def cerrar(self) -> None:
        self.conexion.close()


def _procesar_chunk(repo, nom_archivo: str, chunk: list[tuple[int, str]], clv_ejecucion: int,
                    fec_carga: datetime, verificar: bool) -> tuple[int, int]:
    """Devuelve (insertadas, existentes) del chunk."""
    nuevas = chunk
    existentes = 0
    if verificar:
        hashes = repo.hashes_existentes(nom_archivo, chunk[0][0], chunk[-1][0])
        if hashes:
            nuevas = []
            for num, contenido in chunk:
                if num in hashes:
                    if hashes[num] != _sha256_texto(contenido):
                        raise ConflictoContenido(
                            f"NUM_FILA {num} de {nom_archivo} ya existe con otro contenido"
                        )
                    existentes += 1
                else:
                    nuevas.append((num, contenido))
    insertadas = (repo.insertar_chunk(nom_archivo, nuevas, clv_ejecucion, fec_carga)
                  if nuevas else 0)
    return insertadas, existentes


def cargar_lineas(fabrica_repo: Callable[[], object], nom_archivo: str,
                  lineas: Iterable[tuple[int, str]], clv_ejecucion: int, fec_carga: datetime,
                  verificar: bool = True, tam_chunk: int = TAM_CHUNK,
                  hilos: int = HILOS) -> ResultadoCarga:
    """Carga en chunks paralelos. `fabrica_repo` crea un repositorio (conexión) por hilo.

    Lee el archivo en streaming y mantiene como máximo `2 * hilos` chunks en memoria.
    Ante el primer error cancela los chunks pendientes y lo propaga.
    """
    if tam_chunk < 1 or hilos < 1:
        raise ValueError("tam_chunk y hilos deben ser >= 1")
    resultado = ResultadoCarga()
    local = threading.local()
    creados: list = []
    candado = threading.Lock()

    def repo_del_hilo():
        if not hasattr(local, "repo"):
            local.repo = fabrica_repo()
            with candado:
                creados.append(local.repo)
        return local.repo

    def tarea(chunk):
        return _procesar_chunk(repo_del_hilo(), nom_archivo, chunk, clv_ejecucion, fec_carga,
                               verificar)

    def acumular(futuros: set[Future]) -> None:
        for futuro in futuros:
            insertadas, existentes = futuro.result()
            resultado.insertadas += insertadas
            resultado.existentes += existentes

    pendientes: set[Future] = set()
    try:
        with ThreadPoolExecutor(max_workers=hilos, thread_name_prefix="carga") as ejecutor:
            try:
                for chunk in _chunks(lineas, tam_chunk):
                    resultado.leidas += len(chunk)
                    pendientes.add(ejecutor.submit(tarea, chunk))
                    if len(pendientes) >= 2 * hilos:
                        hechos, pendientes = wait(pendientes, return_when=FIRST_COMPLETED)
                        acumular(hechos)
                hechos, pendientes = wait(pendientes)
                acumular(hechos)
            except BaseException:
                for futuro in pendientes:
                    futuro.cancel()
                raise
    finally:
        for repo in creados:
            cerrar = getattr(repo, "cerrar", None)
            if cerrar:
                cerrar()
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


def cargar_archivo(config: Config, archivo: Path, tam_chunk: int = TAM_CHUNK,
                   hilos: int = HILOS) -> dict:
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
            previas = repo.contar_archivo(nom_archivo)
            resultado = cargar_lineas(
                lambda: RepositorioBronze(conectar(config), config),
                nom_archivo, leer_lineas(archivo), clv, inicio,
                verificar=previas > 0, tam_chunk=tam_chunk, hilos=hilos,
            )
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
                   f"existentes={resultado.existentes} chunk={tam_chunk} hilos={hilos}")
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
        "filas_por_segundo": round(resultado.leidas / max((fin - inicio).total_seconds(), 1e-9)),
        "tam_chunk": tam_chunk,
        "hilos": hilos,
        "filas_previas": previas,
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
    parser.add_argument("--tam-chunk", type=int, default=TAM_CHUNK,
                        help=f"filas por chunk (por defecto {TAM_CHUNK})")
    parser.add_argument("--hilos", type=int, default=HILOS,
                        help=f"conexiones en paralelo (por defecto {HILOS})")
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
            manifiesto = cargar_archivo(config, args.archivo, args.tam_chunk, args.hilos)
            print(json.dumps(manifiesto, ensure_ascii=False, indent=2))
    except Exception as error:  # mensaje sanitizado, sin traza con datos
        print(f"ERROR: {control.sanitizar(error)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
