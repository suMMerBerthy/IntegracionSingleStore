"""Migraciones DDL versionadas e idempotentes con registro de checksum en CONTROL.CTL_MIGRACION.

Cada archivo `sql/migraciones/VNNN__descripcion.sql` usa marcadores `{{BRONZE}}`, `{{SILVER}}`,
`{{GOLD}}` y `{{CONTROL}}` que se resuelven a `MATRICULA_{ENTORNO}_{CAPA}` desde la allowlist.
El DDL de SingleStore no es transaccional: cada sentencia debe ser idempotente
(IF NOT EXISTS / ON DUPLICATE KEY UPDATE) para que un reintento sea seguro.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

from matricula.config import CAPAS, Config

DIRECTORIO = Path(__file__).resolve().parent.parent / "sql" / "migraciones"
_PATRON_ARCHIVO = re.compile(r"^V(\d{3})__([a-z0-9_]+)\.sql$")
_PATRON_MARCADOR = re.compile(r"\{\{\s*([A-Z_]+)\s*\}\}")


class ErrorMigracion(RuntimeError):
    """Migración inválida, modificada después de aplicarse o bases ausentes."""


@dataclass(frozen=True)
class Migracion:
    version: str
    nombre: str
    ruta: Path
    texto: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.texto.encode("utf-8")).hexdigest()


def listar(directorio: Path = DIRECTORIO) -> list[Migracion]:
    migraciones = []
    for ruta in sorted(directorio.glob("*.sql")):
        coincidencia = _PATRON_ARCHIVO.match(ruta.name)
        if not coincidencia:
            raise ErrorMigracion(f"Nombre de migración inválido: {ruta.name} (VNNN__nombre.sql)")
        texto = ruta.read_text(encoding="utf-8").replace("\r\n", "\n")
        migraciones.append(Migracion(coincidencia.group(1), ruta.name, ruta, texto))
    versiones = [m.version for m in migraciones]
    if len(versiones) != len(set(versiones)):
        raise ErrorMigracion("Hay versiones de migración repetidas")
    return migraciones


def renderizar(texto: str, bases: dict[str, str]) -> str:
    def reemplazar(coincidencia: re.Match[str]) -> str:
        capa = coincidencia.group(1)
        if capa not in CAPAS or capa not in bases:
            raise ErrorMigracion(f"Marcador desconocido: {{{{{capa}}}}}")
        return bases[capa]

    return _PATRON_MARCADOR.sub(reemplazar, texto)


def dividir_sentencias(sql: str) -> list[str]:
    """Divide por `;` respetando literales entre comillas y comentarios `--` y `/* */`."""
    sentencias: list[str] = []
    actual: list[str] = []
    i, n = 0, len(sql)
    comilla: str | None = None
    while i < n:
        c = sql[i]
        if comilla:
            actual.append(c)
            if c == "\\" and i + 1 < n:
                actual.append(sql[i + 1])
                i += 2
                continue
            if c == comilla:
                if i + 1 < n and sql[i + 1] == comilla:  # comilla escapada duplicada
                    actual.append(sql[i + 1])
                    i += 2
                    continue
                comilla = None
            i += 1
            continue
        if c in ("'", '"', "`"):
            comilla = c
            actual.append(c)
        elif sql.startswith("--", i):
            fin = sql.find("\n", i)
            i = n if fin == -1 else fin
            continue
        elif sql.startswith("/*", i):
            fin = sql.find("*/", i + 2)
            i = n if fin == -1 else fin + 2
            continue
        elif c == ";":
            sentencia = "".join(actual).strip()
            if sentencia:
                sentencias.append(sentencia)
            actual = []
        else:
            actual.append(c)
        i += 1
    if comilla:
        raise ErrorMigracion("Literal sin cerrar en la migración")
    resto = "".join(actual).strip()
    if resto:
        sentencias.append(resto)
    return sentencias


def _ddl_registro(base_control: str) -> str:
    return f"""
        CREATE TABLE IF NOT EXISTS `{base_control}`.CTL_MIGRACION (
            COD_VERSION VARCHAR(10) NOT NULL,
            NOM_ARCHIVO VARCHAR(255) NOT NULL,
            COD_CHECKSUM CHAR(64) NOT NULL,
            COD_USU_MODIF VARCHAR(255) NOT NULL,
            FEC_APLICACION DATETIME(6) NOT NULL,
            PRIMARY KEY (COD_VERSION),
            SHARD KEY (COD_VERSION)
        )"""


def asegurar_bases(conexion, config: Config, crear: bool) -> None:
    """Comprueba que existan las cuatro bases del entorno; las crea solo si `crear` (admin)."""
    bases = sorted(set(config.bases().values()))
    with conexion.cursor() as cur:
        if crear and not config.modo_base_unica:
            for base in bases:
                cur.execute(f"CREATE DATABASE IF NOT EXISTS `{base}`")
        cur.execute("SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA")
        existentes = {fila[0].upper() for fila in cur.fetchall()}
    faltantes = [b for b in bases if b.upper() not in existentes]
    if faltantes:
        raise ErrorMigracion(
            "Faltan bases: " + ", ".join(faltantes)
            + ". Créelas con un usuario administrador: python -m ingesta.cargar_bronze "
            "--ddl --crear-bases"
        )


def aplicar(conexion, config: Config, crear_bases: bool = False,
            directorio: Path = DIRECTORIO) -> list[str]:
    """Aplica las migraciones pendientes en orden. Devuelve las versiones aplicadas."""
    bases = config.bases()
    control = bases["CONTROL"]
    asegurar_bases(conexion, config, crear_bases)
    aplicadas_ahora: list[str] = []
    with conexion.cursor() as cur:
        cur.execute(_ddl_registro(control))
        cur.execute(f"SELECT COD_VERSION, COD_CHECKSUM FROM `{control}`.CTL_MIGRACION")
        registradas = {version: checksum for version, checksum in cur.fetchall()}
        cur.execute("SELECT CURRENT_USER()")
        usuario = cur.fetchone()[0]
    conexion.commit()

    for migracion in listar(directorio):
        if migracion.version in registradas:
            if registradas[migracion.version] != migracion.checksum:
                raise ErrorMigracion(
                    f"{migracion.nombre} cambió después de aplicarse. No edite migraciones "
                    "aplicadas: cree una nueva versión."
                )
            continue
        with conexion.cursor() as cur:
            for sentencia in dividir_sentencias(renderizar(migracion.texto, bases)):
                cur.execute(sentencia)
            cur.execute(
                f"INSERT INTO `{control}`.CTL_MIGRACION "
                "(COD_VERSION, NOM_ARCHIVO, COD_CHECKSUM, COD_USU_MODIF, FEC_APLICACION) "
                "VALUES (%s, %s, %s, %s, NOW(6))",
                (migracion.version, migracion.nombre, migracion.checksum, usuario),
            )
        conexion.commit()
        aplicadas_ahora.append(migracion.nombre)
    return aplicadas_ahora
