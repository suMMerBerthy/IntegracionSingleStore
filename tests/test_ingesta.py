from datetime import datetime

import pytest

from ingesta.cargar_bronze import (
    ConflictoContenido,
    cargar_lineas,
    identidad_archivo,
    leer_lineas,
    sha256_archivo,
)
from matricula.control import sanitizar

FECHA = datetime(2026, 1, 5, 12, 0, 0)


class RepoFalso:
    """BRONZE en memoria: {(nom_archivo, num_fila): contenido}."""

    def __init__(self):
        self.filas: dict[tuple[str, int], str] = {}
        self.lotes: list[int] = []

    def filas_existentes(self, nom, desde, hasta):
        return {n: c for (a, n), c in self.filas.items() if a == nom and desde <= n <= hasta}

    def insertar_lote(self, nom, filas, clv, fec):
        for n, c in filas:
            assert (nom, n) not in self.filas, "nunca sobrescribir"
            self.filas[(nom, n)] = c
        self.lotes.append(len(filas))
        return len(filas)


def _csv(tmp_path, contenido: bytes):
    ruta = tmp_path / "matricula.csv"
    ruta.write_bytes(contenido)
    return ruta


def test_leer_lineas_conserva_vacias_y_quita_solo_terminador(tmp_path):
    ruta = _csv(tmp_path, b"ENC;A\nuno;1\n\n  dos ; 2 \r\ntres\xc3\xb1\nsin_salto")
    assert list(leer_lineas(ruta)) == [
        (1, "uno;1"), (2, ""), (3, "  dos ; 2 "), (4, "tresñ"), (5, "sin_salto"),
    ]


def test_identidad_estable_por_contenido(tmp_path):
    ruta = _csv(tmp_path, b"ENC\nx\n")
    sha = sha256_archivo(ruta)
    assert identidad_archivo(ruta, sha) == f"matricula.csv@{sha[:16]}"


def test_carga_por_lotes_y_reintento_idempotente():
    repo = RepoFalso()
    lineas = [(i, f"linea{i}") for i in range(1, 2501)]
    r1 = cargar_lineas(repo, "a@1", lineas, 7, FECHA)
    assert (r1.leidas, r1.insertadas, r1.existentes) == (2500, 2500, 0)
    assert repo.lotes == [1000, 1000, 500]
    r2 = cargar_lineas(repo, "a@1", lineas, 8, FECHA)
    assert (r2.leidas, r2.insertadas, r2.existentes) == (2500, 0, 2500)
    assert len(repo.filas) == 2500


def test_reintento_parcial_completa_lo_faltante():
    repo = RepoFalso()
    lineas = [(i, f"l{i}") for i in range(1, 1501)]
    cargar_lineas(repo, "a@1", lineas[:1000], 1, FECHA)
    r = cargar_lineas(repo, "a@1", lineas, 2, FECHA)
    assert (r.insertadas, r.existentes) == (500, 1000)


def test_conflicto_de_contenido_no_sobrescribe():
    repo = RepoFalso()
    cargar_lineas(repo, "a@1", [(1, "original")], 1, FECHA)
    with pytest.raises(ConflictoContenido):
        cargar_lineas(repo, "a@1", [(1, "distinto")], 2, FECHA)
    assert repo.filas[("a@1", 1)] == "original"


def test_sanitizar_oculta_datos_sensibles():
    texto = sanitizar("fallo password=abc123 dni 01234567 en fila", limite=200)
    assert "abc123" not in texto and "01234567" not in texto
    assert len(sanitizar("x" * 1000)) == 500
