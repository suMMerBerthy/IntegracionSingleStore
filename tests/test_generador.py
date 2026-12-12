import json

import pytest

from generador.generar_matricula import ENCABEZADO, generar, leer_catalogo


@pytest.fixture(scope="module")
def generado(tmp_path_factory):
    salida = tmp_path_factory.mktemp("landing") / "matricula.csv"
    resumen = generar(20_000, 42, salida)
    return salida, resumen


def test_reproducible_byte_a_byte(tmp_path, generado):
    salida, _ = generado
    otra = tmp_path / "matricula.csv"
    generar(20_000, 42, otra)
    assert otra.read_bytes() == salida.read_bytes()


def test_otra_semilla_cambia_el_archivo(tmp_path, generado):
    salida, _ = generado
    otra = tmp_path / "matricula.csv"
    generar(20_000, 7, otra)
    assert otra.read_bytes() != salida.read_bytes()


def test_encabezado_y_saltos_de_linea(generado):
    salida, _ = generado
    datos = salida.read_bytes()
    assert b"\r" not in datos
    primera = datos.split(b"\n", 1)[0].decode("utf-8")
    assert primera.split(";") == list(ENCABEZADO)
    assert len(ENCABEZADO) == 16


def test_resumen_coincide_con_el_archivo(generado):
    salida, resumen = generado
    lineas = salida.read_text(encoding="utf-8").split("\n")[1:-1]  # sin encabezado ni final
    assert len(lineas) == resumen["lineas_totales"]
    assert sum(1 for x in lineas if x == "") == resumen["lineas_vacias"]
    assert sum(1 for x in lineas if x and x.count(";") == 14) == resumen["estructuras_invalidas"]
    assert all(x == "" or x.count(";") in (14, 15) for x in lineas)
    assert resumen["lineas_no_vacias"] == resumen["lineas_totales"] - resumen["lineas_vacias"]
    assert sum(resumen["mutaciones"].values()) == resumen["registros_mutados"]
    guardado = json.loads((salida.parent / "_resumen.json").read_text(encoding="utf-8"))
    assert guardado["lineas_totales"] == resumen["lineas_totales"]


def test_proporciones_cercanas_a_la_especificacion(generado):
    _, r = generado
    base = r["filas_registros"]
    assert 0.06 < r["registros_mutados"] / base < 0.08
    assert 0.007 < r["duplicados_esperados"] / base < 0.013
    assert 0.003 < r["estructuras_invalidas"] / base < 0.007
    assert 0.03 < r["tasa_rechazo_esperada"] < 0.08  # aceptación: 3-8 %


def test_duplicados_exactos_consecutivos(generado):
    salida, r = generado
    lineas = salida.read_text(encoding="utf-8").split("\n")[1:-1]
    consecutivos = sum(1 for a, b in zip(lineas, lineas[1:], strict=False) if a and a == b)
    assert consecutivos == r["duplicados_esperados"]


def test_registros_limpios_usan_el_catalogo(generado):
    salida, _ = generado
    carreras = {c for _, c in leer_catalogo()}
    facultades = {f for f, _ in leer_catalogo()}
    for linea in salida.read_text(encoding="utf-8").split("\n")[1:200]:
        campos = linea.split(";")
        if len(campos) == 16 and campos[8] in carreras:
            assert campos[7] in facultades
            assert campos[0].startswith("MAT") and len(campos[0]) == 11


def test_catalogo_sin_tildes_ni_enie():
    for facultad, carrera in leer_catalogo():
        texto = facultad + carrera
        assert texto == texto.upper()
        assert all(ord(c) < 128 for c in texto)
