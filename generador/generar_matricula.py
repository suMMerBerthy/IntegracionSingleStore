"""Genera `data/landing/matricula.csv` sintético con basura intencional, de forma reproducible.

Misma semilla => mismo archivo byte a byte. Escribe en streaming (UTF-8, saltos `\\n`) y deja
`_resumen.json` junto al CSV con los conteos esperados para la ingesta y el monitoreo.
Especificación: docs/ARQUITECTURA_SINGLESTORE_HELIOS.md, sección 6.1.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import time
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
SEED_CARRERAS = RAIZ / "transformaciones" / "seeds" / "lkp_carrera.csv"
SALIDA_DEFECTO = RAIZ / "data" / "landing" / "matricula.csv"

ENCABEZADO = (
    "ID_MATRICULA", "COD_ESTUDIANTE", "DNI", "NOMBRES", "APELLIDOS", "SEXO",
    "FECHA_NACIMIENTO", "FACULTAD", "CARRERA", "SEMESTRE", "CICLO", "CREDITOS",
    "PROMEDIO", "ESTADO", "FECHA_MATRICULA", "MONTO_PAGO",
)
(I_ID, I_EST, I_DNI, I_NOM, I_APE, I_SEXO, I_FNAC, I_FAC, I_CAR, I_SEM, I_CIC, I_CRED,
 I_PROM, I_ESTADO, I_FMAT, I_MONTO) = range(16)

PROB_MUTACION = 0.07
PROB_DUPLICADO = 0.01
PROB_TRUNCADA = 0.005
PROB_VACIA = 0.001

NOMBRES_M = ("Juan", "Carlos", "Luis", "Jorge", "Jose", "Miguel", "Pedro", "Diego", "Andres",
             "Ricardo", "Fernando", "Alonso", "Renzo", "Bruno", "Mateo", "Sebastian")
NOMBRES_F = ("Maria", "Ana", "Lucia", "Rosa", "Carmen", "Sofia", "Valeria", "Camila", "Daniela",
             "Gabriela", "Andrea", "Fiorella", "Milagros", "Ximena", "Paola", "Elena")
APELLIDOS = ("Quispe", "Flores", "Rojas", "Garcia", "Huaman", "Mamani", "Torres", "Ramirez",
             "Chavez", "Vargas", "Castillo", "Mendoza", "Gutierrez", "Sanchez", "Diaz", "Cruz",
             "Ramos", "Espinoza", "Salazar", "Paredes", "Vega", "Rios", "Cardenas", "Palomino")
ESTADOS = ("MATRICULADO", "RETIRADO", "EGRESADO")
PESOS_ESTADO = (85, 10, 5)

NAC_DESDE, NAC_HASTA = date(1975, 1, 1), date(2008, 12, 31)
MAT_DESDE, MAT_HASTA = date(2026, 1, 5), date(2026, 3, 31)

# tipo -> lista de (variante, es_valida). Una sola mutación por registro mutado.
MUTACIONES: dict[str, list[tuple[str, bool]]] = {
    "nombre": [("mayusculas", True), ("minusculas", True), ("espacios", True), ("titulo", True)],
    "carrera": [("mayusculas", True), ("minusculas", True), ("espacios", True), ("titulo", True)],
    "estado": [("matriculado", True), ("RETIRADO ", True), ("M", False), ("Activo", False),
               ("??", False), ("", False)],
    "sexo": [("minuscula", True), ("X", False), ("", False)],
    "dni": [("", False), ("corto", False), ("letras", False)],
    "fecha_nacimiento": [("iso", True), ("31/02/2003", False), ("", False),
                         ("03-07-2002", False)],
    "fecha_matricula": [("iso", True), ("32/03/2026", False), ("", False)],
    "promedio": [("15,5", True), ("25.0", False), ("-3", False), ("", False), ("n/a", False)],
    "creditos": [("-4", False), ("999", False), ("veinte", False), ("", False)],
    "semestre": [("0", False), ("15", False), ("III", False), ("", False)],
    "monto": [("S/ 1250", False), ("-80.00", False), ("", False), ("1,250.50", False)],
}
TIPOS_MUTACION = tuple(MUTACIONES)


def leer_catalogo(ruta: Path = SEED_CARRERAS) -> list[tuple[str, str]]:
    with ruta.open(encoding="utf-8", newline="") as f:
        return [(fila["nom_facultad"], fila["nom_carrera"]) for fila in csv.DictReader(f)]


def _fecha(rng: random.Random, desde: date, hasta: date) -> date:
    return desde + timedelta(days=rng.randint(0, (hasta - desde).days))


def _ddmmyyyy(d: date) -> str:
    return d.strftime("%d/%m/%Y")


def _espacios(texto: str) -> str:
    return "  " + "   ".join(texto.split()) + " "


def _registro_limpio(rng: random.Random, n: int, catalogo: list[tuple[str, str]]) -> list[str]:
    sexo = rng.choice("MF")
    nombres = rng.sample(NOMBRES_M if sexo == "M" else NOMBRES_F, 2)
    facultad, carrera = rng.choice(catalogo)
    nacimiento = _fecha(rng, NAC_DESDE, NAC_HASTA)
    return [
        f"MAT{n:08d}",
        f"{rng.randint(2015, 2026)}{n:07d}",
        f"{rng.randint(0, 99_999_999):08d}",
        " ".join(nombres),
        f"{rng.choice(APELLIDOS)} {rng.choice(APELLIDOS)}",
        sexo,
        _ddmmyyyy(nacimiento),
        facultad,
        carrera,
        str(rng.randint(1, 10)),
        "2026-I",
        str(rng.randint(12, 26)),
        f"{rng.uniform(8, 20):.2f}",
        rng.choices(ESTADOS, weights=PESOS_ESTADO)[0],
        _ddmmyyyy(_fecha(rng, MAT_DESDE, MAT_HASTA)),
        f"{rng.uniform(200, 2500):.2f}",
    ]


def _aplicar_formato(texto: str, variante: str) -> str:
    return {
        "mayusculas": texto.upper(),
        "minusculas": texto.lower(),
        "espacios": _espacios(texto),
        "titulo": texto.title(),
    }[variante]


def _a_iso(ddmmyyyy: str) -> str:
    d, m, a = ddmmyyyy.split("/")
    return f"{a}-{m}-{d}"


def _mutar(campos: list[str], tipo: str, variante: str, rng: random.Random) -> None:
    if tipo == "nombre":
        campos[I_NOM] = _aplicar_formato(campos[I_NOM], variante)
        campos[I_APE] = _aplicar_formato(campos[I_APE], variante)
    elif tipo == "carrera":
        campos[I_CAR] = _aplicar_formato(campos[I_CAR], variante)
    elif tipo == "estado":
        campos[I_ESTADO] = variante
    elif tipo == "sexo":
        campos[I_SEXO] = campos[I_SEXO].lower() if variante == "minuscula" else variante
    elif tipo == "dni":
        if variante == "corto":
            campos[I_DNI] = f"{rng.randint(0, 9_999_999):07d}"
        elif variante == "letras":
            campos[I_DNI] = campos[I_DNI][:2] + "AB" + campos[I_DNI][4:]
        else:
            campos[I_DNI] = variante
    elif tipo in ("fecha_nacimiento", "fecha_matricula"):
        indice = I_FNAC if tipo == "fecha_nacimiento" else I_FMAT
        campos[indice] = _a_iso(campos[indice]) if variante == "iso" else variante
    else:
        indice = {"promedio": I_PROM, "creditos": I_CRED, "semestre": I_SEM, "monto": I_MONTO}
        campos[indice[tipo]] = variante


def generar(filas: int = 1_000_000, semilla: int = 42,
            salida: str | Path = SALIDA_DEFECTO) -> dict:
    """Genera el CSV y `_resumen.json`. Devuelve el resumen."""
    if filas < 0:
        raise ValueError("filas debe ser >= 0")
    inicio = time.perf_counter()
    salida = Path(salida)
    salida.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(semilla)
    catalogo = leer_catalogo()

    mutaciones: Counter[str] = Counter()
    lineas_totales = duplicados = truncadas = vacias = mutados = invalidas = 0

    with salida.open("w", encoding="utf-8", newline="\n") as f:
        f.write(";".join(ENCABEZADO) + "\n")
        for n in range(1, filas + 1):
            campos = _registro_limpio(rng, n, catalogo)
            invalida = False
            if rng.random() < PROB_TRUNCADA:
                campos = campos[:15]
                truncadas += 1
                invalida = True
            elif rng.random() < PROB_MUTACION:
                tipo = rng.choice(TIPOS_MUTACION)
                variante, valida = rng.choice(MUTACIONES[tipo])
                _mutar(campos, tipo, variante, rng)
                mutaciones[tipo] += 1
                mutados += 1
                invalida = not valida
            linea = ";".join(campos)
            f.write(linea + "\n")
            lineas_totales += 1
            invalidas += invalida
            if len(campos) == 16 and rng.random() < PROB_DUPLICADO:
                f.write(linea + "\n")
                lineas_totales += 1
                duplicados += 1
                invalidas += invalida
            if rng.random() < PROB_VACIA:
                f.write("\n")
                lineas_totales += 1
                vacias += 1
                invalidas += 1

    resumen = {
        "archivo": salida.name,
        "semilla": semilla,
        "filas_registros": filas,
        "lineas_totales": lineas_totales,
        "lineas_no_vacias": lineas_totales - vacias,
        "duplicados_esperados": duplicados,
        "estructuras_invalidas": truncadas,
        "lineas_vacias": vacias,
        "registros_mutados": mutados,
        "mutaciones": {tipo: mutaciones.get(tipo, 0) for tipo in TIPOS_MUTACION},
        "lineas_invalidas_esperadas": invalidas,
        "tasa_rechazo_esperada": round(invalidas / lineas_totales, 6) if lineas_totales else 0.0,
        "segundos_generacion": round(time.perf_counter() - inicio, 3),
    }
    (salida.parent / "_resumen.json").write_text(
        json.dumps(resumen, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return resumen


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Genera el CSV sintético de matrícula.")
    parser.add_argument("--filas", type=int, default=1_000_000, help="registros base")
    parser.add_argument("--semilla", type=int, default=42)
    parser.add_argument("--salida", default=str(SALIDA_DEFECTO))
    args = parser.parse_args(argv)
    resumen = generar(args.filas, args.semilla, args.salida)
    print(json.dumps(resumen, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
