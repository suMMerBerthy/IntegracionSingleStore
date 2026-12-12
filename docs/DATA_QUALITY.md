# Calidad de datos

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


## Pruebas obligatorias
- Fixtures: línea vacía, truncada, fecha imposible, DNI con cero inicial, coma decimal, monto con miles, duplicado y reintento.
- PK únicas, no nulas; FK sin huérfanos; catálogo único; rangos y estados del contrato; sumas GOLD iguales a FACT.
- Tasa de rechazo por corrida: rechazadas/leídas; si cero leídas, marcar corrida sin datos. Más de 10% bloquea publicación. Registrar PASS/FAIL/WARN y conteo en CTL_CALIDAD.
- Conciliación: leídas = rechazadas + duplicadas válidas + ganadoras; ganadoras = nuevas + actualizadas + sin cambio. Vacías son rechazo, no categoría adicional. Pruebas unitarias sin red e integración DEV separada.
