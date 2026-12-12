# matricula-singlestore · Integración GitHub ↔ SingleStore Helios

Pipeline medallion de matrícula universitaria **sintética** sobre SingleStore Helios.
Especificación del docente en [`docs/`](docs/README.md); instrucciones para agentes en
[`AGENTS.md`](AGENTS.md); decisiones físicas en [`docs/adr/001`](docs/adr/001-fase1-singlestore-helios.md).

**Estado: Fase 1 + CI/CD implementada.** Probada contra SingleStore Helios (plan gratuito)
el 2026-12-12: conexión TLS, migraciones, carga de 10 mil registros y reintento sin duplicar.
Falta la primera ejecución del CD desde GitHub.

| Incluido (Fase 1 + CI/CD) | Pendiente |
|---|---|
| Generador reproducible del CSV + `_resumen.json` | Fase 2: SILVER, GOLD, 12 reglas de rechazo, calidad |
| DDL versionado de CONTROL y BRONZE con checksum | Fase 3: Dagster, Streamlit, vistas `VIW_*` |
| Ingesta BRONZE en chunks paralelos (20 000 × 4 hilos), idempotente | Fase 2 sobre el millón ya cargado |
| Conexión TLS verificada y sesión UTC | Separar DEV/PROD (el plan gratuito trae una sola base) |
| GitHub Actions: `ci.yml` y `cd.yml` (dev → prod con aprobación) | |

## Estructura
```
generador/generar_matricula.py   CSV sintético (--filas --semilla --salida)
ingesta/cargar_bronze.py         CLI: --probar-conexion | --ddl [--crear-bases] | --archivo
matricula/                       config (allowlist), conexión TLS, migraciones, control
sql/migraciones/                 V001__control.sql, V002__bronze.sql
transformaciones/seeds/          lkp_carrera.csv (única fuente del catálogo)
tests/                           pytest sin red
.github/workflows/               ci.yml (PR), cd.yml (push a main / manual)
docs/                            especificación del docente + ADR
```

## Uso local
Requiere [uv](https://docs.astral.sh/uv/). Usa Python 3.11 (uv lo descarga).
```bash
uv sync --locked
uv run ruff check .
uv run pytest
uv run python -m generador.generar_matricula --filas 10000 --semilla 42
```
Con un workspace Helios: `cp .env.example .env`, completar los datos y luego:
```bash
uv run python -m ingesta.cargar_bronze --probar-conexion
uv run python -m ingesta.cargar_bronze --ddl --crear-bases   # solo la 1.ª vez, usuario admin
uv run python -m ingesta.cargar_bronze --ddl                 # usuario del pipeline
uv run python -m ingesta.cargar_bronze --archivo data/landing/matricula.csv
```
Reintentar la misma carga no duplica filas (`insertadas: 0`, `existentes: N`). Ajustes:
`--tam-chunk 20000 --hilos 4` (por defecto). Un millón de registros carga en menos de un minuto.

## Plan gratuito de Helios (shared tier)
Trae **una sola base**, usa el puerto **3333** y solo admite tablas columnstore. Define
`SINGLESTORE_DATABASE=<tu_base>` y las cuatro capas se guardan ahí; no ejecutes
`--crear-bases`. Detalles y limitaciones en el ADR 001.

## Configurar la integración (paso a paso)
Sigue [`docs/INTEGRACION_GITHUB_SINGLESTORE.md`](docs/INTEGRACION_GITHUB_SINGLESTORE.md).

1. **SingleStore Helios**: crea el workspace DEV (y PROD si hay presupuesto) y copia el
   endpoint SQL desde *Connect*.
2. **Bases y usuarios** (en el SQL Editor, como admin). Crea las bases con
   `--ddl --crear-bases` o a mano, y un usuario por entorno **sin** permisos globales:
   ```sql
   CREATE USER 'pipeline_dev'@'%' IDENTIFIED BY '<contraseña-fuerte>';
   GRANT SELECT, INSERT, UPDATE, CREATE, ALTER, INDEX ON MATRICULA_DEV_BRONZE.*  TO 'pipeline_dev'@'%';
   GRANT SELECT, INSERT, UPDATE, CREATE, ALTER, INDEX ON MATRICULA_DEV_SILVER.*  TO 'pipeline_dev'@'%';
   GRANT SELECT, INSERT, UPDATE, CREATE, ALTER, INDEX ON MATRICULA_DEV_GOLD.*    TO 'pipeline_dev'@'%';
   GRANT SELECT, INSERT, UPDATE, CREATE, ALTER, INDEX ON MATRICULA_DEV_CONTROL.* TO 'pipeline_dev'@'%';
   ```
   La sintaxis de `GRANT` está pendiente de confirmar en tu versión de Helios. No se otorga
   `DELETE`, `DROP` ni administración.
3. **Firewall**: autoriza la IP de tu equipo. Para los runners de GitHub, la documentación pide
   no abrir acceso global. Las IP de los runners alojados cambian, así que hay dos opciones:
   un runner propio con IP fija, o abrir temporalmente y documentarlo como excepción.
4. **GitHub → Settings → Environments**: crea `dev` y `prod`. En `prod`, exige revisores y
   limita el despliegue a `main`. En cada environment crea:
   - *Variables*: `SINGLESTORE_HOST`, `SINGLESTORE_PORT` (3306; 3333 en plan gratuito),
     `SINGLESTORE_USER`, `SINGLESTORE_DATABASE_PREFIX` (`MATRICULA`), `SINGLESTORE_SSL_MODE`
     (`VERIFY_IDENTITY`) y, solo en plan gratuito, `SINGLESTORE_DATABASE`.
   - *Secrets*: `SINGLESTORE_PASSWORD` y, si hace falta, `SINGLESTORE_SSL_CA` (PEM).
5. **Proteger `main`**: exige PR y que pase el check `ruff + pytest`.
6. **Primera ejecución**: en *Actions → CD → Run workflow*, elige `entorno: dev` y marca
   `cargar_datos_dev`. Revisa el resumen y el artefacto `evidencia-dev-<sha>`. Registra el
   SHA y el ID del workflow antes de declarar la integración exitosa.

Si un environment no está configurado, el CD **omite** el despliegue con un aviso. Eso no
cuenta como éxito de carga.

## Seguridad
`.env`, `*.pem` y `data/` están en `.gitignore`. Las acciones están fijadas por SHA, el CI
no recibe secretos y los mensajes de error se sanitizan antes de escribirse en CONTROL.
