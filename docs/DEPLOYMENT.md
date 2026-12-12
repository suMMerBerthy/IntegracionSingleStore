# Despliegue y operación
## Secuencia
- `uv sync --locked` (después de generar y versionar lockfile); `uv run ruff check .`; `uv run pytest`.
- Aprovisionar workspace y bases; validar TLS, permisos y versión. Terraform plan/validate solo si proveedor comprobado; si no, portal/API y manifiesto de recursos.
- Aplicar DDL idempotente con migraciones numeradas y registro de checksum. Probar primero DEV.
- Generar CSV con `--filas 10000 --semilla 42`; cargar por lotes; ejecutar SQL/dbt validado; verificar CONTROL y GOLD. Luego prueba de millón.
- Validar definiciones Dagster, activar schedule lunes 07:00 Lima y evitar concurrencia. Ejecutar Streamlit con usuario lectura.
- CD prod requiere aprobación y backup/estrategia de recuperación. No TRUNCATE BRONZE ni ejecutar full-refresh destructivo sin autorización.
## Recuperación
Fallo de carga: reintentar misma identidad y verificar hashes. Fallo SILVER/GOLD: marcar corrida FALLIDO, bloquear publicación y reconstruir desde BRONZE; restaurar versión anterior si corresponde. No asumir transacción DDL entre bases. Registrar evidencia y tiempos. Comandos son objetivos del repositorio futuro, no ejecución realizada.
