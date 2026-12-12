# Integración GitHub ↔ SingleStore Helios
1. Crear workspace DEV en portal Helios y obtener endpoint SQL. Crear PROD separado si presupuesto permite; documentar aislamiento alternativo.
2. Crear cuatro bases por entorno con administrador. Crear usuario de pipeline y usuario de dashboard de solo lectura; aplicar permisos mínimos por base. No otorgar administración global.
3. Autorizar red del equipo/runner y configurar TLS. Instalar `uv`, Python 3.11 y dependencias bloqueadas. Configurar `.env` según documento de secretos.
4. Probar conexión con PyMySQL: `ssl_verify_cert=True`, `ssl_verify_identity=True`, CA confiable, timeout; ejecutar `SELECT VERSION()` y `SET time_zone = '+00:00'`. No registrar contraseña.
5. Ejecutar migraciones DDL versionadas, generar 10 mil registros, cargar BRONZE y validar conteos. Ejecutar transformaciones y calidad. Confirmar reintento idempotente.
6. Crear repositorio privado propuesto `matricula-singlestore`, subir código sin CSV ni secretos. Configurar environments y proteger main.
7. CI: PR a main, ruff, pytest, parse dbt si habilitado. CD: push main o manual, aprobación prod, conexión, migraciones, pruebas de esquema, despliegue de modelos. No generar datos en PROD automáticamente. Si no hay datos, validar estructura sin simular éxito de carga.
8. Registrar SHA de commit, ID de workflow, resultados y evidencia de conexión sin secretos. Verificar primera ejecución antes de declarar integración exitosa.

Referencias para validación: https://docs.singlestore.com/ y https://docs.github.com/actions . Estado: ningún paso remoto ejecutado.
