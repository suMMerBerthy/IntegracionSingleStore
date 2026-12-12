# GitHub Actions: variables y secretos
Crear environments dev y prod en Settings → Environments; limitar prod a main y exigir aprobación cuando esté disponible. En cada environment configurar:

| Nombre | Tipo | Valor |
|---|---|---|
| SINGLESTORE_HOST | Variable | Endpoint SQL del workspace |
| SINGLESTORE_PORT | Variable | 3306 (confirmar) |
| SINGLESTORE_USER | Variable | Usuario de servicio del entorno |
| SINGLESTORE_DATABASE_PREFIX | Variable | MATRICULA |
| SINGLESTORE_SSL_MODE | Variable | VERIFY_IDENTITY (interpretado por la aplicación) |
| SINGLESTORE_WORKSPACE_ID | Variable | ID del workspace |
| SINGLESTORE_PASSWORD | Secret | Contraseña SQL |
| SINGLESTORE_SSL_CA | Secret opcional | PEM CA si se requiere |
| SINGLESTORE_API_KEY | Secret opcional | Solo workflow de infraestructura |

No reutilizar secretos Snowflake. Configurar firewall para runner autorizado; no abrir acceso global. CI de PR no recibe secretos. CD utiliza environment prod, permisos contents: read, concurrency por entorno, sin imprimir variables sensibles. Rotar credenciales y probar conexión TLS. `.env` local fuera de Git; `.env.example` solo placeholders. Estado: pendiente de configuración.
