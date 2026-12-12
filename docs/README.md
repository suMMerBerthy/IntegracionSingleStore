# matricula-singlestore
Paquete de especificaciones Markdown para migrar el diseño de matrícula universitaria sintética a SingleStore Helios. No incluye aplicación ejecutable ni infraestructura desplegada.

Comenzar por ARQUITECTURA_SINGLESTORE_HELIOS.md; consultar arquitectura.md y diccionario_datos.md; seguir INTEGRACION_GITHUB_SINGLESTORE.md, GITHUB_SINGLESTORE_SECRETS_VARIABLES.md y DEPLOYMENT.md. DATA_QUALITY, DATA_LINEAGE, DATA_STANDARDS y SECURITY definen controles. AGENTS y SKILLS_ARCHITECTURE orientan implementación.

Fuentes: los cinco MD originales de Snowflake entregados por el usuario. Las métricas históricas no son resultados Helios. Decisiones nuevas: ocho bases lógicas/físicas propuestas, carga Python por lotes, hash SHA256, fecha desconocida 1000-01-01, validación estricta y conciliación sin doble conteo. Pendiente comprobar capacidades, permisos, adaptador dbt, Terraform y rendimiento en cuenta real.
