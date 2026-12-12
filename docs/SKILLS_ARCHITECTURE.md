# Arquitectura de skills del repositorio
Propuesta de catálogo para agentes de programación; no son skills instaladas. Cada directorio futuro `.agents/skills/<nombre>/SKILL.md` tendrá frontmatter name/description, entradas, procedimiento, salidas, pruebas y límites. Referenciar documentos maestros, no duplicar reglas.

| Skill | Responsabilidad | Evidencia |
|---|---|---|
| arquitectura-helios | ADR, topología y compatibilidad | matriz de capacidades |
| generacion-matricula | CSV y manifiesto reproducible | hash y pytest |
| ingesta-bronze | carga append-only y reintentos | conciliación |
| transformacion-silver | tipado, reglas y deduplicación | fixtures |
| modelamiento-gold | estrella y agregados | tests de grano |
| control-auditoria | ejecución y pasos | vistas CONTROL |
| calidad-datos | pruebas y bloqueo publicación | resultados JSON |
| orquestacion-dagster | assets, schedule y sensor | validación definiciones |
| monitoreo-streamlit | KPIs y trazabilidad | prueba lectura |
| infraestructura-helios | workspace, red y permisos | plan o manifiesto |
| cicd-github | CI/CD y environments | workflow validado |
| seguridad-datos | secretos, TLS y permisos | checklist |

Orden: arquitectura → generador → ingesta → silver → gold → calidad → orquestación → monitoreo → despliegue. Cada skill debe leer AGENTS.md, ejecutar pruebas locales y documentar cambios; detenerse ante credenciales faltantes o acción destructiva. No afirmar despliegue sin evidencia.
