# Proyecto Elecciones Generales al Parlamento — 29 de Noviembre de 2026

Repositorio estructurado para el análisis comparativo, minería de datos y desarrollo de pequeñas aplicaciones y herramientas interactivas basadas en los programas electorales de los partidos clave en España y Galicia para las elecciones del **29-N de 2026**.

---

## 1. Estructura del Proyecto

```text
Elecciones 2026/
├── README.md                           # Documentación central y guía del repositorio
│
├── programas/                          # Programas electorales desglosados (MD y JSON)
│   ├── psoe/                           # PSOE (Pedro Sánchez)
│   │   ├── programa_psoe_29N_2026.md
│   │   └── programa_psoe_29N_2026.json
│   ├── pp/                             # PP (Alberto Núñez Feijóo)
│   │   ├── programa_pp_29N_2026.md
│   │   └── programa_pp_29N_2026.json
│   ├── frente_amplio/                  # Frente Amplio (Ada Colau)
│   │   ├── programa_frente_amplio_29N_2026.md
│   │   └── programa_frente_amplio_29N_2026.json
│   ├── vox/                            # VOX (Santiago Abascal)
│   │   ├── programa_vox_29N_2026.md
│   │   └── programa_vox_29N_2026.json
│   ├── podemos/                        # Podemos (Irene Montero)
│   │   ├── programa_podemos_29N_2026.md
│   │   └── programa_podemos_29N_2026.json
│   └── bng/                            # BNG (Néstor Rego / Ana Pontón)
│       ├── programa_bng_29N_2026.md
│       └── programa_bng_29N_2026.json
│
├── data/                               # Datos consolidados para alimentar aplicaciones
│   ├── partidos.json                   # Fichas técnicas, candidatos, colores y lemas
│   ├── comparativa_tematica.json       # Cruce de medidas por 8 ejes estratégicos
│   ├── banco_100_dilemas.json          # Catálogo de 100 dilemas político-morales ponderados
│   └── meta_propuestas.json            # 30 Meta-propuestas sintetizadas con pesos (-100 a +100)
│
├── comparativas/                       # Informes y tablas comparativas en Markdown
│   ├── matriz_comparativa_ejes.md      # Matriz comparativa tabular detallada
│   └── meta_propuestas_y_pesos.md      # Estudio de solapamientos, graduación y pesos de las 30 meta-propuestas
│
└── apps/                               # Aplicaciones interactivas
    ├── atlas_meta_propuestas_29N.html  # "El Telar de los Programas": Partitura editorial y rueda artística de meta-propuestas
    ├── juego_electoral_29N.html        # Versión 2.0 (principal): 100 dilemas, ejes Económico y Ético-Moral
    ├── juego_electoral_v2.html         # Copia explícita de la Versión 2.0
    ├── juego_electoral_v1.html         # Versión 1.0 preservada (24 medidas programáticas y eje territorial)
    ├── comparador_electoral_29N.html   # Buscador y comparador temático por filtros
    └── matriz_visual_interactiva.html  # Visualizador dinámico (Radar 8D, Brújula 2D, Heatmap y Duelos)
```

---

## 2. Partidos y Candidaturas Incluidas

1. **PSOE** (*Partido Socialista Obrero Español*): Candidato a la Presidencia: **Pedro Sánchez**. Lema: *«Avanzar con certezas y proteger lo que importa»*. Foco en avales/préstamos ICO de 50.000 € para vivienda, jornada de 36h en 2030, blindaje de pensiones al IPC y continuidad del diálogo territorial.
2. **PP** (*Partido Popular*): Candidato a la Presidencia: **Alberto Núñez Feijóo**. Documento: *«La Reconstrucción Nacional»* (249 medidas). Foco en auditoría en 100 días, exención de IRPF a jóvenes (18-35) en su primer año, 1.000.000 de viviendas liberando suelo y desalojo de okupas en 24h.
3. **Frente Amplio** (*Sumar, IU, Comuns, Más Madrid y aliados*): Candidata a la Presidencia: **Ada Colau**. Lema: *«Un voto como una casa»*. Foco en la emergencia habitacional (1% del PIB para parque público, contratos indefinidos de alquiler), jornada laboral de 32h, jubilación a los 65 años y 10.000 M€ en impuestos a banca y grandes patrimonios.
4. **VOX**: Candidato a la Presidencia: **Santiago Abascal**. Documento: *«Es sentido común»* (115 medidas). Foco en la «Prioridad Nacional», militarización fronteriza, deportación inmediata de extranjeros en situación irregular, IRPF simplificado al 15%/25%, desalojo exprés en 24h y recentralización de Sanidad y Educación.
5. **Podemos**: Candidata a la Presidencia: **Irene Montero**. Plataforma: *pazcasaytrabajo.es*. Lema: *«Paz, casa y trabajo»*. Foco en la rebaja forzosa del 40% en alquileres, SMI a 1.800 €/mes, semana de 30 horas, tope de precios de alimentos y salida de España de la OTAN con cierre de bases militares de Rota y Morón.
6. **BNG** (*Bloque Nacionalista Galego*): Portavoz Nacional: **Ana Pontón** / Cabeza de lista por A Coruña: **Néstor Rego**. Lema: *«¡Agora con máis forza! Galicia decide en Madrid»*. Foco en el rescate y supresión inmediata de peajes de la AP-9 y AP-53, concierto económico propio para Galicia, tarifa eléctrica gallega (descuento del 30-50%) y red de trenes de cercanías.

---

## 3. Ejes Temáticos Analizados

1. **Vivienda y Alquiler**: Precios máximos, parque público, alquiler turístico, okupación e incentivos.
2. **Fiscalidad e Impuestos**: Modelos de IRPF, tributación de beneficios extraordinarios a banca/energéticas, SOCIMIs e IVA.
3. **Empleo, Jornada y Salarios**: Cuantía del SMI, reducción semanal de la jornada laboral e indemnización por despido.
4. **Agenda Galicia y Modelo Territorial**: Autopista AP-9, red ferroviaria de proximidad, modelo autonómico, plurinacionalidad y concierto económico.
5. **Energía y Transición Ecológica**: Modelo renovable, nuclear, comunidades energéticas y tarifa eléctrica gallega.
6. **Servicios Públicos**: Sanidad pública vs conciertos privados, listas de espera, ratios sanitarias y gratuidad 0-3 años.
7. **Seguridad, Inmigración y Fronteras**: Política fronteriza, arraigo, seguridad ciudadana, incompatibilidades y CGPJ.
8. **Política Exterior y Defensa**: Papel en la OTAN, Unión Europea, gasto militar y posición ante el conflicto en Oriente Próximo.

---

## 4. Aplicaciones Interactivas Creadas

1. **Juego Electoral "A Ciegas"**: [juego_electoral_29N.html](apps/juego_electoral_29N.html)
   * **Test gamificado de 15 preguntas** con escala Likert de 5 puntos (desde *Muy de acuerdo* hasta *Totalmente en desacuerdo*).
   * **Propuestas a ciegas**: Reinterpretación neutral de medidas reales de los programas sin nombres de partidos.
   * **Puntuación ponderada y proporcional**: Si una medida es compartida o apoyada parcialmente por varias fuerzas, suma proporcionalmente a todas.
   * **Efectos interactivos**: Sintetizador de audio nativo (Web Audio API), animación de confeti, podio de afinidad porcentual, brújula política 2D con ubicación personalizada y desglose posterior de qué partido propuso realmente cada medida.

2. **Visualizador Dinámico de Afinidades y Divergencias**: [matriz_visual_interactiva.html](apps/matriz_visual_interactiva.html)
   * **Radar Multidimensional 8D**: Perfil de cada partido con 8 vectores estratégicos y conmutador individual interactivo.
   * **Brújula Política 2D (Compass)**: Eje Económico (Intervención vs Mercado) y Eje Territorial (Centralismo vs Soberanismo Gallego).
   * **Matriz de Coincidencias (Heatmap)**: Tabla cruzada de porcentajes de afinidad con modal explicativo de convergencias y líneas rojas.
   * **Espectros Temáticos con Marcadores**: Barras de gradiente para temas calientes (Vivienda, Peajes de la AP-9, Fiscalidad, etc.).
   * **Comparador Cara a Cara (Duelo)**: Selector doble con medidor de compatibilidad y puntos de encuentro vs fricciones.

2. **Buscador y Comparador Temático**: [comparador_electoral_29N.html](apps/comparador_electoral_29N.html)
   * Permite filtrar por partido, filtrar por eje temático y buscar en tiempo real cualquier palabra clave (ej. *AP-9*, *alquiler*, *SMI*, *pensiones*, *OTAN*).
