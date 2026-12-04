# Proyecto 2: Marvel — Grafo de Superhéroes

Análisis de la red de co-apariciones del Universo Marvel con **Apache Spark (PySpark)**,
usando RDDs y DataFrames para encontrar a los superhéroes más y menos populares y
calcular los **grados de separación** entre dos personajes con **BFS**.

**Materia:** Manejo masivo de datos (IDIA221)

## Integrantes

| Nombre | Aportación |
|---|---|
| María Fernanda Rosales Sánchez| Estructura del proyecto, README, descarga de datos y Actividad 2 |
| Amayrani Guadalupe Perusquia Gutiérrez | Funciones comunes (`utils.py`) y Actividad 3 (BFS) |
|  Eduardo Hernández Trejo | Actividad 1 y notebook ejecutado |

## Dataset

Red de co-apariciones de Marvel ([josepgarcia/datos/superhero](https://github.com/josepgarcia/datos/tree/main/superhero)):

- `Marvel+Names` (19,428 líneas): diccionario `ID "Nombre"`. Ej: `5306 "SPIDER-MAN/PETER PAR"`
- `Marvel+Graph` (6,589 líneas): cada línea es un cómic; el primer ID es el protagonista y los
  siguientes son los superhéroes que aparecen con él.

Los datos **no se suben al repositorio**; se descargan con `descargar_datos.sh`.

## Estructura

```
proyecto2-marvel/
├── README.md
├── requirements.txt
├── descargar_datos.sh              # descarga el dataset a DATOS/superhero/
├── Proyecto2_Marvel.ipynb          # ENTREGABLE: procedimiento paso a paso con salidas
└── src/                            # mismas actividades como scripts de Python
    ├── utils.py                    # sesión de Spark, rutas relativas, carga de datos
    ├── actividad1_mas_popular.py   # flatMap -> map -> reduceByKey -> top/sortBy
    ├── actividad2_menos_popular.py # DataFrames: filter + join (+ mínimo dinámico)
    └── actividad3_grados_separacion.py  # BFS iterativo con RDDs
```

## Requisitos (Ubuntu)

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk python3-venv python3-pip wget
```

## Instalación

```bash
cd proyecto2-marvel
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
bash descargar_datos.sh
```

## Ejecución

### Opción 1: Notebook (para la presentación en clase)

```bash
source venv/bin/activate
jupyter notebook Proyecto2_Marvel.ipynb
```

En Jupyter: menú **Kernel → Restart & Run All** (o ejecutar celda por celda con `Shift + Enter`).

### Opción 2: Scripts

Desde la raíz del proyecto (con el entorno virtual activado):

```bash
python3 src/actividad1_mas_popular.py
python3 src/actividad2_menos_popular.py
python3 src/actividad3_grados_separacion.py
```

La Actividad 3 acepta otros héroes por ID o por nombre:

```bash
python3 src/actividad3_grados_separacion.py --origen 5306 --destino "HULK"
```

## Exportar el notebook a PDF

Opción A (desde Jupyter): **File → Print Preview** y en el navegador *Imprimir → Guardar como PDF*.

Opción B (terminal, requiere LaTeX):

```bash
sudo apt install -y texlive-xetex texlive-fonts-recommended texlive-plain-generic pandoc
jupyter nbconvert --to pdf Proyecto2_Marvel.ipynb
```

## Actividades

### Actividad 1: El Superhéroe Más Popular
Se cuenta cada aparición de cada ID en `Marvel+Graph` (como protagonista o acompañante):
`flatMap` separa los IDs, `map` crea pares `(ID, 1)` y `reduceByKey` suma. Con `top` se obtiene
el más popular y con `sortBy` el Top 10, que se cruza con `Marvel+Names`. El conteo completo se
guarda en `resultados/` para la Actividad 2.

### Actividad 2: El Superhéroe Menos Popular
Se cargan los nombres y los conteos como **DataFrames**, se filtra `count == 1`, se hace `join`
por `id` y se imprime la lista. **Extra:** se calcula el mínimo real con `agg(min)` y se filtra
por ese valor de forma dinámica.

### Actividad 3: Grados de Separación (BFS)
Cada nodo es `(id, (vecinos, distancia, estado, padre))`. El héroe inicial empieza con distancia 0;
en cada iteración los nodos de la frontera emiten a sus vecinos `distancia + 1` (`flatMap`) y
`reduceByKey` conserva la menor distancia y el estado más avanzado. Se repite hasta alcanzar al
objetivo y se reconstruye el camino siguiendo los padres.

## Autoevaluación

- [x] Sin rutas absolutas: todo es relativo a la carpeta del proyecto (`src/utils.py`).
- [x] Lectura correcta de `Marvel+Names` y `Marvel+Graph`.
- [x] Se verificó que el superhéroe más popular tiene sentido (ver salidas del notebook).
