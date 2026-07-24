# Laboratorio 5 - Pipeline de análisis de datos con Prefect y Gráficos

## Descripción

Este proyecto implementa un pipeline de análisis de datos utilizando **Prefect** para automatizar el flujo de trabajo.

El pipeline realiza las siguientes tareas:

- Carga la base de datos.
- Limpia los datos.
- Transforma las variables.
- Genera un resumen estadístico.
- Crea una visualización.
- Guarda automáticamente los resultados.

---

## Estructura del proyecto

```
Lab_5/
│
├── data/
│   └── est_gr.csv
│
├── output/
│   ├── resumen_estudiantes.csv
│   └── grafico_estudiantes.png
│
├── src/
│   └── graf.lab.py
│
├── requirements.txt
├── README.md
└── .gitignore
```

---

## Requisitos

- Python 3.11 o superior
- Prefect
- Pandas
- Matplotlib
- Seaborn

---

## Instalación

Crear un entorno virtual:

```bash
python -m venv .venv
```

Activar el entorno:

### Windows

```powershell
.venv\Scripts\Activate.ps1
```

Instalar dependencias:

```bash
pip install -r requirements.txt
```

---

## Ejecución

Desde la carpeta principal del proyecto ejecutar:

```bash
python src/graf.lab.py
```

---

## Resultados

El programa genera automáticamente:

- `output/resumen_estudiantes.csv`
- `output/grafico_estudiantes.png`

---

## Tecnologías utilizadas

- Python
- Prefect
- Pandas
- Matplotlib
- Seaborn

---

## Autor

Andrés Parada Hernández