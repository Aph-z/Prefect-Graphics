import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from sklearn.decomposition import PCA
from sklearn.preprocessing import StandardScaler
from pathlib import Path
from prefect import flow, task


@task
def cargar_datos(ruta: str) -> pd.DataFrame:
    """Carga la base de estudiantes desde un archivo CSV."""
    return pd.read_csv(ruta)


@task
def limpiar_datos(datos: pd.DataFrame) -> pd.DataFrame:
    """Elimina registros sin calificación u horas de estudio."""
    datos_limpios = datos.copy()

    datos_limpios["calificacion"] = pd.to_numeric(
        datos_limpios["calificacion"],
        errors="coerce"
    )

    datos_limpios["horas_estudio"] = pd.to_numeric(
        datos_limpios["horas_estudio"],
        errors="coerce"
    )

    datos_limpios = datos_limpios.dropna(
        subset=["calificacion", "horas_estudio"]
    )

    return datos_limpios


@task
def transformar_datos(datos: pd.DataFrame) -> pd.DataFrame:
    """Crea una variable derivada."""
    datos_transformados = datos.copy()

    datos_transformados["indice_estudio"] = (
        datos_transformados["calificacion"]
        / (datos_transformados["horas_estudio"] + 1)
    )

    return datos_transformados


@task
def generar_resumen(datos: pd.DataFrame) -> pd.DataFrame:
    """Genera estadísticas agrupadas por asistencia."""
    resumen = (
        datos.groupby("asistencia", observed=False)
        .agg(
            calificacion_promedio=("calificacion", "mean"),
            horas_promedio=("horas_estudio", "mean"),
            cantidad_estudiantes=("id", "count")
        )
        .reset_index()
    )

    Path("output").mkdir(exist_ok=True)

    resumen.to_csv(
        "output/resumen_estudiantes.csv",
        index=False
    )

    return resumen

@task
def crear_visualizacion(datos: pd.DataFrame) -> str:
    """Crea y guarda un gráfico de dispersión."""
    ruta_salida = Path("output/grafico_estudiantes.png")

    ruta_salida.parent.mkdir(exist_ok=True)

    plt.figure(figsize=(8, 5))

    sns.scatterplot(
        data=datos,
        x="horas_estudio",
        y="calificacion",
        hue="asistencia",
        size="edad",
        sizes=(40, 200),
        alpha=0.7
    )

    plt.title(
        "Horas de estudio y calificación",
        fontweight="bold"
    )
    plt.xlabel("Horas de estudio")
    plt.ylabel("Calificación")
    plt.tight_layout()
    plt.savefig(ruta_salida, dpi=300)
    plt.close()

    return str(ruta_salida)


@flow(name="Análisis de estudiantes")
def pipeline_estudiantes(
    ruta: str = "data/est_gr.csv"
) -> pd.DataFrame:
    """Coordina todo el flujo de análisis."""
    datos_raw = cargar_datos(ruta)
    datos_limpios = limpiar_datos(datos_raw)
    datos_transformados = transformar_datos(datos_limpios)

    resumen = generar_resumen(datos_transformados)
    crear_visualizacion(datos_transformados)

    return resumen


if __name__ == "__main__":
    resultado = pipeline_estudiantes()
    print(resultado)