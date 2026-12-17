"""Configuracion y tiempos de las consultas a las APIs."""

from functools import wraps
from os import getenv
from time import perf_counter


def api_timeout(default):
    """Devuelve el tiempo de espera en segundos para la API que se esta consultando."""
    value = getenv("TIDES_API_TIMEOUT_SECONDS", str(default))
    if not value.isdecimal() or not 1 <= int(value) <= 300:
        raise ValueError("El timeout de la API tiene que ser un entero entre 1 y 300 segundos.")
    return int(value)


def medir_tiempo(func):
    """Muestra cuanto tardo la funcion, incluso si fallo la consulta."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        """Ejecuta la funcion y deja el tiempo en el log sin mostrar los parametros."""
        start = perf_counter()
        try:
            return func(*args, **kwargs)
        finally:
            print(f"{func.__name__} tardo {perf_counter() - start:.2f} segundos", flush=True)

    return wrapper
