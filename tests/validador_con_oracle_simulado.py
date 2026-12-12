"""Ejecuta scripts/validar_nombre_pdf.py con Oracle simulado (referencias ficticias). Solo para pruebas.

Se usa como COBERTURA_PYTHON_BIN a través de tests/python_simulado.sh: recibe la ruta del validador real y
sus argumentos.
"""

import os
import runpy
import sys

from src import validacion_nombre as vn

REFERENCIAS = {
    "1700000001": vn.Referencia.de_pacientes("PEREZ", "GOMEZ", "JUAN", "CARLOS"),
    "1700000002": vn.Referencia.de_pacientes("MUÑOZ", "PEÑA", "MARÍA", "JOSÉ"),
    "1700000003": vn.Referencia.de_referentes("Ana Lucía De la Torre Ruiz"),
    # 1700000004: sin referencia
}


def referencias_simuladas(usuario, clave, cedulas, dig_tramite="", timeout_segundos=30, **_):
    if os.environ.get("ORACLE_SIMULADO_FALLA") == "1":
        raise RuntimeError("Oracle simulado caído")
    return {c: REFERENCIAS[c] for c in cedulas if c in REFERENCIAS}


vn.obtener_referencias = referencias_simuladas
os.environ.setdefault("ORACLE_AUTO_USER", "ficticio")
os.environ.setdefault("ORACLE_AUTO_PASSWORD", "ficticio")
validador = sys.argv[1]
sys.argv = sys.argv[1:]
runpy.run_path(validador, run_name="__main__")
