#!/usr/bin/env python3
"""Valida que el nombre impreso en un PDF de cobertura corresponde a la persona consultada.

Lo usa scripts/reparar_cc_portal.js (Node no tiene acceso a Oracle). Misma regla que el worker
(src/validacion_nombre.py). Solo ejecuta SELECT en Oracle y no modifica el PDF.

Uso:
    python scripts/validar_nombre_pdf.py --pdf /ruta/archivo.pdf --cedula 1700000001 --tramite 1234567

Imprime UNA línea JSON, sin nombres ni cédulas:
    {"decision": "ACEPTAR"|"RECHAZAR", "nombre_resultado": "...", "nombre_puntaje": 0.97, "nombre_fuente": "...",
     "umbral": 0.8, "reintentos": 3, "huella_nombre": "9f2c...", "nombre_motivo": "", "nombre_puntaje_otra": null}
`nombre_motivo` dice por qué se rechaza: PUNTAJE_BAJO, OTRA_PERSONA_DEL_TRAMITE (se parece más a otra
persona del trámite) o IGUAL_A_CONSULTA_ANTERIOR (mismo nombre que --huella-anterior).
`huella_nombre` resume el nombre impreso para saber si dos intentos trajeron el mismo nombre. Es para
compararla en memoria: quien llame NO debe escribirla en logs.

Código de salida: 0 = ACEPTAR, 4 = RECHAZAR, 5 = no se pudo validar (Oracle o argumentos; JSON con "error_type").
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

SALIDA_ACEPTAR = 0
SALIDA_RECHAZAR = 4
SALIDA_ERROR = 5


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pdf", required=True)
    parser.add_argument("--cedula", required=True)
    parser.add_argument("--tramite", default="")
    parser.add_argument(
        "--huella-anterior",
        default="",
        help="huella_nombre del último PDF aceptado, solo si fue de OTRA cédula (mismo nombre = rechazo)",
    )
    args = parser.parse_args()

    try:
        from dotenv import load_dotenv

        load_dotenv(Path(os.environ.get("COBERTURA_PROJECT_ROOT") or PROJECT_ROOT) / ".env")
    except Exception:
        pass

    from src import validacion_nombre as vn

    cfg = vn.cargar_config()
    base = {"umbral": cfg.umbral_aceptar, "reintentos": cfg.reintentos, "activa": cfg.activa}
    if not cfg.activa:  # COBERTURA_VALIDAR_NOMBRE=0
        print(json.dumps({**base, "decision": vn.ACEPTAR, "nombre_resultado": "VALIDACION_DESACTIVADA"}))
        return SALIDA_ACEPTAR
    try:
        pdf = Path(args.pdf)
        if not pdf.is_file():
            raise FileNotFoundError("no existe el PDF")
        cedula = args.cedula.strip()
        tramite = args.tramite.strip() if args.tramite.strip().isdigit() else ""
        usuario = os.environ.get("ORACLE_AUTO_USER", "").strip()
        clave = os.environ.get("ORACLE_AUTO_PASSWORD", "").strip()
        if not usuario or not clave:
            raise RuntimeError("faltan ORACLE_AUTO_USER / ORACLE_AUTO_PASSWORD")
        referencias = vn.obtener_referencias(
            usuario, clave, [cedula], dig_tramite=tramite, incluir_personas_del_tramite=True
        )
    except Exception as exc:
        print(json.dumps({**base, "decision": None, "error_type": exc.__class__.__name__}))
        return SALIDA_ERROR

    otras = [ref for c, ref in referencias.items() if c != cedula]
    comparacion, huella = vn.validar_pdf(
        pdf, referencias.get(cedula), cfg, otras=otras, huella_anterior=args.huella_anterior.strip()
    )
    decision = vn.decidir(comparacion, cfg)
    print(json.dumps({**base, "decision": decision, **comparacion.para_log(), "huella_nombre": huella}))
    return SALIDA_ACEPTAR if decision == vn.ACEPTAR else SALIDA_RECHAZAR


if __name__ == "__main__":
    sys.exit(main())
