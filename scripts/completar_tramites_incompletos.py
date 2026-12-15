#!/usr/bin/env python3
"""Devuelve a pendiente (DIG_COBERTURA 'S' -> 'N') los trámites que la auditoría nocturna encontró
marcados como hechos pero incompletos, para que el generador automático los complete.

Por qué vive aquí y no en el auditor: el auditor de coberturas solo lee (Oracle y PDFs). Quien escribe
en Oracle es este proyecto, con la misma función segura que usa el generador
(src.oracle_jdbc.actualizar_cobertura_por_tramite_valor).

Qué trámites toma (de los reportes de la auditoría nocturna de HOY, tramites.csv):
  - DIG_COBERTURA = 'S' según la auditoría, y
  - les falta al menos una cobertura (faltantes > 0) o alguna tiene fecha equivocada (fecha_distinta > 0),
  - y su veredicto no es SIN_CARPETA (sin carpeta en el repositorio no hay dónde copiar).

Protecciones:
  - Solo cambia S -> N: si en Oracle ya no está en S, no lo toca (solo_si_actual="S").
  - Solo con la auditoría de hoy (hora de Ecuador); nunca con un resultado viejo.
  - Tope por noche (--tope, 200 por defecto), primero el mes más reciente.
  - Como mucho --max-veces (2) por trámite: si sigue incompleto, queda para una persona.
  - No toca trámites cuyas coberturas se borraron a mano desde el visor (registro de subidas del visor,
    acciones de borrado sobre CC*.pdf): pudo ser a propósito. Si ese registro no se puede leer, no
    cambia nada.
  - Sin --aplicar solo simula (no escribe en Oracle).
  - Por pantalla y en el resumen solo hay conteos; el detalle por trámite (solo números de trámite)
    queda en logs/completar_incompletos_<fecha>.jsonl.

Uso:
  venv/bin/python scripts/completar_tramites_incompletos.py              # simulación
  venv/bin/python scripts/completar_tramites_incompletos.py --aplicar    # cambia Oracle
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

ECUADOR = timezone(timedelta(hours=-5))
NOCTURNA = Path(os.environ.get("COMPLETAR_NOCTURNA_DIR", "/data_nuevo/auditor_salida/nocturna"))
VISOR_DB = Path(os.environ.get("COMPLETAR_VISOR_DB", "/data_nuevo/repo_grande/data/datos/_audit/uploads_audit.sqlite"))
REGISTRO_DB = PROJECT_ROOT / "logs" / "completar_incompletos.sqlite"
ACCIONES_BORRADO = ("delete", "quarantine_bulk_delete")


def ahora_ecuador() -> datetime:
    return datetime.now(ECUADOR)


def reportes_de_hoy(nocturna: Path, hoy: str) -> list[Path]:
    """Carpetas de reporte que lista ultimo_resumen.txt, solo si es de hoy y está completo."""
    resumen = nocturna / "ultimo_resumen.txt"
    try:
        texto = resumen.read_text(encoding="utf-8")
    except OSError:
        return []
    lineas = texto.splitlines()
    if not lineas or hoy not in lineas[0] or "Resultado:" not in texto:
        return []
    reportes = []
    for linea in lineas:
        linea = linea.strip()
        if linea.startswith("Reporte: "):
            p = Path(os.path.normpath(linea[len("Reporte: "):].strip()))
            if p.parent.parent == nocturna and re.fullmatch(r"\d{6}", p.parent.name) and (p / "tramites.csv").is_file():
                reportes.append(p)
    return reportes


def candidatos(reportes: list[Path]) -> list[dict]:
    salida = []
    for rep in reportes:
        with open(rep / "tramites.csv", encoding="utf-8-sig", newline="") as f:
            for r in csv.DictReader(f, delimiter=";"):
                tramite = (r.get("tramite") or "").strip()
                if not tramite.isdigit():
                    continue
                if (r.get("dig_cobertura") or "").strip().upper() != "S" or r.get("veredicto") == "SIN_CARPETA":
                    continue
                faltan = int(r.get("faltantes") or 0)
                fecha = int(r.get("fecha_distinta") or 0)
                if faltan > 0 or fecha > 0:
                    salida.append({"tramite": tramite, "periodo": rep.parent.name, "faltantes": faltan,
                                   "fecha_distinta": fecha, "carpeta": r.get("carpeta") or ""})
    # Primero el mes más reciente; dentro del mes, en orden de trámite.
    salida.sort(key=lambda c: (-int(c["periodo"]), int(c["tramite"])))
    return salida


def borrados_a_mano(carpetas: dict[str, str], visor_db: Path) -> set[str]:
    """Trámites con algún CC*.pdf borrado desde el visor. Lanza error si no se puede leer el registro."""
    conn = sqlite3.connect(f"file:{visor_db}?mode=ro", uri=True, timeout=30)
    try:
        marcas = ",".join("?" for _ in ACCIONES_BORRADO)
        filas = conn.execute(
            f"SELECT DISTINCT folder_path FROM uploads_audit WHERE filename LIKE 'CC%' AND action IN ({marcas})",
            ACCIONES_BORRADO,
        ).fetchall()
    finally:
        conn.close()
    por_nombre = {Path(str(fp or "")).name for (fp,) in filas}
    return {t for t in carpetas if t in por_nombre}


def registro() -> sqlite3.Connection:
    REGISTRO_DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(REGISTRO_DB)
    conn.execute("CREATE TABLE IF NOT EXISTS devoluciones (tramite TEXT PRIMARY KEY, veces INTEGER NOT NULL, ultima TEXT NOT NULL)")
    return conn


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--aplicar", action="store_true", help="cambiar Oracle (sin esto solo simula)")
    ap.add_argument("--tope", type=int, default=int(os.environ.get("COMPLETAR_TOPE", "200")))
    ap.add_argument("--max-veces", type=int, default=int(os.environ.get("COMPLETAR_MAX_VECES", "2")))
    args = ap.parse_args()

    momento = ahora_ecuador()
    hoy = momento.strftime("%Y-%m-%d")
    reportes = reportes_de_hoy(NOCTURNA, hoy)
    resumen = {"modo": "APLICAR" if args.aplicar else "SIMULACION", "auditorias": [r.parent.name for r in reportes],
               "incompletos": 0, "borrados_a_mano": 0, "ya_devueltos_max": 0, "fuera_de_tope": 0,
               "devueltos": 0, "ya_no_estaban_en_S": 0, "errores": 0}
    if not reportes:
        resumen["nota"] = "No hay auditoría completa de hoy; no se cambia nada."
        return terminar(resumen, momento, [])

    lista = candidatos(reportes)
    resumen["incompletos"] = len(lista)
    try:
        manuales = borrados_a_mano({c["tramite"]: c["carpeta"] for c in lista}, VISOR_DB)
    except Exception as exc:  # sin el registro del visor no se puede saber qué se borró a propósito
        resumen["nota"] = f"No se pudo leer el registro del visor ({type(exc).__name__}); no se cambia nada."
        return terminar(resumen, momento, [], codigo=1)

    reg = registro()
    veces = dict(reg.execute("SELECT tramite, veces FROM devoluciones").fetchall())
    elegidos, detalle = [], []
    for c in lista:
        t = c["tramite"]
        if t in manuales:
            resumen["borrados_a_mano"] += 1
            detalle.append({"tramite": t, "periodo": c["periodo"], "resultado": "OMITIDO_BORRADO_A_MANO"})
        elif veces.get(t, 0) >= args.max_veces:
            resumen["ya_devueltos_max"] += 1
            detalle.append({"tramite": t, "periodo": c["periodo"], "resultado": "OMITIDO_YA_DEVUELTO", "veces": veces[t]})
        elif len(elegidos) >= max(0, args.tope):
            resumen["fuera_de_tope"] += 1
        else:
            elegidos.append(c)

    if args.aplicar and elegidos:
        from dotenv import load_dotenv
        from src.oracle_jdbc import actualizar_cobertura_por_tramite_valor
        load_dotenv(PROJECT_ROOT / ".env")
        usuario = os.environ.get("ORACLE_AUTO_USER", "").strip()
        clave = os.environ.get("ORACLE_AUTO_PASSWORD", "").strip()
        if not usuario or not clave:
            resumen["nota"] = "Faltan ORACLE_AUTO_USER u ORACLE_AUTO_PASSWORD en .env; no se cambia nada."
            return terminar(resumen, momento, detalle, codigo=1)
        for c in elegidos:
            t = c["tramite"]
            try:
                res = actualizar_cobertura_por_tramite_valor(usuario, clave, t, "N", solo_si_actual="S")
            except Exception as exc:
                res = {"ok": False, "error": type(exc).__name__}
            if res.get("ok") and res.get("verified"):
                resumen["devueltos"] += 1
                reg.execute(
                    "INSERT INTO devoluciones (tramite, veces, ultima) VALUES (?, 1, ?) "
                    "ON CONFLICT(tramite) DO UPDATE SET veces = veces + 1, ultima = excluded.ultima",
                    (t, momento.isoformat(timespec="seconds")),
                )
                reg.commit()
                detalle.append({"tramite": t, "periodo": c["periodo"], "resultado": "DEVUELTO_A_N",
                                "faltantes": c["faltantes"], "fecha_distinta": c["fecha_distinta"]})
            elif res.get("omitido"):
                resumen["ya_no_estaban_en_S"] += 1
                detalle.append({"tramite": t, "periodo": c["periodo"], "resultado": "OMITIDO_YA_NO_ESTA_EN_S"})
            else:
                resumen["errores"] += 1
                detalle.append({"tramite": t, "periodo": c["periodo"], "resultado": "ERROR",
                                "error": str(res.get("error") or "")[:200]})
    else:
        for c in elegidos:
            detalle.append({"tramite": c["tramite"], "periodo": c["periodo"], "resultado": "SE_DEVOLVERIA"})
        resumen["devueltos"] = 0
        resumen["se_devolverian"] = len(elegidos)
    reg.close()
    return terminar(resumen, momento, detalle, codigo=1 if resumen["errores"] else 0)


def terminar(resumen: dict, momento: datetime, detalle: list, codigo: int = 0) -> int:
    marca = momento.strftime("%Y%m%d_%H%M%S")
    log = PROJECT_ROOT / "logs" / f"completar_incompletos_{marca}.jsonl"
    try:
        with open(os.open(log, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600), "w", encoding="utf-8") as f:
            f.write(json.dumps({"ts": momento.isoformat(timespec="seconds"), "resumen": resumen}, ensure_ascii=False) + "\n")
            for d in detalle:
                f.write(json.dumps(d, ensure_ascii=False) + "\n")
    except OSError:
        pass
    # Resumen corto para el bot de Telegram (solo conteos).
    texto = [f"Devolución a pendiente — {momento:%Y-%m-%d %H:%M} (hora de Guayaquil)", f"Modo: {resumen['modo']}"]
    if resumen.get("nota"):
        texto.append(resumen["nota"])
    else:
        texto += [
            f"Trámites hechos pero incompletos: {resumen['incompletos']}",
            f"Devueltos a pendiente: {resumen['devueltos']}" + (f" (se devolverían {resumen['se_devolverian']})" if "se_devolverian" in resumen else ""),
            f"No tocados: borrados a mano en el visor {resumen['borrados_a_mano']} · ya devueltos 2 veces {resumen['ya_devueltos_max']} · "
            f"fuera del tope {resumen['fuera_de_tope']} · ya no estaban en S {resumen['ya_no_estaban_en_S']} · errores {resumen['errores']}",
        ]
    try:
        destino = NOCTURNA / "ultima_devolucion.txt"
        with open(os.open(destino, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
            f.write("\n".join(texto) + "\n")
    except OSError:
        pass
    print("\n".join(texto))
    return codigo


if __name__ == "__main__":
    sys.exit(main())
