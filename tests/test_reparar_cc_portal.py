"""Pruebas de scripts/reparar_cc_portal.js con portal y Oracle simulados. Datos ficticios.

No abre navegador, no consulta el portal ni Oracle, y solo escribe en una carpeta temporal.
"""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from src import validacion_nombre
from tests.pdf_ficticio import cobertura, crear_pdf

RAIZ_PROYECTO = Path(__file__).resolve().parents[1]
OTRA = "ZAMBRANO VERA LUISA"
PERSONAL = ("PEREZ", "GOMEZ", "ZAMBRANO", "LUISA", "MUNOZ", "TORRE", "1700000")


def _sha(ruta: Path) -> str:
    return hashlib.sha256(ruta.read_bytes()).hexdigest()


@unittest.skipUnless(shutil.which("node") and shutil.which("pdftotext"), "requiere node y pdftotext")
class RepararCcPortal(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="prueba_reparar_"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.repo = self.tmp / "repo"
        self.portal = self.tmp / "portal"
        self.portal.mkdir()
        self.lista: list[Path] = []
        (RAIZ_PROYECTO / "logs").mkdir(exist_ok=True)  # el script escribe ahí su bitácora
        self.logs_antes = set((RAIZ_PROYECTO / "logs").glob("*"))
        self.addCleanup(self._limpiar_logs)

    def _limpiar_logs(self):
        logs = RAIZ_PROYECTO / "logs"
        if not logs.exists():
            return
        for ruta in set(logs.glob("*")) - self.logs_antes:
            shutil.rmtree(ruta, ignore_errors=True) if ruta.is_dir() else ruta.unlink()
        for tramite in ("9000001", "9000002", "9000003", "9000004", "9000005"):
            shutil.rmtree(logs / "backup_cc_reemplazados" / tramite, ignore_errors=True)

    def _cc_malo(self, tramite: str, cedula: str, archivo: str = "CC.pdf") -> Path:
        """Un CC archivado con el nombre de otra persona y la cédula pedida (el defecto que se repara)."""
        carpeta = self.repo / "HSP01" / tramite
        carpeta.mkdir(parents=True, exist_ok=True)
        ruta = crear_pdf(carpeta / archivo, cobertura(OTRA, cedula), como_portal=True)
        self.lista.append(ruta)
        return ruta

    def _portal_responde(self, cedula: str, nombres: list):
        for n, nombre in enumerate(nombres, start=1):
            crear_pdf(self.portal / f"{cedula}_{n}.pdf", cobertura(nombre, cedula), como_portal=True)

    def _ejecutar(self, *extra, **entorno):
        lista = self.tmp / "lista.txt"
        lista.write_text("\n".join(str(p) for p in self.lista) + "\n", encoding="utf-8")
        env = {
            **os.environ,
            "PORTAL_SIMULADO_DIR": str(self.portal),
            "COBERTURA_PYTHON_BIN": str(RAIZ_PROYECTO / "tests" / "python_simulado.sh"),
            "PYTHON_REAL": sys.executable,
            **entorno,
        }
        r = subprocess.run(
            ["node", "-r", "./tests/descargador_simulado.js", "scripts/reparar_cc_portal.js", "--aplicar",
             "--lista", str(lista), "--raiz", str(self.repo), "--desde", "2099-01-01", "--pausa", "0", *extra],
            cwd=RAIZ_PROYECTO, env=env, capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(r.returncode, 0, r.stderr[-800:])
        registros = [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]
        consultas = json.loads((self.portal / "consultas.json").read_text())
        return registros, consultas, r

    def _nombre(self, ruta: Path) -> str:
        return validacion_nombre.nombre_en_pdf(ruta)

    def test_reemplaza_solo_si_el_nombre_corresponde(self):
        a = self._cc_malo("9000001", "1700000001")  # 1.ª consulta: otra persona; 2.ª: la correcta
        b = self._cc_malo("9000002", "1700000002")  # el portal siempre devuelve otra persona
        c = self._cc_malo("9000003", "1700000003", "CC_02.pdf")  # correcta a la primera (referencia de REFERENTES)
        d = self._cc_malo("9000004", "1700000004")  # sin nombre de referencia
        self._portal_responde("1700000001", [OTRA, "PEREZ GOMEZ JUAN CARLOS"])
        self._portal_responde("1700000002", [OTRA])
        self._portal_responde("1700000003", ["DE LA TORRE RUIZ ANA LUCIA"])
        self._portal_responde("1700000004", ["LOPEZ SALAZAR EVA"])
        sha_b = _sha(b)

        registros, consultas, r = self._ejecutar()
        por_archivo = {}
        for reg in registros:
            por_archivo.setdefault(Path(reg["archivo"]), []).append(reg)

        # a: un rechazo y luego reemplazo
        self.assertEqual([x["estado"] for x in por_archivo[a]], ["PDF_NOMBRE_NO_COINCIDE", "REEMPLAZADO"])
        self.assertEqual(por_archivo[a][0]["nombre_puntaje"], 0.0)
        self.assertEqual(por_archivo[a][1]["intentos_nombre"], 2)
        self.assertEqual(self._nombre(a), "PEREZ GOMEZ JUAN CARLOS")
        self.assertEqual(consultas["consultas"]["1700000001"], 2)

        # b: 1 consulta + 3 reintentos, no se reemplaza y el viejo queda intacto
        self.assertEqual([x["estado"] for x in por_archivo[b]], ["PDF_NOMBRE_NO_COINCIDE"] * 4 + ["FALLIDO"])
        self.assertEqual([x["intento"] for x in por_archivo[b][:4]], [1, 2, 3, 4])
        self.assertEqual([x.get("mismo_nombre_que_intento_anterior") for x in por_archivo[b][:4]], [None, True, True, True])
        self.assertEqual(_sha(b), sha_b)
        self.assertEqual(consultas["consultas"]["1700000002"], 4)
        self.assertEqual(sorted(p.name for p in b.parent.iterdir()), ["CC.pdf"], "no debe quedar el provisional")

        # c y d: reemplazo directo
        self.assertEqual([x["estado"] for x in por_archivo[c]], ["REEMPLAZADO"])
        self.assertEqual((por_archivo[c][0]["nombre_fuente"], por_archivo[c][0]["nombre_puntaje"]), ("REFERENTES", 1.0))
        self.assertEqual([x["estado"] for x in por_archivo[d]], ["REEMPLAZADO"])
        self.assertEqual(por_archivo[d][0]["nombre_resultado"], "SIN_REFERENCIA")
        self.assertIsNone(por_archivo[d][0]["nombre_puntaje"])

        self.assertIn('"nombre_no_coincide":1', r.stderr)
        self.assertIn('"nombre_sin_validar":1', r.stderr)
        self.assertIn('"reemplazados":3', r.stderr)

        # Los registros nuevos no llevan nombres ni cédulas.
        nuevos = json.dumps([x for x in registros if x["estado"] == "PDF_NOMBRE_NO_COINCIDE"])
        for palabra in PERSONAL:
            self.assertNotIn(palabra, nuevos)

    def test_reintenta_al_final_las_que_fallaron(self):
        a = self._cc_malo("9000001", "1700000001")  # 1.ª consulta: PDF sin logos; 2.ª: la correcta
        b = self._cc_malo("9000002", "1700000002")  # siempre otra persona: no se reintenta al final
        crear_pdf(self.portal / "1700000001_1.pdf", cobertura("PEREZ GOMEZ JUAN CARLOS", "1700000001"), como_portal=False)
        crear_pdf(self.portal / "1700000001_2.pdf", cobertura("PEREZ GOMEZ JUAN CARLOS", "1700000001"), como_portal=True)
        self._portal_responde("1700000002", [OTRA])
        registros, consultas, r = self._ejecutar("--reintentos-al-final", "2", "--pausa-reintento", "0")
        estados_a = [(x["estado"], x.get("ronda", 1)) for x in registros if Path(x["archivo"]) == a]
        self.assertEqual(estados_a, [("FALLIDO", 1), ("REEMPLAZADO", 2)])
        self.assertEqual(self._nombre(a), "PEREZ GOMEZ JUAN CARLOS")
        self.assertEqual([x.get("ronda", 1) for x in registros if Path(x["archivo"]) == b and x["estado"] == "FALLIDO"], [1])
        self.assertIn('"recuperados_en_reintento":1', r.stderr)

    def test_sin_reintentos_se_comporta_como_antes(self):
        a = self._cc_malo("9000001", "1700000001")
        crear_pdf(self.portal / "1700000001_1.pdf", cobertura("PEREZ GOMEZ JUAN CARLOS", "1700000001"), como_portal=False)
        crear_pdf(self.portal / "1700000001_2.pdf", cobertura("PEREZ GOMEZ JUAN CARLOS", "1700000001"), como_portal=True)
        registros, _, _ = self._ejecutar()
        self.assertEqual([x["estado"] for x in registros if Path(x["archivo"]) == a], ["FALLIDO"])

    def test_sin_validador_no_se_reemplaza(self):
        a = self._cc_malo("9000005", "1700000001")
        self._portal_responde("1700000001", ["PEREZ GOMEZ JUAN CARLOS"])
        sha = _sha(a)
        registros, _, _ = self._ejecutar(ORACLE_SIMULADO_FALLA="1")
        self.assertEqual([x["estado"] for x in registros], ["FALLIDO"])
        self.assertIn("no se pudo validar el nombre (RuntimeError)", registros[0]["error"])
        self.assertEqual(_sha(a), sha)

    def test_reintentos_configurables(self):
        self._cc_malo("9000002", "1700000002")
        self._portal_responde("1700000002", [OTRA])
        registros, consultas, _ = self._ejecutar(COBERTURA_NOMBRE_REINTENTOS="1")
        self.assertEqual([x["estado"] for x in registros], ["PDF_NOMBRE_NO_COINCIDE"] * 2 + ["FALLIDO"])
        self.assertEqual(consultas["consultas"]["1700000002"], 2)


if __name__ == "__main__":
    unittest.main()
