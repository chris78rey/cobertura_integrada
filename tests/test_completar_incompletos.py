"""Pruebas de scripts/completar_tramites_incompletos.py con archivos ficticios. No toca Oracle."""
import importlib.util
import sqlite3
import tempfile
import unittest
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("completar", RAIZ / "scripts" / "completar_tramites_incompletos.py")
completar = importlib.util.module_from_spec(spec)
spec.loader.exec_module(completar)

CABECERA = "periodo;tipo;tramite;dig_cobertura;faltantes;fecha_distinta;veredicto;carpeta\n"


class Completar(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="prueba_completar_"))
        self.noct = self.tmp / "nocturna"
        self.rep = self.noct / "202611" / "20261215_093029"
        self.rep.mkdir(parents=True)
        (self.rep / "tramites.csv").write_text(CABECERA + "".join([
            "202611;CEX;9000001;S;1;0;FALTA_DEPENDIENTE;/r/CEX11/9000001\n",   # sí
            "202611;CEX;9000002;S;0;1;CON_ERRORES;/r/CEX11/9000002\n",         # sí (fecha)
            "202611;CEX;9000003;X;3;0;MARCADO_FALLO;/r/CEX11/9000003\n",       # no: en X
            "202611;CEX;9000004;S;0;0;OK;/r/CEX11/9000004\n",                  # no: completo
            "202611;CEX;9000005;S;2;0;SIN_CARPETA;/r/CEX11/9000005\n",         # no: sin carpeta
            "202611;CEX;9000006;N;1;0;PENDIENTE;/r/CEX11/9000006\n",           # no: pendiente
        ]), encoding="utf-8")

    def _resumen(self, fecha, completo=True):
        (self.noct / "ultimo_resumen.txt").write_text(
            f"Auditoría nocturna de coberturas — {fecha} 04:30 (hora de Guayaquil)\nPeriodos: 202611\n"
            f"  Reporte: {self.rep}\n" + ("Resultado: completa.\n" if completo else ""), encoding="utf-8")

    def test_solo_la_auditoria_de_hoy_y_completa(self):
        self._resumen("2026-12-15")
        self.assertEqual(completar.reportes_de_hoy(self.noct, "2026-12-15"), [self.rep])
        self.assertEqual(completar.reportes_de_hoy(self.noct, "2026-12-16"), [])
        self._resumen("2026-12-15", completo=False)
        self.assertEqual(completar.reportes_de_hoy(self.noct, "2026-12-15"), [])

    def test_elige_solo_hechos_incompletos_o_con_fecha_mal(self):
        self.assertEqual([c["tramite"] for c in completar.candidatos([self.rep])], ["9000001", "9000002"])

    def test_borrados_a_mano_en_el_visor(self):
        db = self.tmp / "visor.sqlite"
        conn = sqlite3.connect(db)
        conn.execute("CREATE TABLE uploads_audit (folder_path TEXT, filename TEXT, action TEXT)")
        conn.executemany("INSERT INTO uploads_audit VALUES (?,?,?)", [
            ("/r/CEX11/9000001", "CC_02.pdf", "quarantine_bulk_delete"),
            ("/r/CEX11/9000002", "PI.pdf", "delete"),       # no es cobertura
            ("/r/CEX11/9000002", "CC.pdf", "upload"),       # no es borrado
        ])
        conn.commit(); conn.close()
        self.assertEqual(completar.borrados_a_mano({"9000001": "", "9000002": ""}, db), {"9000001"})

    def test_sin_registro_del_visor_es_error(self):
        with self.assertRaises(Exception):
            completar.borrados_a_mano({"9000001": ""}, self.tmp / "no_existe.sqlite")


if __name__ == "__main__":
    unittest.main()
