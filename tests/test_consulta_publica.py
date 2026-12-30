import unittest
from datetime import datetime

from scripts import consulta_publica as cp

AHORA = datetime(2026, 12, 30, 12, 0)
LINEAS = [
    "100|202612|2026-12-01|S|N|7|",
    "101|202612|2026-12-01|S|N||",
    "102|202612|2026-12-29|S|N||",
    "103|202611|2026-11-30|S|N||",
    "104|202612|2026-12-01|S|S||2026-12-27",
    "105|202612|2026-12-01|N|N||",
    "106|202612|2026-12-01|S|X||",
]


class ConsultaPublica(unittest.TestCase):
    def setUp(self):
        self.foto = cp.armar_foto(LINEAS, 1.0, AHORA)

    def test_orden_igual_al_worker(self):
        pos = {t: v[2] for t, v in self.foto["tramites"].items() if v[2]}
        self.assertEqual(pos, {102: 1, 101: 2, 100: 3, 103: 4})

    def test_estados(self):
        est = {t: v[0] for t, v in self.foto["tramites"].items()}
        self.assertEqual((est[104], est[105], est[106]), ("GENERADA", "SIN_PLANILLAR", "REVISION"))

    def test_fecha_del_rango_es_la_del_ultimo(self):
        _, texto = cp.pagina(self.foto, "100", "102", AHORA, False)
        self.assertIn("No antes del 02/01/2027", texto)
        self.assertIn("Faltan 3 de 3", texto)

    def test_ritmo_cero_no_inventa_fecha(self):
        _, texto = cp.pagina(cp.armar_foto(LINEAS, 0, AHORA), "100", "102", AHORA, False)
        self.assertIn("Sin fecha estimada", texto)

    def test_entradas_invalidas(self):
        for d, h in (("abc", "1"), ("1", "999999"), ("²", ""), ('"><script>', "")):
            codigo, texto = cp.pagina(self.foto, d, h, AHORA, False)
            self.assertEqual(codigo, 400)
            self.assertNotIn("<script>", texto)

    def test_lista_generadas(self):
        _, texto = cp.pagina(self.foto, "100", "104", AHORA, False)
        self.assertIn("ya generados (1)", texto)
        self.assertIn("<tr><td>104<td>01/12/2026<td>27/12/2026</tr>", texto)

    def test_por_fecha(self):
        codigo, texto = cp.pagina(self.foto, "", "", AHORA, False, "2026-12-01")
        self.assertEqual(codigo, 200)
        self.assertIn("Atenciones del 01/12/2026", texto)
        self.assertIn("Faltan 2 de 5", texto)
        for mala in ("2026-13-40", '"><script>'):
            codigo, texto = cp.pagina(self.foto, "", "", AHORA, False, mala)
            self.assertEqual(codigo, 400)
            self.assertNotIn("<script>", texto)

    def test_sin_datos(self):
        self.assertEqual(cp.pagina(None, "", "", AHORA, False)[0], 503)
        self.assertIn("no hay trámites en las planillas", cp.pagina(self.foto, "900", "", AHORA, False)[1])


if __name__ == "__main__":
    unittest.main()
