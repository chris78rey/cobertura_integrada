// Sustituye scripts/generate_pdf_original.js en las pruebas de reparar_cc_portal.js: no abre navegador ni
// consulta el portal. "Descarga" los PDFs ficticios de PORTAL_SIMULADO_DIR/<cédula>_<n>.pdf, donde n es el
// número de consulta de esa cédula (si no existe, repite el último). Uso: node -r ./tests/descargador_simulado.js ...
const fs = require("fs");
const path = require("path");

const real = path.resolve(__dirname, "..", "scripts", "generate_pdf_original.js");
const dir = process.env.PORTAL_SIMULADO_DIR;
const consultas = {};
let navegadoresCerrados = 0;

class Descargador {
  async descargar(cedula) {
    consultas[cedula] = (consultas[cedula] || 0) + 1;
    let n = consultas[cedula];
    while (n > 1 && !fs.existsSync(path.join(dir, `${cedula}_${n}.pdf`))) n -= 1;
    return fs.readFileSync(path.join(dir, `${cedula}_${n}.pdf`));
  }
  async cerrar() {
    navegadoresCerrados += 1;
    fs.writeFileSync(path.join(dir, "consultas.json"), JSON.stringify({ consultas, navegadoresCerrados }));
  }
}

const pdfCompleto = (buf) => buf.length >= 1000 && buf.subarray(0, 5).toString("latin1") === "%PDF-";
const contarImagenes = (buf) => (buf.toString("latin1").match(/\/Subtype\s*\/Image\b/g) || []).length;

require.cache[real] = { id: real, filename: real, loaded: true, exports: { Descargador, pdfCompleto, contarImagenes } };
