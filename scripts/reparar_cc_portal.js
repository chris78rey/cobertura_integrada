#!/usr/bin/env node
// Repara CC*.pdf descargados del portal (react-pdf) que quedaron mal (ver LECCIONES_APRENDIDAS.md):
//   - "sin_imagenes": sin escudo/logos (react-pdf no pudo bajar las imágenes con el portal saturado).
//   - "lista": PDFs indicados en --lista (uno por línea), p. ej. los que salieron con los datos de la
//     persona de la consulta ANTERIOR y la cédula nueva (caché del portal con la misma fecha).
//
// Para cada uno:
//   1. lee del propio PDF la cédula y la "Fecha de Cobertura" con que se consultó (pdftotext);
//   2. vuelve a descargar el PDF del portal con la MISMA cédula y fecha (página recién cargada);
//   3. verifica que el nuevo sea un PDF completo, con 3 imágenes y la misma cédula/fecha;
//   3b. verifica que el NOMBRE impreso corresponde a la persona (scripts/validar_nombre_pdf.py, que
//       consulta el nombre de referencia en Oracle con SELECT). La cédula impresa no prueba nada: sale del
//       formulario. Si el nombre no coincide: navegador nuevo y reintento (COBERTURA_NOMBRE_REINTENTOS,
//       3 por defecto); si sigue igual, NO se reemplaza y queda como FALLIDO (se puede volver a correr);
//   4. respalda el viejo en logs/backup_cc_reemplazados/<trámite>/<run_id>_reparacion/ y lo reemplaza
//      (escritura atómica). No toca Oracle ni otros archivos de la carpeta.
//
// Uso:
//   node scripts/reparar_cc_portal.js [--lista archivo.txt]          # simulación: solo lista
//   node scripts/reparar_cc_portal.js --aplicar [--lista archivo.txt] [--limite 20] [--desde 2026-11-18]
//        [--raiz /data_nuevo/repo_grande/data/datos] [--pausa 1500]
//        [--creado-antes 2026-11-28T20:17:21Z] [--minutos 570]
//        [--reintentos-al-final 2] [--pausa-reintento 10]
// Los "sin_imagenes" se detectan solos (idempotente). Con --creado-antes se omiten los PDF cuya fecha de
// creación ya es posterior (regenerados por el worker corregido): así la misma lista se puede correr
// varias noches seguidas. --minutos deja de tomar PDFs nuevos pasado ese tiempo; SIGTERM/SIGINT también
// terminan ordenadamente después del PDF en curso.
// --reintentos-al-final N: al terminar la lista vuelve a intentar las que fallaron (portal lento, sin
// respuesta, «Servicio no disponible», sin logos...), hasta N rondas más, esperando --pausa-reintento
// minutos (10 por defecto) antes de cada ronda. No reintenta las que fallaron por el nombre (las debe ver
// una persona) ni las que no tienen cédula/fecha legibles. Sin la opción se comporta como siempre.

const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { execFileSync, spawnSync } = require("child_process");
const { Descargador, pdfCompleto, contarImagenes } = require("./generate_pdf_original");

const PROJECT_ROOT = path.resolve(__dirname, "..");
const CC_REGEX = /^CC(?:_\d{2})?\.pdf$/;
const IMAGENES_ESPERADAS = 3;
const MESES = {
  january: 1, february: 2, march: 3, april: 4, may: 5, june: 6,
  july: 7, august: 8, september: 9, october: 10, november: 11, december: 12,
  enero: 1, febrero: 2, marzo: 3, abril: 4, mayo: 5, junio: 6, julio: 7, agosto: 8,
  septiembre: 9, setiembre: 9, octubre: 10, noviembre: 11, diciembre: 12,
};

function parseArgs(argv) {
  const args = {};
  for (let i = 2; i < argv.length; i += 1) {
    const key = argv[i];
    if (!key.startsWith("--")) continue;
    const next = argv[i + 1];
    if (next === undefined || next.startsWith("--")) args[key.slice(2)] = "1";
    else {
      args[key.slice(2)] = next;
      i += 1;
    }
  }
  return args;
}

const sha256 = (buf) => crypto.createHash("sha256").update(buf).digest("hex");
const esperar = (ms) => new Promise((r) => setTimeout(r, ms));
const ahora = () => new Date().toISOString();

function* recorrer(dir) {
  let entradas;
  try {
    entradas = fs.readdirSync(dir, { withFileTypes: true });
  } catch (_) {
    return;
  }
  for (const e of entradas) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) yield* recorrer(p);
    else if (e.isFile() && CC_REGEX.test(e.name)) yield p;
  }
}

// Fecha de creación del PDF (ms) según pdfinfo; NaN si no se puede leer.
function fechaCreacion(pdfPath) {
  try {
    const info = execFileSync("pdfinfo", ["-isodates", pdfPath], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
    const m = info.match(/^CreationDate:\s*(\S+)/m);
    return m ? Date.parse(m[1]) : NaN;
  } catch (_) {
    return NaN;
  }
}

function pythonBin() {
  const propio = String(process.env.COBERTURA_PYTHON_BIN || "").trim();
  if (propio) return propio;
  for (const rel of [".venv/bin/python", "venv/bin/python"]) {
    const p = path.join(PROJECT_ROOT, rel);
    if (fs.existsSync(p)) return p;
  }
  return "python3";
}

// Valida el nombre impreso contra el de referencia de Oracle (misma regla que el worker).
// Devuelve el JSON del validador: {decision: "ACEPTAR"|"RECHAZAR"|null, nombre_puntaje, nombre_resultado,
// nombre_fuente, reintentos, umbral, huella_nombre, error_type}. No contiene nombres ni cédulas.
// huellaAnterior: huella del último PDF aceptado, solo si fue de OTRA cédula (mismo nombre = rechazo).
function validarNombre(pdfPath, cedula, tramite, huellaAnterior = "") {
  const r = spawnSync(
    pythonBin(),
    [
      path.join(__dirname, "validar_nombre_pdf.py"), "--pdf", pdfPath, "--cedula", cedula, "--tramite", tramite,
      ...(huellaAnterior ? ["--huella-anterior", huellaAnterior] : []),
    ],
    { encoding: "utf8", timeout: 120000, stdio: ["ignore", "pipe", "ignore"] },
  );
  const linea = String(r.stdout || "").trim().split("\n").filter(Boolean).pop() || "";
  try {
    return JSON.parse(linea);
  } catch (_) {
    return { decision: null, error_type: r.error ? r.error.code || "ERROR_AL_EJECUTAR" : `SALIDA_${r.status}` };
  }
}

function textoPdf(pdfPath) {
  return execFileSync("pdftotext", ["-layout", pdfPath, "-"], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
}

// true si alguna fila de la cobertura dice "Servicio no disponible".
function servicioNoDisponible(texto) {
  return /servicio\s+no\s+disponible/i.test(String(texto || ""));
}

// Cédula, fecha (YYYY-MM-DD) y nombre con los que se generó el PDF.
function datosConsulta(texto) {
  const lineas = texto.split("\n").map((l) => l.trim());
  const i = lineas.findIndex((l) => /CONSULTA DE COBERTURA/.test(l));
  const nombre = i >= 0 ? lineas.slice(i + 1).find((l) => l) || "" : "";
  const ced = texto.match(/Identificaci[oó]n:\s*(\d{10})/);
  const fec = texto.match(/Seguro de Salud:\s*(\d{1,2})\s+([A-Za-zÁÉÍÓÚáéíóú]+)\s+(\d{4})/);
  if (!ced || !fec) return null;
  const mes = MESES[fec[2].toLowerCase()];
  if (!mes) return null;
  const fecha = `${fec[3]}-${String(mes).padStart(2, "0")}-${fec[1].padStart(2, "0")}`;
  return { cedula: ced[1], fecha, nombre };
}

function candidato(p, motivo) {
  const st = fs.statSync(p);
  const buf = fs.readFileSync(p);
  if (!buf.includes("react-pdf")) return null; // solo PDFs del portal
  return { path: p, motivo, imagenes: contarImagenes(buf), mode: st.mode & 0o777, mtimeMs: st.mtimeMs };
}

function buscarCandidatos(raiz, desdeMs, listaPath) {
  const porRuta = new Map();
  if (listaPath) {
    for (const linea of fs.readFileSync(listaPath, "utf8").split("\n")) {
      const p = linea.trim();
      if (!p || !CC_REGEX.test(path.basename(p)) || !fs.existsSync(p)) continue;
      const c = candidato(path.resolve(p), "lista");
      if (c) porRuta.set(c.path, c);
    }
  }
  for (const p of recorrer(raiz)) {
    if (porRuta.has(p) || fs.statSync(p).mtimeMs < desdeMs) continue;
    const c = candidato(p, "sin_imagenes");
    if (c && c.imagenes < IMAGENES_ESPERADAS) porRuta.set(p, c);
  }
  return [...porRuta.values()].sort((a, b) => a.path.localeCompare(b.path));
}

async function descargarConEspera(d, cedula, fecha, maxEsperas = 6) {
  for (let i = 0; ; i += 1) {
    try {
      return await d.descargar(cedula, fecha.split("-").reverse().join("-"));
    } catch (error) {
      // Límite de consultas del portal: esperar lo que pide y reintentar.
      if (error.exitCode === 3 && i < maxEsperas) {
        const s = Number((error.extra || {}).retry_after_seconds || 135);
        console.error(`[${ahora()}] límite del portal; esperando ${s}s`);
        await esperar(s * 1000);
        continue;
      }
      throw error;
    }
  }
}

async function main() {
  const args = parseArgs(process.argv);
  const raiz = path.resolve(args.raiz || "/data_nuevo/repo_grande/data/datos");
  const desdeMs = Date.parse(`${args.desde || "2026-11-18"}T00:00:00`);
  const aplicar = args.aplicar === "1";
  const limite = Number(args.limite || 0);
  const pausa = Number(args.pausa || 1500);
  const creadoAntesMs = args["creado-antes"] ? Date.parse(args["creado-antes"]) : NaN;
  if (args["creado-antes"] && Number.isNaN(creadoAntesMs)) throw new Error("--creado-antes inválido");
  const rondas = 1 + Math.max(0, Math.floor(Number(args["reintentos-al-final"] || 0)) || 0);
  const pausaRondaMs = Math.max(0, Number(args["pausa-reintento"] ?? 10)) * 60000;
  const finMs = Number(args.minutos || 0) > 0 ? Date.now() + Number(args.minutos) * 60000 : Infinity;
  let detener = false;
  for (const sig of ["SIGTERM", "SIGINT"]) process.on(sig, () => { detener = true; });
  const runId = new Date().toISOString().replace(/[-:]/g, "").replace(/\..*/, "").replace("T", "_");

  const incompletos = buscarCandidatos(raiz, desdeMs, args.lista);
  const porMotivo = {};
  for (const c of incompletos) porMotivo[c.motivo] = (porMotivo[c.motivo] || 0) + 1;
  console.error(`[${ahora()}] ${incompletos.length} CC a reparar ${JSON.stringify(porMotivo)} (raíz ${raiz})`);

  const logPath = path.join(PROJECT_ROOT, "logs", `reparar_cc_portal_${runId}.jsonl`);
  const registrar = (obj) => {
    const linea = JSON.stringify({ ts: ahora(), run_id: runId, aplicar, ...obj });
    fs.appendFileSync(logPath, `${linea}\n`);
    console.log(linea);
  };

  const d = aplicar ? new Descargador({ timeoutMs: 90000 }) : null;
  // Nombre (huella, solo en memoria) y cédula del último PDF aceptado: el mismo nombre con otra cédula se rechaza.
  let ultimoAceptado = { huella: "", cedula: "" };
  const cache = new Map(); // (cédula|fecha) -> ruta ya regenerada, para CC repetidos (sin guardar PDFs en memoria)
  const resumen = {
    encontrados: incompletos.length, reemplazados: 0, datos_cambiaron: 0, simulados: 0, fallidos: 0, ya_regenerados: 0,
    nombre_no_coincide: 0, nombre_sin_validar: 0,
  };
  let procesados = 0;
  resumen.recuperados_en_reintento = 0;
  let cola = incompletos;
  let cortar = false;
  try {
   for (let ronda = 1; ronda <= rondas && cola.length && !cortar; ronda += 1) {
    const fallidosRonda = [];
    if (ronda > 1) {
      console.error(`[${ahora()}] ronda ${ronda} de ${rondas}: se reintentan ${cola.length} que fallaron; espera de ${pausaRondaMs / 60000} min`);
      const finEspera = Date.now() + pausaRondaMs;
      while (Date.now() < finEspera && !detener && Date.now() < finMs) await esperar(5000);
    }
    for (const item of cola) {
      if (limite && procesados >= limite) { cortar = true; break; }
      if (detener || Date.now() >= finMs) {
        console.error(`[${ahora()}] fin de la ventana de trabajo; se continúa en la próxima corrida`);
        cortar = true;
        break;
      }
      if (!Number.isNaN(creadoAntesMs) && !(fechaCreacion(item.path) < creadoAntesMs)) {
        resumen.ya_regenerados += 1;
        continue;
      }
      procesados += 1;
      if (procesados % 100 === 0) console.error(`[${ahora()}] avance ${JSON.stringify(resumen)}`);
      const tramite = path.basename(path.dirname(item.path));
      const base = { archivo: item.path, tramite, motivo: item.motivo, imagenes_antes: item.imagenes, ...(ronda > 1 ? { ronda } : {}) };
      let datos;
      try {
        datos = datosConsulta(textoPdf(item.path));
      } catch (error) {
        datos = null;
      }
      if (!datos) {
        resumen.fallidos += 1;
        registrar({ ...base, estado: "SIN_DATOS", error: "no se pudo leer cédula/fecha del PDF" });
        continue;
      }
      if (!aplicar) {
        resumen.simulados += 1;
        registrar({ ...base, ...datos, estado: "SIMULADO" });
        continue;
      }
      const tmpCheck = path.join(path.dirname(item.path), `.${path.basename(item.path)}.nuevo.part`);
      try {
        const clave = `${datos.cedula}|${datos.fecha}`;
        let nuevo;
        let datosNuevo;
        let validacion;
        let huellaAnterior = "";
        for (let intento = 1; ; intento += 1) {
          nuevo = intento === 1 && cache.has(clave) ? fs.readFileSync(cache.get(clave)) : null;
          if (!nuevo) {
            nuevo = await descargarConEspera(d, datos.cedula, datos.fecha);
            await esperar(pausa);
          }
          if (!pdfCompleto(nuevo)) throw new Error("PDF nuevo incompleto (%%EOF)");
          if (contarImagenes(nuevo) < IMAGENES_ESPERADAS) throw new Error("PDF nuevo sigue sin imágenes");
          fs.writeFileSync(tmpCheck, nuevo, { mode: item.mode });
          let textoNuevo = "";
          try {
            textoNuevo = textoPdf(tmpCheck);
            datosNuevo = datosConsulta(textoNuevo);
          } catch (_) {
            datosNuevo = null;
          }
          if (!datosNuevo || datosNuevo.cedula !== datos.cedula || datosNuevo.fecha !== datos.fecha) {
            throw new Error("PDF nuevo no coincide en cédula/fecha");
          }
          // El portal no pudo consultar a alguna institución (IESS, ISSFA, ISSPOL): ese PDF no sirve
          // como cobertura y además sale sin nombre. No se reemplaza; se reintenta en otra corrida.
          if (servicioNoDisponible(textoNuevo)) {
            throw new Error("el portal respondió «Servicio no disponible» en alguna institución");
          }

          validacion = validarNombre(
            tmpCheck, datos.cedula, tramite,
            ultimoAceptado.cedula !== datos.cedula ? ultimoAceptado.huella : "",
          );
          validacion.intento = intento;
          if (validacion.decision === "ACEPTAR") break;
          if (validacion.decision !== "RECHAZAR") {
            // Sin validación no se reemplaza: el CC viejo queda como está y se reintenta en otra corrida.
            throw new Error(`no se pudo validar el nombre (${validacion.error_type || "sin respuesta"})`);
          }
          const intentosMaximos = 1 + Math.max(0, Number(validacion.reintentos) || 0);
          // mismo_nombre...: el portal devolvió el mismo nombre con un navegador nuevo (no es mezcla con la consulta anterior).
          registrar({
            ...base,
            estado: "PDF_NOMBRE_NO_COINCIDE",
            intento,
            intentos_maximos: intentosMaximos,
            nombre_puntaje: validacion.nombre_puntaje,
            nombre_fuente: validacion.nombre_fuente,
            nombre_motivo: validacion.nombre_motivo || "",
            nombre_puntaje_otra: validacion.nombre_puntaje_otra === undefined ? null : validacion.nombre_puntaje_otra,
            umbral: validacion.umbral,
            ...(intento > 1
              ? { mismo_nombre_que_intento_anterior: !!validacion.huella_nombre && validacion.huella_nombre === huellaAnterior }
              : {}),
          });
          huellaAnterior = validacion.huella_nombre || "";
          fs.rmSync(tmpCheck, { force: true });
          if (intento >= intentosMaximos) {
            resumen.nombre_no_coincide += 1;
            throw new Error(
              `el nombre del PDF nuevo no corresponde a la persona (${validacion.nombre_motivo || "PUNTAJE_BAJO"}, puntaje ${validacion.nombre_puntaje}, ${intento} intentos)`,
            );
          }
          await d.cerrar(); // el siguiente intento abre un navegador nuevo (descargar() lo relanza)
        }
        if (validacion.nombre_puntaje === null || validacion.nombre_puntaje === undefined) resumen.nombre_sin_validar += 1;
        if (validacion.huella_nombre) ultimoAceptado = { huella: validacion.huella_nombre, cedula: datos.cedula };

        const viejo = fs.readFileSync(item.path);
        const backupDir = path.join(PROJECT_ROOT, "logs", "backup_cc_reemplazados", tramite, `${runId}_reparacion`);
        fs.mkdirSync(backupDir, { recursive: true });
        const backupPath = path.join(backupDir, path.basename(item.path));
        fs.copyFileSync(item.path, backupPath, fs.constants.COPYFILE_EXCL);
        if (sha256(fs.readFileSync(backupPath)) !== sha256(viejo)) throw new Error("respaldo no coincide");
        fs.renameSync(tmpCheck, item.path); // atómico: nunca queda un CC a medias
        cache.set(clave, item.path);
        resumen.reemplazados += 1;
        if (ronda > 1) resumen.recuperados_en_reintento += 1;
        if (datosNuevo.nombre !== datos.nombre) resumen.datos_cambiaron += 1;
        registrar({
          ...base,
          ...datos,
          estado: "REEMPLAZADO",
          nombre_despues: datosNuevo.nombre,
          datos_cambiaron: datosNuevo.nombre !== datos.nombre,
          imagenes_despues: contarImagenes(nuevo),
          nombre_resultado: validacion.nombre_resultado,
          nombre_puntaje: validacion.nombre_puntaje === undefined ? null : validacion.nombre_puntaje,
          nombre_fuente: validacion.nombre_fuente,
          intentos_nombre: validacion.intento,
          sha256_antes: sha256(viejo),
          sha256_despues: sha256(nuevo),
          backup: backupPath,
        });
      } catch (error) {
        fs.rmSync(tmpCheck, { force: true });
        resumen.fallidos += 1;
        const mensaje = String(error.message).split("\n")[0];
        registrar({ ...base, ...datos, estado: "FALLIDO", error: mensaje });
        if (!mensaje.startsWith("el nombre del PDF nuevo no corresponde")) fallidosRonda.push(item);
      }
    }
    cola = fallidosRonda;
   }
  } finally {
    if (d) await d.cerrar();
  }
  console.error(`[${ahora()}] resumen ${JSON.stringify(resumen)} log=${logPath}`);
}

// process.exit explícito: un Chromium huérfano (Descargador._recuperar fallido) mantenía vivo a node y al
// flock, y la corrida de la noche siguiente se saltaba (visto el 2026-11-29).
main().then(
  () => process.exit(0),
  (error) => {
    console.error(error.stack || error.message);
    process.exit(1);
  },
);
