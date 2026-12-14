// VISIO · App ciudadana
// Navegación entre vistas dentro del "celular" + conexión al modelo real.

(function () {
  const pantalla = document.getElementById("pantalla");
  if (!pantalla) return;

  const vistas = pantalla.querySelectorAll(".vista");
  const tabs = pantalla.querySelectorAll(".tabbar__btn");

  function irA(nombreVista) {
    vistas.forEach(v => {
      v.classList.toggle("vista--activa", v.dataset.vista === nombreVista);
      const cont = v.querySelector(".vista__contenido");
      if (cont && v.dataset.vista === nombreVista) cont.scrollTop = 0;
    });
    tabs.forEach(t => {
      t.classList.toggle("tabbar__btn--activo", t.dataset.ir === nombreVista);
    });
    pantalla.dispatchEvent(new CustomEvent("vista:cambio", { detail: { nombre: nombreVista } }));
  }

  pantalla.addEventListener("click", (e) => {
    const btn = e.target.closest("[data-ir]");
    if (!btn) return;
    const destino = btn.dataset.ir;
    if (!destino) return;
    irA(destino);
  });

  // ============ Provincias (lista fija) ============
  const PROVINCIAS = [
    // Costa
    { codigo: "esmeraldas",      nombre: "Esmeraldas" },
    { codigo: "santo_domingo",   nombre: "Santo Domingo" },
    { codigo: "manabi",          nombre: "Manabí" },
    { codigo: "los_rios",        nombre: "Los Ríos" },
    { codigo: "santa_elena",     nombre: "Santa Elena" },
    { codigo: "guayas",          nombre: "Guayas" },
    { codigo: "el_oro",          nombre: "El Oro" },
    // Sierra
    { codigo: "carchi",          nombre: "Carchi" },
    { codigo: "imbabura",        nombre: "Imbabura" },
    { codigo: "pichincha",       nombre: "Pichincha" },
    { codigo: "cotopaxi",        nombre: "Cotopaxi" },
    { codigo: "tungurahua",      nombre: "Tungurahua" },
    { codigo: "bolivar",         nombre: "Bolívar" },
    { codigo: "chimborazo",      nombre: "Chimborazo" },
    { codigo: "canar",           nombre: "Cañar" },
    { codigo: "azuay",           nombre: "Azuay" },
    { codigo: "loja",            nombre: "Loja" },
    // Oriente
    { codigo: "sucumbios",       nombre: "Sucumbíos" },
    { codigo: "orellana",        nombre: "Orellana" },
    { codigo: "napo",            nombre: "Napo" },
    { codigo: "pastaza",         nombre: "Pastaza" },
    { codigo: "morona_santiago", nombre: "Morona Santiago" },
    { codigo: "zamora_chinchipe",nombre: "Zamora Chinchipe" },
    // Insular
    { codigo: "galapagos",       nombre: "Galápagos" },
  ];

  // Mapeo código de la app → clave en riesgo.json (MAYÚSCULAS sin tildes)
  const PROV_A_JSON = {
    esmeraldas:       "ESMERALDAS",
    santo_domingo:    "SANTO DOMINGO DE LOS TSACHILAS",
    manabi:           "MANABI",
    los_rios:         "LOS RIOS",
    santa_elena:      "SANTA ELENA",
    guayas:           "GUAYAS",
    el_oro:           "EL ORO",
    carchi:           "CARCHI",
    imbabura:         "IMBABURA",
    pichincha:        "PICHINCHA",
    cotopaxi:         "COTOPAXI",
    tungurahua:       "TUNGURAHUA",
    bolivar:          "BOLIVAR",
    chimborazo:       "CHIMBORAZO",
    canar:            "CANAR",
    azuay:            "AZUAY",
    loja:             "LOJA",
    sucumbios:        "SUCUMBIOS",
    orellana:         "ORELLANA",
    napo:             "NAPO",
    pastaza:          "PASTAZA",
    morona_santiago:  "MORONA SANTIAGO",
    zamora_chinchipe: "ZAMORA CHINCHIPE",
    galapagos:        "GALAPAGOS",
  };

  // Respaldo embebido: espejo de dashboard/assets/riesgo_actual.json.
  // Se usa cuando el navegador bloquea fetch() (p.ej. al abrir con file://).
  // Mantener sincronizado al regenerar riesgo_actual.json desde alertas_live_v3.json.
  const RIESGO_EMBED = {"generado":1797210379086,"dengue":{"anio":2026,"se":48,"provincias":{"AZUAY":{"score":0.9589517058937602,"nivel":"ALTO"},"BOLIVAR":{"score":0.9333847848181467,"nivel":"ALTO"},"CANAR":{"score":0.9439123539568085,"nivel":"ALTO"},"EL ORO":{"score":0.9742226396256055,"nivel":"ALTO"},"GALAPAGOS":{"score":0.9846070787093913,"nivel":"ALTO"},"GUAYAS":{"score":0.9642961038884166,"nivel":"ALTO"},"IMBABURA":{"score":0.8891803445270907,"nivel":"ALTO"},"LOS RIOS":{"score":0.9682273680519137,"nivel":"ALTO"},"MANABI":{"score":0.9656239036963112,"nivel":"ALTO"},"ORELLANA":{"score":0.963894144932369,"nivel":"ALTO"},"PASTAZA":{"score":0.8915246386494922,"nivel":"ALTO"},"TUNGURAHUA":{"score":0.8891803445270907,"nivel":"ALTO"},"CARCHI":{"score":0.13536136576085778,"nivel":"BAJO"},"CHIMBORAZO":{"score":0.8891803445270907,"nivel":"ALTO"},"COTOPAXI":{"score":0.9235071504952623,"nivel":"ALTO"},"ESMERALDAS":{"score":0.960291712860376,"nivel":"ALTO"},"LOJA":{"score":0.8913393326440312,"nivel":"ALTO"},"MORONA SANTIAGO":{"score":0.8328611049297436,"nivel":"ALTO"},"NAPO":{"score":0.9792191965485343,"nivel":"ALTO"},"PICHINCHA":{"score":0.8767024772240248,"nivel":"ALTO"},"SANTA ELENA":{"score":0.9767465354133961,"nivel":"ALTO"},"SANTO DOMINGO DE LOS TSACHILAS":{"score":0.9400198191940062,"nivel":"ALTO"},"SUCUMBIOS":{"score":0.9765337511091525,"nivel":"ALTO"},"ZAMORA CHINCHIPE":{"score":0.05651939548558205,"nivel":"BAJO"}}},"leptospirosis":{"anio":2026,"se":47,"provincias":{"AZUAY":{"score":0.5194166231981386,"nivel":"MEDIO"},"BOLIVAR":{"score":0.4859217401871152,"nivel":"MEDIO"},"CANAR":{"score":0.5732733928245585,"nivel":"MEDIO"},"CHIMBORAZO":{"score":0.4569874447197479,"nivel":"MEDIO"},"COTOPAXI":{"score":0.17679494625982198,"nivel":"MEDIO"},"GUAYAS":{"score":0.5007856055149253,"nivel":"MEDIO"},"LOS RIOS":{"score":0.5481323608471408,"nivel":"MEDIO"},"MANABI":{"score":0.43996041745011294,"nivel":"MEDIO"},"MORONA SANTIAGO":{"score":0.4573886312550578,"nivel":"MEDIO"},"NAPO":{"score":0.5142729233488562,"nivel":"MEDIO"},"SANTO DOMINGO DE LOS TSACHILAS":{"score":0.41541940934195926,"nivel":"MEDIO"},"SUCUMBIOS":{"score":0.31441737443627293,"nivel":"MEDIO"},"TUNGURAHUA":{"score":0.48158365900444455,"nivel":"MEDIO"},"ZAMORA CHINCHIPE":{"score":0.35073725140446066,"nivel":"MEDIO"},"EL ORO":{"score":0.27800101349336365,"nivel":"MEDIO"},"ESMERALDAS":{"score":0.1412017391455299,"nivel":"MEDIO"},"IMBABURA":{"score":0.5087641726706997,"nivel":"MEDIO"},"LOJA":{"score":0.24090293727129933,"nivel":"MEDIO"},"ORELLANA":{"score":0.6285296398009693,"nivel":"ALTO"},"PASTAZA":{"score":0.4290966004493262,"nivel":"MEDIO"},"PICHINCHA":{"score":0.39013665277187826,"nivel":"MEDIO"},"SANTA ELENA":{"score":0.46233941197217143,"nivel":"MEDIO"}}}};

  // Intenta leer el JSON vivo (si se sirve por HTTP); si no, usa el embebido.
  let RIESGO_REAL = null;
  async function cargarRiesgoReal() {
    if (RIESGO_REAL) return RIESGO_REAL;
    try {
      const r = await fetch("../assets/riesgo_actual.json", { cache: "no-store" });
      if (!r.ok) throw new Error("http " + r.status);
      const data = await r.json();
      if (data && data.dengue && data.leptospirosis) {
        RIESGO_REAL = data;
      } else {
        RIESGO_REAL = RIESGO_EMBED;
      }
    } catch {
      RIESGO_REAL = RIESGO_EMBED;
    }
    return RIESGO_REAL;
  }
  function entradaDe(enf, codigo) {
    if (!RIESGO_REAL) return null;
    const bloque = RIESGO_REAL[enf];
    if (!bloque || !bloque.provincias) return null;
    const clave = PROV_A_JSON[codigo];
    return bloque.provincias[clave] || null;
  }
  function scoreDe(enf, codigo) {
    const e = entradaDe(enf, codigo);
    return e ? e.score : null;
  }
  // Nivel tal como lo publica el modelo (ALTO/MEDIO/BAJO), ya calibrado con su umbral.
  function nivelDe(enf, codigo) {
    const e = entradaDe(enf, codigo);
    if (!e || !e.nivel) return null;
    return e.nivel.toLowerCase();
  }
  // Etiqueta de semana basada en el dato del modelo, no en la fecha actual.
  function semanaLabel(enf) {
    if (!RIESGO_REAL) return "";
    const b = RIESGO_REAL[enf];
    if (!b || !b.se) return "";
    return `SE ${b.se} · ${b.anio}`;
  }
  // Semana "más reciente" entre dengue y leptospirosis (para el encabezado general).
  function semanaReciente() {
    if (!RIESGO_REAL) return "";
    const bs = [RIESGO_REAL.dengue, RIESGO_REAL.leptospirosis].filter(b => b && b.se);
    if (!bs.length) return "";
    const peor = bs.reduce((a, b) => (a.anio * 100 + a.se >= b.anio * 100 + b.se) ? a : b);
    return { anio: peor.anio, se: peor.se };
  }

  // Provincia persistida (localStorage se bloquea en file:// / data:, así que
  // caemos a una variable en memoria para que la app siga funcionando).
  let _provFallback = "manabi";
  function provinciaGuardada() {
    try {
      return localStorage.getItem("visio_provincia") || _provFallback;
    } catch {
      return _provFallback;
    }
  }
  function guardarProvincia(cod) {
    _provFallback = cod;
    try { localStorage.setItem("visio_provincia", cod); } catch {}
  }

  // Orden para elegir el "peor" nivel entre dos enfermedades
  const RANGO = { alto: 3, medio: 2, bajo: 1 };
  function peorNivel(a, b) {
    if (!a) return b;
    if (!b) return a;
    return (RANGO[a] >= RANGO[b]) ? a : b;
  }

  // ============ Pantalla Home (tarjeta "Tu provincia") ============
  async function pintarHome() {
    await cargarRiesgoReal();
    const cod = provinciaGuardada();
    const prov = PROVINCIAS.find(p => p.codigo === cod) || PROVINCIAS[0];
    const nDen = nivelDe("dengue", cod);
    const nLep = nivelDe("leptospirosis", cod);

    // Encabezado dinámico con la semana más reciente
    const eyebrow = document.getElementById("home-eyebrow");
    if (eyebrow) {
      const s = semanaReciente();
      eyebrow.textContent = s
        ? `Boletín · Semana epidemiológica ${s.se} · ${s.anio}`
        : "Boletín epidemiológico";
    }

    const nomEl = document.getElementById("home-provincia-nombre");
    const detEl = document.getElementById("home-riesgo-detalle");
    const tarjeta = document.querySelector(".tarjeta-estado");
    if (!nomEl || !tarjeta) return;

    nomEl.textContent = prov.nombre;

    const etiquetaNivel = { alto: "Alto", medio: "Medio", bajo: "Bajo" };
    const pintarFila = (idPunto, idNivel, n) => {
      const punto = document.getElementById(idPunto);
      const txt   = document.getElementById(idNivel);
      if (!punto || !txt) return;
      const key = n || "sin";
      punto.className = "semaforo__punto semaforo__punto--" + key;
      txt.className = "semaforo-lista__nivel semaforo-lista__nivel--" + key;
      txt.textContent = n ? etiquetaNivel[n] : "Sin datos";
    };
    pintarFila("home-punto-dengue", "home-nivel-dengue", nDen);
    pintarFila("home-punto-lepto",  "home-nivel-lepto",  nLep);

    // Detalle contextual: menciona la(s) enfermedad(es) en el peor nivel
    const nivel = peorNivel(nDen, nLep);
    let enfTxt = "";
    if (nivel) {
      const enfs = [];
      if (nDen === nivel) enfs.push("dengue");
      if (nLep === nivel) enfs.push("leptospirosis");
      enfTxt = enfs.length === 2 ? "dengue y leptospirosis" : enfs[0];
    }
    const detalle = {
      alto:  `Riesgo alto de ${enfTxt}. Elimina el agua estancada en tu casa, usa repelente y consulta si tienes fiebre.`,
      medio: `Riesgo moderado de ${enfTxt}. Vacía recipientes con agua y mantente atento a síntomas.`,
      bajo:  "Riesgo bajo. Mantén las medidas de prevención habituales.",
    };
    detEl.textContent = nivel ? detalle[nivel] : "Sin datos del modelo para tu provincia.";

    tarjeta.classList.remove("tarjeta-estado--alto", "tarjeta-estado--medio", "tarjeta-estado--bajo");
    if (nivel) tarjeta.classList.add("tarjeta-estado--" + nivel);
  }

  // ============ Diálogo para cambiar provincia ============
  const dlg = document.getElementById("dlg-provincia");
  const selHome = document.getElementById("sel-provincia-home");
  if (dlg && selHome) {
    PROVINCIAS.slice()
      .sort((a, b) => a.nombre.localeCompare(b.nombre))
      .forEach(p => {
        const o = document.createElement("option");
        o.value = p.codigo;
        o.textContent = p.nombre;
        selHome.appendChild(o);
      });

    const btnCambiar = document.querySelector(".tarjeta-estado__cambiar");
    if (btnCambiar) {
      btnCambiar.addEventListener("click", () => {
        selHome.value = provinciaGuardada();
        if (typeof dlg.showModal === "function") dlg.showModal();
      });
    }
    dlg.addEventListener("close", () => {
      if (dlg.returnValue === "ok") {
        guardarProvincia(selHome.value);
        pintarHome();
        pintarAlertas();
      }
    });
  }

  // ============ Pantalla Zonas de riesgo ============
  const ETIQUETA_RIESGO = { alto: "Alto", medio: "Medio", bajo: "Bajo" };
  const ORDEN_RIESGO = { alto: 0, medio: 1, bajo: 2 };

  const vistaZonas = document.querySelector('[data-vista="zonas"]');
  if (vistaZonas) {
    const grupos = vistaZonas.querySelector("#zonas-grupos");
    const distribucion = vistaZonas.querySelector("#zonas-distribucion");
    const semanaEl = vistaZonas.querySelector("#zonas-semana");
    let enfActual = "dengue";

    // "sin datos" cuando el modelo no publicó predicción para esa provincia
    function riesgoDe(codigo) {
      return nivelDe(enfActual, codigo) || "sin_datos";
    }

    function pintarDistribucion() {
      if (!RIESGO_REAL) { distribucion.innerHTML = ""; return; }
      const cont = { alto: 0, medio: 0, bajo: 0, sin_datos: 0 };
      PROVINCIAS.forEach(p => { cont[riesgoDe(p.codigo)]++; });
      const total = PROVINCIAS.length;
      const seg = (clave, nombre) => {
        const n = cont[clave];
        const pct = (n / total) * 100;
        if (n === 0) return "";
        return `
          <div class="distribucion__seg distribucion__seg--${clave}" style="flex: ${pct};" title="${n} ${nombre}">
            <span class="distribucion__num">${n}</span>
          </div>`;
      };
      distribucion.innerHTML = `
        <div class="distribucion__cabeza">
          <span class="distribucion__total">${total} provincias</span>
          <span class="distribucion__ayuda">${semanaLabel(enfActual)}</span>
        </div>
        <div class="distribucion__barra">
          ${seg("alto",  "en riesgo alto")}
          ${seg("medio", "en riesgo medio")}
          ${seg("bajo",  "en riesgo bajo")}
          ${seg("sin_datos", "sin predicción")}
        </div>
      `;
    }

    function bloqueGrupo(clave, titulo, sub, provs, extraClase = "") {
      const chips = provs.length
        ? `<div class="chips-lista ${extraClase}">
            ${provs.map(p => `<span class="prov-chip prov-chip--${clave}">${p.nombre}</span>`).join("")}
          </div>`
        : `<p class="bloque__vacio-min">Ninguna provincia en este nivel.</p>`;
      return `
        <section class="bloque bloque--${clave}">
          <div class="bloque__head">
            <h3 class="bloque__titulo">${titulo}</h3>
            <p class="bloque__sub">${sub}</p>
          </div>
          ${chips}
        </section>
      `;
    }

    function pintarGrupos() {
      if (!RIESGO_REAL) {
        grupos.innerHTML = '<p class="zonas__empty">Datos del modelo no disponibles.</p>';
        return;
      }
      const porGrupo = { alto: [], medio: [], bajo: [], sin_datos: [] };
      PROVINCIAS.forEach(p => porGrupo[riesgoDe(p.codigo)].push(p));
      Object.keys(porGrupo).forEach(k =>
        porGrupo[k].sort((a, b) => a.nombre.localeCompare(b.nombre))
      );

      const bloques = [
        bloqueGrupo("alto",  "Zonas en riesgo alto",
          "Mayor probabilidad de brote esta semana.", porGrupo.alto),
        bloqueGrupo("medio", "Zonas en riesgo medio",
          "Probabilidad moderada. Mantener vigilancia.", porGrupo.medio),
        bloqueGrupo("bajo",  "Zonas en riesgo bajo",
          "Sin alerta activa esta semana.", porGrupo.bajo, "chips-lista--tenue"),
      ];
      if (porGrupo.sin_datos.length) {
        bloques.push(bloqueGrupo("sin_datos", "Sin predicción esta semana",
          "El modelo no publicó una alerta para estas provincias.", porGrupo.sin_datos, "chips-lista--tenue"));
      }
      grupos.innerHTML = bloques.join("");
    }

    function pintarSemana() {
      if (semanaEl) semanaEl.textContent = semanaLabel(enfActual);
    }

    async function cambiarEnf(nueva) {
      enfActual = nueva;
      vistaZonas.querySelectorAll(".tab-enf").forEach(t => {
        t.classList.toggle("tab-enf--activo", t.dataset.enf === nueva);
      });
      await cargarRiesgoReal();
      pintarSemana();
      pintarDistribucion();
      pintarGrupos();
    }

    vistaZonas.querySelectorAll(".tab-enf").forEach(t => {
      t.addEventListener("click", () => cambiarEnf(t.dataset.enf));
    });

    // Primera carga
    cargarRiesgoReal().then(() => {
      pintarSemana();
      pintarDistribucion();
      pintarGrupos();
    });
  }

  // ============ Pantalla Reportar un caso ============
  const vistaReportar = document.querySelector('[data-vista="reportar"]');
  if (vistaReportar) {
    const form = vistaReportar.querySelector("#reportar-form");
    const ok = vistaReportar.querySelector("#reportar-ok");
    const selProv = vistaReportar.querySelector("#reporte-provincia");
    const inpCiudad = vistaReportar.querySelector("#reporte-ciudad");
    const chipsSintomas = vistaReportar.querySelector("#reporte-sintomas");
    const radiosLluvia = vistaReportar.querySelector("#reporte-lluvia");
    const btnEnviar = vistaReportar.querySelector("#reporte-enviar");
    const btnOtro = vistaReportar.querySelector("#reporte-otro");
    const errEl = vistaReportar.querySelector("#reporte-error");

    if (selProv) {
      PROVINCIAS.slice()
        .sort((a, b) => a.nombre.localeCompare(b.nombre))
        .forEach(p => {
          const opt = document.createElement("option");
          opt.value = p.codigo;
          opt.textContent = p.nombre;
          selProv.appendChild(opt);
        });
    }

    function mostrarError(msg) {
      if (!errEl) return;
      errEl.textContent = msg;
      errEl.hidden = false;
    }
    function limpiarError() {
      if (!errEl) return;
      errEl.textContent = "";
      errEl.hidden = true;
    }

    function leerReporte() {
      const sintomas = Array.from(
        chipsSintomas.querySelectorAll('input[name="sintoma"]:checked')
      ).map(i => i.value);
      const lluviaEl = radiosLluvia.querySelector('input[name="lluvia"]:checked');
      return {
        provincia: selProv.value,
        ciudad: inpCiudad.value.trim(),
        sintomas,
        lluvia: lluviaEl ? lluviaEl.value : "",
        enviadoEn: new Date().toISOString(),
      };
    }

    let _reportesFallback = [];
    function reportesGuardados() {
      try {
        return JSON.parse(localStorage.getItem("vigiaec_reportes") || "[]");
      } catch { return _reportesFallback.slice(); }
    }

    function guardarReporte(r) {
      const lista = reportesGuardados();
      lista.push(r);
      _reportesFallback = lista;
      try {
        localStorage.setItem("vigiaec_reportes", JSON.stringify(lista));
      } catch {}
      return lista.length;
    }

    function limpiarFormulario() {
      selProv.value = "";
      inpCiudad.value = "";
      chipsSintomas.querySelectorAll('input[name="sintoma"]').forEach(i => i.checked = false);
      radiosLluvia.querySelectorAll('input[name="lluvia"]').forEach(i => i.checked = false);
      limpiarError();
    }

    function mostrarConfirmacion() {
      form.hidden = true;
      ok.hidden = false;
      const scroller = vistaReportar.querySelector(".vista__contenido");
      if (scroller) scroller.scrollTop = 0;
    }

    function volverAlFormulario() {
      ok.hidden = true;
      form.hidden = false;
      limpiarFormulario();
      const scroller = vistaReportar.querySelector(".vista__contenido");
      if (scroller) scroller.scrollTop = 0;
    }

    if (btnEnviar) {
      btnEnviar.addEventListener("click", () => {
        limpiarError();
        const r = leerReporte();
        if (!r.provincia)     return mostrarError("Elige tu provincia.");
        if (!r.ciudad)        return mostrarError("Escribe tu ciudad.");
        if (r.sintomas.length === 0) return mostrarError("Marca al menos un síntoma.");
        if (!r.lluvia)        return mostrarError("Indica si hubo lluvias recientes.");
        guardarReporte(r);
        mostrarConfirmacion();
      });
    }
    if (btnOtro) btnOtro.addEventListener("click", volverAlFormulario);
  }

  // ============ Pantalla Alertas ============
  const vistaAlertas = document.querySelector('[data-vista="alertas"]');
  const listaAlertas = vistaAlertas ? vistaAlertas.querySelector("#alertas-lista") : null;

  const ICONOS_ALERTA = {
    riesgo:       '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M18 16V11a6 6 0 1 0-12 0v5l-2 2h16l-2-2z"/><path d="M10 20a2 2 0 0 0 4 0"/></svg>',
    intervencion: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3c3 4 6 7 6 11a6 6 0 0 1-12 0c0-4 3-7 6-11z"/></svg>',
    consejo:      '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 8v5M12 16h.01"/></svg>',
    novedad:      '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M4 7h16M4 12h10M4 17h16"/></svg>',
  };
  const ICONO_PIN = '<svg viewBox="0 0 24 24" width="10" height="10" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s-7-7.5-7-13a7 7 0 1 1 14 0c0 5.5-7 13-7 13z"/><circle cx="12" cy="9" r="2.5"/></svg>';

  function tiempoRelativo(iso) {
    const t = new Date(iso).getTime();
    if (isNaN(t)) return "";
    const diff = Date.now() - t;
    const min = Math.floor(diff / 60000);
    if (min < 1) return "ahora";
    if (min < 60) return `hace ${min} min`;
    const h = Math.floor(min / 60);
    if (h < 24) return `hace ${h} h`;
    const d = Math.floor(h / 24);
    if (d === 1) return "ayer";
    if (d < 7) return `hace ${d} d`;
    const sem = Math.floor(d / 7);
    return `hace ${sem} sem`;
  }
  function grupoFecha(iso) {
    const t = new Date(iso).getTime();
    const diff = Date.now() - t;
    const d = Math.floor(diff / (24 * 60 * 60 * 1000));
    if (d < 1) return "Hoy";
    if (d < 2) return "Ayer";
    if (d < 7) return "Esta semana";
    return "Más antiguas";
  }

  function construirAlertasReales(prov) {
    const hoy = new Date().toISOString();
    const out = [];
    [
      { enf: "dengue",        nombre: "Dengue" },
      { enf: "leptospirosis", nombre: "Leptospirosis" },
    ].forEach(({ enf, nombre }) => {
      const n = nivelDe(enf, prov.codigo);
      const s = scoreDe(enf, prov.codigo);
      const sem = semanaLabel(enf);
      const lugar = sem ? `${prov.nombre} · ${sem}` : prov.nombre;
      if (n == null) {
        out.push({
          tipo: "novedad",
          titulo: `${nombre}: sin datos en ${prov.nombre}`,
          mensaje: `El modelo no publicó una predicción para esta provincia en ${sem || "esta semana"}.`,
          lugar,
          fecha: hoy,
        });
        return;
      }
      const pct = (s != null) ? ` (${(s * 100).toFixed(0)}%)` : "";
      if (n === "alto") {
        out.push({
          tipo: "riesgo",
          titulo: `Riesgo ALTO de ${nombre} en ${prov.nombre}`,
          mensaje: `El modelo predice riesgo alto${pct}. Extrema las medidas: elimina el agua estancada en tu casa, usa repelente y consulta si hay fiebre.`,
          lugar,
          fecha: hoy,
        });
      } else if (n === "medio") {
        out.push({
          tipo: "consejo",
          titulo: `Riesgo medio de ${nombre} en ${prov.nombre}`,
          mensaje: `El modelo predice riesgo moderado${pct}. Vacía recipientes con agua y mantente atento a síntomas.`,
          lugar,
          fecha: hoy,
        });
      } else {
        out.push({
          tipo: "novedad",
          titulo: `${nombre}: sin alerta en ${prov.nombre}`,
          mensaje: `El modelo reporta riesgo bajo${pct} esta semana. Mantén la prevención habitual.`,
          lugar,
          fecha: hoy,
        });
      }
    });
    return out;
  }

  async function pintarAlertas() {
    if (!vistaAlertas || !listaAlertas) return;
    await cargarRiesgoReal();
    const cod = provinciaGuardada();
    const prov = PROVINCIAS.find(p => p.codigo === cod) || PROVINCIAS[0];

    const avisoEl = document.getElementById("alertas-provincia-aviso");
    if (avisoEl) avisoEl.textContent = `Avisar en ${prov.nombre}`;

    const datos = construirAlertasReales(prov);
    if (!datos.length) {
      listaAlertas.innerHTML = `
        <div class="alertas__empty">
          <p>Al día. Sin alertas por ahora.</p>
        </div>`;
      return;
    }
    const ord = datos.slice().sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
    const grupos = {};
    const ordenGrupos = ["Hoy", "Ayer", "Esta semana", "Más antiguas"];
    ord.forEach(a => {
      const g = grupoFecha(a.fecha);
      if (!grupos[g]) grupos[g] = [];
      grupos[g].push(a);
    });
    listaAlertas.innerHTML = "";
    ordenGrupos.forEach(g => {
      if (!grupos[g]) return;
      const bloque = document.createElement("div");
      bloque.className = "alertas__grupo";
      bloque.innerHTML = `
        <h3 class="alertas__grupo-titulo">${g}</h3>
        <div class="alertas__grupo-items"></div>
      `;
      const items = bloque.querySelector(".alertas__grupo-items");
      grupos[g].forEach(a => {
        const el = document.createElement("article");
        el.className = `alerta alerta--${a.tipo}`;
        const icono = ICONOS_ALERTA[a.tipo] || ICONOS_ALERTA.novedad;
        el.innerHTML = `
          <div class="alerta__icono">${icono}</div>
          <div class="alerta__cuerpo">
            <div class="alerta__fila">
              <h4 class="alerta__titulo">${a.titulo}</h4>
              <span class="alerta__tiempo">${tiempoRelativo(a.fecha)}</span>
            </div>
            <p class="alerta__texto">${a.mensaje}</p>
            ${a.lugar ? `<p class="alerta__lugar">${ICONO_PIN} ${a.lugar}</p>` : ""}
          </div>
        `;
        items.appendChild(el);
      });
      listaAlertas.appendChild(bloque);
    });
  }

  if (vistaAlertas) {
    const switchBtn = vistaAlertas.querySelector("#switch-push");
    if (switchBtn) {
      switchBtn.addEventListener("click", () => {
        const on = !switchBtn.classList.contains("switch--on");
        switchBtn.classList.toggle("switch--on", on);
        switchBtn.setAttribute("aria-checked", on ? "true" : "false");
      });
    }
  }

  // Repintar al volver a cada pantalla
  pantalla.addEventListener("vista:cambio", (e) => {
    if (e.detail.nombre === "alertas") pintarAlertas();
    if (e.detail.nombre === "home")    pintarHome();
  });

  // Primera pintura
  pintarHome();
  pintarAlertas();

  // ============ Aprende (scrollytelling continuo) ============
  const historiaScroller = document.getElementById("historia-scroll");
  const stage = document.getElementById("scrolly-stage");
  if (historiaScroller && stage) {
    const steps = Array.from(historiaScroller.querySelectorAll(".scrolly__step"));
    const totalEtapas = steps.length;

    const etapaDe = (n) => {
      for (let i = 1; i <= totalEtapas; i++) {
        stage.classList.toggle("en-" + i, i === n);
      }
    };

    let etapaActual = 1;
    const recalc = () => {
      const scRect = historiaScroller.getBoundingClientRect();
      const trigger = scRect.top + scRect.height * 0.55;
      let nueva = 1;
      for (let i = 0; i < steps.length; i++) {
        const sRect = steps[i].getBoundingClientRect();
        if (sRect.top <= trigger) nueva = i + 1;
      }
      if (nueva !== etapaActual) {
        etapaActual = nueva;
        etapaDe(nueva);
      }
    };

    let rafId = null;
    const onScroll = () => {
      if (rafId) return;
      rafId = requestAnimationFrame(() => {
        rafId = null;
        recalc();
      });
    };

    historiaScroller.addEventListener("scroll", onScroll, { passive: true });
    window.addEventListener("resize", onScroll);

    pantalla.addEventListener("vista:cambio", (e) => {
      if (e.detail.nombre !== "historia") return;
      etapaActual = 1;
      etapaDe(1);
      historiaScroller.scrollTop = 0;
      requestAnimationFrame(() => requestAnimationFrame(recalc));
    });
  }
})();
