// Sales Vault – app.js
// Architettura: GitHub come storage nativo (pull→merge→push ad ogni salvataggio)
// Merge multi-utente: last-write-wins per singola opportunità (confronto updatedAt)
// ID progressivo leggibile: OPP-001, OPP-002, …

"use strict";

// ═══════════════════════════════════════════════════════════════
// COSTANTI
// ═══════════════════════════════════════════════════════════════

const STORAGE_KEY    = "sales_vault_v1";   // stesso key vecchio → compatibile con backup
const GH_CONFIG_KEY  = "sales_vault_gh_config";
const GH_SHA_KEY     = "sales_vault_gh_sha";
const DB_VERSION     = 3;

// ═══════════════════════════════════════════════════════════════
// UTILITY
// ═══════════════════════════════════════════════════════════════

function nowIso()  { return new Date().toISOString(); }
function pad2(n)   { return String(n).padStart(2, "0"); }
function pad3(n)   { return String(n).padStart(3, "0"); }
function todayStr(){
  const d = new Date();
  return `${d.getFullYear()}-${pad2(d.getMonth()+1)}-${pad2(d.getDate())}`;
}
function uid(){ return `${Date.now()}_${Math.random().toString(16).slice(2)}`; }
function toNum(v){ const n = Number(v); return Number.isFinite(n) ? n : 0; }

// Formatta un numero come importo in euro con separatore migliaia (punto) e
// decimali (virgola), in modo deterministico. Es. 9375 → "9.375,00".
// Non usa toLocaleString perché in alcuni ambienti non raggruppa le migliaia
// per i numeri sotto le 5 cifre, generando output incoerenti.
function eur(v){
  const num = toNum(v);
  const neg = num < 0;
  const fixed = Math.abs(num).toFixed(2);
  const [intPart, decPart] = fixed.split(".");
  const withSep = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ".");
  return `${neg ? "-" : ""}${withSep},${decPart}`;
}
function escapeHtml(s){
  return String(s ?? "")
    .replaceAll("&","&amp;").replaceAll("<","&lt;")
    .replaceAll(">","&gt;").replaceAll('"',"&quot;").replaceAll("'","&#39;");
}
function fmtItDateTime(iso){
  try{ return iso ? new Date(iso).toLocaleString("it-IT") : ""; } catch{ return ""; }
}

// ═══════════════════════════════════════════════════════════════
// ENUMERAZIONI
// ═══════════════════════════════════════════════════════════════

const ENUM = {
  status:       ["(tutti)", "aperta", "sospesa", "chiusa vinta", "chiusa persa", "abbandonata"],
  statusValues: ["aperta", "sospesa", "chiusa vinta", "chiusa persa", "abbandonata"],
  phase:        ["(tutte)",
    "contatto iniziale", "proposta inviata",
    "proposta accettata informalmente - mandare CTR",
    "proposta accettata - attesa CTR",
    "conseguita - non fatturata", "conseguita - fatturata", "persa"],
  phaseValues:  [
    "contatto iniziale", "proposta inviata",
    "proposta accettata informalmente - mandare CTR",
    "proposta accettata - attesa CTR",
    "conseguita - non fatturata", "conseguita - fatturata", "persa"],
  product:      ["(tutti)", "docente presenza", "docente online", "traduzione",
    "interpretariato", "blended presenza", "blended online", "piattaforma",
    "da definire", "altro"],
  productValues:["docente presenza", "docente online", "traduzione",
    "interpretariato", "blended presenza", "blended online", "piattaforma",
    "da definire", "altro"],
  probability:  ["10%", "50%", "90%", "100%"],
};

// ═══════════════════════════════════════════════════════════════
// GITHUB SYNC
// ═══════════════════════════════════════════════════════════════

const GH = {
  getConfig(){
    try { return JSON.parse(localStorage.getItem(GH_CONFIG_KEY) || "null"); }
    catch { return null; }
  },
  saveConfig(cfg) { localStorage.setItem(GH_CONFIG_KEY, JSON.stringify(cfg)); },
  clearConfig()   { localStorage.removeItem(GH_CONFIG_KEY); localStorage.removeItem(GH_SHA_KEY); },
  isConfigured()  { const c = this.getConfig(); return !!(c?.token && c?.owner && c?.repo && c?.path); },

  getSha()        { return localStorage.getItem(GH_SHA_KEY) || null; },
  saveSha(sha)    { if(sha) localStorage.setItem(GH_SHA_KEY, sha); },

  apiUrl(){
    const c = this.getConfig();
    return c ? `https://api.github.com/repos/${c.owner}/${c.repo}/contents/${c.path}` : null;
  },

  _headers(){
    const c = this.getConfig();
    return {
      "Authorization": `Bearer ${c.token}`,
      "Accept": "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
    };
  },

  // Scarica il JSON dal repo. Ritorna { content, sha } oppure null in caso di errore.
  async pull(){
    if(!this.isConfigured()) return null;
    try{
      const res = await fetch(this.apiUrl(), { headers: this._headers() });
      if(res.status === 404) return { content: null, sha: null };
      if(!res.ok){
        const err = await res.json().catch(()=>({}));
        throw new Error(err.message || `HTTP ${res.status}`);
      }
      const data = await res.json();
      const b64 = data.content.replace(/\n/g,"");
      const bytes = new Uint8Array(atob(b64).split("").map(c => c.charCodeAt(0)));
      const content = JSON.parse(new TextDecoder().decode(bytes));
      return { content, sha: data.sha };
    } catch(e){
      this._lastError = e.message || String(e);
      console.warn("GH pull error:", e);
      return null;
    }
  },

  // Carica il JSON su GitHub (crea o aggiorna). sha = null → crea il file.
  async push(jsonData, sha){
    if(!this.isConfigured()) return false;
    try{
      const jsonStr = JSON.stringify(jsonData, null, 2);
      const bytes = new TextEncoder().encode(jsonStr);
      let binary = ""; for(const b of bytes) binary += String.fromCharCode(b);
      const body = {
        message: `Sales Vault sync ${new Date().toISOString()}`,
        content: btoa(binary),
      };
      if(sha) body.sha = sha;
      const res = await fetch(this.apiUrl(), {
        method: "PUT",
        headers: { ...this._headers(), "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if(!res.ok){
        const err = await res.json().catch(()=>({}));
        throw new Error(err.message || `HTTP ${res.status}`);
      }
      const result = await res.json();
      const newSha = result?.content?.sha;
      this.saveSha(newSha);
      return true;
    } catch(e){
      this._lastError = e.message || String(e);
      console.warn("GH push error:", e);
      return false;
    }
  },

  async testConnection(token, owner, repo, path){
    try{
      const repoRes = await fetch(`https://api.github.com/repos/${owner}/${repo}`, {
        headers: { "Authorization":`Bearer ${token}`, "Accept":"application/vnd.github+json", "X-GitHub-Api-Version":"2022-11-28" }
      });
      if(repoRes.status === 401) return { ok:false, message:"Token non valido o scaduto (401)" };
      if(repoRes.status === 403) return { ok:false, message:"Token senza permessi (403)" };
      if(repoRes.status === 404) return { ok:false, message:`Repository "${owner}/${repo}" non trovato (404)` };
      if(!repoRes.ok){ const e=await repoRes.json().catch(()=>({})); return { ok:false, message:e.message||`HTTP ${repoRes.status}` }; }

      const fileRes = await fetch(`https://api.github.com/repos/${owner}/${repo}/contents/${path}`, {
        headers: { "Authorization":`Bearer ${token}`, "Accept":"application/vnd.github+json", "X-GitHub-Api-Version":"2022-11-28" }
      });
      if(fileRes.status === 200) return { ok:true, status:200, message:"File trovato ✓" };
      if(fileRes.status === 404) return { ok:true, status:404, message:"File non ancora creato — verrà creato al primo salvataggio ✓" };
      if(fileRes.status === 403) return { ok:false, message:"Token senza permesso Contents: Read and write (403)" };
      const e2=await fileRes.json().catch(()=>({}));
      return { ok:false, message:e2.message||`HTTP ${fileRes.status}` };
    } catch(e){
      return { ok:false, message:`Errore di rete: ${e.message}` };
    }
  }
};

// ═══════════════════════════════════════════════════════════════
// STATO UI SYNC
// ═══════════════════════════════════════════════════════════════

function setGhStatus(msg, type="info"){
  const el = document.getElementById("ghStatus");
  if(!el) return;
  const icons = { info:"☁️", ok:"✅", error:"⚠️", syncing:"🔄", warn:"⚠️" };
  el.textContent = `${icons[type]||"☁️"} ${msg}`;
  el.className = "ghStatus " + type;
}

// ═══════════════════════════════════════════════════════════════
// DB — struttura, normalizzazione, persistenza locale
// ═══════════════════════════════════════════════════════════════

function defaultDb(){
  return {
    version: DB_VERSION,
    updatedAt: nowIso(),
    nextOppSeqByYear: {},  // ← { "26": 4, "25": 12, … } progressivo per anno
    opportunities: [],
    leads: [],
    salespeople: ["Renato", "Clizia", "Jelena"],
    meta: { lastBackupExportedAt: "", fiscalYearMigrated2026: false, fiscalReminderLastShown: "", fiscalReminderIgnored: {} },
  };
}

function normalizeSalespeopleList(list){
  return [...new Set((list||[]).map(x=>String(x??"").trim()).filter(Boolean))]
    .sort((a,b)=>a.localeCompare(b,"it"));
}

/** Estrae le ultime 2 cifre dell'anno da una stringa data YYYY-MM-DD o ISO */
function yearCode(dateStr){
  const s = String(dateStr||"");
  // supporta "2026-03-05" e "2026-03-05T..." e anche solo "26"
  const m = s.match(/^(\d{4})/);
  if(m) return m[1].slice(2); // "2026" → "26"
  return String(new Date().getFullYear()).slice(2);
}

/** Costruisce oppId leggibile dal codice anno e numero progressivo */
function buildOppId(yy, seq){ return `OPP-${yy}-${pad3(seq)}`; }

/** Anno di competenza EFFETTIVO di un'opportunità (4 cifre):
 *  usa fiscalYear se impostato, altrimenti l'anno di creazione. */
function fiscalYearOf(o){
  if(o && o.fiscalYear && /^\d{4}$/.test(String(o.fiscalYear))) return String(o.fiscalYear);
  return (o && o.createdAt ? String(o.createdAt).slice(0,4) : String(new Date().getFullYear()));
}

/**
 * Migrazione automatica + riassegnazione progressivi.
 * - Ordina le opportunità per createdAt (poi createdAtTs come spareggio)
 * - Raggruppa per anno di creazione
 * - Riassegna oppSeq e oppId in ordine crescente per ogni anno
 * - Aggiorna nextOppSeqByYear al massimo+1 per ogni anno
 */
function migrateDb(d){
  if(!d || typeof d !== "object") return defaultDb();
  if(!Array.isArray(d.opportunities)) d.opportunities = [];
  if(!Array.isArray(d.leads)) d.leads = [];
  // Opportunità eliminate definitivamente: { id, at }. Servono alla fusione con
  // GitHub per non far ricomparire un'opportunità cancellata.
  if(!Array.isArray(d.deleted)) d.deleted = [];
  if(!Array.isArray(d.salespeople) || d.salespeople.length === 0)
    d.salespeople = defaultDb().salespeople;
  d.salespeople = normalizeSalespeopleList(d.salespeople);
  if(!d.meta || typeof d.meta !== "object") d.meta = defaultDb().meta;
  if(typeof d.meta.lastBackupExportedAt !== "string") d.meta.lastBackupExportedAt = "";
  d.version = DB_VERSION;

  // ── Migrazione una-tantum: anno di competenza sulle opportunità 2026 ──
  // Le opportunità già esistenti create nel 2026 e senza "anno competenza"
  // esplicito vengono marcate come competenza "2026" (una volta sola).
  // Serve a distinguere "confermato 2026" da "mai impostato" per il reminder
  // di fine anno.
  if(!d.meta.fiscalYearMigrated2026){
    (d.opportunities||[]).forEach(o=>{
      const created = (o.createdAt||"").slice(0,4);
      if(created === "2026" && (!o.fiscalYear || !/^\d{4}$/.test(String(o.fiscalYear)))){
        o.fiscalYear = "2026";
      }
    });
    d.meta.fiscalYearMigrated2026 = true;
  }

  // Normalizza nextOppSeqByYear (può arrivare come nextOppSeq numerico da versioni vecchie)
  if(!d.nextOppSeqByYear || typeof d.nextOppSeqByYear !== "object" || Array.isArray(d.nextOppSeqByYear)){
    d.nextOppSeqByYear = {};
  }

  // ── Riassegnazione completa progressivi ──────────────────────
  // Ordina per (createdAt, createdAtTs) per assegnare i numeri
  // in ordine cronologico reale
  const sorted = [...d.opportunities].sort((a, b) => {
    const da = (a.createdAt||"9999") + "|" + (a.createdAtTs||"");
    const db_ = (b.createdAt||"9999") + "|" + (b.createdAtTs||"");
    return da.localeCompare(db_);
  });

  // Contatori progressivi per anno durante la riassegnazione
  const seqByYear = {};

  // Mappa id → { oppSeq, oppId } risultante
  const reassigned = new Map();
  for(const o of sorted){
    const yy  = yearCode(o.createdAt || todayStr());
    seqByYear[yy] = (seqByYear[yy] || 0) + 1;
    const seq = seqByYear[yy];
    reassigned.set(o.id || o, { oppSeq: seq, oppId: buildOppId(yy, seq) });
  }

  // Applica i nuovi ID a tutte le opportunità (nell'ordine originale del db)
  for(const o of d.opportunities){
    const r = reassigned.get(o.id || o);
    if(r){ o.oppSeq = r.oppSeq; o.oppId = r.oppId; }
  }

  // nextOppSeqByYear = massimo assegnato + 1 per ogni anno
  for(const [yy, seq] of Object.entries(seqByYear)){
    d.nextOppSeqByYear[yy] = Math.max(
      d.nextOppSeqByYear[yy] || 0,
      seq + 1
    );
  }

  return d;
}

function normalizeInvoice(x){
  const hasIssuedData = !!String(x?.number??"").trim() || !!String(x?.date??"").trim();
  const inferred = x?.status ? x.status : (hasIssuedData ? "emessa" : "pianificata");
  const status = (inferred === "pianificata" || inferred === "emessa") ? inferred : "emessa";
  return {
    id:            x?.id || uid(),
    status,
    plannedDate:   x?.plannedDate || "",
    plannedAmount: toNum(x?.plannedAmount),
    number:        x?.number || "",
    date:          x?.date || "",
    amount:        toNum(x?.amount),
    createdAt:     x?.createdAt || nowIso(),
    updatedAt:     x?.updatedAt || nowIso(),
  };
}

function normalizeOpp(o){
  const inv = Array.isArray(o.invoices) ? o.invoices : [];
  const owners = normalizeSalespeopleList(db?.salespeople);
  const rawOwner = String(o.owner??"").trim();
  const defaultOwner = owners.includes("Renato") ? "Renato" : (owners[0]||"");
  // Regola: NON sovrascrivere mai un owner non vuoto, anche se non è più nell'elenco attuale.
  // Il fallback scatta SOLO se il campo è vuoto. Un owner rimosso dall'elenco resta valido
  // sull'opportunità finché non viene modificato manualmente dall'utente.
  const safeOwner = rawOwner || defaultOwner;

  // Coerenza stato ↔ fase per le opportunità PERSE.
  // Se lo stato è "chiusa persa"/"abbandonata", la fase deve essere "persa",
  // e se la fase è "persa" lo stato deve essere uno stato di perdita.
  // Questo garantisce la coerenza anche sui dati caricati da GitHub o importati.
  let _status = o.status || "aperta";
  let _phase  = o.phase  || "contatto iniziale";
  const _lostStatuses = ["chiusa persa", "abbandonata"];
  if(_lostStatuses.includes(_status)){
    _phase = "persa";
  } else if(_phase === "persa"){
    // fase persa ma stato non-perso: allinea lo stato
    _status = "chiusa persa";
  }

  return {
    id:             o.id || uid(),
    oppSeq:         o.oppSeq || 0,
    oppId:          o.oppId || (o.oppSeq ? buildOppId(yearCode(o.createdAt||todayStr()), o.oppSeq) : ""),
    lead:           o.lead || "",
    createdAt:      o.createdAt || todayStr(),
    owner:          safeOwner,
    name:           o.name || "",
    status:         _status,
    phase:          _phase,
    product:        o.product || "da definire",
    valueExpected:  toNum(o.valueExpected),
    probability:    o.probability || "50%",
    nextAction:     o.nextAction || "",
    nextActionDate: o.nextActionDate || "",
    notes:          o.notes || "",
    serviceCost:    toNum(o.serviceCost),
    // Incarico "splittato": cliente paga separatamente UP e il docente.
    // In questi casi il costo di erogazione di UP può legittimamente essere 0
    // (o solo il materiale didattico), quindi NON va segnalato come mancante.
    split:          o.split === true,
    // Anno di competenza della fattura (es. corso 2027 inserito nel 2026).
    // Se vuoto, si assume l'anno di creazione dell'opportunità.
    fiscalYear:     (o.fiscalYear && /^\d{4}$/.test(String(o.fiscalYear))) ? String(o.fiscalYear) : "",
    invoices:       inv.map(normalizeInvoice),
    createdAtTs:    o.createdAtTs || nowIso(),
    updatedAt:      o.updatedAt || nowIso(),
    // campi rubrica
    leadContactName: o.leadContactName || "",
    leadPhone:       o.leadPhone || "",
    leadEmail:       o.leadEmail || "",
    // archivio
    archived: o.archived === true,
    // Storico contatti: [{ id, date, type, text, createdAt }]
    contactLog: Array.isArray(o.contactLog) ? o.contactLog.filter(x=>x && x.id) : [],
    // Controlli "Da sistemare" che l'utente ha deciso di ignorare per questa opportunità
    ignoredChecks: Array.isArray(o.ignoredChecks) ? o.ignoredChecks.filter(x=>typeof x==="string") : [],
    // contratto
    contractNumber: String(o.contractNumber || "").trim(),
  };
}

// ── Persistenza locale ────────────────────────────────────────

function loadDbLocal(){
  try{
    const raw = localStorage.getItem(STORAGE_KEY);
    if(!raw) return defaultDb();
    const parsed = JSON.parse(raw);
    if(!parsed || !Array.isArray(parsed.opportunities)) return defaultDb();
    return migrateDb(parsed);
  } catch { return defaultDb(); }
}

function saveDbLocal(){
  db.version   = DB_VERSION;
  db.updatedAt = nowIso();
  localStorage.setItem(STORAGE_KEY, JSON.stringify(db));
}

// ═══════════════════════════════════════════════════════════════
// MERGE MULTI-UTENTE
// ═══════════════════════════════════════════════════════════════

/**
 * Unisce il db remoto con quello locale.
 * Regola: per ogni opportunità vince quella con updatedAt più recente.
 * Le opportunità presenti solo in locale vengono mantenute.
 * Il nextOppSeq viene tenuto al massimo tra locale e remoto.
 */
function mergeDb(local, remote){
  const merged = { ...remote };

  // Indice locale per id interno
  const localById = new Map(local.opportunities.map(o => [o.id, o]));
  // Indice remoto per id interno
  const remoteById = new Map(remote.opportunities.map(o => [o.id, o]));

  const resultMap = new Map();

  // Tutte le opportunità remote
  for(const ro of remote.opportunities){
    const lo = localById.get(ro.id);
    if(!lo){
      resultMap.set(ro.id, ro);
    } else {
      // Vince l'ultima modifica
      const rTs = ro.updatedAt || "";
      const lTs = lo.updatedAt || "";
      let winner = lTs >= rTs ? lo : ro;
      // Protezione owner: se la versione vincente ha owner vuoto ma l'altra ce l'ha,
      // usa quello non vuoto. Previene che un dato corrotto remoto sovrascriva un owner valido.
      const winnerOwner = String(winner.owner || "").trim();
      const otherOwner  = String((winner === lo ? ro : lo).owner || "").trim();
      if(!winnerOwner && otherOwner){
        winner = { ...winner, owner: otherOwner };
      }
      resultMap.set(ro.id, winner);
    }
  }

  // Opportunità locali non ancora sul remote (appena create, non ancora pushate)
  for(const lo of local.opportunities){
    if(!remoteById.has(lo.id)){
      resultMap.set(lo.id, lo);
    }
  }

  // Eliminazioni: unisco gli elenchi e tolgo le opportunità cancellate
  // (a meno che siano state modificate DOPO la cancellazione).
  const delMap = new Map();
  for(const x of [...(local.deleted||[]), ...(remote.deleted||[])]){
    if(x?.id && (!delMap.has(x.id) || (x.at||"") > delMap.get(x.id))) delMap.set(x.id, x.at||"");
  }
  merged.deleted = [...delMap.entries()].map(([id,at])=>({id,at}));
  merged.opportunities = [...resultMap.values()]
    .filter(o => !delMap.has(o.id) || (o.updatedAt||"") > delMap.get(o.id));

  // Merge salespeople: unione dei due set
  const sp = new Set([
    ...normalizeSalespeopleList(local.salespeople),
    ...normalizeSalespeopleList(remote.salespeople),
  ]);
  merged.salespeople = normalizeSalespeopleList([...sp]);

  // Merge leads: vince il più recente per nome
  const leadMap = new Map();
  for(const l of [...(local.leads||[]), ...(remote.leads||[])]){
    const key = String(l.name||"").trim().toLowerCase();
    if(!key) continue;
    const existing = leadMap.get(key);
    if(!existing || (l.updatedAt||"") > (existing.updatedAt||""))
      leadMap.set(key, l);
  }
  merged.leads = [...leadMap.values()];

  // nextOppSeqByYear: per ogni anno prende il massimo tra locale e remoto
  const mergedSeq = { ...(remote.nextOppSeqByYear||{}) };
  for(const [yy, v] of Object.entries(local.nextOppSeqByYear||{})){
    mergedSeq[yy] = Math.max(mergedSeq[yy]||0, v);
  }
  merged.nextOppSeqByYear = mergedSeq;

  // meta: manteniamo il nostro
  merged.meta = local.meta || defaultDb().meta;

  return migrateDb(merged);
}

// ═══════════════════════════════════════════════════════════════
// OPERAZIONI SYNC (pull / push con merge)
// ═══════════════════════════════════════════════════════════════

let _syncLock = false; // evita push concorrenti
let _syncPending = false; // un salvataggio arrivato durante un altro: va rifatto subito dopo

async function syncPull(silent = false){
  if(!GH.isConfigured()) return false;
  if(!silent) setGhStatus("Download dal server…", "syncing");

  const result = await GH.pull();
  if(!result){
    const why = GH._lastError ? ` (${GH._lastError})` : "";
    setGhStatus(`Impossibile connettersi a GitHub${why}`, "error");
    return false;
  }

  if(result.content === null){
    // File non esiste ancora su GitHub: se qui ci sono dati, li carico subito
    GH.saveSha(null);
    if((db.opportunities||[]).length || (db.leads||[]).length) { syncSave(); return true; }
    if(!silent) setGhStatus("Pronto — nessun dato remoto ancora", "info");
    return true;
  }

  GH.saveSha(result.sha);
  const remote = migrateDb(result.content);
  db = mergeDb(db, remote);
  saveDbLocal();
  refreshOwnerSelects();
  refreshLeadDatalist();
  renderAllSafe();

  // Se su questo PC c'è qualcosa che GitHub non ha (opportunità create qui, modifiche
  // più recenti, rubrica, eliminazioni), lo carico subito invece di aspettare il
  // prossimo salvataggio: altrimenti gli altri non lo vedono.
  if(localHasNews(db, remote)){ syncSave(); return true; }

  if(!silent) setGhStatus(`Sincronizzato — ${fmtItDateTime(db.updatedAt)}`, "ok");
  return true;
}

function localHasNews(merged, remote){
  const sig = arr => JSON.stringify((arr||[]).map(o => [o.id, o.updatedAt||""]).sort());
  const lsig = arr => JSON.stringify((arr||[]).map(l => [String(l.name||"").trim().toLowerCase(), l.updatedAt||""]).sort());
  const dsig = arr => JSON.stringify((arr||[]).map(x => [x.id, x.at||""]).sort());
  return sig(merged.opportunities) !== sig(remote.opportunities)
      || lsig(merged.leads) !== lsig(remote.leads)
      || dsig(merged.deleted) !== dsig(remote.deleted)
      || JSON.stringify(normalizeSalespeopleList(merged.salespeople)) !== JSON.stringify(normalizeSalespeopleList(remote.salespeople));
}

/**
 * Flusso completo pull→merge→push usato ad ogni salvataggio.
 * Restituisce true se il push ha avuto successo.
 */
async function syncSave(){
  if(!GH.isConfigured()) return false;
  if(_syncLock){ _syncPending = true; return false; }   // prima veniva scartato: ora resta in coda
  _syncLock = true;

  setGhStatus("Sincronizzazione…", "syncing");

  try{
    // 1. Pull fresco per avere SHA attuale e dati aggiornati
    const result = await GH.pull();

    if(result === null){
      // errore di rete: salva solo in locale, riproveremo
      setGhStatus("Errore di rete — dati salvati in locale", "error");
      return false;
    }

    // 2. Merge con eventuali modifiche remote
    if(result.content !== null){
      GH.saveSha(result.sha);
      const remote = migrateDb(result.content);
      db = mergeDb(db, remote);
      saveDbLocal();
      refreshOwnerSelects();
      refreshLeadDatalist();
      renderAllSafe();
    }

    // 3. Push del db unito
    const sha = result.sha || GH.getSha() || null;
    const ok  = await GH.push(db, sha);

    if(ok){
      setGhStatus(`Salvato — ${new Date().toLocaleTimeString("it-IT")}`, "ok");
      return true;
    } else {
      // Conflitto SHA: riprova una seconda volta con SHA appena letto
      setGhStatus("Risoluzione conflitto SHA…", "syncing");
      const fresh = await GH.pull();
      if(fresh && fresh.sha){
        GH.saveSha(fresh.sha);
        if(fresh.content){
          const rem = migrateDb(fresh.content);
          db = mergeDb(db, rem);
          saveDbLocal();
          renderAllSafe();
        }
        const retry = await GH.push(db, fresh.sha);
        if(retry){
          setGhStatus(`Salvato (retry) — ${new Date().toLocaleTimeString("it-IT")}`, "ok");
          return true;
        }
      }
      setGhStatus("Errore nel salvataggio su GitHub", "error");
      return false;
    }
  } finally {
    _syncLock = false;
    if(_syncPending){ _syncPending = false; setTimeout(syncSave, 0); }
  }
}

// Polling ogni 30 secondi: scarica aggiornamenti da altri utenti
let _pollInterval = null;
function startPolling(){
  if(_pollInterval) clearInterval(_pollInterval);
  _pollInterval = setInterval(async () => {
    if(!GH.isConfigured() || isFormDirty()) return;
    const result = await GH.pull();
    if(!result) return;
    if(result.content === null) return;
    const currentSha = GH.getSha();
    if(result.sha === currentSha) return; // nessuna novità
    GH.saveSha(result.sha);
    const remote = migrateDb(result.content);
    db = mergeDb(db, remote);
    saveDbLocal();
    refreshOwnerSelects();
    refreshLeadDatalist();
    renderAllSafe();
    if(currentOppId && !isFormDirty() && !ui.oppForm.contains(document.activeElement)){
      const fresh = db.opportunities.find(x => x.id === currentOppId);
      if(fresh) oppToForm(normalizeOpp(fresh));
    }
    setGhStatus(`Aggiornato da remoto — ${new Date().toLocaleTimeString("it-IT")}`, "ok");
  }, 30_000);
}

// ═══════════════════════════════════════════════════════════════
// SALVATAGGIO PRINCIPALE (locale + sync)
// ═══════════════════════════════════════════════════════════════

function saveDb(){
  saveDbLocal();
  ui.status.textContent = `Salvato automaticamente • ${new Date().toLocaleString("it-IT")}`;
  if(GH.isConfigured()) syncSave(); // fire-and-forget
}

// ═══════════════════════════════════════════════════════════════
// UI ELEMENTS
// ═══════════════════════════════════════════════════════════════

const ui = {
  status:           document.getElementById("status"),
  newOppBtn:        document.getElementById("newOppBtn"),
  exportBtn:        document.getElementById("exportBtn"),
  importBtn:        document.getElementById("importBtn"),
  exportCsvBtn:     document.getElementById("exportCsvBtn"),
  importFile:       document.getElementById("importFile"),
  leadList:         document.getElementById("leadList"),

  q:                document.getElementById("q"),
  statusFilter:     document.getElementById("statusFilter"),
  phaseFilter:      document.getElementById("phaseFilter"),
  productFilter:    document.getElementById("productFilter"),
  phaseFilterBox:   document.getElementById("phaseFilterBox"),
  productFilterBox: document.getElementById("productFilterBox"),
  clearFiltersBtn:  document.getElementById("clearFiltersBtn"),
  ownerFilter:      document.getElementById("ownerFilter"),
  manageOwnersBtn:  document.getElementById("manageOwnersBtn"),
  dueFilter:        document.getElementById("dueFilter"),
  yearFilter:       document.getElementById("yearFilter"),
  fiscalYearFilter: document.getElementById("fiscalYearFilter"),
  oppFiscalYear:    document.getElementById("oppFiscalYear"),
  invPlannedFilter: document.getElementById("invPlannedFilter"),
  invIssuedFilter:  document.getElementById("invIssuedFilter"),

  kpiBox:           document.getElementById("kpiBox"),
  oppList:          document.getElementById("oppList"),
  oppCounter:       document.getElementById("oppCounter"),

  lead:             document.getElementById("lead"),
  oppForm:          document.getElementById("oppForm"),
  dirtyHint:        document.getElementById("dirtyHint"),
  leadContactName:  document.getElementById("leadContactName"),
  leadPhone:        document.getElementById("leadPhone"),
  leadEmail:        document.getElementById("leadEmail"),
  createdAt:        document.getElementById("createdAt"),
  // owner: rimosso — gestito dai pill #ownerRadioGroup
  oppName:          document.getElementById("oppName"),
  oppStatus:        document.getElementById("oppStatus"),
  oppPhase:         document.getElementById("oppPhase"),
  product:          document.getElementById("product"),
  probability:      document.getElementById("probability"),
  valueExpected:    document.getElementById("valueExpected"),
  serviceCost:      document.getElementById("serviceCost"),
  oppSplit:         document.getElementById("oppSplit"),
  nextAction:       document.getElementById("nextAction"),
  nextActionDate:   document.getElementById("nextActionDate"),
  notes:            document.getElementById("notes"),

  invStatus:        document.getElementById("invStatus"),
  invPlannedDate:   document.getElementById("invPlannedDate"),
  invPlannedAmount: document.getElementById("invPlannedAmount"),
  invNumber:        document.getElementById("invNumber"),
  invDate:          document.getElementById("invDate"),
  invAmount:        document.getElementById("invAmount"),
  addInvBtn:        document.getElementById("addInvBtn"),
  invList:          document.getElementById("invList"),
  calcBox:          document.getElementById("calcBox"),

  archiveFilter:    document.getElementById("archiveFilter"),

  saveBtn:          document.getElementById("saveBtn"),
  archiveBtn:       document.getElementById("archiveBtn"),
  deleteBtn:        document.getElementById("deleteBtn"),
  restoreBtn:       document.getElementById("restoreBtn"),
  archivedBanner:   document.getElementById("archivedBanner"),
  fileInfo:         document.getElementById("fileInfo"),

  modal:            document.getElementById("modal"),
  modalTitle:       document.getElementById("modalTitle"),
  modalBody:        document.getElementById("modalBody"),
  modalCloseBtn:    document.getElementById("modalCloseBtn"),
  ghSyncBtn:        document.getElementById("ghSyncBtn"),
};

// ═══════════════════════════════════════════════════════════════
// STATO APPLICAZIONE
// ═══════════════════════════════════════════════════════════════

let db            = loadDbLocal();
let currentOppId  = null;
let formSnapshot  = "";
let dirtyBypass   = false;

// ═══════════════════════════════════════════════════════════════
// FORM DIRTY
// ═══════════════════════════════════════════════════════════════

function getFormState(){
  return {
    lead:           ui.lead?.value||"",
    createdAt:      ui.createdAt?.value||"",
    name:           ui.oppName?.value||"",
    status:         ui.oppStatus?.value||"",
    phase:          ui.oppPhase?.value||"",
    product:        ui.product?.value||"",
    probability:    ui.probability?.value||"",
    valueExpected:  ui.valueExpected?.value||"",
    fiscalYear:     ui.oppFiscalYear?.value||"",
    serviceCost:    ui.serviceCost?.value||"",
    split:          !!(ui.oppSplit && ui.oppSplit.checked),
    nextAction:     ui.nextAction?.value||"",
    nextActionDate: ui.nextActionDate?.value||"",
    notes:          ui.notes?.value||"",
    leadContactName:ui.leadContactName?.value||"",
    leadPhone:      ui.leadPhone?.value||"",
    leadEmail:      ui.leadEmail?.value||"",
    owner:          getOwnerFromPills(),
    contractNumber: (document.getElementById("contractNumber")?.value||"").trim(),
  };
}
function setFormSnapshot(){ formSnapshot = JSON.stringify(getFormState()); }
function isFormDirty(){ return !dirtyBypass && JSON.stringify(getFormState()) !== formSnapshot; }

// ── SALVATAGGIO AUTOMATICO ──
// L'opportunità si salva da sola 1,5 secondi dopo l'ultima modifica, quando
// esci da un campo, prima di aprire un'altra opportunità e prima di chiudere
// la pagina. Una nuova opportunità viene creata appena ha Data e Nome.
let _autoTimer = null;
const AUTO_DELAY = 1500;
function setAutoStatus(txt, cls){
  if(!ui.dirtyHint) return;
  ui.dirtyHint.textContent = txt;
  ui.dirtyHint.className = "autosave-status " + (cls||"");
  ui.dirtyHint.style.display = txt ? "block" : "none";
}
function updateDirtyHint(){
  if(isFormDirty()){
    setAutoStatus("✏️ Modifiche in corso…", "saving");
    clearTimeout(_autoTimer);
    _autoTimer = setTimeout(autoSaveOpp, AUTO_DELAY);
  }
}
function autoSaveOpp(){
  clearTimeout(_autoTimer); _autoTimer = null;
  if(!isFormDirty()) return true;
  // mentre scrivi il nome del cliente aspetto che tu esca dal campo,
  // per non creare in rubrica clienti con il nome a metà ("Con", "Conf"…)
  if(document.activeElement === ui.lead){ _autoTimer = setTimeout(autoSaveOpp, AUTO_DELAY); return false; }
  if(!ui.createdAt.value || !ui.oppName.value.trim()){
    setAutoStatus(currentOppId ? "⚠️ Data creazione e Nome opportunità sono obbligatori: modifica non ancora salvata"
                               : "Nuova opportunità: si salverà da sola appena inserisci il Nome", "warn");
    return false;
  }
  persistForm();
  const t = new Date().toLocaleTimeString("it-IT",{hour:"2-digit",minute:"2-digit"});
  setAutoStatus(`✓ Salvato automaticamente alle ${t}`, "saved");
  return true;
}
// Salvataggio vero e proprio dei campi del form (usato da autosalvataggio e Invio)
function persistForm(){
  // opportunità persa/abbandonata: niente prossima azione commerciale
  if(["chiusa persa","abbandonata"].includes(ui.oppStatus.value)){
    if(document.activeElement !== ui.nextAction)     ui.nextAction.value = "";
    if(document.activeElement !== ui.nextActionDate) ui.nextActionDate.value = "";
  }
  // aggiorna il progressivo dei numeri contratto (prima avveniva solo col pulsante Salva)
  try{
    const cn = (document.getElementById("contractNumber")?.value||"").trim();
    if(/^\d{5}$/.test(cn)){
      const m = JSON.parse(localStorage.getItem(CONTRACT_SEQ_KEY)||"{}");
      const yy = cn.slice(0,2), n = parseInt(cn.slice(2),10);
      if(n > (m[yy]||0)){ m[yy] = n; localStorage.setItem(CONTRACT_SEQ_KEY, JSON.stringify(m)); }
    }
  } catch {}
  upsertLeadFromInputs();
  const o = formToOpp();
  const idx = db.opportunities.findIndex(x => x.id === o.id);
  if(idx === -1){
    db.opportunities.push(o);
  } else {
    o.invoices = db.opportunities[idx].invoices || [];
    db.opportunities[idx] = o;
  }
  const savedIdx = db.opportunities.findIndex(x => x.id === o.id);
  clearNextActionDateForOpp(savedIdx);
  applyInvoiceAutoStatus(savedIdx);
  const isNew = currentOppId !== o.id;
  currentOppId = o.id;
  ui.deleteBtn.disabled = false;
  const badge = o.oppId ? `<span class="oppid-badge">${escapeHtml(o.oppId)}</span>` : "";
  ui.fileInfo.innerHTML = `${badge}ID interno: ${o.id}`;
  saveDb();
  refreshLeadDatalist();
  renderAll();
  // se un campo è stato aggiornato in automatico (es. data prossima azione
  // azzerata, stato ricavato dalle fatture) lo riporto nel form
  const fresh = normalizeOpp(db.opportunities[savedIdx]);
  if(ui.nextActionDate && ui.nextActionDate.value !== (fresh.nextActionDate||"") && document.activeElement !== ui.nextActionDate) ui.nextActionDate.value = fresh.nextActionDate||"";
  if(ui.oppStatus.value !== fresh.status && document.activeElement !== ui.oppStatus) ui.oppStatus.value = fresh.status;
  if(ui.oppPhase.value  !== fresh.phase  && document.activeElement !== ui.oppPhase)  ui.oppPhase.value  = fresh.phase;
  setFormSnapshot();
  setOppHeading();
  return isNew;
}
/**
 * Se il form non è dirty: risolve subito true (procedi).
 * Se è dirty: mostra una modal con tre bottoni e ritorna una Promise<boolean>.
 *   true  = l'utente ha scelto "Esci senza salvare" oppure ha salvato
 *   false = l'utente ha scelto "Annulla"
 */
// Prima di cambiare opportunità/schermata: salvo subito. Solo se c'è una NUOVA
// opportunità senza nome (quindi non salvabile) chiedo se scartarla.
function confirmIfDirty(){
  if(!isFormDirty()) return Promise.resolve(true);
  if(document.activeElement === ui.lead) ui.lead.blur();
  if(autoSaveOpp()) return Promise.resolve(true);
  const msg = currentOppId
    ? "Data creazione e Nome opportunità sono obbligatori: l'ultima modifica non è stata salvata.\n\nOK = esci e scarta l'ultima modifica\nAnnulla = resta e completa i campi"
    : "La nuova opportunità non ha ancora un Nome e non è stata salvata.\n\nOK = scartala\nAnnulla = resta e completala";
  return Promise.resolve(confirm(msg));
}

// ═══════════════════════════════════════════════════════════════
// SELECTS & DATALIST
// ═══════════════════════════════════════════════════════════════

function setSelectOptions(el, arr){
  el.innerHTML = "";
  for(const v of arr){
    const opt = document.createElement("option");
    opt.value = (v === "(tutti)" || v === "(tutte)") ? "" : v;
    opt.textContent = v;
    el.appendChild(opt);
  }
}

// ═══════════════════════════════════════════════════════════════
// FILTRI A CASELLE MULTIPLE (Fase, Prodotto)
// Permettono di selezionare più voci insieme (es. "docente presenza" +
// "docente online" per vedere tutti i corsi con docenza). Nessuna casella
// spuntata = nessun filtro (mostra tutte le voci).
// ═══════════════════════════════════════════════════════════════
function buildCheckFilter(boxEl, values, onChange){
  if(!boxEl) return;
  const actions = `<div class="check-actions">
    <button type="button" data-act="all">Tutte</button>
    <button type="button" data-act="none">Nessuna</button>
  </div>`;
  const rows = values.map(v=>`
    <label><input type="checkbox" value="${escapeHtml(v)}"/> ${escapeHtml(v)}</label>
  `).join("");
  boxEl.innerHTML = actions + rows;
  boxEl.querySelectorAll('input[type="checkbox"]').forEach(chk=>{
    chk.addEventListener("change", onChange);
  });
  boxEl.querySelector('[data-act="all"]').addEventListener("click", ()=>{
    boxEl.querySelectorAll('input[type="checkbox"]').forEach(c=>c.checked=true); onChange();
  });
  boxEl.querySelector('[data-act="none"]').addEventListener("click", ()=>{
    boxEl.querySelectorAll('input[type="checkbox"]').forEach(c=>c.checked=false); onChange();
  });
}

// Ritorna l'array dei valori spuntati in un box checkbox.
function getCheckedValues(boxEl){
  if(!boxEl) return [];
  return Array.from(boxEl.querySelectorAll('input[type="checkbox"]:checked')).map(c=>c.value);
}

function refreshOwnerSelects(){
  const owners = normalizeSalespeopleList(db.salespeople);
  db.salespeople = owners;
  if(ui.ownerFilter) setSelectOptions(ui.ownerFilter, ["(tutti)", ...owners]);
  buildOwnerPills(owners);
}

function buildOwnerPills(owners, selectValue){
  const group = document.getElementById("ownerRadioGroup");
  if(!group) return;
  const target = selectValue ||
    group.querySelector("input[type=radio]:checked")?.value ||
    (owners.includes("Renato") ? "Renato" : (owners[0] || ""));
  group.innerHTML = "";
  for(const name of owners){
    const lbl = document.createElement("label");
    lbl.className = "owner-radio-item";
    const inp = document.createElement("input");
    inp.type = "radio"; inp.name = "ownerRadio"; inp.value = name;
    inp.checked = (name === target);
    lbl.appendChild(inp);
    lbl.appendChild(document.createTextNode(name));
    group.appendChild(lbl);
  }
}

function getOwnerFromPills(){
  const group = document.getElementById("ownerRadioGroup");
  if(!group) return "";
  return group.querySelector("input[type=radio]:checked")?.value || "";
}

function setOwnerPill(name){
  const group = document.getElementById("ownerRadioGroup");
  if(!group) return;
  const owners = normalizeSalespeopleList(db.salespeople);
  buildOwnerPills(owners, name);
}

function refreshLeadDatalist(){
  if(!ui.leadList) return;
  ui.leadList.innerHTML = "";
  for(const name of (db.leads||[]).map(l=>l.name).filter(Boolean).sort((a,b)=>a.localeCompare(b,"it"))){
    const opt = document.createElement("option");
    opt.value = name;
    ui.leadList.appendChild(opt);
  }
}

function initSelects(){
  setSelectOptions(ui.statusFilter,  ENUM.status);
  buildCheckFilter(ui.phaseFilterBox,   ENUM.phaseValues,   renderAll);
  buildCheckFilter(ui.productFilterBox, ENUM.productValues, renderAll);
  refreshOwnerSelects();

  [
    [ui.oppStatus,   ENUM.statusValues],
    [ui.oppPhase,    ENUM.phaseValues],
    [ui.product,     ENUM.productValues],
    [ui.probability, ENUM.probability],
  ].forEach(([el, vals]) => {
    el.innerHTML = "";
    for(const v of vals){ const o=document.createElement("option"); o.value=v; o.textContent=v; el.appendChild(o); }
  });
}

// ═══════════════════════════════════════════════════════════════
// ID PROGRESSIVO
// ═══════════════════════════════════════════════════════════════

function allocateOppSeq(createdAt){
  const yy = yearCode(createdAt || todayStr());
  if(!d_nextSeqByYear()) db.nextOppSeqByYear = {};

  // Calcola il massimo effettivamente usato per questo anno (sicurezza anti-duplicati)
  let maxUsed = 0;
  for(const o of db.opportunities){
    if(yearCode(o.createdAt) === yy && typeof o.oppSeq === "number")
      maxUsed = Math.max(maxUsed, o.oppSeq);
  }
  const counter = Math.max(db.nextOppSeqByYear[yy] || 1, maxUsed + 1);
  db.nextOppSeqByYear[yy] = counter + 1;

  const seq   = counter;
  const oppId = buildOppId(yy, seq);
  return { oppSeq: seq, oppId };
}

/** Helper: restituisce true se nextOppSeqByYear è un oggetto valido */
function d_nextSeqByYear(){ return db.nextOppSeqByYear && typeof db.nextOppSeqByYear === "object" && !Array.isArray(db.nextOppSeqByYear); }

// ═══════════════════════════════════════════════════════════════
// RIGHE DI DETTAGLIO FATTURA
// ═══════════════════════════════════════════════════════════════


// ═══════════════════════════════════════════════════════════════
// LEADS (rubrica)
// ═══════════════════════════════════════════════════════════════

function normLeadKey(name){ return String(name||"").trim().toLowerCase(); }
function getLeadByName(name){
  const key = normLeadKey(name);
  return key ? (db.leads||[]).find(l => normLeadKey(l.name)===key)||null : null;
}
function upsertLeadFromInputs(){
  const name = ui.lead.value.trim();
  if(!name) return;
  if(!Array.isArray(db.leads)) db.leads = [];
  const existing = getLeadByName(name);
  // Referente, telefono ed email non sono più nel form: si conservano quelli già in rubrica
  const payload = { name,
    contactName: ui.leadContactName ? ui.leadContactName.value.trim() : (existing?.contactName||""),
    phone:       ui.leadPhone       ? ui.leadPhone.value.trim()       : (existing?.phone||""),
    email:       ui.leadEmail       ? ui.leadEmail.value.trim()       : (existing?.email||""),
    updatedAt:nowIso(), createdAt:existing?.createdAt||nowIso() };
  if(existing) Object.assign(existing, payload);
  else db.leads.push(payload);
}
// Intestazione del dettaglio: "OPP-26-012 · Nome" oppure "Nuova opportunità"
function setOppHeading(){
  const el = document.getElementById("oppHeading"); if(!el) return;
  const o = currentOppId ? db.opportunities.find(x => x.id === currentOppId) : null;
  const name = (ui.oppName?.value || "").trim() || (o?.name || "");
  if(o){
    el.className = "opp-heading";
    el.innerHTML = `${o.oppId ? `<span class="oppid-badge">${escapeHtml(o.oppId)}</span>` : ""}<span>${escapeHtml(name || "(senza nome)")}</span>`;
  } else {
    el.className = "opp-heading new";
    el.textContent = name ? `Nuova opportunità · ${name}` : "Nuova opportunità";
  }
}

function fillLeadContactFields(name){
  if(!ui.leadContactName) return;   // campi non più presenti nel form
  const lead = getLeadByName(name);
  ui.leadContactName.value = lead?.contactName||"";
  ui.leadPhone.value       = lead?.phone||"";
  ui.leadEmail.value       = lead?.email||"";
}

/** Aggiorna il menu a tendina "Anno creazione" con gli anni presenti nel db */
function refreshYearFilter(){
  if(!ui.yearFilter) return;
  const current = ui.yearFilter.value;
  const years = [...new Set(
    db.opportunities
      .map(o => (o.createdAt||"").slice(0,4))
      .filter(y => /^\d{4}$/.test(y))
  )].sort((a,b) => b.localeCompare(a)); // più recente prima

  ui.yearFilter.innerHTML = `<option value="all">(tutti gli anni)</option>`;
  for(const y of years){
    const opt = document.createElement("option");
    opt.value = y; opt.textContent = y;
    ui.yearFilter.appendChild(opt);
  }
  // ripristina selezione precedente se ancora valida
  if(years.includes(current)) ui.yearFilter.value = current;
}

/** Elenco anni da mostrare nei menu competenza: da 2025 fino a 5 anni dopo
 *  l'anno corrente (si sposta da solo ogni anno), più eventuali anni già
 *  presenti nei dati (creazione o competenza). */
function relevantYears(){
  const set = new Set();
  const nowY = new Date().getFullYear();
  for(let y = 2025; y <= nowY + 5; y++) set.add(String(y));
  (db.opportunities||[]).forEach(o=>{
    const cy = (o.createdAt||"").slice(0,4); if(/^\d{4}$/.test(cy)) set.add(cy);
    if(o.fiscalYear && /^\d{4}$/.test(String(o.fiscalYear))) set.add(String(o.fiscalYear));
  });
  return [...set].sort((a,b)=>b.localeCompare(a)); // più recente prima
}

/** Popola il filtro "Anno competenza fattura". */
function refreshFiscalYearFilter(){
  if(!ui.fiscalYearFilter) return;
  const current = ui.fiscalYearFilter.value;
  const years = relevantYears();
  ui.fiscalYearFilter.innerHTML = `<option value="all">(tutti gli anni)</option>`;
  for(const y of years){
    const opt = document.createElement("option");
    opt.value = y; opt.textContent = y;
    ui.fiscalYearFilter.appendChild(opt);
  }
  if(current && (years.includes(current) || current === "all")) ui.fiscalYearFilter.value = current;
}

/** Popola il menu "Anno competenza fattura" nel form opportunità. */
function refreshOppFiscalYearSelect(){
  if(!ui.oppFiscalYear) return;
  const current = ui.oppFiscalYear.value;
  const years = relevantYears();
  ui.oppFiscalYear.innerHTML = `<option value="">(anno di creazione)</option>`;
  for(const y of years){
    const opt = document.createElement("option");
    opt.value = y; opt.textContent = y;
    ui.oppFiscalYear.appendChild(opt);
  }
  if(current) ui.oppFiscalYear.value = current;
}
// ═══════════════════════════════════════════════════════════════

function oppToForm(o){
  currentOppId = o.id;
  const owners = normalizeSalespeopleList(db.salespeople);
  ui.lead.value           = o.lead;
  fillLeadContactFields(o.lead);
  ui.createdAt.value      = o.createdAt;
  // Usa il commerciale salvato nell'opportunità — pill selezionabile
  { const ownerVal = (o.owner && owners.includes(o.owner)) ? o.owner : (owners.includes("Renato") ? "Renato" : (owners[0]||"")); setOwnerPill(ownerVal); }
  ui.oppName.value        = o.name;
  ui.oppStatus.value      = o.status;
  ui.oppPhase.value       = o.phase;
  ui.product.value        = o.product;
  ui.valueExpected.value  = o.valueExpected || "";
  refreshOppFiscalYearSelect();
  if(ui.oppFiscalYear) ui.oppFiscalYear.value = o.fiscalYear || "";
  ui.probability.value    = o.probability;
  ui.nextAction.value     = o.nextAction;
  ui.nextActionDate.value = o.nextActionDate || "";
  ui.notes.value          = o.notes;
  ui.serviceCost.value    = o.serviceCost || "";
  if(ui.oppSplit) ui.oppSplit.checked = (o.split === true);

  renderInvoices(o.invoices);
  renderCalcBox(o);

  ui.deleteBtn.disabled = false;
  const badge = o.oppId ? `<span class="oppid-badge">${escapeHtml(o.oppId)}</span>` : "";
  ui.fileInfo.innerHTML = `${badge}ID interno: ${o.id}`;

  // Mostra/nasconde banner archiviato e pulsanti
  const isArch = o.archived === true;
  if(ui.archivedBanner) ui.archivedBanner.style.display = isArch ? "block" : "none";
  if(ui.archiveBtn){
    ui.archiveBtn.style.display = isArch ? "none" : "";
    ui.archiveBtn.textContent   = "📦 Archivia";
  }
  if(ui.deleteBtn) ui.deleteBtn.style.display = isArch ? "" : "none";

  const contractEl = document.getElementById("contractNumber");
  if(contractEl) contractEl.value = o.contractNumber || "";
  renderContactLog(o);
  if(document.getElementById("logDate")) document.getElementById("logDate").value = todayStr();
  setOppHeading();
  setFormSnapshot();
  clearTimeout(_autoTimer);
  setAutoStatus("Le modifiche si salvano automaticamente", "");
}

function formToOpp(){
  const existing = db.opportunities.find(x => x.id === currentOppId);
  const inv = existing?.invoices || [];
  const seqData = existing ? { oppSeq: existing.oppSeq, oppId: existing.oppId } : allocateOppSeq(ui.createdAt.value || todayStr());
  return normalizeOpp({
    id:             currentOppId || uid(),
    ...seqData,
    lead:           ui.lead.value.trim(),
    createdAt:      ui.createdAt.value,
    owner:          getOwnerFromPills() || (normalizeSalespeopleList(db.salespeople).includes("Renato") ? "Renato" : (db.salespeople?.[0]||"")),
    name:           ui.oppName.value.trim(),
    status:         ui.oppStatus.value,
    phase:          ui.oppPhase.value,
    product:        ui.product.value,
    valueExpected:  ui.valueExpected.value,
    fiscalYear:     ui.oppFiscalYear?.value||"",
    probability:    ui.probability.value,
    nextAction:     ui.nextAction.value.trim(),
    nextActionDate: ui.nextActionDate.value,
    notes:          ui.notes.value.trim(),
    serviceCost:    ui.serviceCost.value,
    split:          !!(ui.oppSplit && ui.oppSplit.checked),
    contractNumber: (document.getElementById("contractNumber")?.value || "").trim(),
    invoices:       inv,
    archived:       existing?.archived === true,   // prima andava perso: salvare un'archiviata la ripristinava
    contactLog:     existing?.contactLog || [],
    ignoredChecks:  existing?.ignoredChecks || [],
    createdAtTs:    existing?.createdAtTs || nowIso(),
    updatedAt:      nowIso(),
  });
}

// ═══════════════════════════════════════════════════════════════
// STORICO CONTATTI
// Ogni opportunità ha il suo registro: data, tipo di contatto, esito.
// Si salva subito (come le fatture), senza passare dal salvataggio del form.
// ═══════════════════════════════════════════════════════════════
const LOG_TYPE_ICON = { "Telefonata":"📞", "Email":"✉️", "Videochiamata":"🎥", "Incontro":"🤝", "LinkedIn":"💼", "Nota":"📝" };
function fmtDateIt(s){ if(!s) return "—"; const [y,m,d]=String(s).slice(0,10).split("-"); return `${d}/${m}/${y}`; }
function lastContactDate(o){ return (o.contactLog||[]).reduce((m,x)=> (x.date||"") > m ? x.date : m, ""); }
function renderContactLog(o){
  const el = document.getElementById("logList"); if(!el) return;
  const list = [...((o && o.contactLog) || [])].sort((a,b)=> (b.date||"").localeCompare(a.date||"") || (b.createdAt||"").localeCompare(a.createdAt||""));
  if(!list.length){ el.className = "log-list muted"; el.textContent = "Nessun contatto registrato."; return; }
  el.className = "log-list";
  el.innerHTML = list.map(x => `<div class="log-row">
      <span class="log-date">${fmtDateIt(x.date)}</span>
      <span class="log-type">${LOG_TYPE_ICON[x.type]||"•"} ${escapeHtml(x.type||"")}</span>
      <span class="log-text">${escapeHtml(x.text||"")}</span>
      <button type="button" class="log-del" data-id="${escapeHtml(x.id)}" title="Elimina">✕</button>
    </div>`).join("");
  el.querySelectorAll(".log-del").forEach(b => b.onclick = () => {
    if(!confirm("Eliminare questa voce dello storico?")) return;
    const idx = db.opportunities.findIndex(x => x.id === currentOppId); if(idx === -1) return;
    db.opportunities[idx].contactLog = (db.opportunities[idx].contactLog||[]).filter(x => x.id !== b.dataset.id);
    db.opportunities[idx].updatedAt = nowIso();
    saveDb(); renderAll(); renderContactLog(normalizeOpp(db.opportunities[idx]));
  });
}
function addContactLog(){
  const text = (document.getElementById("logText")?.value || "").trim();
  if(!text){ document.getElementById("logText")?.focus(); return; }
  // un'opportunità nuova va prima salvata (serve almeno il Nome)
  if(!currentOppId && !autoSaveOpp()){ alert("Inserisci prima il Nome dell'opportunità."); return; }
  if(isFormDirty()) autoSaveOpp();
  const idx = db.opportunities.findIndex(x => x.id === currentOppId); if(idx === -1) return;
  const entry = { id: uid(), date: document.getElementById("logDate").value || todayStr(),
    type: document.getElementById("logType").value || "Nota", text, createdAt: nowIso() };
  db.opportunities[idx].contactLog = [...(db.opportunities[idx].contactLog||[]), entry];
  db.opportunities[idx].updatedAt = nowIso();
  saveDb(); renderAll();
  renderContactLog(normalizeOpp(db.opportunities[idx]));
  document.getElementById("logText").value = "";
  document.getElementById("logDate").value = todayStr();
}

function resetInvoiceInputs(){
  ui.invPlannedDate.value   = "";
  ui.invPlannedAmount.value = "";
  ui.invNumber.value        = "";
  ui.invDate.value          = "";
  ui.invAmount.value        = "";
}

function newOpp(){
  currentOppId = null;
  ui.oppForm.reset();
  ui.createdAt.value    = todayStr();
  // Commerciale di default: Renato (se presente nell'elenco), altrimenti il primo disponibile
  { const owners = normalizeSalespeopleList(db.salespeople); setOwnerPill(owners.includes("Renato") ? "Renato" : (owners[0]||"")); }
  ui.oppStatus.value    = "aperta";
  ui.oppPhase.value     = "contatto iniziale";
  ui.product.value      = "da definire";
  ui.probability.value  = "50%";
  refreshOppFiscalYearSelect();
  if(ui.oppFiscalYear) ui.oppFiscalYear.value = "";
  if(ui.oppSplit) ui.oppSplit.checked = false;
  ui.deleteBtn.disabled = true;
  if(ui.archivedBanner) ui.archivedBanner.style.display = "none";
  if(ui.archiveBtn)     ui.archiveBtn.style.display = "";
  if(ui.deleteBtn)      ui.deleteBtn.style.display  = "none";
  if(ui.invStatus) ui.invStatus.value = "pianificata";
  resetInvoiceInputs();
  ui.invList.textContent = "Nessuna riga fattura.";
  ui.invList.classList.add("muted");
  ui.calcBox.textContent = "";
  ui.fileInfo.textContent = "";
  const contractEl = document.getElementById("contractNumber");
  if(contractEl) contractEl.value = "";
  renderContactLog(null);
  if(document.getElementById("logDate")) document.getElementById("logDate").value = todayStr();
  setOppHeading();
  setFormSnapshot();
  clearTimeout(_autoTimer);
  setAutoStatus("Nuova opportunità: si salverà da sola appena inserisci il Nome", "");
}

// ═══════════════════════════════════════════════════════════════
// FATTURE
// ═══════════════════════════════════════════════════════════════

function totalIssued(o){ return (o.invoices||[]).filter(x=>x.status==="emessa").reduce((s,x)=>s+toNum(x.amount),0); }
function totalPlanned(o){ return (o.invoices||[]).filter(x=>x.status==="pianificata").reduce((s,x)=>s+toNum(x.plannedAmount),0); }

// Base di importo per il MOL di UNA opportunità, a cascata:
//   emesso (se > 0) → pianificato (se > 0) → valore previsto.
// Ritorna { base, label } dove label = "emesso" | "pianificato" | "valore previsto".
function molBaseFor(o){
  const issued = totalIssued(o), planned = totalPlanned(o), expected = toNum(o.valueExpected);
  if(issued > 0)  return { base: issued,   label: "emesso" };
  if(planned > 0) return { base: planned,  label: "pianificato" };
  return { base: expected, label: "valore previsto" };
}

function renderCalcBox(o){
  const issued = totalIssued(o), planned = totalPlanned(o), cost = toNum(o.serviceCost);
  const expected = toNum(o.valueExpected);

  // Base di calcolo del MOL, a cascata (usa l'helper condiviso):
  //   1) fatturato EMESSO se presente  → MOL effettivo
  //   2) altrimenti PIANIFICATO se presente → MOL previsto
  //   3) altrimenti "Valore previsto €" → MOL stimato
  const bd = molBaseFor(o);
  const base = bd.base, baseLabel = bd.label;
  const molKind = bd.label === "emesso" ? "effettivo" : bd.label === "pianificato" ? "previsto" : "stimato";

  const mol = base - cost;
  const molPct = base > 0 ? (mol/base)*100 : 0;

  // Rilevamento discrepanza: se c'è una fattura (emessa o pianificata) il cui
  // totale differisce dal "Valore previsto", segnalo la cosa.
  const invoiceBase = issued + planned; // totale fatture (emesse + pianificate), come in "Da sistemare"
  const hasInvoice = (issued > 0 || planned > 0);
  const discrepancy = hasInvoice && expected > 0 && Math.abs(invoiceBase - expected) > 0.005;

  ui.calcBox.innerHTML =
    `<div><b>Fatturata (emessa)?</b> ${issued>0?"SÌ":"NO"}</div>` +
    `<div><b>Fatturato emesso</b>: € ${eur(issued)}</div>` +
    `<div><b>Fatture pianificate</b>: € ${eur(planned)}</div>` +
    `<div><b>Valore previsto</b>: € ${eur(expected)}</div>` +
    `<div><b>Costo servizio</b>: € ${eur(cost)}</div>` +
    `<div style="margin-top:6px;padding-top:6px;border-top:1px solid #e5e8f0;">` +
      `<b>MOL (${molKind})</b>: € ${eur(mol)} — ${molPct.toFixed(1)}%` +
      `<div class="muted" style="font-size:11px;margin-top:2px;">Calcolato su ${baseLabel}: € ${eur(base)}</div>` +
    `</div>` +
    (discrepancy
      ? `<div style="margin-top:8px;padding:8px 10px;background:#fff4ec;border:1px solid #f0c89a;border-radius:8px;color:#c75a00;font-size:12px;">` +
        `⚠ <b>Discrepanza importi</b>: il totale delle fatture (€ ${eur(invoiceBase)}) è diverso dal Valore previsto (€ ${eur(expected)}). ` +
        `Differenza: € ${eur(invoiceBase-expected)}. Verifica e allinea i due valori.` +
        `</div>`
      : "");
}

function invoiceSortKey(inv){ return (inv.status==="pianificata" ? inv.plannedDate : inv.date) || inv.createdAt || ""; }

function renderInvoices(invoices){
  ui.invList.innerHTML = "";
  if(!invoices || invoices.length === 0){
    ui.invList.textContent = "Nessuna riga fattura.";
    ui.invList.classList.add("muted");
    return;
  }
  ui.invList.classList.remove("muted");
  const sorted = [...invoices].map(normalizeInvoice).sort((a,b)=>invoiceSortKey(b).localeCompare(invoiceSortKey(a)));
  for(const inv of sorted){
    const div = document.createElement("div"); div.className = "item";
    const left = document.createElement("div");
    const s = document.createElement("strong");
    const meta = document.createElement("div"); meta.className = "meta";
    if(inv.status === "pianificata"){
      s.textContent = `📅 Pianificata — € ${toNum(inv.plannedAmount).toFixed(2)}`;
      meta.textContent = `Data prevista: ${inv.plannedDate||"-"} • ID: ${inv.id}`;
    } else {
      s.textContent = `${inv.number||"(senza numero)"} — € ${toNum(inv.amount).toFixed(2)}`;
      meta.textContent = `Data: ${inv.date||"-"} • ID: ${inv.id}`;
    }
    left.appendChild(s); left.appendChild(meta);
    const right = document.createElement("div"); right.style.cssText = "display:flex;gap:6px;";
    if(inv.status === "pianificata"){
      const btn = document.createElement("button"); btn.type = "button"; btn.textContent = "Segna come emessa";
      btn.addEventListener("click", () => markPlannedAsIssued(inv.id));
      right.appendChild(btn);
    }
    const del = document.createElement("button"); del.type = "button"; del.textContent = "🗑";
    del.addEventListener("click", () => deleteInvoice(inv.id));
    right.appendChild(del);
    div.appendChild(left); div.appendChild(right);
    ui.invList.appendChild(div);
  }
}

function clearNextActionDateForOpp(idx){
  const opp = db.opportunities?.[idx];
  if(!opp) return;
  if(Array.isArray(opp.invoices) && opp.invoices.length > 0){
    opp.nextActionDate = "";
    if(ui.nextActionDate) ui.nextActionDate.value = "";
  }
}

/**
 * Aggiorna automaticamente stato, fase e probabilità in base alle fatture presenti.
 * Regole (in ordine di priorità):
 *   - almeno una fattura EMESSA  → stato "chiusa vinta", fase "conseguita - fatturata",    prob. "100%"
 *   - almeno una fattura PIANIFICATA (e nessuna emessa) → stato "chiusa vinta", fase "conseguita - non fatturata", prob. "100%"
 *   - nessuna fattura → nessuna modifica automatica
 * Aggiorna sia il db che i controlli del form aperto.
 */
function applyInvoiceAutoStatus(idx){
  const opp = db.opportunities?.[idx];
  if(!opp) return;

  const invoices = (opp.invoices||[]).map(normalizeInvoice);
  const hasIssued   = invoices.some(i => i.status === "emessa");
  const hasPlanned  = invoices.some(i => i.status === "pianificata");

  if(!hasIssued && !hasPlanned) return; // nessuna fattura: non toccare nulla

  let newStatus, newPhase;
  if(hasIssued){
    newStatus = "chiusa vinta";
    newPhase  = "conseguita - fatturata";
  } else {
    newStatus = "chiusa vinta";
    newPhase  = "conseguita - non fatturata";
  }
  const newProb = "100%";

  opp.status      = newStatus;
  opp.phase       = newPhase;
  opp.probability = newProb;

  // Aggiorna il form se è l'opportunità correntemente aperta
  if(opp.id === currentOppId){
    if(ui.oppStatus)   ui.oppStatus.value   = newStatus;
    if(ui.oppPhase)    ui.oppPhase.value     = newPhase;
    if(ui.probability) ui.probability.value  = newProb;
  }
}

// Prima di registrare una fattura: se con questo importo il totale delle fatture
// (emesse + pianificate) non torna con il "Valore previsto", chiede quale usare.
// Ritorna una Promise con l'importo scelto, oppure null se si annulla.
function chooseInvoiceAmount(opp, amount, excludeId){
  const exp = toNum(opp.valueExpected);
  const others = (opp.invoices||[]).map(normalizeInvoice).filter(i => i.id !== excludeId)
    .reduce((s, i) => s + (i.status === "emessa" ? toNum(i.amount) : toNum(i.plannedAmount)), 0);
  if(exp <= 0 || amount <= 0 || Math.abs(others + amount - exp) <= 0.005) return Promise.resolve(amount);
  const fill = Math.round((exp - others) * 100) / 100;
  return new Promise(resolve => {
    ui.modalTitle.textContent = "Importo diverso dal valore previsto";
    ui.modalBody.innerHTML = `
      <div style="font-size:14px;line-height:1.6;margin-bottom:14px;">
        Hai inserito <b>€ ${eur(amount)}</b>, ma il valore previsto dell'opportunità è <b>€ ${eur(exp)}</b>${others > 0 ? ` e le altre fatture già registrate valgono <b>€ ${eur(others)}</b>` : ""}.
        ${fill > 0 ? "" : "<br>Le altre fatture coprono già tutto il valore previsto."}
      </div>
      <div style="display:flex;gap:8px;flex-wrap:wrap;">
        <button type="button" id="_amtKeep" style="width:auto;padding:8px 14px;background:#1a2744;color:#fff;border-color:#1a2744;">✓ Confermo € ${eur(amount)}</button>
        ${fill > 0 ? `<button type="button" id="_amtFill" style="width:auto;padding:8px 14px;background:#1a7a3a;color:#fff;border-color:#1a7a3a;">${others > 0 ? "Uso l'importo che completa il previsto" : "Uso il valore previsto"}: € ${eur(fill)}</button>` : ""}
        <button type="button" id="_amtCancel" style="width:auto;padding:8px 14px;">Annulla</button>
      </div>`;
    ui.modal.classList.remove("hidden");
    const done = v => { closeModal(); resolve(v); };
    document.getElementById("_amtKeep").onclick = () => done(amount);
    const f = document.getElementById("_amtFill"); if(f) f.onclick = () => done(fill);
    document.getElementById("_amtCancel").onclick = () => done(null);
  });
}

async function addInvoice(){
  if(!currentOppId){ alert("Salva prima l'opportunità, poi aggiungi le fatture."); return; }
  const kind = ui.invStatus?.value || "emessa";
  const idx  = db.opportunities.findIndex(x => x.id === currentOppId);
  if(idx === -1) return;
  db.opportunities[idx].invoices = (db.opportunities[idx].invoices||[]).map(normalizeInvoice);

  if(kind === "pianificata"){
    const plannedDate   = ui.invPlannedDate.value;
    let plannedAmount = toNum(ui.invPlannedAmount.value);
    if(!plannedDate && plannedAmount === 0){ alert("Compila almeno Data prevista o Importo previsto."); return; }
    const chosenP = await chooseInvoiceAmount(normalizeOpp(db.opportunities[idx]), plannedAmount);
    if(chosenP === null) return;   // annullato: i campi restano compilati
    plannedAmount = chosenP;
    db.opportunities[idx].invoices.push(normalizeInvoice({ id:uid(), status:"pianificata", plannedDate, plannedAmount, createdAt:nowIso(), updatedAt:nowIso() }));
    ui.invPlannedDate.value = ""; ui.invPlannedAmount.value = "";
  } else {
    const number = ui.invNumber.value.trim(), date = ui.invDate.value;
    let amount = toNum(ui.invAmount.value);
    if(!number && !date && amount === 0){ alert("Compila almeno uno tra numero, data o importo."); return; }
    const chosenE = await chooseInvoiceAmount(normalizeOpp(db.opportunities[idx]), amount);
    if(chosenE === null) return;
    amount = chosenE;
    db.opportunities[idx].invoices.push(normalizeInvoice({ id:uid(), status:"emessa", number, date, amount, createdAt:nowIso(), updatedAt:nowIso() }));
    ui.invNumber.value = ""; ui.invDate.value = ""; ui.invAmount.value = "";
  }

  db.opportunities[idx].updatedAt = nowIso();
  clearNextActionDateForOpp(idx);
  applyInvoiceAutoStatus(idx);
  renderInvoices(db.opportunities[idx].invoices);
  saveDb();
  renderAll();
  const fresh = db.opportunities.find(x => x.id === currentOppId);
  if(fresh) renderCalcBox(normalizeOpp(fresh));

}

function deleteInvoice(invId){
  const idx = db.opportunities.findIndex(x => x.id === currentOppId);
  if(idx === -1) return;
  db.opportunities[idx].invoices = (db.opportunities[idx].invoices||[]).map(normalizeInvoice).filter(x=>x.id!==invId);
  db.opportunities[idx].updatedAt = nowIso();
  applyInvoiceAutoStatus(idx);
  saveDb();
  renderAll();
}

async function markPlannedAsIssued(invId){
  const idx = db.opportunities.findIndex(x => x.id === currentOppId);
  if(idx === -1) return;
  // Lavora direttamente sul raw db per non perdere owner e altri campi
  const raw = db.opportunities[idx];
  const opp = normalizeOpp(raw);
  const inv = (opp.invoices||[]).find(x => x.id === invId);
  if(!inv) return;
  const num    = prompt("Numero fattura (es. 12/2026):", ""); if(num === null) return;
  const dt     = prompt("Data fattura (YYYY-MM-DD):", todayStr()); if(dt === null) return;
  const amtStr = prompt("Importo fatturato (€):", toNum(inv.plannedAmount).toFixed(2)); if(amtStr === null) return;
  const amt = await chooseInvoiceAmount(opp, toNum(String(amtStr).replace(",", ".")), invId);
  if(amt === null) return;
  const newInvoices = opp.invoices.map(x => x.id !== invId ? x : normalizeInvoice({
    ...x, status:"emessa", number:num.trim(), date:(dt||"").trim(), amount:amt, updatedAt:nowIso()
  }));
  // Aggiorna solo le fatture e updatedAt — non toccare owner né altri campi
  raw.invoices  = newInvoices;
  raw.updatedAt = nowIso();
  clearNextActionDateForOpp(idx);
  applyInvoiceAutoStatus(idx);
  saveDb();
  renderAll();
}

// ═══════════════════════════════════════════════════════════════
// SALVA / ELIMINA OPPORTUNITÀ
// ═══════════════════════════════════════════════════════════════

function saveOpp(e){
  e.preventDefault();
  if(document.activeElement === ui.lead) ui.lead.blur();
  autoSaveOpp();
}

function archiveOpp(){
  if(!currentOppId) return;
  if(!confirm("Archiviare questa opportunità? Non apparirà più nei conteggi né nella lista normale. Potrai recuperarla con il filtro Archivio.")) return;
  const idx = db.opportunities.findIndex(x => x.id === currentOppId);
  if(idx === -1) return;
  db.opportunities[idx].archived  = true;
  db.opportunities[idx].updatedAt = nowIso();
  saveDb();
  renderAll();
  // Aggiorna banner e pulsanti senza uscire dall'opportunità
  const fresh = db.opportunities.find(x => x.id === currentOppId);
  if(fresh) oppToForm(normalizeOpp(fresh));
}

function restoreOpp(){
  if(!currentOppId) return;
  const idx = db.opportunities.findIndex(x => x.id === currentOppId);
  if(idx === -1) return;
  db.opportunities[idx].archived  = false;
  db.opportunities[idx].updatedAt = nowIso();
  saveDb();
  renderAll();
  const fresh = db.opportunities.find(x => x.id === currentOppId);
  if(fresh) oppToForm(normalizeOpp(fresh));
}

function deleteOpp(){
  if(!currentOppId) return;
  const o = db.opportunities.find(x => x.id === currentOppId);
  if(!o?.archived){
    alert("Puoi eliminare definitivamente solo le opportunità già archiviate.");
    return;
  }
  if(!confirm("ATTENZIONE: eliminazione definitiva e irreversibile. Continuare?")) return;
  if(!confirm("Sei sicuro? I dati non potranno essere recuperati.")) return;
  db.opportunities = db.opportunities.filter(x => x.id !== currentOppId);
  if(!Array.isArray(db.deleted)) db.deleted = [];
  db.deleted.push({ id: currentOppId, at: nowIso() });   // non deve ricomparire dalla sincronizzazione
  currentOppId = null;                                     // evita che il salvataggio automatico la ricrei
  saveDb();
  renderAll();
  newOpp();
}

function duplicateOpp(id){
  const o = db.opportunities.find(x => x.id === id);
  if(!o) return;
  const base   = normalizeOpp(o);
  const seqData = allocateOppSeq(todayStr());
  const copy   = normalizeOpp({ ...base, id:uid(), ...seqData, name:`${base.name} (copia)`, createdAt:todayStr(), createdAtTs:nowIso(), updatedAt:nowIso(), invoices:[] });
  db.opportunities.unshift(copy);
  saveDb();
  renderAll();
  oppToForm(copy);
}

// ═══════════════════════════════════════════════════════════════
// FILTRI
// ═══════════════════════════════════════════════════════════════

function matchesDueFilter(o){
  const f = ui.dueFilter.value;
  if(f === "all") return true;
  const d = o.nextActionDate || ""; if(!d) return false;
  const today = todayStr();
  if(f === "overdue") return d < today;
  if(f === "today")   return d === today;
  if(f === "next7"){
    const t = new Date(today); const d7 = new Date(t.getTime()+7*86400000);
    const max = `${d7.getFullYear()}-${pad2(d7.getMonth()+1)}-${pad2(d7.getDate())}`;
    return d >= today && d <= max;
  }
  return true;
}

function monthRange(offset){
  const d = new Date(); d.setDate(1); d.setMonth(d.getMonth()+offset);
  const y=d.getFullYear(), m=d.getMonth();
  return { start:`${y}-${pad2(m+1)}-01`, end:`${y}-${pad2(m+1)}-${pad2(new Date(y,m+1,0).getDate())}` };
}

function matchesPlannedInvoiceFilter(o){
  const f = ui.invPlannedFilter?.value||"all"; if(f==="all") return true;
  const dates = (o.invoices||[]).map(normalizeInvoice).filter(i=>i.status==="pianificata"&&i.plannedDate).map(i=>i.plannedDate);
  if(dates.length===0) return false;
  if(f==="thisMonth"){ const {start,end}=monthRange(0);   return dates.some(d=>d>=start&&d<=end); }
  if(f==="lastMonth"){ const {start,end}=monthRange(-1);  return dates.some(d=>d>=start&&d<=end); }
  if(f==="nextMonth"){ const {start,end}=monthRange(1);   return dates.some(d=>d>=start&&d<=end); }
  if(f==="year"){      const y=new Date().getFullYear();   return dates.some(d=>d>=`${y}-01-01`&&d<=`${y}-12-31`); }
  return true;
}

function matchesIssuedInvoiceFilter(o){
  const f = ui.invIssuedFilter?.value||"all"; if(f==="all") return true;
  const dates = (o.invoices||[]).map(normalizeInvoice).filter(i=>i.status==="emessa"&&i.date).map(i=>i.date);
  if(dates.length===0) return false;
  if(f==="thisMonth"){ const {start,end}=monthRange(0);  return dates.some(d=>d>=start&&d<=end); }
  if(f==="lastMonth"){ const {start,end}=monthRange(-1); return dates.some(d=>d>=start&&d<=end); }
  if(f==="year"){      const y=new Date().getFullYear(); return dates.some(d=>d>=`${y}-01-01`&&d<=`${y}-12-31`); }
  return true;
}

// Elenco completo dei filtri del cruscotto con il loro valore, per l'intestazione del report.
// Ritorna [{ label, value, active }] nell'ordine in cui compaiono nella colonna Filtri.
function reportSelections(){
  const out = [];
  const selText = el => el && el.selectedOptions && el.selectedOptions[0] ? el.selectedOptions[0].textContent.trim() : "";
  const q = ui.q?.value.trim() || "";
  out.push({ label:"Ricerca",                     value: q ? `“${q}”` : "—", active: !!q });
  out.push({ label:"Anno creazione opportunità",  value: selText(ui.yearFilter),       active: (ui.yearFilter?.value||"all") !== "all" });
  out.push({ label:"Anno competenza fattura",     value: selText(ui.fiscalYearFilter), active: (ui.fiscalYearFilter?.value||"all") !== "all" });
  out.push({ label:"Stato",                       value: selText(ui.statusFilter),     active: !!ui.statusFilter?.value });
  const ph = getCheckedValues(ui.phaseFilterBox), pr = getCheckedValues(ui.productFilterBox);
  out.push({ label:"Fase",     value: ph.length ? ph.join(" · ") : "tutte", active: ph.length > 0 });
  out.push({ label:"Prodotto", value: pr.length ? pr.join(" · ") : "tutti", active: pr.length > 0 });
  out.push({ label:"Commerciale",          value: selText(ui.ownerFilter),      active: !!ui.ownerFilter?.value });
  out.push({ label:"Archivio",             value: selText(ui.archiveFilter),    active: (ui.archiveFilter?.value||"active") !== "active" });
  out.push({ label:"Prossime azioni",      value: selText(ui.dueFilter),        active: (ui.dueFilter?.value||"all") !== "all" });
  out.push({ label:"Fatture programmate",  value: selText(ui.invPlannedFilter), active: (ui.invPlannedFilter?.value||"all") !== "all" });
  out.push({ label:"Fatture emesse",       value: selText(ui.invIssuedFilter),  active: (ui.invIssuedFilter?.value||"all") !== "all" });
  return out;
}

// Caratteristiche per cui si possono suddividere le opportunità nel report.
const REPORT_GROUPS = {
  phase:      { label:"Fase",            key:o=>o.phase||"(senza fase)",          order:()=>ENUM.phaseValues },
  product:    { label:"Prodotto",        key:o=>o.product||"(senza prodotto)",    order:()=>ENUM.productValues },
  status:     { label:"Stato",           key:o=>o.status||"(senza stato)",        order:()=>ENUM.statusValues },
  owner:      { label:"Commerciale",     key:o=>o.owner||"(nessuno)",             order:()=>normalizeSalespeopleList(db.salespeople) },
  fiscalYear: { label:"Anno competenza", key:o=>fiscalYearOf(o),                  order:()=>[] },
  lead:       { label:"Cliente",         key:o=>o.lead||"(senza cliente)",        order:()=>[] },
};
// Suddivisione proposta in base ai filtri: la fase o il prodotto con più voci spuntate.
function defaultReportGrouping(){
  const ph = getCheckedValues(ui.phaseFilterBox).length, pr = getCheckedValues(ui.productFilterBox).length;
  if(ph > 1 && pr > 1) return { g1:"phase", g2:"product" };
  if(ph > 1) return { g1:"phase", g2:"none" };
  if(pr > 1) return { g1:"product", g2:"none" };
  if(!ui.statusFilter?.value) return { g1:"status", g2:"none" };
  return { g1:"phase", g2:"none" };
}

// Riepilogo testuale dei filtri attivi (usato nell'intestazione del report).
function activeFilterSummary(){
  const parts = [];
  const yf  = ui.yearFilter?.value||"all";
  const fyf = ui.fiscalYearFilter?.value||"all";
  const sf  = ui.statusFilter?.value||"";
  const of  = ui.ownerFilter?.value||"";
  const phases   = getCheckedValues(ui.phaseFilterBox);
  const products = getCheckedValues(ui.productFilterBox);
  const af  = ui.archiveFilter?.value||"active";
  if(yf !== "all")  parts.push(`Anno creazione ${yf}`);
  if(fyf !== "all") parts.push(`Competenza ${fyf}`);
  if(sf)  parts.push(`Stato: ${sf}`);
  if(of)  parts.push(`Commerciale: ${of}`);
  if(phases.length)   parts.push(`Fase: ${phases.length===1?phases[0]:phases.length+" voci"}`);
  if(products.length) parts.push(`Prodotto: ${products.length===1?products[0]:products.length+" voci"}`);
  if(af === "archived") parts.push("Archiviate");
  if(af === "all")      parts.push("Archiviate incluse");
  return parts.join(" · ");
}

function matchesFilters(o){
  const q   = ui.q.value.trim().toLowerCase();
  const sf  = ui.statusFilter.value;
  const phases   = getCheckedValues(ui.phaseFilterBox);   // array di fasi spuntate
  const products = getCheckedValues(ui.productFilterBox); // array di prodotti spuntati
  const of  = ui.ownerFilter?.value||"";
  const yf  = ui.yearFilter?.value||"all";
  const fyf = ui.fiscalYearFilter?.value||"all";
  const af  = ui.archiveFilter?.value||"active";

  // Filtro archivio — default: mostra solo attive
  if(af === "active"   &&  o.archived) return false;
  if(af === "archived" && !o.archived) return false;
  // af === "all": mostra tutto

  if(sf && o.status !== sf)    return false;
  // Fase/Prodotto: se nessuna casella spuntata → nessun filtro; altrimenti
  // l'opportunità deve rientrare tra le voci selezionate (logica OR).
  if(phases.length   > 0 && !phases.includes(o.phase))     return false;
  if(products.length > 0 && !products.includes(o.product)) return false;
  if(of && o.owner !== of)     return false;
  if(yf !== "all" && (o.createdAt||"").slice(0,4) !== yf) return false;
  if(fyf !== "all" && fiscalYearOf(o) !== fyf) return false;
  if(!matchesDueFilter(o))            return false;
  if(!matchesPlannedInvoiceFilter(o)) return false;
  if(!matchesIssuedInvoiceFilter(o))  return false;
  if(!q) return true;
  const invText = (o.invoices||[]).map(x=>{const i=normalizeInvoice(x); return [i.status,i.plannedDate,i.plannedAmount,i.number,i.date,i.amount].join(" ");}).join(" ");
  const logText = (o.contactLog||[]).map(x=>`${x.type} ${x.text}`).join(" ");
  return [o.lead,o.oppId,o.name,o.owner,o.status,o.phase,o.product,o.probability,o.nextAction,o.nextActionDate,o.notes,o.contractNumber||"" ,invText,logText].join(" ").toLowerCase().includes(q);
}

// ═══════════════════════════════════════════════════════════════
// RENDERING
// ═══════════════════════════════════════════════════════════════

function renderOwnerStats(all){
  const owners = normalizeSalespeopleList(db.salespeople);
  if(owners.length === 0) return "";
  const rows = owners.map(owner => {
    const mine = all.filter(o=>o.owner===owner);
    const open = mine.filter(o=>o.status==="aperta").length;
    const susp = mine.filter(o=>o.status==="sospesa").length;
    const won  = mine.filter(o=>o.status==="chiusa vinta").length;
    const lost = mine.filter(o=>["chiusa persa","abbandonata"].includes(o.status)).length;
    const pipe = mine.filter(o=>["aperta","sospesa"].includes(o.status)).reduce((s,o)=>s+toNum(o.valueExpected),0);
    const pipeW= mine.filter(o=>["aperta","sospesa"].includes(o.status)).reduce((s,o)=>s+toNum(o.valueExpected)*(toNum(String(o.probability||"0").replace("%",""))/100),0);
    const issued  = mine.reduce((s,o)=>s+totalIssued(o),0);
    const planned = mine.reduce((s,o)=>s+totalPlanned(o),0);
    // Valore base MOL per commerciale (stessa cascata del totale): così la
    // somma della colonna quadra col "Valore totale (base MOL)" del riepilogo.
    const molBase = mine.reduce((s,o)=>s+molBaseFor(o).base,0);
    return { owner, open, susp, won, lost, pipe, pipeW, issued, planned, molBase };
  });
  // Riga totale
  const T = rows.reduce((t,r)=>({
    open:t.open+r.open, susp:t.susp+r.susp, won:t.won+r.won, lost:t.lost+r.lost,
    pipe:t.pipe+r.pipe, pipeW:t.pipeW+r.pipeW, issued:t.issued+r.issued,
    planned:t.planned+r.planned, molBase:t.molBase+r.molBase
  }), {open:0,susp:0,won:0,lost:0,pipe:0,pipeW:0,issued:0,planned:0,molBase:0});
  return `<div style="margin-top:10px;"><b>Statistiche per commerciale</b></div>
    <div style="overflow:auto; margin-top:6px;">
    <table class="miniTable"><thead><tr>
      <th>Commerciale</th><th>Aperte</th><th>Sospese</th><th>Vinte</th><th>Perse</th>
      <th>Pipe €</th><th>Pipe pond. €</th><th>Emesso €</th><th>Pianificato €</th><th>Valore base MOL €</th>
    </tr></thead><tbody>
    ${rows.map(r=>`<tr><td>${escapeHtml(r.owner)}</td><td>${r.open}</td><td>${r.susp}</td><td>${r.won}</td><td>${r.lost}</td><td>€ ${eur(r.pipe)}</td><td>€ ${eur(r.pipeW)}</td><td>€ ${eur(r.issued)}</td><td>€ ${eur(r.planned)}</td><td>€ ${eur(r.molBase)}</td></tr>`).join("")}
    <tr style="font-weight:700;border-top:2px solid #c8cfe0;"><td>Totale</td><td>${T.open}</td><td>${T.susp}</td><td>${T.won}</td><td>${T.lost}</td><td>€ ${eur(T.pipe)}</td><td>€ ${eur(T.pipeW)}</td><td>€ ${eur(T.issued)}</td><td>€ ${eur(T.planned)}</td><td>€ ${eur(T.molBase)}</td></tr>
    </tbody></table></div>`;
}

function renderKpi(){
  const allNorm  = db.opportunities.map(normalizeOpp);
  // Il cruscotto rispecchia esattamente i filtri attivi nella lista
  const all = allNorm.filter(matchesFilters);

  // Etichetta filtri attivi
  const filterLabels = [];
  const yf  = ui.yearFilter?.value||"all";
  const fyf = ui.fiscalYearFilter?.value||"all";
  const sf  = ui.statusFilter?.value||"";
  const of  = ui.ownerFilter?.value||"";
  const phases   = getCheckedValues(ui.phaseFilterBox);
  const products = getCheckedValues(ui.productFilterBox);
  const iif = ui.invIssuedFilter?.value||"all";
  const ipf = ui.invPlannedFilter?.value||"all";
  const af  = ui.archiveFilter?.value||"active";
  if(yf !== "all") filterLabels.push(`Anno creazione: ${yf}`);
  if(fyf !== "all") filterLabels.push(`Anno competenza: ${fyf}`);
  if(sf)  filterLabels.push(`Stato: ${sf}`);
  if(of)  filterLabels.push(`Commerciale: ${of}`);
  if(phases.length > 0)   filterLabels.push(`Fase: ${phases.length===1 ? phases[0] : phases.length+" selezionate"}`);
  if(products.length > 0) filterLabels.push(`Prodotto: ${products.length===1 ? products[0] : products.length+" selezionati"}`);
  if(iif !== "all") filterLabels.push(`Fatture emesse: ${iif}`);
  if(ipf !== "all") filterLabels.push(`Fatture prog.: ${ipf}`);
  if(af === "archived") filterLabels.push("📦 Archiviate");
  if(af === "all")      filterLabels.push("Archiviate incluse");
  const filterNote = filterLabels.length > 0
    ? `<div style="background:#e8f0fe; border-radius:6px; padding:4px 8px; margin-bottom:8px; font-size:12px; color:#1a4a9a;">🔍 Filtri attivi: ${filterLabels.join(" • ")} <span style="color:#555;">(${all.length} su ${allNorm.length} opp.)</span></div>`
    : `<div style="font-size:12px; color:#999; margin-bottom:6px;">Tutte le opportunità (${allNorm.length})</div>`;

  const today = todayStr();
  const open  = all.filter(o=>o.status==="aperta").length;
  const susp  = all.filter(o=>o.status==="sospesa").length;
  const overdue = all.filter(o=>o.nextActionDate && o.nextActionDate<today && ["aperta","sospesa"].includes(o.status)).length;
  const totalPipe  = all.filter(o=>["aperta","sospesa"].includes(o.status)).reduce((s,o)=>s+toNum(o.valueExpected),0);
  const weightedPipe=all.filter(o=>["aperta","sospesa"].includes(o.status)).reduce((s,o)=>s+toNum(o.valueExpected)*(toNum(String(o.probability||"0").replace("%",""))/100),0);
  const won = all.filter(o=>o.status==="chiusa vinta");
  const wonNotInvoiced = won.filter(o=>totalIssued(o)===0);
  const wonInvoiced    = won.filter(o=>totalIssued(o)>0);
  const eurNotInvoiced = wonNotInvoiced.reduce((s,o)=>s+totalPlanned(o),0);
  const eurInvoiced    = wonInvoiced.reduce((s,o)=>s+totalIssued(o),0);
  const eurTotal = eurInvoiced + eurNotInvoiced;

  // MOL del cruscotto: calcolato su TUTTE le opportunità filtrate, usando per
  // ognuna la base a cascata (emesso → pianificato → valore previsto).
  // Così il margine ha senso anche quando le opportunità non sono ancora fatturate.
  const molBaseTotal = all.reduce((s,o)=>s+molBaseFor(o).base,0);
  const molCostTotal = all.reduce((s,o)=>s+toNum(o.serviceCost),0);
  const molWon   = molBaseTotal - molCostTotal;
  const molPct   = molBaseTotal > 0 ? (molWon/molBaseTotal)*100 : 0;

  ui.kpiBox.innerHTML =
    filterNote +
    `<div><b>Opportunità aperte</b>: ${open} • <b>Sospese</b>: ${susp}</div>` +
    `<div><b>Azioni commerciali scadute</b>: ${overdue}</div>` +
    `<div><b>Pipeline (valore previsto)</b>: € ${eur(totalPipe)}</div>` +
    `<div><b>Pipeline ponderato</b>: € ${eur(weightedPipe)}</div>` +
    `<div><b>Chiuse vinte non fatturate</b>: ${wonNotInvoiced.length} (€ ${eur(eurNotInvoiced)})</div>` +
    `<div><b>Chiuse vinte fatturate</b>: ${wonInvoiced.length} (€ ${eur(eurInvoiced)})</div>` +
    `<div><b>€ totale chiuse vinte</b>: € ${eur(eurTotal)}</div>` +
    `<div style="margin-top:6px;padding-top:6px;border-top:1px solid #e5e8f0;">` +
      `<b>Valore totale (base MOL)</b>: € ${eur(molBaseTotal)}` +
    `</div>` +
    `<div><b>Costo erogazione totale</b>: € ${eur(molCostTotal)}</div>` +
    `<div><b>MOL (opportunità filtrate)</b>: € ${eur(molWon)} — ${molPct.toFixed(1)}%</div>` +
    `<div class="muted" style="font-size:11px;margin-top:2px;">MOL su ${all.length} opp. filtrate, base a cascata: emesso → pianificato → valore previsto</div>` +
    renderOwnerStats(all);
}

function renderOppList(){
  ui.oppList.innerHTML = "";
  const list = db.opportunities.map(normalizeOpp)
    .sort((a,b)=>(b.createdAt||"").localeCompare(a.createdAt||""))
    .filter(matchesFilters);
  const total = (db.opportunities||[]).length;
  if(ui.oppCounter) ui.oppCounter.textContent = `Totali: ${total} • Visibili: ${list.length}`;
  if(list.length === 0){
    ui.oppList.textContent = "Nessuna opportunità (con questi filtri).";
    ui.oppList.classList.add("muted");
    return;
  }
  ui.oppList.classList.remove("muted");

  for(const o of list){
    const div   = document.createElement("div"); div.className = "item"; div.dataset.status = o.status || "";
    const left  = document.createElement("div");
    const title = document.createElement("strong");

    // Titolo con badge OPP-NNN
    if(o.oppId){
      title.innerHTML = `${o.archived ? '<span class="archived-badge">📦 ARCHIVIATA</span>' : ''}<span class="oppid-badge">${escapeHtml(o.oppId)}</span>${escapeHtml(o.name||"(senza nome)")} — ${escapeHtml(o.lead||"(lead)")}`;
    } else {
      title.textContent = `${o.name||"(senza nome)"} — ${o.lead||"(lead)"}`;
    }

    const meta  = document.createElement("div"); meta.className = "meta";
    const issued  = totalIssued(o), planned = totalPlanned(o);
    const cost    = toNum(o.serviceCost);
    const overdue = o.nextActionDate && o.nextActionDate < todayStr() ? "⚠️ azione scaduta" : "";
    // Il costo è mostrato in anteprima. L'avviso "costo mancante" compare solo
    // se l'incarico NON è splittato e il costo è 0 (perché per gli splittati il
    // costo 0 è legittimo: il cliente paga il docente separatamente).
    const esc = s => String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;");
    let costHtml;
    if(cost > 0){
      costHtml = `Costo: € ${cost.toFixed(2)}` + (o.split ? ` <span class="split-badge">splittato</span>` : "");
    } else if(o.split){
      costHtml = `Costo: € 0.00 <span class="split-badge">splittato</span>`;
    } else {
      costHtml = `<span class="cost-missing">⚠ costo mancante</span>`;
    }
    meta.innerHTML =
      `Creata: ${esc(o.createdAt)} • ${esc(o.owner||"-")} • ${esc(o.status)} • ${esc(o.phase)} • ${esc(o.product)}` +
      ` • Prev.: € ${toNum(o.valueExpected).toFixed(2)}` +
      ` • ${costHtml}` +
      ` • Emesso: € ${issued.toFixed(2)}` +
      ` • Pianif.: € ${planned.toFixed(2)}` +
      (lastContactDate(o) ? ` • ultimo contatto ${fmtDateIt(lastContactDate(o))}` : "") +
      (overdue ? ` • ${esc(overdue)}` : "");

    left.appendChild(title); left.appendChild(meta);

    const btnOpen = document.createElement("button"); btnOpen.type="button"; btnOpen.textContent="Apri";
    btnOpen.addEventListener("click", async () => {
      const ok = await confirmIfDirty();
      if(!ok) return;
      const fresh = db.opportunities.find(x=>x.id===o.id);
      if(fresh) oppToForm(normalizeOpp(fresh));
    });
    const btnDup = document.createElement("button"); btnDup.type="button"; btnDup.textContent="Duplica";
    btnDup.addEventListener("click", () => duplicateOpp(o.id));

    div.appendChild(left); div.appendChild(btnOpen); div.appendChild(btnDup);
    ui.oppList.appendChild(div);
  }
}

// ═══════════════════════════════════════════════════════════════
// DA SISTEMARE
// Controlli di qualità sui dati delle opportunità non archiviate.
// Ogni controllo si può "ignorare" per una singola opportunità quando il dato
// è giusto così (resta salvato nell'opportunità e vale anche per Silvia).
// ═══════════════════════════════════════════════════════════════
const ADVANCED_PHASES = ["proposta accettata informalmente - mandare CTR", "proposta accettata - attesa CTR",
                         "conseguita - non fatturata", "conseguita - fatturata"];
const DATA_CHECKS = [
  { id:"noLead",        label:"Cliente mancante",
    test:o => !String(o.lead||"").trim() },
  { id:"noNextAction",  label:"Aperta senza prossima azione",
    test:o => ["aperta","sospesa"].includes(o.status) && !o.nextAction && !o.nextActionDate },
  { id:"actionNoDate",  label:"Prossima azione senza data",
    test:o => ["aperta","sospesa"].includes(o.status) && !!o.nextAction && !o.nextActionDate },
  { id:"noValue",       label:"Valore previsto mancante",
    test:o => (o.status==="chiusa vinta" || (o.status==="aperta" && ADVANCED_PHASES.includes(o.phase))) && toNum(o.valueExpected)===0 },
  { id:"noCost",        label:"Costo di erogazione mancante (incarico non splittato)",
    test:o => (o.status==="chiusa vinta" || (o.status==="aperta" && ADVANCED_PHASES.includes(o.phase))) && !o.split && toNum(o.serviceCost)===0 },
  { id:"wonNoInvoice",  label:"Vinta senza fatture (né pianificate né emesse)",
    test:o => o.status==="chiusa vinta" && totalIssued(o)===0 && totalPlanned(o)===0 },
  { id:"invoiceDiff",   label:"Fatture (emesse + pianificate) diverse dal valore previsto",
    test:o => { const t = totalIssued(o)+totalPlanned(o), v = toNum(o.valueExpected); return t>0 && v>0 && Math.abs(t-v) > 0.005; },
    detail:o => `fatture € ${eur(totalIssued(o)+totalPlanned(o))} · previsto € ${eur(o.valueExpected)}` },
  { id:"plannedPast",   label:"Fattura pianificata con data passata (non ancora emessa)",
    test:o => (o.invoices||[]).map(normalizeInvoice).some(i => i.status==="pianificata" && i.plannedDate && i.plannedDate < todayStr()),
    detail:o => (o.invoices||[]).map(normalizeInvoice).filter(i => i.status==="pianificata" && i.plannedDate && i.plannedDate < todayStr()).map(i=>`prevista il ${fmtDateIt(i.plannedDate)}`).join(", ") },
  { id:"phaseMismatch", label:"Stato e fase non coerenti",
    test:o => (o.status==="chiusa vinta" && !String(o.phase||"").startsWith("conseguita")) || (o.phase==="conseguita - fatturata" && totalIssued(o)===0),
    detail:o => `stato "${o.status}" · fase "${o.phase}"` },
  { id:"pastFiscal",    label:"Competenza di un anno passato ma ancora aperta",
    test:o => ["aperta","sospesa"].includes(o.status) && Number(fiscalYearOf(o)) < new Date().getFullYear() && totalIssued(o)+totalPlanned(o)===0,
    detail:o => `competenza ${fiscalYearOf(o)}` },
];
function dataIssues(onlyOwner){
  const out = [];
  for(const raw of db.opportunities){
    const o = normalizeOpp(raw);
    if(o.archived) continue;
    if(onlyOwner && o.owner !== onlyOwner) continue;
    for(const c of DATA_CHECKS){
      if(o.ignoredChecks.includes(c.id)) continue;
      let hit = false; try { hit = c.test(o); } catch {}
      if(hit) out.push({ check:c, opp:o });
    }
  }
  return out;
}
function updateFixBadge(){
  const b = document.getElementById("fixBadge"); if(!b) return;
  const n = new Set(dataIssues().map(x => x.opp.id)).size;
  b.textContent = n; b.style.display = n > 0 ? "inline-flex" : "none";
}
let _fixOwner = "";
function showFixModal(){
  const owners = normalizeSalespeopleList(db.salespeople);
  const issues = dataIssues(_fixOwner);
  const byCheck = DATA_CHECKS.map(c => ({ c, rows: issues.filter(x => x.check.id === c.id) })).filter(g => g.rows.length);
  const nOpp = new Set(issues.map(x => x.opp.id)).size;
  ui.modalTitle.textContent = "🛠 Da sistemare";
  ui.modalBody.innerHTML = `
    <div class="fix-top">
      <span>${nOpp ? `<b>${nOpp}</b> opportunità con qualcosa da sistemare (${issues.length} segnalazioni).` : "✓ Nessun dato da sistemare."}</span>
      <label>Commerciale <select id="fixOwner"><option value="">tutti</option>${owners.map(n=>`<option ${n===_fixOwner?"selected":""}>${escapeHtml(n)}</option>`).join("")}</select></label>
    </div>
    ${byCheck.map(g => `
      <div class="fix-group">
        <div class="fix-head">${escapeHtml(g.c.label)} <span>${g.rows.length}</span></div>
        ${g.rows.map(r => `<div class="fix-row">
            <div class="fix-main"><span class="oppid-badge">${escapeHtml(r.opp.oppId||"")}</span>
              <b>${escapeHtml(r.opp.name||"(senza nome)")}</b> — ${escapeHtml(r.opp.lead||"senza cliente")}
              <div class="fix-meta">${escapeHtml(r.opp.owner||"")} · ${escapeHtml(r.opp.status)} · ${escapeHtml(r.opp.phase)}${r.check.detail ? " · " + escapeHtml(r.check.detail(r.opp)) : ""}</div></div>
            <button type="button" class="fix-open" data-id="${escapeHtml(r.opp.id)}">Apri</button>
            <button type="button" class="fix-ignore" data-id="${escapeHtml(r.opp.id)}" data-check="${g.c.id}" title="Il dato è corretto così: non segnalarlo più per questa opportunità">Ignora</button>
          </div>`).join("")}
      </div>`).join("")}`;
  ui.modal.classList.remove("hidden");
  document.getElementById("fixOwner").onchange = e => { _fixOwner = e.target.value; showFixModal(); };
  ui.modalBody.querySelectorAll(".fix-open").forEach(b => b.onclick = async () => {
    if(!await confirmIfDirty()) return;
    const fresh = db.opportunities.find(x => x.id === b.dataset.id);
    closeModal();
    if(fresh) oppToForm(normalizeOpp(fresh));
  });
  ui.modalBody.querySelectorAll(".fix-ignore").forEach(b => b.onclick = () => {
    const idx = db.opportunities.findIndex(x => x.id === b.dataset.id); if(idx === -1) return;
    const cur = db.opportunities[idx].ignoredChecks || [];
    db.opportunities[idx].ignoredChecks = [...new Set([...cur, b.dataset.check])];
    db.opportunities[idx].updatedAt = nowIso();
    saveDb(); renderAll(); showFixModal();
  });
}

// Campanella in alto: numero di azioni commerciali scadute
function updateBell(){
  updateFixBadge();
  const btn = document.getElementById("overdueBtn"), badge = document.getElementById("overdueBadge");
  if(!btn || !badge) return;
  const today = todayStr();
  const count = db.opportunities.map(normalizeOpp)
    .filter(o => !o.archived && o.nextActionDate && o.nextActionDate < today && ["aperta","sospesa"].includes(o.status)).length;
  badge.textContent = count;
  badge.style.display = count > 0 ? "flex" : "none";
  btn.classList.toggle("bell-has-items", count > 0);
}

function renderAll(){
  refreshYearFilter();
  refreshFiscalYearFilter();
  renderKpi();
  renderOppList();
  if(currentOppId){
    const fresh = db.opportunities.find(x=>x.id===currentOppId);
    if(fresh){ const n=normalizeOpp(fresh); renderCalcBox(n); renderInvoices(n.invoices); }
  }
  updateBell();
}

/**
 * Versione "safe" di renderAll usata dopo sync/pull/merge in background.
 * Aggiorna KPI e lista, ma NON sovrascrive i campi del form aperto
 * (per non perdere modifiche in corso o cambiare il commerciale).
 * Aggiorna fatture e calcBox dell'opp aperta (read-only) senza toccare i campi editabili.
 */
function renderAllSafe(){
  refreshYearFilter();
  refreshFiscalYearFilter();
  renderKpi();
  renderOppList();
  if(currentOppId){
    const fresh = db.opportunities.find(x=>x.id===currentOppId);
    if(fresh){
      const n = normalizeOpp(fresh);
      // Aggiorna solo le sezioni read-only (fatture e calcoli), MAI i campi del form
      renderCalcBox(n);
      renderInvoices(n.invoices);
    }
  }
  updateBell();
}

// ═══════════════════════════════════════════════════════════════
// BACKUP (export / import JSON)
// ═══════════════════════════════════════════════════════════════

function exportBackup(){
  const ts   = new Date();
  const name = `sales-vault-backup_${ts.getFullYear()}-${pad2(ts.getMonth()+1)}-${pad2(ts.getDate())}_${pad2(ts.getHours())}${pad2(ts.getMinutes())}.json`;
  const payload = JSON.parse(JSON.stringify(migrateDb(db)));
  payload.meta = payload.meta || {};
  payload.meta.backupCreatedAt = nowIso();
  db.meta.lastBackupExportedAt = payload.meta.backupCreatedAt;
  saveDbLocal();
  const blob = new Blob([JSON.stringify(payload, null, 2)], { type:"application/json" });
  const a = document.createElement("a"); a.href=URL.createObjectURL(blob); a.download=name;
  document.body.appendChild(a); a.click(); a.remove(); URL.revokeObjectURL(a.href);
}

function importBackup(file){
  dirtyBypass = true;
  const r = new FileReader();
  r.onload = () => {
    try{
      const parsed = JSON.parse(r.result);
      if(!parsed || !Array.isArray(parsed.opportunities)){ alert("File non valido."); dirtyBypass=false; return; }
      db = migrateDb(parsed);
      refreshOwnerSelects(); saveDbLocal(); renderAll(); refreshLeadDatalist(); newOpp(); setFormSnapshot();
      if(GH.isConfigured()) syncSave(); // carica il backup importato su GitHub
      alert("Backup importato ✅");
    } catch { alert("Impossibile leggere il file (JSON non valido)."); }
    dirtyBypass = false;
  };
  r.readAsText(file);
}

// ═══════════════════════════════════════════════════════════════
// ESPORTA CSV
// ═══════════════════════════════════════════════════════════════

function csvEscape(v){
  const s = String(v??"");
  return (s.includes(";")||s.includes('"')||s.includes("\n")) ? `"${s.replace(/"/g,'""')}"` : s;
}
function downloadText(filename, text, mime="text/plain"){
  const blob=new Blob([text],{type:mime}); const a=document.createElement("a");
  a.href=URL.createObjectURL(blob); a.download=filename;
  document.body.appendChild(a); a.click(); a.remove(); URL.revokeObjectURL(a.href);
}

function exportCsv(){
  const ops = db.opportunities.map(normalizeOpp);
  const oppHeader = ["OppID","Lead","DataCreazione","AnnoCompetenza","NomeOpportunita","Stato","Fase","Prodotto","ValorePrevisto","Probabilita","ProssimaAzione","DataProssimaAzione","CostoErogazione","Splittato","EmessoTotale","PianificatoTotale","BaseMOL","MOL","MOL_percento"].join(";");
  const oppRows = ops.map(o=>{
    const issued=totalIssued(o), planned=totalPlanned(o), cost=toNum(o.serviceCost), expected=toNum(o.valueExpected);
    // Stessa cascata usata a schermo: emesso → pianificato → valore previsto
    let base, baseLabel;
    if(issued>0){ base=issued; baseLabel="emesso"; }
    else if(planned>0){ base=planned; baseLabel="pianificato"; }
    else { base=expected; baseLabel="valore previsto"; }
    const mol=base-cost, molPct=base>0?(mol/base)*100:0;
    return [o.oppId||o.id,o.lead,o.createdAt,fiscalYearOf(o),o.name,o.status,o.phase,o.product,o.valueExpected,o.probability,o.nextAction,o.nextActionDate,cost.toFixed(2),(o.split?"sì":"no"),issued.toFixed(2),planned.toFixed(2),baseLabel,mol.toFixed(2),molPct.toFixed(1)].map(csvEscape).join(";");
  });
  downloadText(`salesvault_opportunita_${todayStr()}.csv`, [oppHeader,...oppRows].join("\n"), "text/csv;charset=utf-8");

  const issuedHeader = ["OppID","Lead","NomeOpportunita","NumeroFattura","DataFattura","ImportoFatturato"].join(";");
  const issuedRows = [];
  for(const o of ops) for(const inv of (o.invoices||[]).map(normalizeInvoice))
    if(inv.status==="emessa") issuedRows.push([o.oppId||o.id,o.lead,o.name,inv.number,inv.date,toNum(inv.amount).toFixed(2)].map(csvEscape).join(";"));
  downloadText(`fatture_emesse_${todayStr()}.csv`, [issuedHeader,...issuedRows].join("\n"), "text/csv;charset=utf-8");

  const plannedHeader = ["OppID","Lead","NomeOpportunita","DataPrevista","ImportoPrevisto","StatoOpportunita","Fase"].join(";");
  const plannedRows = [];
  for(const o of ops) for(const inv of (o.invoices||[]).map(normalizeInvoice))
    if(inv.status==="pianificata") plannedRows.push([o.oppId||o.id,o.lead,o.name,inv.plannedDate,toNum(inv.plannedAmount).toFixed(2),o.status,o.phase].map(csvEscape).join(";"));
  downloadText(`fatture_pianificate_${todayStr()}.csv`, [plannedHeader,...plannedRows].join("\n"), "text/csv;charset=utf-8");
}

// ═══════════════════════════════════════════════════════════════
// PROMEMORIA POPUP (scaduti)
// ═══════════════════════════════════════════════════════════════

function closeModal(){ ui.modal.classList.add("hidden"); }

// ═══════════════════════════════════════════════════════════════
// REMINDER ANNO DI COMPETENZA (fine anno)
// A ogni primo accesso del mese (da gennaio in poi) segnala le opportunità
// dell'anno appena concluso che sono rimaste aperte/sospese, senza fattura e
// non chiuse: probabilmente il corso è slittato e la competenza va spostata
// all'anno successivo. Si ripete ogni anno (usa "anno corrente − 1").
// ═══════════════════════════════════════════════════════════════

// Opportunità candidate allo spostamento per un dato anno target.
function fiscalReminderCandidates(targetYear){
  const ignored = (db.meta && db.meta.fiscalReminderIgnored && db.meta.fiscalReminderIgnored[targetYear]) || [];
  return db.opportunities.map(normalizeOpp).filter(o=>{
    if(!["aperta","sospesa"].includes(o.status)) return false;   // solo aperte/sospese
    if(fiscalYearOf(o) !== String(targetYear)) return false;      // competenza = anno target
    if(totalIssued(o) > 0 || totalPlanned(o) > 0) return false;    // nessuna fattura
    if(ignored.includes(o.id)) return false;                      // ignorata per quest'anno
    return true;
  });
}

// Chiave "anno-mese" corrente, es. "2027-01"
function currentYearMonth(){
  const d = new Date();
  return `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,"0")}`;
}

function showFiscalReminder(force){
  try{
    const now = new Date();
    const targetYear = now.getFullYear() - 1; // anno appena concluso
    // Solo da gennaio in poi (il mese 0 = gennaio è già >= 0, quindi sempre valido
    // nell'anno solare successivo). Non mostrare a dicembre dell'anno target.
    const candidates = fiscalReminderCandidates(targetYear);
    if(candidates.length === 0) return;

    // Cadenza mensile: se già mostrato questo mese e non è forzato, esci.
    const ym = currentYearMonth();
    if(!force){
      const lastShown = db.meta?.fiscalReminderLastShown || "";
      if(lastShown === ym) return;
    }

    // Costruisci il contenuto del modal
    const rows = candidates.map(o=>`
      <label class="fiscalRow" style="display:flex;gap:10px;align-items:flex-start;cursor:pointer;padding:9px 11px;border:1px solid var(--border);border-radius:8px;margin-bottom:7px;background:var(--surface);">
        <input type="checkbox" class="fiscalChk" data-id="${escapeHtml(o.id)}" checked style="width:18px;min-width:18px;max-width:18px;height:18px;margin:2px 0 0 0;flex:0 0 auto;"/>
        <span style="flex:1 1 auto;min-width:0;font-size:13px;">
          <b>${escapeHtml(o.lead||"(lead)")}</b> — ${escapeHtml(o.name||"(opportunità)")}
          <span class="oppid-badge">${escapeHtml(o.oppId||"")}</span>
          <div class="muted" style="margin-top:2px;">Stato: ${escapeHtml(o.status)} • Valore previsto: € ${toNum(o.valueExpected).toFixed(2)}</div>
        </span>
      </label>`).join("");

    const html = `
      <div style="margin-bottom:10px;font-size:13px;">
        Ci sono <b>${candidates.length}</b> opportunità con competenza <b>${targetYear}</b> ancora aperte/sospese e senza fattura.
        Probabilmente il corso è slittato: vuoi spostare la loro competenza al <b>${targetYear+1}</b>?
      </div>
      <div style="max-height:280px;overflow-y:auto;overflow-x:hidden;border:1px solid var(--border);border-radius:8px;padding:8px;margin-bottom:12px;">
        ${rows}
      </div>
      <div style="display:flex;flex-wrap:wrap;gap:8px;">
        <button id="fiscalMoveAll" type="button" class="primary" style="width:auto;">📅 Sposta TUTTE al ${targetYear+1}</button>
        <button id="fiscalMoveSel" type="button" style="width:auto;">Sposta solo le selezionate</button>
        <button id="fiscalIgnoreMonth" type="button" style="width:auto;">Ignora per questo mese</button>
      </div>
      <div style="margin-top:8px;font-size:11.5px;color:#888;">
        Suggerimento: togli la spunta a un'opportunità e usa "Sposta solo le selezionate"
        per lasciarne alcune al ${targetYear}. Il promemoria tornerà il mese prossimo per quelle rimaste.
      </div>`;

    if(ui.modalTitle) ui.modalTitle.textContent = `Competenza ${targetYear} — opportunità da rivedere`;
    ui.modalBody.innerHTML = html;
    ui.modal.classList.remove("hidden");

    // Registra che è stato mostrato questo mese
    if(!db.meta) db.meta = {};
    db.meta.fiscalReminderLastShown = ym;
    saveDbLocal();

    // Sposta un insieme di id al targetYear+1
    const moveIds = (ids) => {
      const set = new Set(ids);
      let moved = 0;
      db.opportunities.forEach(o=>{
        if(set.has(o.id)){ o.fiscalYear = String(targetYear+1); o.updatedAt = nowIso(); moved++; }
      });
      if(moved>0){ saveDb(); renderAll(); }
      closeModal();
      if(moved>0) alert(`${moved} opportunità spostate alla competenza ${targetYear+1}.`);
    };

    const btnAll = document.getElementById("fiscalMoveAll");
    if(btnAll) btnAll.onclick = () => moveIds(candidates.map(o=>o.id));

    const btnSel = document.getElementById("fiscalMoveSel");
    if(btnSel) btnSel.onclick = () => {
      const ids = Array.from(document.querySelectorAll(".fiscalChk:checked")).map(c=>c.dataset.id);
      if(ids.length === 0){ alert("Non hai selezionato nessuna opportunità."); return; }
      // Le NON selezionate restano; per non riproporle subito, le ignoro per quest'anno
      const selected = new Set(ids);
      const notSelected = candidates.filter(o=>!selected.has(o.id)).map(o=>o.id);
      if(notSelected.length > 0){
        if(!db.meta.fiscalReminderIgnored) db.meta.fiscalReminderIgnored = {};
        const arr = db.meta.fiscalReminderIgnored[targetYear] || [];
        db.meta.fiscalReminderIgnored[targetYear] = [...new Set([...arr, ...notSelected])];
        saveDbLocal();
      }
      moveIds(ids);
    };

    const btnIgn = document.getElementById("fiscalIgnoreMonth");
    if(btnIgn) btnIgn.onclick = () => { closeModal(); }; // lastShown è già impostato: torna il mese prossimo

  } catch(e){ console.warn("showFiscalReminder:", e); }
}

function showModalOverdue(){
  try{
    const today = todayStr();
    const overdueActions = db.opportunities.map(normalizeOpp)
      .filter(o=>o.nextActionDate && o.nextActionDate<today && ["aperta","sospesa"].includes(o.status))
      .sort((a,b)=>(a.nextActionDate||"").localeCompare(b.nextActionDate||""));
    const overduePlanned = [];
    for(const o of db.opportunities.map(normalizeOpp))
      for(const inv of (o.invoices||[]).map(normalizeInvoice))
        if(inv.status==="pianificata"&&inv.plannedDate&&inv.plannedDate<today)
          overduePlanned.push({...o, invId:inv.id, plannedDate:inv.plannedDate, plannedAmount:inv.plannedAmount});
    overduePlanned.sort((a,b)=>(a.plannedDate||"").localeCompare(b.plannedDate||""));

    if(overdueActions.length===0 && overduePlanned.length===0) return;

    let html = "";
    if(overdueActions.length>0){
      html += `<div class="sectionTitle">Azioni commerciali scadute</div>`;
      html += overdueActions.map(o=>`<div class="rowline"><div><b>${escapeHtml(o.lead||"(lead)")}</b> — ${escapeHtml(o.name||"(opportunità)")} <span class="oppid-badge">${escapeHtml(o.oppId||"")}</span></div><div class="muted">Azione: ${escapeHtml(o.nextAction||"(nessuna azione descritta)")}</div><div class="muted">Data: <b>${o.nextActionDate}</b> • ${o.status} • ${o.phase}</div></div>`).join("");
    }
    if(overduePlanned.length>0){
      html += `<div class="sectionTitle">Fatture pianificate scadute</div>`;
      html += overduePlanned.map(r=>`<div class="rowline"><div><b>${escapeHtml(r.lead||"(lead)")}</b> — ${escapeHtml(r.name||"(opportunità)")} <span class="oppid-badge">${escapeHtml(r.oppId||"")}</span></div><div class="muted">Prevista: <b>${r.plannedDate}</b> • € ${toNum(r.plannedAmount).toFixed(2)}</div><div class="muted">Stato: ${r.status} • ${r.phase}</div></div>`).join("");
    }

    if(ui.modalTitle) ui.modalTitle.textContent = "Promemoria";
    ui.modalBody.innerHTML = html;
    ui.modal.classList.remove("hidden");
  } catch(e){ console.warn("showModalOverdue:", e); }
}

// ═══════════════════════════════════════════════════════════════
// MODAL GITHUB SETUP
// ═══════════════════════════════════════════════════════════════

function buildGhSetupModal(){
  const cfg = GH.getConfig()||{};
  return `<div style="max-width:520px;">
    <p style="margin:0 0 12px; color:#444; font-size:14px;">
      Collega Sales Vault a un file su un repository GitHub privato.
      I dati saranno sincronizzati automaticamente tra tutti gli utenti che usano lo stesso repository.
    </p>
    <div style="background:#f0f7ff; border:1px solid #b8d4f5; border-radius:8px; padding:10px 12px; margin-bottom:14px; font-size:13px; color:#1a4a7a;">
      <b>Come configurare (una volta sola):</b><br>
      1. Crea un account su <a href="https://github.com" target="_blank">github.com</a> (gratis)<br>
      2. Crea un repository <b>privato</b> (es. <code>sales-vault-data</code>)<br>
      3. Vai su <b>Settings → Developer settings → Personal access tokens → Fine-grained tokens</b><br>
      4. Crea un token con permesso <b>Contents: Read and write</b> sul repo<br>
      5. Condividi token + nome repo con i colleghi (ognuno lo inserisce sul proprio PC)
    </div>
    <label style="display:block; margin-bottom:10px; font-size:14px;">
      <span style="display:block; margin-bottom:4px; font-weight:600;">Token GitHub (Personal Access Token)</span>
      <input id="ghToken" type="password" placeholder="github_pat_…" value="${escapeHtml(cfg.token||"")}"
        style="width:100%; box-sizing:border-box; padding:8px; border:1px solid #ccc; border-radius:8px; font-size:14px; font-family:monospace;" />
    </label>
    <label style="display:block; margin-bottom:10px; font-size:14px;">
      <span style="display:block; margin-bottom:4px; font-weight:600;">Username GitHub (owner del repo)</span>
      <input id="ghOwner" type="text" placeholder="es. mario-rossi" value="${escapeHtml(cfg.owner||"")}"
        style="width:100%; box-sizing:border-box; padding:8px; border:1px solid #ccc; border-radius:8px; font-size:14px;" />
    </label>
    <label style="display:block; margin-bottom:10px; font-size:14px;">
      <span style="display:block; margin-bottom:4px; font-weight:600;">Nome repository</span>
      <input id="ghRepo" type="text" placeholder="es. sales-vault-data" value="${escapeHtml(cfg.repo||"")}"
        style="width:100%; box-sizing:border-box; padding:8px; border:1px solid #ccc; border-radius:8px; font-size:14px;" />
    </label>
    <label style="display:block; margin-bottom:14px; font-size:14px;">
      <span style="display:block; margin-bottom:4px; font-weight:600;">Percorso file nel repo</span>
      <input id="ghPath" type="text" placeholder="data/sales-vault.json" value="${escapeHtml(cfg.path||"data/sales-vault.json")}"
        style="width:100%; box-sizing:border-box; padding:8px; border:1px solid #ccc; border-radius:8px; font-size:14px;" />
    </label>
    <div id="ghTestResult" style="min-height:24px; font-size:13px; margin-bottom:10px;"></div>
    <div style="display:flex; gap:8px; flex-wrap:wrap;">
      <button id="ghTestBtn" type="button" style="width:auto; padding:8px 16px;">🔌 Testa connessione</button>
      <button id="ghSaveConfigBtn" type="button" style="width:auto; padding:8px 16px; background:#1a7a3a; color:white; border-color:#1a7a3a;">✅ Salva configurazione</button>
      ${GH.isConfigured() ? `<button id="ghDisconnectBtn" type="button" style="width:auto; padding:8px 16px;" class="danger">Disconnetti</button>` : ""}
    </div>
  </div>`;
}

function openGhSetupModal(){
  if(ui.modalTitle) ui.modalTitle.textContent = "☁️ GitHub Sync";
  ui.modalBody.innerHTML = buildGhSetupModal();
  ui.modal.classList.remove("hidden");

  document.getElementById("ghTestBtn")?.addEventListener("click", async () => {
    const token=document.getElementById("ghToken").value.trim();
    const owner=document.getElementById("ghOwner").value.trim();
    const repo =document.getElementById("ghRepo").value.trim();
    const path =document.getElementById("ghPath").value.trim();
    const res  =document.getElementById("ghTestResult");
    res.textContent = "🔄 Connessione in corso…";
    const r = await GH.testConnection(token, owner, repo, path);
    res.innerHTML = r.ok
      ? `<span style="color:green;">✅ Connessione riuscita! ${r.status===404?"(file verrà creato)":"(file trovato)"}</span>`
      : `<span style="color:red;">❌ Errore: ${escapeHtml(r.message)}</span>`;
  });

  document.getElementById("ghSaveConfigBtn")?.addEventListener("click", async () => {
    const token=document.getElementById("ghToken").value.trim();
    const owner=document.getElementById("ghOwner").value.trim();
    const repo =document.getElementById("ghRepo").value.trim();
    const path =document.getElementById("ghPath").value.trim();
    if(!token||!owner||!repo||!path){ alert("Compila tutti i campi."); return; }
    GH.saveConfig({ token, owner, repo, path });
    closeModal();
    setGhStatus("Configurazione salvata — connessione in corso…", "syncing");
    await syncPull(false);
    startPolling();
  });

  document.getElementById("ghDisconnectBtn")?.addEventListener("click", () => {
    if(!confirm("Disconnettere GitHub Sync? I dati locali rimarranno intatti.")) return;
    GH.clearConfig();
    if(_pollInterval) clearInterval(_pollInterval);
    setGhStatus("Non configurato — modalità locale", "info");
    closeModal();
  });
}

// ═══════════════════════════════════════════════════════════════
// GESTIONE COMMERCIALI
// ═══════════════════════════════════════════════════════════════

function handleManageOwners(){
  const current = normalizeSalespeopleList(db.salespeople).join(", ");
  const raw = prompt("Inserisci l'elenco commerciali (separati da virgola).\nEsempio: Renato, Clizia, Jelena", current);
  if(raw === null) return;
  const next = normalizeSalespeopleList(raw.split(","));
  if(next.length === 0){ alert("Devi inserire almeno un commerciale."); return; }
  db.salespeople = next;
  refreshOwnerSelects();
  if(currentOppId){
    const o = db.opportunities.find(x=>x.id===currentOppId);
    if(o) setOwnerPill(normalizeOpp(o).owner);
  } else {
    setOwnerPill(db.salespeople[0] || "");
  }
  saveDb();
  renderAll();
}

// ═══════════════════════════════════════════════════════════════
// EVENT LISTENERS
// ═══════════════════════════════════════════════════════════════

ui.newOppBtn.addEventListener("click", async () => { if(!await confirmIfDirty()) return; newOpp(); });
ui.oppForm.addEventListener("submit", saveOpp);
ui.archiveBtn?.addEventListener("click", archiveOpp);
ui.restoreBtn?.addEventListener("click", restoreOpp);
ui.deleteBtn.addEventListener("click", deleteOpp);
ui.addInvBtn.addEventListener("click", addInvoice);
ui.lead.addEventListener("input", () => fillLeadContactFields(ui.lead.value));

ui.q.addEventListener("input", renderAll);
ui.clearFiltersBtn?.addEventListener("click", () => clearAllFilters(true));
ui.statusFilter.addEventListener("change", renderAll);
// Fase e Prodotto ora sono filtri a caselle multiple: i listener sono già
// agganciati in buildCheckFilter(), non servono qui.
ui.ownerFilter?.addEventListener("change", renderAll);
ui.archiveFilter?.addEventListener("change", renderAll);
ui.yearFilter?.addEventListener("change", renderAll);
ui.fiscalYearFilter?.addEventListener("change", renderAll);
ui.dueFilter.addEventListener("change", renderAll);
ui.invPlannedFilter.addEventListener("change", renderAll);
ui.invIssuedFilter?.addEventListener("change", renderAll);
ui.oppForm?.addEventListener("input", (e) => { if(!e.target.closest?.(".log-add")) updateDirtyHint(); });
document.getElementById("logAddBtn")?.addEventListener("click", addContactLog);
ui.oppName?.addEventListener("input", setOppHeading);
document.getElementById("logText")?.addEventListener("keydown", (e) => { if(e.key === "Enter"){ e.preventDefault(); e.stopPropagation(); addContactLog(); } });
ui.oppForm?.addEventListener("change", updateDirtyHint);

// ═══════════════════════════════════════════════════════════════
// SINCRONIZZAZIONE STATO ↔ FASE per opportunità PERSE
// Se lo stato diventa "chiusa persa" o "abbandonata" → la fase diventa "persa".
// Se la fase diventa "persa" → lo stato diventa "chiusa persa".
// Così stato e fase non restano mai incoerenti.
// ═══════════════════════════════════════════════════════════════
const LOST_STATUSES = ["chiusa persa", "abbandonata"];
ui.oppStatus?.addEventListener("change", () => {
  if(LOST_STATUSES.includes(ui.oppStatus.value)){
    if(ui.oppPhase && ui.oppPhase.value !== "persa"){
      ui.oppPhase.value = "persa";
      updateDirtyHint();
    }
  } else {
    // Se si esce da uno stato "perso" ma la fase è ancora "persa",
    // riportala a un valore neutro coerente per non lasciarla bloccata.
    if(ui.oppPhase && ui.oppPhase.value === "persa"){
      ui.oppPhase.value = "contatto iniziale";
      updateDirtyHint();
    }
  }
});
ui.oppPhase?.addEventListener("change", () => {
  if(ui.oppPhase.value === "persa"){
    if(ui.oppStatus && !LOST_STATUSES.includes(ui.oppStatus.value)){
      ui.oppStatus.value = "chiusa persa";
      updateDirtyHint();
    }
  } else {
    // Fase diversa da "persa" ma stato ancora "perso": riallinea lo stato ad "aperta".
    if(ui.oppStatus && LOST_STATUSES.includes(ui.oppStatus.value)){
      ui.oppStatus.value = "aperta";
      updateDirtyHint();
    }
  }
});

ui.manageOwnersBtn?.addEventListener("click", handleManageOwners);

ui.exportBtn.addEventListener("click", exportBackup);
ui.importBtn.addEventListener("click", () => ui.importFile.click());
ui.importFile.addEventListener("change", async (e) => {
  const f = e.target.files?.[0];
  if(!await confirmIfDirty()) return;
  if(f) importBackup(f);
  ui.importFile.value = "";
});
ui.exportCsvBtn.addEventListener("click", exportCsv);

ui.ghSyncBtn?.addEventListener("click", openGhSetupModal);
ui.modalCloseBtn.addEventListener("click", closeModal);
let _modalDownOnBackdrop = false;
ui.modal.addEventListener("mousedown", (e) => { _modalDownOnBackdrop = (e.target === ui.modal); });
ui.modal.addEventListener("click", (e) => { if(e.target === ui.modal && _modalDownOnBackdrop) closeModal(); _modalDownOnBackdrop = false; });
document.addEventListener("keydown", (e) => { if(e.key === "Escape" && !ui.modal.classList.contains("hidden")) closeModal(); });

window.addEventListener("beforeunload", (e) => {
  if(isFormDirty() && !autoSaveOpp()){ e.preventDefault(); e.returnValue = ""; }
});
// uscendo da un campo il salvataggio parte subito (senza attendere 1,5 s)
ui.oppForm?.addEventListener("focusout", () => { setTimeout(() => { if(isFormDirty()) autoSaveOpp(); }, 0); });
// ── N° contratto UP: "+ Assegna" propone il prossimo numero libero (AA + progressivo a 3 cifre) ──
const CONTRACT_SEQ_KEY = "sales_vault_contract_seq";
function nextContractNumber(){
  const yy = String(new Date().getFullYear()).slice(2);
  let maxDb = 0;
  for(const o of (db.opportunities || [])){
    const cn = String(o.contractNumber || "");
    if(cn.startsWith(yy) && cn.length === 5){ const n = parseInt(cn.slice(2), 10); if(!isNaN(n) && n > maxDb) maxDb = n; }
  }
  let maxStored = 0;
  try { maxStored = (JSON.parse(localStorage.getItem(CONTRACT_SEQ_KEY) || "{}")[yy]) || 0; } catch {}
  return yy + String(Math.max(maxDb, maxStored) + 1).padStart(3, "0");
}
document.getElementById("assignContractBtn")?.addEventListener("click", () => {
  const el = document.getElementById("contractNumber"); if(!el) return;
  if(el.value.trim() && !confirm("Questo campo ha già un valore. Sovrascrivere con il prossimo numero disponibile?")) return;
  el.value = nextContractNumber();
  updateDirtyHint();
});

// ═══════════════════════════════════════════════════════════════
// INIZIALIZZAZIONE
// ═══════════════════════════════════════════════════════════════

initSelects();
refreshLeadDatalist();

// DEFAULT ALL'AVVIO: attivo solo il filtro "Anno competenza fattura" sull'anno
// corrente; tutti gli altri filtri partono neutri. Popolo prima i menu anni.
refreshFiscalYearFilter();
// Riporta TUTTI i filtri allo stato di default:
// - Anno competenza fattura → tutti gli anni (prima era l'anno corrente: creava problemi a cavallo d'anno)
// - Anno creazione, stato, commerciale, fatture, archivio → neutri
// - Fase e Prodotto (caselle multiple) → nessuna spuntata
// Usata sia all'avvio sia dal pulsante "Pulisci filtri".
function clearAllFilters(rerender){
  if(ui.fiscalYearFilter)  ui.fiscalYearFilter.value = "all";
  if(ui.yearFilter)        ui.yearFilter.value = "all";
  if(ui.statusFilter)      ui.statusFilter.value = "";
  if(ui.phaseFilterBox)    ui.phaseFilterBox.querySelectorAll('input[type="checkbox"]').forEach(c=>c.checked=false);
  if(ui.productFilterBox)  ui.productFilterBox.querySelectorAll('input[type="checkbox"]').forEach(c=>c.checked=false);
  if(ui.ownerFilter)       ui.ownerFilter.value = "";
  if(ui.dueFilter)         ui.dueFilter.value = "all";
  if(ui.invPlannedFilter)  ui.invPlannedFilter.value = "all";
  if(ui.invIssuedFilter)   ui.invIssuedFilter.value = "all";
  if(ui.archiveFilter)     ui.archiveFilter.value = "active";
  if(ui.q)                 ui.q.value = "";
  if(rerender) renderAll();
}

// All'avvio: applica i default (senza re-render, che avviene subito dopo)
clearAllFilters(false);

renderAll();
newOpp();

if(GH.isConfigured()){
  setGhStatus("Connessione a GitHub in corso…", "syncing");
  syncPull(false).then(() => startPolling());
} else {
  setGhStatus("GitHub Sync non configurato — clicca \"☁️ GitHub Sync\" per abilitarlo", "info");
  ui.status.textContent = "Pronto (dati locali)";
}

// Promemoria azioni scadute: all'avvio + ogni 15 minuti
setTimeout(showModalOverdue, 1000);
document.getElementById("overdueBtn")?.addEventListener("click", showModalOverdue);
document.getElementById("fixBtn")?.addEventListener("click", showFixModal);
setInterval(updateBell, 60_000);
setInterval(showModalOverdue, 15 * 60 * 1000);

// Promemoria competenza fine anno: all'avvio (dopo l'eventuale sync).
// Compare una volta al mese, da gennaio in poi, finché non sistemate/ignorate.
// Ritardo maggiore così non si sovrappone al promemoria azioni scadute.
setTimeout(() => { try { showFiscalReminder(false); } catch(e){} }, 2500);

// ═══════════════════════════════════════════════════════════════
// REPORT MENSILE
// ═══════════════════════════════════════════════════════════════

function generateReport(opts = {}) {
  // Il report si basa sui FILTRI ATTIVI del cruscotto (non più su un intervallo
  // di date). Considera solo le opportunità che passano matchesFilters, così
  // rispetta anno di competenza, fase, prodotto, stato, commerciale, ecc.
  const opps = db.opportunities.map(normalizeOpp).filter(matchesFilters);
  const owners = normalizeSalespeopleList(db.salespeople);

  // Con il report sui filtri attivi non c'è più un "periodo": ogni conteggio
  // considera tutte le opportunità filtrate. inPeriod() resta definita come
  // sempre-vera per non alterare la struttura interna delle sezioni.
  function inPeriod(dateStr) { return true; }
  function fmtEur(n) {
    // Formattazione deterministica (non dipende da toLocaleString, che in
    // alcuni ambienti non applica il separatore delle migliaia sotto le 5 cifre):
    // separatore migliaia = punto, decimali = virgola. Es. 9375 → "9.375,00 €"
    const num = toNum(n);
    const neg = num < 0;
    const fixed = Math.abs(num).toFixed(2);      // "9375.00"
    const [intPart, decPart] = fixed.split(".");
    const withSep = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, "."); // "9.375"
    return `${neg ? "-" : ""}${withSep},${decPart} €`;
  }
  function fmtDate(d) {
    if (!d) return "—";
    const [y, m, dd] = d.split("-");
    return `${dd}/${m}/${y}`;
  }
  // Etichetta descrittiva dei filtri attivi (sostituisce il periodo)
  function periodLabel() {
    return activeFilterSummary() || "Tutte le opportunità";
  }

  // ── 1. Fatturato emesso nel periodo ─────────────────────────
  let fatturato = 0;
  const fattRows = [];
  for (const o of opps) {
    for (const inv of o.invoices) {
      if (inv.status === "emessa" && inPeriod(inv.date)) {
        fatturato += inv.amount;
        fattRows.push({ opp: o, inv });
      }
    }
  }

  // ── 2. Fatture pianificate in arrivo (data prevista > oggi) ─
  const today = todayStr();
  let pianificato = 0;
  const pianRows = [];
  for (const o of opps.filter(o => !o.archived)) {
    for (const inv of o.invoices) {
      if (inv.status === "pianificata" && inv.plannedDate && inv.plannedDate >= today) {
        pianificato += inv.plannedAmount;
        pianRows.push({ opp: o, inv });
      }
    }
  }
  // ordina per data
  pianRows.sort((a, b) => (a.inv.plannedDate || "").localeCompare(b.inv.plannedDate || ""));

  // ── 3. Pipeline aperta ───────────────────────────────────────
  const pipelineOpps = opps.filter(o => !o.archived && o.status === "aperta");
  const pipelineVal  = pipelineOpps.reduce((s, o) => s + o.valueExpected, 0);
  const pipelinePond = pipelineOpps.reduce((s, o) => s + o.valueExpected * (parseFloat(o.probability) / 100 || 0), 0);
  // Elenco dettagliato delle opportunità aperte (per la sezione
  // "Opportunità aperte / pipeline" del report). Le sospese sono escluse,
  // coerentemente col riquadro "Pipeline aperta" e col fatto che di norma
  // non rientrano più nel processo commerciale.
  const pipelineDetailOpps = opps.filter(o => !o.archived && o.status === "aperta")
    .sort((a,b)=>toNum(b.valueExpected)-toNum(a.valueExpected));

  // ── 4. Opportunità vinte/perse nel periodo ───────────────────
  const vinteOpps = opps.filter(o => o.status === "chiusa vinta" && inPeriod(o.updatedAt?.slice(0,10)));
  const perseOpps = opps.filter(o => (o.status === "chiusa persa" || o.status === "abbandonata") && inPeriod(o.updatedAt?.slice(0,10)));
  const valoreVinte = vinteOpps.reduce((s, o) => s + o.valueExpected, 0);

  // ── 4-bis. Riconciliazione Fatturato ↔ Vinte ─────────────────
  // Fatturato − Valore vinte = A + B − C, dove:
  //  A = fatture emesse su opportunità NON in stato "chiusa vinta"
  //  B = vinte fatturate con importo emesso diverso dal valore previsto (emesso − previsto)
  //  C = vinte non ancora fatturate (il loro valore previsto non è nel fatturato)
  const recRows = [];
  for (const o of opps) {
    const iss = totalIssued(o);
    const ve  = toNum(o.valueExpected);
    if (o.status !== "chiusa vinta" && iss > 0) {
      recRows.push({ o, tipo: `Fatturata ma stato "${o.status}"`, ve: 0, iss, diff: iss });
    } else if (o.status === "chiusa vinta" && iss > 0 && Math.abs(iss - ve) > 0.005) {
      recRows.push({ o, tipo: "Fatturato ≠ valore previsto", ve, iss, diff: iss - ve });
    } else if (o.status === "chiusa vinta" && iss === 0 && ve > 0) {
      recRows.push({ o, tipo: "Vinta non ancora fatturata", ve, iss: 0, diff: -ve });
    }
  }
  const recDiff = fatturato - valoreVinte;

  // ── 5. Azioni scadute ────────────────────────────────────────
  const scaduteOpps = opps.filter(o =>
    !o.archived &&
    o.nextActionDate && o.nextActionDate < today &&
    ["aperta", "sospesa"].includes(o.status)
  ).sort((a, b) => a.nextActionDate.localeCompare(b.nextActionDate));

  // ── 5-bis. Totali MOL (STESSA logica del cruscotto) ──────────
  // Base a cascata per ogni opportunità filtrata: emesso → pianificato →
  // valore previsto. Garantisce che il report quadri col cruscotto.
  const molBaseTotal = opps.reduce((s,o)=>s+molBaseFor(o).base,0);
  const molCostTotal = opps.reduce((s,o)=>s+toNum(o.serviceCost),0);
  const molValue     = molBaseTotal - molCostTotal;
  const molPct       = molBaseTotal > 0 ? (molValue/molBaseTotal)*100 : 0;

  // ── 6. Dettaglio per commerciale ────────────────────────────
  const byOwner = {};
  for (const name of owners) {
    const mine = opps.filter(o => o.owner === name);
    byOwner[name] = {
      aperte:        mine.filter(o => !o.archived && o.status === "aperta").length,
      pipeline:      mine.filter(o => !o.archived && o.status === "aperta").reduce((s,o) => s+o.valueExpected, 0),
      vinte:         mine.filter(o => o.status === "chiusa vinta" && inPeriod(o.updatedAt?.slice(0,10))).length,
      valoreVinte:   mine.filter(o => o.status === "chiusa vinta" && inPeriod(o.updatedAt?.slice(0,10))).reduce((s,o)=>s+toNum(o.valueExpected),0),
      perse:         mine.filter(o => (o.status==="chiusa persa"||o.status==="abbandonata") && inPeriod(o.updatedAt?.slice(0,10))).length,
      fatturato:     mine.flatMap(o=>o.invoices).filter(i=>i.status==="emessa"&&inPeriod(i.date)).reduce((s,i)=>s+i.amount, 0),
      // Valore base MOL per commerciale: pipeline + vinte con cascata. La somma
      // di questa colonna quadra col "Valore totale (base MOL)" del riepilogo.
      molBase:       mine.reduce((s,o)=>s+molBaseFor(o).base,0),
      molCost:       mine.reduce((s,o)=>s+toNum(o.serviceCost),0),
      scadute:       mine.filter(o=>!o.archived&&o.nextActionDate&&o.nextActionDate<today&&["aperta","sospesa"].includes(o.status)).length,
    };
  }

  // ── HTML ─────────────────────────────────────────────────────
  const css = `
    @import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=DM+Mono:wght@400;500&display=swap');
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: 'DM Sans', sans-serif; font-size: 13px; color: #1a2133; background: #fff; padding: 28px 32px; }
    h1 { font-size: 22px; font-weight: 700; color: #1a2744; margin-bottom: 2px; }
    .subtitle { color: #7a85a0; font-size: 13px; margin-bottom: 24px; }
    .section { margin-bottom: 24px; break-inside: avoid; }
    .section-title { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: .7px;
      color: #7a85a0; border-bottom: 1px solid #dde2ec; padding-bottom: 6px; margin-bottom: 12px; }
    .kpi-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 8px; }
    .sel-box { background: #f7f8fb; border: 1px solid #dde2ec; border-radius: 10px; padding: 10px 14px; }
    .sel-table { width: auto; font-size: 13px; margin-bottom: 6px; }
    .sel-table td { border: none; padding: 3px 14px 3px 0; }
    .sel-k { color: #7a85a0; font-weight: 600; white-space: nowrap; }
    .sel-v { font-weight: 700; color: #1a2744; }
    .sel-none { font-size: 13px; font-weight: 600; margin-bottom: 6px; }
    .sel-idle { font-size: 11.5px; color: #7a85a0; margin-top: 3px; }
    .note { font-size: 11px; color: #7a85a0; margin-top: 4px; }
    .group { margin-bottom: 18px; break-inside: avoid-page; }
    .group-head { display: flex; align-items: baseline; gap: 10px; flex-wrap: wrap; background: #1a2744; color: #fff;
      border-radius: 8px 8px 0 0; padding: 8px 12px; }
    .group-k { font-size: 10.5px; text-transform: uppercase; letter-spacing: .6px; opacity: .65; }
    .group-v { font-size: 14px; font-weight: 700; }
    .group-n { font-size: 12px; opacity: .85; margin-left: auto; }
    .sub-head td { background: #eef3fd; color: #2255c4; font-weight: 700; font-size: 11.5px; }
    .sub-total td { font-weight: 600; background: #f8f9fb; font-size: 11.5px; }
    .grand-row td { font-weight: 700; background: #1a2744; color: #fff; }
    .grand-bar { display: flex; flex-wrap: wrap; gap: 6px 22px; align-items: flex-end; background: #1a2744; color: #fff;
      border-radius: 8px; padding: 10px 14px; margin-top: 6px; font-family: 'DM Mono', monospace; font-weight: 700; font-size: 13px; break-inside: avoid; }
    .grand-bar .gb-title { font-family: 'DM Sans', sans-serif; margin-right: auto; }
    .grand-bar small { display: block; font-family: 'DM Sans', sans-serif; font-weight: 500; font-size: 10px; opacity: .7; text-transform: uppercase; letter-spacing: .4px; }
    .tag { display: inline-block; font-size: 9.5px; font-weight: 700; padding: 0 5px; border-radius: 4px; background: #eef3fd; color: #2255c4; margin-left: 4px; }
    .chart-box { border:1px solid #dde2ec; border-radius:10px; padding:10px 12px 6px; margin-bottom:12px; break-inside: avoid; }
    .chart-title { font-size:13px; font-weight:700; color:#1a2744; }
    .chart-sub { font-size:11px; color:#7a85a0; margin:2px 0 4px; }
    .chart { width:100%; height:auto; display:block; }
    .chart .ax { font-size:10px; fill:#7a85a0; font-family:'DM Mono', monospace; }
    .chart .lb { font-size:11.5px; fill:#1a2133; }
    .chart .vl { font-size:10.5px; fill:#4a5570; font-family:'DM Mono', monospace; }
    .chart-legend { display:flex; gap:16px; font-size:11.5px; color:#4a5570; margin:4px 0; }
    .chart-legend i { display:inline-block; width:10px; height:10px; border-radius:2px; margin-right:5px; vertical-align:-1px; }
    .details-head { font-size: 15px; font-weight: 700; color: #1a2744; margin: 34px 0 14px; padding-top: 14px; border-top: 2px solid #1a2744; }
    .kpi { background: #f2f4f8; border-radius: 10px; padding: 12px 14px; }
    .kpi .val { font-size: 20px; font-weight: 700; color: #1a2744; }
    .kpi .lbl { font-size: 11px; color: #7a85a0; margin-top: 2px; }
    .kpi.green .val { color: #1a7a3a; }
    .kpi.amber .val { color: #c75a00; }
    .kpi.red   .val { color: #b52a2a; }
    table { width: 100%; border-collapse: collapse; font-size: 12px; }
    th { background: #f2f4f8; font-size: 10.5px; font-weight: 600; text-transform: uppercase;
      letter-spacing: .4px; color: #7a85a0; padding: 6px 8px; text-align: left; }
    td { padding: 6px 8px; border-bottom: 1px solid #eef0f4; vertical-align: top; }
    tr:last-child td { border-bottom: none; }
    .mono { font-family: 'DM Mono', monospace; }
    .badge { display: inline-block; font-size: 10px; font-weight: 700; font-family: 'DM Mono', monospace;
      border-radius: 4px; padding: 1px 5px; margin-right: 4px; }
    .badge.green { background: #edf7f1; color: #1a7a3a; }
    .badge.red   { background: #fdf0f0; color: #b52a2a; }
    .badge.blue  { background: #eef3fd; color: #2255c4; }
    .badge.grey  { background: #f0f0f0; color: #888; }
    .badge.amber { background: #fdf3e0; color: #c75a00; }
    .warn { color: #b52a2a; font-weight: 600; }
    .muted { color: #7a85a0; }
    .right { text-align: right; }
    .total-row td { font-weight: 700; background: #f8f9fb; }
    /* Tabelle larghe (molte colonne): consenti scroll orizzontale a schermo */
    .table-wrap { overflow-x: auto; }
    .table-wrap table { min-width: 720px; }
    @media print {
      body { padding: 0; }
      /* In stampa, orientamento orizzontale per far entrare tutte le colonne */
      @page { size: landscape; margin: 12mm; }
      .table-wrap { overflow: visible; }
      .no-print { display: none; }
      .section { break-inside: avoid; }
    }
  `;

  function statusBadge(s) {
    const map = { "aperta":"green","sospesa":"amber","chiusa vinta":"blue","chiusa persa":"red","abbandonata":"grey" };
    return `<span class="badge ${map[s]||'grey'}">${escapeHtml(s)}</span>`;
  }

  // Sezione fatturato
  let fattHtml = `<table><thead><tr>
    <th>Opportunità</th><th>Cliente</th><th>N° Fattura</th><th>Data</th><th class="right">Importo</th><th class="right">MOL</th><th class="right">MOL %</th>
  </tr></thead><tbody>`;
  if (fattRows.length === 0) {
    fattHtml += `<tr><td colspan="7" class="muted">Nessuna fattura emessa nel periodo.</td></tr>`;
  } else {
    // Il costo di erogazione è per opportunità: se ci sono più fatture lo
    // ripartisco in proporzione all'importo di ciascuna, così la somma dei
    // MOL delle fatture = fatturato − costo delle opportunità fatturate.
    let totFattMol = 0;
    for (const { opp, inv } of fattRows) {
      const oppIssued = totalIssued(opp);
      const costShare = oppIssued > 0 ? toNum(opp.serviceCost) * (toNum(inv.amount) / oppIssued) : 0;
      const invMol  = toNum(inv.amount) - costShare;
      const invMolP = toNum(inv.amount) > 0 ? (invMol / toNum(inv.amount)) * 100 : 0;
      totFattMol += invMol;
      fattHtml += `<tr>
        <td><span class="badge blue mono">${escapeHtml(opp.oppId)}</span>${escapeHtml(opp.name)}</td>
        <td>${escapeHtml(opp.lead)}</td>
        <td class="mono">${escapeHtml(inv.number||"—")}</td>
        <td>${fmtDate(inv.date)}</td>
        <td class="right mono">${fmtEur(inv.amount)}</td>
        <td class="right mono">${fmtEur(invMol)}</td>
        <td class="right mono">${invMolP.toFixed(1)}%</td>
      </tr>`;
    }
    const totFattMolP = fatturato > 0 ? (totFattMol / fatturato) * 100 : 0;
    fattHtml += `<tr class="total-row"><td colspan="4">Totale fatturato</td><td class="right mono">${fmtEur(fatturato)}</td><td class="right mono">${fmtEur(totFattMol)}</td><td class="right mono">${totFattMolP.toFixed(1)}%</td></tr>`;
  }
  fattHtml += `</tbody></table>`;

  // Sezione pianificate
  let pianHtml = `<table><thead><tr>
    <th>Opportunità</th><th>Cliente</th><th>Data prevista</th><th class="right">Importo previsto</th>
  </tr></thead><tbody>`;
  if (pianRows.length === 0) {
    pianHtml += `<tr><td colspan="4" class="muted">Nessuna fattura pianificata.</td></tr>`;
  } else {
    for (const { opp, inv } of pianRows) {
      pianHtml += `<tr>
        <td><span class="badge blue mono">${escapeHtml(opp.oppId)}</span>${escapeHtml(opp.name)}</td>
        <td>${escapeHtml(opp.lead)}</td>
        <td>${fmtDate(inv.plannedDate)}</td>
        <td class="right mono">${fmtEur(inv.plannedAmount)}</td>
      </tr>`;
    }
    pianHtml += `<tr class="total-row"><td colspan="3">Totale pianificato</td><td class="right mono">${fmtEur(pianificato)}</td></tr>`;
  }
  pianHtml += `</tbody></table>`;

  // Sezione vinte/perse
  function oppTableHtml(list, label) {
    if (list.length === 0) return `<p class="muted">Nessuna opportunità ${label} nel periodo.</p>`;
    let tot = 0, totBase = 0, totCost = 0;
    let h = `<table><thead><tr><th>Opportunità</th><th>Cliente</th><th>Commerciale</th><th class="right">Valore previsto</th><th class="right">MOL</th><th class="right">MOL %</th></tr></thead><tbody>`;
    for (const o of list) {
      tot += toNum(o.valueExpected);
      const base = molBaseFor(o).base;
      const cost = toNum(o.serviceCost);
      const mol  = base - cost;
      const molP = base > 0 ? (mol/base)*100 : 0;
      totBase += base; totCost += cost;
      h += `<tr>
        <td><span class="badge blue mono">${escapeHtml(o.oppId)}</span>${escapeHtml(o.name)}</td>
        <td>${escapeHtml(o.lead)}</td>
        <td>${escapeHtml(o.owner)}</td>
        <td class="right mono">${fmtEur(o.valueExpected)}</td>
        <td class="right mono">${fmtEur(mol)}</td>
        <td class="right mono">${molP.toFixed(1)}%</td>
      </tr>`;
    }
    const totMol = totBase - totCost;
    const totMolP = totBase > 0 ? (totMol/totBase)*100 : 0;
    h += `<tr class="total-row"><td colspan="3">Totale</td><td class="right mono">${fmtEur(tot)}</td><td class="right mono">${fmtEur(totMol)}</td><td class="right mono">${totMolP.toFixed(1)}%</td></tr>`;
    h += `</tbody></table>`;
    return h;
  }

  // Come oppTableHtml, ma con colonna Fase e riga totale — usata per la
  // pipeline aperta, dove serve distinguere le fasi (es. attesa CTR / mandare CTR).
  function oppTableHtmlWithPhase(list, label) {
    if (list.length === 0) return `<p class="muted">Nessuna opportunità ${label}.</p>`;
    let tot = 0, totBase = 0, totCost = 0;
    let h = `<table><thead><tr><th>Opportunità</th><th>Cliente</th><th>Commerciale</th><th>Fase</th><th class="right">Valore previsto</th><th class="right">MOL</th><th class="right">MOL %</th></tr></thead><tbody>`;
    for (const o of list) {
      tot += toNum(o.valueExpected);
      const base = molBaseFor(o).base;
      const cost = toNum(o.serviceCost);
      const mol  = base - cost;
      const molP = base > 0 ? (mol/base)*100 : 0;
      totBase += base; totCost += cost;
      h += `<tr>
        <td><span class="badge blue mono">${escapeHtml(o.oppId)}</span>${escapeHtml(o.name)}</td>
        <td>${escapeHtml(o.lead)}</td>
        <td>${escapeHtml(o.owner)}</td>
        <td>${escapeHtml(o.phase)}</td>
        <td class="right mono">${fmtEur(o.valueExpected)}</td>
        <td class="right mono">${fmtEur(mol)}</td>
        <td class="right mono">${molP.toFixed(1)}%</td>
      </tr>`;
    }
    const totMol = totBase - totCost;
    const totMolP = totBase > 0 ? (totMol/totBase)*100 : 0;
    h += `<tr class="total-row"><td colspan="4">Totale pipeline</td><td class="right mono">${fmtEur(tot)}</td><td class="right mono">${fmtEur(totMol)}</td><td class="right mono">${totMolP.toFixed(1)}%</td></tr>`;
    h += `</tbody></table>`;
    return h;
  }

  // Sezione azioni scadute
  let scaduteHtml = `<table><thead><tr>
    <th>Opportunità</th><th>Cliente</th><th>Commerciale</th><th>Scaduta il</th><th>Azione</th>
  </tr></thead><tbody>`;
  if (scaduteOpps.length === 0) {
    scaduteHtml += `<tr><td colspan="5" class="muted">Nessuna azione scaduta.</td></tr>`;
  } else {
    for (const o of scaduteOpps) {
      scaduteHtml += `<tr>
        <td><span class="badge blue mono">${escapeHtml(o.oppId)}</span>${escapeHtml(o.name)}</td>
        <td>${escapeHtml(o.lead)}</td>
        <td>${escapeHtml(o.owner)}</td>
        <td class="warn">${fmtDate(o.nextActionDate)}</td>
        <td>${escapeHtml(o.nextAction)}</td>
      </tr>`;
    }
  }
  scaduteHtml += `</tbody></table>`;

  // Sezione per commerciale
  let ownerHtml = `<table><thead><tr>
    <th>Commerciale</th><th class="right">Opp. aperte</th><th class="right">Pipeline</th>
    <th class="right">Vinte periodo</th><th class="right">Valore vinte</th><th class="right">Perse periodo</th>
    <th class="right">Fatturato periodo</th><th class="right">Valore base MOL</th><th class="right">MOL</th><th class="right">MOL %</th><th class="right">Azioni scadute</th>
  </tr></thead><tbody>`;
  const OT = { aperte:0, pipeline:0, vinte:0, valoreVinte:0, perse:0, fatturato:0, molBase:0, molCost:0, scadute:0 };
  for (const [name, d] of Object.entries(byOwner)) {
    OT.aperte+=d.aperte; OT.pipeline+=d.pipeline; OT.vinte+=d.vinte; OT.valoreVinte+=d.valoreVinte;
    OT.perse+=d.perse; OT.fatturato+=d.fatturato; OT.molBase+=d.molBase; OT.molCost+=d.molCost; OT.scadute+=d.scadute;
    const dMol = d.molBase - d.molCost;
    const dMolP = d.molBase > 0 ? (dMol/d.molBase)*100 : 0;
    ownerHtml += `<tr>
      <td><strong>${escapeHtml(name)}</strong></td>
      <td class="right">${d.aperte}</td>
      <td class="right mono">${fmtEur(d.pipeline)}</td>
      <td class="right">${d.vinte}</td>
      <td class="right mono">${fmtEur(d.valoreVinte)}</td>
      <td class="right">${d.perse}</td>
      <td class="right mono">${fmtEur(d.fatturato)}</td>
      <td class="right mono">${fmtEur(d.molBase)}</td>
      <td class="right mono">${fmtEur(dMol)}</td>
      <td class="right mono">${dMolP.toFixed(1)}%</td>
      <td class="right ${d.scadute > 0 ? "warn" : ""}">${d.scadute}</td>
    </tr>`;
  }
  const OTMol = OT.molBase - OT.molCost;
  const OTMolP = OT.molBase > 0 ? (OTMol/OT.molBase)*100 : 0;
  ownerHtml += `<tr class="total-row">
      <td>Totale</td>
      <td class="right">${OT.aperte}</td>
      <td class="right mono">${fmtEur(OT.pipeline)}</td>
      <td class="right">${OT.vinte}</td>
      <td class="right mono">${fmtEur(OT.valoreVinte)}</td>
      <td class="right">${OT.perse}</td>
      <td class="right mono">${fmtEur(OT.fatturato)}</td>
      <td class="right mono">${fmtEur(OT.molBase)}</td>
      <td class="right mono">${fmtEur(OTMol)}</td>
      <td class="right mono">${OTMolP.toFixed(1)}%</td>
      <td class="right">${OT.scadute}</td>
    </tr>`;
  ownerHtml += `</tbody></table>`;

  // ═════════ NUOVO CORPO DEL REPORT ═════════
  // 1) le selezioni che hanno generato il report
  // 2) riepilogo numerico
  // 3) elenco delle opportunità suddivise per le caratteristiche scelte
  const pct = n => (Number.isFinite(n) ? n : 0).toFixed(1).replace(".", ",") + "%";
  const g1 = REPORT_GROUPS[opts.g1] ? opts.g1 : "none";
  const g2 = (REPORT_GROUPS[opts.g2] && opts.g2 !== g1) ? opts.g2 : "none";

  const sel = reportSelections();
  const selActive = sel.filter(x => x.active), selIdle = sel.filter(x => !x.active);
  const selHtml = `
    <div class="sel-box">
      ${selActive.length
        ? `<table class="sel-table"><tbody>${selActive.map(x => `<tr><td class="sel-k">${escapeHtml(x.label)}</td><td class="sel-v">${escapeHtml(x.value)}</td></tr>`).join("")}</tbody></table>`
        : `<div class="sel-none">Nessun filtro attivo: il report comprende tutte le opportunità attive.</div>`}
      ${selIdle.length ? `<div class="sel-idle">Senza filtro: ${selIdle.map(x => escapeHtml(x.label)).join(" · ")}</div>` : ""}
      <div class="sel-idle">Suddivisione: <b>${g1 === "none" ? "nessuna (elenco unico)" : escapeHtml(REPORT_GROUPS[g1].label) + (g2 !== "none" ? " → " + escapeHtml(REPORT_GROUPS[g2].label) : "")}</b>
        · ${opps.length} opportunità su ${db.opportunities.length}</div>
    </div>`;

  // calcoli per riga
  const rowData = o => {
    const base = molBaseFor(o).base, cost = toNum(o.serviceCost), mol = base - cost;
    return { ve: toNum(o.valueExpected), iss: totalIssued(o), pln: totalPlanned(o), cost, base, mol };
  };
  const sumOf = list => list.reduce((t, o) => { const r = rowData(o);
    t.n++; t.ve += r.ve; t.iss += r.iss; t.pln += r.pln; t.cost += r.cost; t.base += r.base; t.mol += r.mol; return t; },
    { n:0, ve:0, iss:0, pln:0, cost:0, base:0, mol:0 });
  const T = sumOf(opps);

  const kpiHtml = `
    <div class="kpi-grid" style="grid-template-columns:repeat(3,1fr);">
      <div class="kpi"><div class="val">${T.n}</div><div class="lbl">Opportunità nel report</div></div>
      <div class="kpi"><div class="val mono">${fmtEur(T.ve)}</div><div class="lbl">Valore previsto totale</div></div>
      <div class="kpi green"><div class="val mono">${fmtEur(T.iss)}</div><div class="lbl">Fatturato emesso</div></div>
    </div>
    <div class="kpi-grid" style="grid-template-columns:repeat(3,1fr);">
      <div class="kpi amber"><div class="val mono">${fmtEur(T.pln)}</div><div class="lbl">Fatture pianificate</div></div>
      <div class="kpi"><div class="val mono">${fmtEur(T.cost)}</div><div class="lbl">Costo erogazione</div></div>
      <div class="kpi ${T.mol >= 0 ? "green" : "red"}"><div class="val mono">${fmtEur(T.mol)} · ${pct(T.base > 0 ? T.mol / T.base * 100 : 0)}</div><div class="lbl">MOL</div></div>
    </div>
    <div class="note">MOL = base − costo erogazione, dove la base è per ogni opportunità il fatturato emesso, oppure le fatture pianificate, oppure il valore previsto (stessa regola del cruscotto). Base totale: ${fmtEur(T.base)}.</div>`;

  // colonne descrittive: mostro Stato / Fase / Prodotto tranne quelle usate per suddividere
  const descCols = [["status","Stato"],["phase","Fase"],["product","Prodotto"]].filter(([k]) => k !== g1 && k !== g2);
  const nCols = 3 + descCols.length + 6;
  const head = `<thead><tr><th>Opportunità</th><th>Cliente</th><th>Commerciale</th>${descCols.map(([,l]) => `<th>${l}</th>`).join("")}
    <th class="right">Valore previsto</th><th class="right">Emesso</th><th class="right">Pianificato</th><th class="right">Costo</th><th class="right">MOL</th><th class="right">MOL %</th></tr></thead>`;
  const rowHtml = o => { const r = rowData(o); return `<tr>
      <td><span class="badge blue mono">${escapeHtml(o.oppId||"")}</span>${escapeHtml(o.name)}${o.split ? ' <span class="tag">splittato</span>' : ""}${o.archived ? ' <span class="tag">archiviata</span>' : ""}</td>
      <td>${escapeHtml(o.lead)}</td><td>${escapeHtml(o.owner)}</td>
      ${descCols.map(([k]) => `<td>${escapeHtml(o[k]||"")}</td>`).join("")}
      <td class="right mono">${fmtEur(r.ve)}</td><td class="right mono">${r.iss ? fmtEur(r.iss) : "—"}</td><td class="right mono">${r.pln ? fmtEur(r.pln) : "—"}</td>
      <td class="right mono">${r.cost ? fmtEur(r.cost) : (o.split ? fmtEur(0) : '<span class="warn">mancante</span>')}</td>
      <td class="right mono">${fmtEur(r.mol)}</td><td class="right mono">${pct(r.base > 0 ? r.mol / r.base * 100 : 0)}</td></tr>`; };
  const totRow = (label, t, cls) => `<tr class="${cls}"><td colspan="${3 + descCols.length}">${label} — ${t.n} opp.</td>
      <td class="right mono">${fmtEur(t.ve)}</td><td class="right mono">${fmtEur(t.iss)}</td><td class="right mono">${fmtEur(t.pln)}</td>
      <td class="right mono">${fmtEur(t.cost)}</td><td class="right mono">${fmtEur(t.mol)}</td><td class="right mono">${pct(t.base > 0 ? t.mol / t.base * 100 : 0)}</td></tr>`;

  const sortOpps = list => [...list].sort((a, b) => String(a.oppId||"").localeCompare(String(b.oppId||"")));
  // divide un elenco per una caratteristica, nell'ordine "naturale" (quello dei menu)
  const groupBy = (list, dim, includeKeys = []) => {
    const def = REPORT_GROUPS[dim], m = new Map();
    for(const k of includeKeys) m.set(k, []);
    for(const o of list){ const k = def.key(o); if(!m.has(k)) m.set(k, []); m.get(k).push(o); }
    const ord = def.order();
    return [...m.entries()].sort(([a], [b]) => {
      const ia = ord.indexOf(a), ib = ord.indexOf(b);
      if(ia !== -1 || ib !== -1) return (ia === -1 ? 999 : ia) - (ib === -1 ? 999 : ib);
      return dim === "fiscalYear" ? String(a).localeCompare(String(b)) : String(a).localeCompare(String(b), "it");
    });
  };
  // le voci spuntate nei filtri compaiono anche se senza opportunità (così si vede che sono state cercate)
  const checkedFor = dim => dim === "phase" ? getCheckedValues(ui.phaseFilterBox) : dim === "product" ? getCheckedValues(ui.productFilterBox) : [];

  let listHtml = "";
  if(opps.length === 0){
    listHtml = `<p class="muted">Nessuna opportunità corrisponde alle selezioni.</p>`;
  } else if(g1 === "none"){
    listHtml = `<div class="table-wrap"><table>${head}<tbody>${sortOpps(opps).map(rowHtml).join("")}${totRow("Totale", T, "grand-row")}</tbody></table></div>`;
  } else {
    for(const [k1, list1] of groupBy(opps, g1, checkedFor(g1))){
      const t1 = sumOf(list1);
      let body = "";
      if(list1.length === 0){
        body = `<tr><td colspan="${nCols}" class="muted">Nessuna opportunità.</td></tr>`;
      } else if(g2 === "none"){
        body = sortOpps(list1).map(rowHtml).join("");
      } else {
        for(const [k2, list2] of groupBy(list1, g2)){
          body += `<tr class="sub-head"><td colspan="${nCols}">${escapeHtml(REPORT_GROUPS[g2].label)}: ${escapeHtml(k2)}</td></tr>`;
          body += sortOpps(list2).map(rowHtml).join("");
          body += totRow(`Subtotale ${escapeHtml(k2)}`, sumOf(list2), "sub-total");
        }
      }
      listHtml += `
        <div class="group">
          <div class="group-head">
            <span class="group-k">${escapeHtml(REPORT_GROUPS[g1].label)}</span>
            <span class="group-v">${escapeHtml(k1)}</span>
            <span class="group-n">${t1.n} opp. · valore ${fmtEur(t1.ve)} · MOL ${fmtEur(t1.mol)} (${pct(t1.base > 0 ? t1.mol / t1.base * 100 : 0)})</span>
          </div>
          <div class="table-wrap"><table>${head}<tbody>${body}${list1.length ? totRow("Totale " + escapeHtml(k1), t1, "total-row") : ""}</tbody></table></div>
        </div>`;
    }
    // totale generale come barra con voci etichettate (le colonne non sono allineabili tra gruppi diversi)
    listHtml += `<div class="grand-bar"><span class="gb-title">TOTALE GENERALE · ${T.n} opp.</span>
      <span><small>Valore previsto</small>${fmtEur(T.ve)}</span><span><small>Emesso</small>${fmtEur(T.iss)}</span>
      <span><small>Pianificato</small>${fmtEur(T.pln)}</span><span><small>Costo</small>${fmtEur(T.cost)}</span>
      <span><small>MOL</small>${fmtEur(T.mol)}</span><span><small>MOL %</small>${pct(T.base > 0 ? T.mol / T.base * 100 : 0)}</span></div>`;
  }

  // ═════════ GRAFICI (SVG, nessuna libreria esterna) ═════════
  // Colori: due serie con colori verificati per daltonismo e contrasto.
  const C1 = "#4565ad", C2 = "#c98411", INK = "#4a5570", GRID = "#e5e8f0";
  const escT = t => String(t).replace(/&/g,"&amp;").replace(/</g,"&lt;");
  const kfmt = n => { const a = Math.abs(n); return a >= 1000 ? (n/1000).toFixed(a >= 10000 ? 0 : 1).replace(".", ",") + "k" : String(Math.round(n)); };
  const niceMax = v => { if(v <= 0) return 1; const p = Math.pow(10, Math.floor(Math.log10(v))); const m = v / p; return (m <= 1 ? 1 : m <= 2 ? 2 : m <= 5 ? 5 : 10) * p; };
  const legend = items => `<div class="chart-legend">${items.map(([c,l]) => `<span><i style="background:${c}"></i>${escT(l)}</span>`).join("")}</div>`;

  // 1) Fatturato emesso e pianificato per mese (barre affiancate)
  function chartByMonth(){
    const m = new Map();
    for(const o of opps) for(const raw of (o.invoices||[])){
      const i = normalizeInvoice(raw);
      const d = i.status === "emessa" ? i.date : i.plannedDate, v = i.status === "emessa" ? toNum(i.amount) : toNum(i.plannedAmount);
      if(!d || !v) continue;
      const k = d.slice(0,7); if(!m.has(k)) m.set(k, { e:0, p:0 });
      m.get(k)[i.status === "emessa" ? "e" : "p"] += v;
    }
    if(!m.size) return `<p class="muted">Nessuna fattura emessa o pianificata nelle opportunità del report.</p>`;
    const keys = [...m.keys()].sort();
    const months = []; let [y, mo] = keys[0].split("-").map(Number); const [ly, lm] = keys[keys.length-1].split("-").map(Number);
    while(y < ly || (y === ly && mo <= lm)){ months.push(`${y}-${String(mo).padStart(2,"0")}`); mo++; if(mo > 12){ mo = 1; y++; } }
    const shown = months.slice(-18);
    const W = 760, H = 230, L = 46, B = 28, T = 10, plotW = W - L - 8, plotH = H - B - T;
    const max = niceMax(Math.max(...shown.map(k => Math.max(m.get(k)?.e||0, m.get(k)?.p||0))));
    const slot = plotW / shown.length, bw = Math.max(3, Math.min(16, (slot - 6) / 2));
    const MN = ["gen","feb","mar","apr","mag","giu","lug","ago","set","ott","nov","dic"];
    let svg = "";
    for(let g = 0; g <= 4; g++){ const yy = T + plotH - plotH * g / 4;
      svg += `<line x1="${L}" x2="${W-8}" y1="${yy}" y2="${yy}" stroke="${GRID}"/><text x="${L-6}" y="${yy+4}" text-anchor="end" class="ax">${kfmt(max*g/4)}</text>`; }
    shown.forEach((k, idx) => {
      const v = m.get(k) || { e:0, p:0 }, x0 = L + idx * slot + slot/2;
      [[v.e, C1, "emesso", -bw - 1], [v.p, C2, "pianificato", 1]].forEach(([val, col, lab, off]) => {
        if(!val) return; const h = Math.max(1, plotH * val / max);
        svg += `<rect x="${x0+off}" y="${T+plotH-h}" width="${bw}" height="${h}" rx="2" fill="${col}"><title>${MN[+k.slice(5)-1]} ${k.slice(0,4)} · ${lab}: ${fmtEur(val)}</title></rect>`;
      });
      if(shown.length <= 12 || idx % 2 === 0) svg += `<text x="${x0}" y="${H-10}" text-anchor="middle" class="ax">${MN[+k.slice(5)-1]}${k.slice(5)==="01"||idx===0 ? " "+k.slice(2,4) : ""}</text>`;
    });
    return legend([[C1,"Fatturato emesso"],[C2,"Fatture pianificate"]]) +
      `<svg viewBox="0 0 ${W} ${H}" class="chart" role="img" aria-label="Fatturato emesso e pianificato per mese">${svg}</svg>`;
  }

  // 2) Valore previsto e MOL per gruppo (barre orizzontali affiancate)
  function chartByGroup(){
    const dim = g1 !== "none" ? g1 : "status";
    const rows = groupBy(opps, dim).map(([k, list]) => { const t = sumOf(list); return { k, ve:t.ve, mol:t.mol }; }).filter(r => r.ve || r.mol);
    if(!rows.length) return `<p class="muted">Nessun valore da mostrare.</p>`;
    const W = 760, rowH = 34, L = 230, R = 90, H = rows.length * rowH + 8, plotW = W - L - R;
    const max = Math.max(...rows.map(r => Math.max(r.ve, r.mol, 0))) || 1;
    let svg = "";
    rows.forEach((r, i) => {
      const y = 4 + i * rowH;
      svg += `<text x="${L-8}" y="${y+18}" text-anchor="end" class="lb">${escT(r.k.length > 32 ? r.k.slice(0,31)+"…" : r.k)}</text>`;
      [[r.ve, C1, "valore previsto", 3], [r.mol, C2, "MOL", 16]].forEach(([v, col, lab, dy]) => {
        const w = Math.max(v > 0 ? 2 : 0, plotW * Math.max(v,0) / max);
        svg += `<rect x="${L}" y="${y+dy}" width="${w}" height="11" rx="2" fill="${col}"><title>${escT(r.k)} · ${lab}: ${fmtEur(v)}</title></rect>
                <text x="${L+w+5}" y="${y+dy+10}" class="vl">${fmtEur(v)}</text>`;
      });
    });
    return legend([[C1,"Valore previsto"],[C2,"MOL"]]) + `<div class="chart-sub">per ${escT(REPORT_GROUPS[dim].label.toLowerCase())}</div>` +
      `<svg viewBox="0 0 ${W} ${H}" class="chart" role="img" aria-label="Valore previsto e MOL per ${escT(REPORT_GROUPS[dim].label)}">${svg}</svg>`;
  }

  // 3) Percentuale di opportunità vinte per prodotto (vinte / (vinte + perse))
  function chartWinRate(){
    const rows = ENUM.productValues.map(p => {
      const list = opps.filter(o => o.product === p);
      const v = list.filter(o => o.status === "chiusa vinta").length;
      const l = list.filter(o => ["chiusa persa","abbandonata"].includes(o.status)).length;
      return { p, v, n: v + l };
    }).filter(r => r.n > 0);
    if(!rows.length) return `<p class="muted">Nessuna opportunità chiusa (vinta o persa) tra quelle del report.</p>`;
    const W = 760, rowH = 26, L = 230, R = 140, H = rows.length * rowH + 8, plotW = W - L - R;
    let svg = "";
    rows.forEach((r, i) => {
      const y = 4 + i * rowH, pctv = r.v / r.n * 100, w = Math.max(r.v ? 2 : 0, plotW * pctv / 100);
      svg += `<rect x="${L}" y="${y+5}" width="${plotW}" height="12" rx="2" fill="${GRID}"/>
              <rect x="${L}" y="${y+5}" width="${w}" height="12" rx="2" fill="${C1}"><title>${escT(r.p)}: ${r.v} vinte su ${r.n} chiuse</title></rect>
              <text x="${L-8}" y="${y+15}" text-anchor="end" class="lb">${escT(r.p)}</text>
              <text x="${L+plotW+6}" y="${y+15}" class="vl">${pct(pctv)} (${r.v} su ${r.n})</text>`;
    });
    return `<div class="chart-sub">vinte sul totale delle chiuse (vinte + perse + abbandonate)</div>` +
      `<svg viewBox="0 0 ${W} ${H}" class="chart" role="img" aria-label="Percentuale di opportunità vinte per prodotto">${svg}</svg>`;
  }

  const chartsHtml = opts.charts === false || opps.length === 0 ? "" : `
    <div class="section"><div class="section-title">Grafici</div>
      <div class="chart-box"><div class="chart-title">Fatturato emesso e pianificato per mese</div>${chartByMonth()}</div>
      <div class="chart-box"><div class="chart-title">Valore previsto e MOL</div>${chartByGroup()}</div>
      <div class="chart-box"><div class="chart-title">Percentuale di opportunità vinte per prodotto</div>${chartWinRate()}</div>
    </div>`;

  const mainHtml = `
    <h1>Report Commerciale</h1>
    <div class="subtitle">UP Formazione · Generato il ${fmtDate(todayStr())}</div>
    <div class="section"><div class="section-title">Selezioni che hanno generato il report</div>${selHtml}</div>
    <div class="section"><div class="section-title">Riepilogo</div>${kpiHtml}</div>
    ${chartsHtml}
    <div class="section"><div class="section-title">Opportunità${g1 !== "none" ? " suddivise per " + escapeHtml(REPORT_GROUPS[g1].label.toLowerCase()) + (g2 !== "none" ? " e " + escapeHtml(REPORT_GROUPS[g2].label.toLowerCase()) : "") : ""}</div>${listHtml}</div>`;

  return `<!doctype html><html lang="it"><head>
    <meta charset="utf-8"/>
    <title>Report UP Formazione – ${periodLabel()}</title>
    <style>${css}</style>
  </head><body>
    <div class="no-print" style="background:#1a2744;color:#fff;padding:10px 16px;margin:-28px -32px 24px;display:flex;justify-content:space-between;align-items:center;">
      <span style="font-size:13px;font-weight:600;">Report UP Formazione — ${escapeHtml(periodLabel())}</span>
      <button onclick="window.print()" style="background:#e8a020;color:#1a2744;border:none;border-radius:8px;padding:7px 16px;font-weight:700;cursor:pointer;font-size:13px;">🖨 Stampa</button>
    </div>
    ${mainHtml}

    ${opts.details ? `
    <div class="details-head">Dettagli aggiuntivi</div>
    <div class="section">
      <div class="section-title">Fatturato emesso nel periodo</div>
      ${fattHtml}
    </div>

    <div class="section">
      <div class="section-title">Fatture pianificate in arrivo</div>
      ${pianHtml}
    </div>

    <div class="section">
      <div class="section-title">Opportunità aperte / pipeline (${pipelineDetailOpps.length})</div>
      <div class="table-wrap">${oppTableHtmlWithPhase(pipelineDetailOpps, "aperta in pipeline")}</div>
    </div>

    <div class="section">
      <div class="section-title">Opportunità vinte nel periodo</div>
      <div class="table-wrap">${oppTableHtml(vinteOpps, "vinte")}</div>
    </div>

    <div class="section">
      <div class="section-title">Riconciliazione fatturato ↔ opportunità vinte</div>
      <div style="font-size:12.5px;margin-bottom:8px;">
        Totale fatturato <b class="mono">${fmtEur(fatturato)}</b> − totale vinte (valore previsto) <b class="mono">${fmtEur(valoreVinte)}</b>
        = differenza <b class="mono">${fmtEur(recDiff)}</b>.
        ${recRows.length === 0 ? "I due totali coincidono." : "Ecco da quali opportunità nasce:"}
      </div>
      ${recRows.length === 0 ? "" : `<div class="table-wrap"><table><thead><tr>
        <th>Opportunità</th><th>Cliente</th><th>Motivo</th><th class="right">Valore previsto</th><th class="right">Fatturato</th><th class="right">Effetto sulla differenza</th>
      </tr></thead><tbody>
        ${recRows.map(r => `<tr>
          <td><span class="badge blue mono">${escapeHtml(r.o.oppId)}</span>${escapeHtml(r.o.name)}</td>
          <td>${escapeHtml(r.o.lead)}</td>
          <td>${escapeHtml(r.tipo)}</td>
          <td class="right mono">${r.ve ? fmtEur(r.ve) : "—"}</td>
          <td class="right mono">${r.iss ? fmtEur(r.iss) : "—"}</td>
          <td class="right mono ${r.diff < 0 ? "warn" : ""}">${r.diff > 0 ? "+" : ""}${fmtEur(r.diff)}</td>
        </tr>`).join("")}
        <tr class="total-row"><td colspan="5">Totale differenza</td><td class="right mono">${fmtEur(recRows.reduce((s,r)=>s+r.diff,0))}</td></tr>
      </tbody></table></div>`}
    </div>

    <div class="section">
      <div class="section-title">Opportunità perse / abbandonate nel periodo</div>
      <div class="table-wrap">${oppTableHtml(perseOpps, "perse o abbandonate")}</div>
    </div>

    <div class="section">
      <div class="section-title">Azioni commerciali scadute</div>
      ${scaduteHtml}
    </div>

    <div class="section">
      <div class="section-title">Dettaglio per commerciale</div>
      <div class="table-wrap">${ownerHtml}</div>
    </div>
    ` : ""}
  </body></html>`;
}

function showReportModal() {
  ui.modalTitle.textContent = "📊 Genera report";
  const count = db.opportunities.map(normalizeOpp).filter(matchesFilters).length;
  const sel = reportSelections().filter(x => x.active);
  let saved = {};
  try { saved = JSON.parse(localStorage.getItem("sales_vault_report_opts") || "{}"); } catch {}
  const def = defaultReportGrouping();
  const opt = (v, cur) => `<option value="${v}" ${v === cur ? "selected" : ""}>${v === "none" ? "nessuna" : REPORT_GROUPS[v].label}</option>`;
  const dims = ["none", ...Object.keys(REPORT_GROUPS)];

  ui.modalBody.innerHTML = `
    <div style="font-size:13px;line-height:1.55;margin-bottom:10px;">
      Il report comprende le <b>${count} opportunità</b> visibili adesso, cioè quelle che rispettano queste selezioni:
    </div>
    <div style="background:#e8f0fe;border-radius:8px;padding:9px 12px;margin-bottom:14px;font-size:13px;color:#1a4a9a;">
      ${sel.length ? sel.map(x => `<div><b>${escapeHtml(x.label)}:</b> ${escapeHtml(x.value)}</div>`).join("") : "Nessun filtro attivo (tutte le opportunità attive)."}
      <div style="margin-top:4px;color:#555;font-size:11.5px;">Per cambiarle chiudi questa finestra e modifica i filtri.</div>
    </div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:12px;">
      <label style="font-size:12px;font-weight:600;color:#4a5570;">Suddividi le opportunità per
        <select id="repG1" style="margin-top:4px;">${dims.map(v => opt(v, def.g1)).join("")}</select></label>
      <label style="font-size:12px;font-weight:600;color:#4a5570;">e poi per
        <select id="repG2" style="margin-top:4px;">${dims.map(v => opt(v, def.g2)).join("")}</select></label>
    </div>
    <label style="display:flex;gap:8px;align-items:flex-start;font-size:12.5px;margin-bottom:16px;cursor:pointer;">
      <input type="checkbox" id="repDetails" ${saved.details ? "checked" : ""} style="width:16px;min-width:16px;max-width:16px;height:16px;margin-top:1px;flex:0 0 auto;"/>
      <span>Aggiungi in fondo le sezioni di dettaglio (fatture emesse e pianificate, vinte e perse, riconciliazione, dettaglio per commerciale)</span>
    </label>
    <label style="display:flex;gap:8px;align-items:flex-start;font-size:12.5px;margin:-8px 0 16px;cursor:pointer;">
      <input type="checkbox" id="repCharts" ${saved.charts === false ? "" : "checked"} style="width:16px;min-width:16px;max-width:16px;height:16px;margin-top:1px;flex:0 0 auto;"/>
      <span>Includi i grafici (fatturato per mese, valore e MOL, percentuale di vinte per prodotto)</span>
    </label>
    <div style="display:flex;gap:8px;">
      <button type="button" id="repGo" style="flex:1;padding:9px;background:#1a2744;color:#fff;border:none;border-radius:10px;font-size:14px;font-weight:700;cursor:pointer;">📄 Apri report</button>
      <button type="button" id="repXls" style="flex:1;padding:9px;background:#1a7a3a;color:#fff;border:none;border-radius:10px;font-size:14px;font-weight:700;cursor:pointer;">📊 Scarica Excel</button>
    </div>
    <div id="repMsg" style="font-size:12px;color:#7a85a0;margin-top:8px;"></div>`;
  ui.modal.classList.remove("hidden");
  document.getElementById("repGo").onclick = openReport;
  document.getElementById("repXls").onclick = downloadReportExcel;
}

function readReportOpts(){
  const opts = {
    g1: document.getElementById("repG1")?.value || "phase",
    g2: document.getElementById("repG2")?.value || "none",
    details: !!document.getElementById("repDetails")?.checked,
    charts: document.getElementById("repCharts") ? !!document.getElementById("repCharts").checked : true,
  };
  try { localStorage.setItem("sales_vault_report_opts", JSON.stringify({ details: opts.details, charts: opts.charts })); } catch {}
  return opts;
}

// Righe del report per l'Excel: stesse opportunità, stessa suddivisione e stessi calcoli della pagina.
function reportRows(opts){
  const g1 = REPORT_GROUPS[opts.g1] ? opts.g1 : "none";
  const g2 = (REPORT_GROUPS[opts.g2] && opts.g2 !== g1) ? opts.g2 : "none";
  const opps = db.opportunities.map(normalizeOpp).filter(matchesFilters);
  const order = (dim, k) => { if(dim === "none") return 0; const i = REPORT_GROUPS[dim].order().indexOf(k); return i === -1 ? 999 : i; };
  const rows = opps.map(o => {
    const base = molBaseFor(o).base, cost = toNum(o.serviceCost), mol = base - cost;
    return {
      gruppo: g1 === "none" ? "" : REPORT_GROUPS[g1].key(o), sottogruppo: g2 === "none" ? "" : REPORT_GROUPS[g2].key(o),
      oppId: o.oppId || "", nome: o.name, cliente: o.lead, commerciale: o.owner, stato: o.status, fase: o.phase, prodotto: o.product,
      competenza: fiscalYearOf(o), creata: o.createdAt, previsto: toNum(o.valueExpected), emesso: totalIssued(o), pianificato: totalPlanned(o),
      costo: cost, base, mol, molPct: base > 0 ? mol / base : 0, splittato: o.split ? "sì" : "no",
      prossimaAzione: o.nextAction || "", dataAzione: o.nextActionDate || "", ultimoContatto: lastContactDate(o) || "",
    };
  });
  rows.sort((x, y) => order(g1, x.gruppo) - order(g1, y.gruppo) || String(x.gruppo).localeCompare(String(y.gruppo), "it")
    || order(g2, x.sottogruppo) - order(g2, y.sottogruppo) || String(x.sottogruppo).localeCompare(String(y.sottogruppo), "it")
    || String(x.oppId).localeCompare(String(y.oppId)));
  return { rows, g1, g2 };
}

// Carica la libreria per i file Excel solo quando serve
function loadXlsxLib(){
  if(window.XLSX) return Promise.resolve(window.XLSX);
  return new Promise((resolve, reject) => {
    const s = document.createElement("script");
    s.src = "https://cdnjs.cloudflare.com/ajax/libs/xlsx/0.18.5/xlsx.full.min.js";
    s.onload = () => window.XLSX ? resolve(window.XLSX) : reject(new Error("libreria non disponibile"));
    s.onerror = () => reject(new Error("impossibile scaricare la libreria Excel (connessione?)"));
    document.head.appendChild(s);
  });
}

async function downloadReportExcel(){
  const opts = readReportOpts();
  const msg = document.getElementById("repMsg");
  if(msg) msg.textContent = "Preparazione del file Excel…";
  let XLSX;
  try { XLSX = await loadXlsxLib(); } catch(e){ if(msg) msg.textContent = "⚠️ " + e.message; return; }
  const { rows, g1, g2 } = reportRows(opts);
  const gl = d => d === "none" ? "" : REPORT_GROUPS[d].label;

  // Foglio 1: selezioni
  const sel = reportSelections();
  const s1 = [["Report Commerciale UP Formazione"], ["Generato il", fmtDateIt(todayStr())], [],
    ["Selezione", "Valore", "Attiva"], ...sel.map(x => [x.label, x.value, x.active ? "sì" : "no"]), [],
    ["Suddivisione", g1 === "none" ? "nessuna" : gl(g1) + (g2 !== "none" ? " → " + gl(g2) : "")], ["Opportunità", rows.length]];

  // Foglio 2: opportunità
  const head = [...(g1 !== "none" ? [gl(g1)] : []), ...(g2 !== "none" ? [gl(g2)] : []),
    "OppID","Opportunità","Cliente","Commerciale","Stato","Fase","Prodotto","Anno competenza","Data creazione",
    "Valore previsto","Fatturato emesso","Fatture pianificate","Costo erogazione","Base MOL","MOL","MOL %","Splittato",
    "Prossima azione","Data prossima azione","Ultimo contatto"];
  const body = rows.map(r => [...(g1 !== "none" ? [r.gruppo] : []), ...(g2 !== "none" ? [r.sottogruppo] : []),
    r.oppId, r.nome, r.cliente, r.commerciale, r.stato, r.fase, r.prodotto, r.competenza, r.creata,
    r.previsto, r.emesso, r.pianificato, r.costo, r.base, r.mol, r.molPct, r.splittato, r.prossimaAzione, r.dataAzione, r.ultimoContatto]);
  const tot = rows.reduce((t, r) => { ["previsto","emesso","pianificato","costo","base","mol"].forEach(k => t[k] += r[k]); return t; },
    { previsto:0, emesso:0, pianificato:0, costo:0, base:0, mol:0 });
  const pad = (g1 !== "none" ? 1 : 0) + (g2 !== "none" ? 1 : 0);
  body.push([...Array(pad).fill(""), "TOTALE", `${rows.length} opportunità`, "", "", "", "", "", "", "",
    tot.previsto, tot.emesso, tot.pianificato, tot.costo, tot.base, tot.mol, tot.base > 0 ? tot.mol / tot.base : 0, "", "", "", ""]);

  // Foglio 3: totali per gruppo
  const s3 = [[g1 === "none" ? "Stato" : gl(g1), "Opportunità", "Valore previsto", "Fatturato emesso", "Fatture pianificate", "Costo erogazione", "MOL", "MOL %"]];
  const dim = g1 === "none" ? "stato" : "gruppo";
  const gm = new Map();
  for(const r of rows){ const k = g1 === "none" ? r.stato : r.gruppo; if(!gm.has(k)) gm.set(k, { n:0, previsto:0, emesso:0, pianificato:0, costo:0, base:0, mol:0 });
    const t = gm.get(k); t.n++; ["previsto","emesso","pianificato","costo","base","mol"].forEach(x => t[x] += r[x]); }
  for(const [k, t] of gm) s3.push([k, t.n, t.previsto, t.emesso, t.pianificato, t.costo, t.mol, t.base > 0 ? t.mol / t.base : 0]);

  const wb = XLSX.utils.book_new();
  const ws1 = XLSX.utils.aoa_to_sheet(s1); ws1["!cols"] = [{ wch: 28 }, { wch: 60 }, { wch: 8 }];
  const ws2 = XLSX.utils.aoa_to_sheet([head, ...body]);
  const ws3 = XLSX.utils.aoa_to_sheet(s3);
  // formati: euro e percentuali
  const fmtCols = (ws, euroCols, pctCols, nRows) => {
    for(let r = 1; r < nRows; r++){
      euroCols.forEach(c => { const a = XLSX.utils.encode_cell({ r, c }); if(ws[a] && typeof ws[a].v === "number") ws[a].z = '#,##0.00 "€"'; });
      pctCols.forEach(c => { const a = XLSX.utils.encode_cell({ r, c }); if(ws[a] && typeof ws[a].v === "number") ws[a].z = '0.0%'; });
    }
  };
  fmtCols(ws2, [9,10,11,12,13,14].map(c => c + pad), [15 + pad], body.length + 1);
  fmtCols(ws3, [2,3,4,5,6], [7], s3.length);
  ws2["!cols"] = head.map(hh => ({ wch: Math.min(40, Math.max(10, String(hh).length + 2)) }));
  ws2["!autofilter"] = { ref: XLSX.utils.encode_range({ s:{ r:0, c:0 }, e:{ r:body.length - 1, c:head.length - 1 } }) };
  ws3["!cols"] = s3[0].map(() => ({ wch: 18 }));
  XLSX.utils.book_append_sheet(wb, ws1, "Selezioni");
  XLSX.utils.book_append_sheet(wb, ws2, "Opportunità");
  XLSX.utils.book_append_sheet(wb, ws3, "Totali per gruppo");
  XLSX.writeFile(wb, `Report UP ${todayStr()}.xlsx`);
  if(msg) msg.textContent = `✓ Excel scaricato (${rows.length} opportunità).`;
}

function openReport() {
  const opts = readReportOpts();
  const html = generateReport(opts);
  const win  = window.open("", "_blank");
  win.document.write(html);
  win.document.close();
  ui.modal.classList.add("hidden");
}

document.getElementById("reportBtn").addEventListener("click", showReportModal);
