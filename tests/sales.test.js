// Controlli automatici di Sales Vault (solo dati di prova)
const { openPage, ok, suite, wait } = require('./helpers');
const path = require('path');

const Y = new Date().getFullYear();
const pad = n => String(n).padStart(2, '0');
const today = (() => { const d = new Date(); return `${d.getFullYear()}-${pad(d.getMonth()+1)}-${pad(d.getDate())}`; })();
const now = new Date().toISOString();
const opp = (id, seq, o) => Object.assign({ id, oppSeq: seq, oppId: `OPP-${String(Y).slice(2)}-${String(seq).padStart(3,'0')}`,
  lead: 'Cliente ' + id, createdAt: `${Y}-03-01`, owner: 'Renato', name: 'Opportunità ' + id, status: 'aperta',
  phase: 'contatto iniziale', product: 'docente online', valueExpected: 1000, probability: '50%', serviceCost: 400,
  nextAction: 'chiamare', nextActionDate: `${Y+1}-01-15`, invoices: [], fiscalYear: String(Y), createdAtTs: now,
  updatedAt: `${Y}-03-01T10:00:00.000Z` }, o);

function seedDb(){
  return {
    version: 99, leads: [], salespeople: ['Renato', 'Silvia'], nextOppSeqByYear: { [String(Y).slice(2)]: 10 },
    meta: { lastBackupExportedAt: '', fiscalYearMigrated2026: true, fiscalReminderLastShown: '2999-01', fiscalReminderIgnored: {} },
    opportunities: [
      opp('A', 1, { phase: 'conseguita - non fatturata', status: 'chiusa vinta', product: 'docente presenza', valueExpected: 2000, serviceCost: 800,
        nextAction: '', nextActionDate: '', invoices: [{ id: 'pA', status: 'pianificata', plannedDate: `${Y+1}-02-10`, plannedAmount: 2000 }] }),
      opp('B', 2, { phase: 'conseguita - non fatturata', status: 'chiusa vinta', product: 'docente online', valueExpected: 500, serviceCost: 0,
        split: true, nextAction: '', nextActionDate: '', invoices: [{ id: 'pB', status: 'pianificata', plannedDate: `${Y+1}-01-20`, plannedAmount: 500 }] }),
      opp('C', 3, { phase: 'proposta accettata - attesa CTR', product: 'docente online', valueExpected: 1500, serviceCost: 600 }),
      opp('D', 4, { phase: 'contatto iniziale', product: 'traduzione', valueExpected: 300, serviceCost: 100 }),
      opp('E', 5, { phase: 'conseguita - fatturata', status: 'chiusa vinta', product: 'docente online', valueExpected: 900, serviceCost: 300,
        nextAction: '', nextActionDate: '', invoices: [{ id: 'i1', status: 'emessa', number: '12', date: `${Y}-04-01`, amount: 900 }] }),
      opp('F', 6, { archived: true, name: 'Archiviata F' }),
      // dati volutamente "da sistemare"
      opp('G', 7, { name: 'Vinta senza fatture', phase: 'conseguita - non fatturata', status: 'chiusa vinta', serviceCost: 0,
        nextAction: '', nextActionDate: '' }),
      opp('H', 8, { name: 'Aperta senza azione', nextAction: '', nextActionDate: '' }),
      opp('I', 9, { name: 'Pianificata scaduta', phase: 'conseguita - non fatturata', status: 'chiusa vinta', valueExpected: 700,
        nextAction: '', nextActionDate: '', invoices: [{ id: 'pI', status: 'pianificata', plannedDate: `${Y-1}-12-01`, plannedAmount: 650 }] }),
      opp('J', 10, { name: 'Persa', phase: 'persa', status: 'chiusa persa', product: 'traduzione', nextAction: '', nextActionDate: '' }),
    ],
  };
}

async function run(){
  const remote = { data: seedDb(), puts: 0 };
  let confirmAnswer = true;
  const hooks = {};
  const w = openPage({
    file: 'index.html', inlineScripts: ['app.js'], remote, hooks,
    storage: { sales_vault_v1: seedDb(), sales_vault_gh_config: { token: 't', owner: 'o', repo: 'r', path: 'data/s.json' } },
    onConfirm: () => confirmAnswer,
  });
  const d = w.document, $ = id => d.getElementById(id);
  const local = () => JSON.parse(w.localStorage.getItem('sales_vault_v1'));
  const L = id => local().opportunities.find(o => o.id === id);
  const R = id => remote.data.opportunities.find(o => o.id === id);
  const type = (el, v) => { el.focus(); el.value = v; el.dispatchEvent(new w.Event('input', { bubbles: true })); };
  const openOpp = id => w.eval(`oppToForm(normalizeOpp(db.opportunities.find(x=>x.id==='${id}')))`);
  await wait(400);

  suite('Sales Vault — avvio e filtri');
  ok($('fiscalYearFilter').value === 'all', 'all\'avvio il filtro Anno competenza è su "tutti gli anni"');
  ok([...$('fiscalYearFilter').options].some(o => o.value === String(Y + 5)), `anni disponibili fino al ${Y + 5}`);
  ok(d.querySelectorAll('#oppList .item').length === 9, 'elenco: tutte le opportunità attive (archiviata esclusa)');
  ok(d.querySelector('#oppList .item').dataset.status !== undefined, 'ogni riga dell\'elenco ha il colore per stato');
  $('fiscalYearFilter').value = String(Y); w.eval('renderAll()'); $('clearFiltersBtn').click();
  ok($('fiscalYearFilter').value === 'all', '"Pulisci filtri" riporta tutto ai valori iniziali');

  suite('Sales Vault — salvataggio automatico');
  openOpp('C');
  ok(/si salvano automaticamente/.test($('dirtyHint').textContent), 'aprendo un\'opportunità: indicatore di salvataggio automatico');
  type($('oppName'), 'Opportunità C rinominata');
  ok(/Modifiche in corso/.test($('dirtyHint').textContent), 'mentre scrivi: "Modifiche in corso…"');
  await wait(1900);
  ok(L('C').name === 'Opportunità C rinominata', 'salvata da sola dopo 1,5 secondi');
  ok(R('C').name === 'Opportunità C rinominata', 'arrivata su GitHub');
  d.querySelector('#ownerRadioGroup input[value="Silvia"]').click();
  d.querySelector('#ownerRadioGroup input[value="Silvia"]').dispatchEvent(new w.Event('change', { bubbles: true }));
  await wait(1900);
  ok(L('C').owner === 'Silvia', 'cambio di commerciale salvato in automatico');
  w.eval(`db.opportunities.find(x=>x.id==='D').contractNumber='${String(Y).slice(2)}005'; saveDbLocal();`);
  const before = L('D').updatedAt; openOpp('D'); await wait(1800);
  ok(L('D').updatedAt === before, 'aprire senza modificare non salva nulla (n° contratto compreso)');
  ok($('contractNumber').value === `${String(Y).slice(2)}005`, 'il n° contratto viene mostrato nella scheda');
  $('assignContractBtn').click();
  ok($('contractNumber').value === `${String(Y).slice(2)}006`, '"+ Assegna" propone il numero contratto successivo');
  await wait(1900);
  ok(L('D').contractNumber === `${String(Y).slice(2)}006`, 'il nuovo n° contratto si salva da solo');

  suite('Sales Vault — nuova opportunità');
  w.eval('newOpp()');
  type($('lead'), 'Conf'); await wait(1800);
  ok(!local().leads.some(l => l.name === 'Conf'), 'nome cliente a metà non finisce in rubrica');
  type($('lead'), 'Azienda Prova Srl'); $('lead').blur(); $('lead').dispatchEvent(new w.FocusEvent('focusout', { bubbles: true }));
  await wait(100);
  ok(/Nome/.test($('dirtyHint').textContent) && local().opportunities.length === 10, 'senza Nome non viene creata (e lo segnala)');
  type($('oppName'), 'Corso nuovo'); await wait(1900);
  const nuova = local().opportunities.find(o => o.name === 'Corso nuovo');
  ok(nuova && nuova.oppId === `OPP-${String(Y).slice(2)}-011` && local().leads.some(l => l.name === 'Azienda Prova Srl'), 'creata da sola con il numero progressivo successivo');
  type($('oppName'), 'Corso nuovo — 20 ore'); await wait(1900);
  ok(local().opportunities.filter(o => o.lead === 'Azienda Prova Srl').length === 1, 'i salvataggi successivi aggiornano la stessa opportunità');

  suite('Sales Vault — stato, fase, archivio, eliminazione, sincronizzazione');
  openOpp('D'); $('oppStatus').value = 'chiusa persa'; $('oppStatus').dispatchEvent(new w.Event('change', { bubbles: true }));
  ok($('oppPhase').value === 'persa', 'stato "chiusa persa" → fase "persa"');
  await wait(1900);
  ok(L('D').nextAction === '' && L('D').nextActionDate === '', 'opportunità persa: prossima azione svuotata');
  openOpp('F'); type($('notes'), 'nota su archiviata'); await wait(1900);
  ok(L('F').notes === 'nota su archiviata' && L('F').archived === true, 'modificando un\'archiviata resta archiviata');
  openOpp('F'); confirmAnswer = true; $('deleteBtn').click(); await wait(500);
  ok(!L('F') && !R('F'), 'eliminata in locale e su GitHub');
  remote.data.opportunities.push(seedDb().opportunities.find(o => o.id === 'F'));
  await w.eval('syncPull(true)'); await wait(200);
  ok(!L('F'), 'un\'opportunità eliminata non ricompare dalla sincronizzazione');
  w.eval(`db.opportunities.find(x=>x.id==='A').notes='uno'; saveDb(); db.opportunities.find(x=>x.id==='B').notes='due'; saveDb();`);
  await wait(900);
  ok(R('A').notes === 'uno' && R('B').notes === 'due', 'salvataggi ravvicinati arrivano entrambi su GitHub');
  const remoteOnly = Object.assign(seedDb().opportunities[3], { id: 'Z', oppId: 'OPP-99-999', name: 'Creata da Silvia', updatedAt: new Date().toISOString() });
  remote.data.opportunities.push(remoteOnly);
  w.eval(`db.opportunities.find(x=>x.id==='A').notes='tre'; saveDb();`); await wait(600);
  ok(L('Z') && R('Z') && R('A').notes === 'tre', 'le opportunità create da un altro utente vengono unite, non cancellate');

  suite('Sales Vault — MOL');
  const cascade = w.eval(`JSON.stringify(['A','E','C'].map(id=>molBaseFor(normalizeOpp(db.opportunities.find(x=>x.id===id)))))`);
  const [mA, mE, mC] = JSON.parse(cascade);
  ok(mA.label === 'pianificato' && mE.label === 'emesso' && mC.label === 'valore previsto', 'base MOL a cascata: emesso → pianificato → valore previsto');
  ok(w.eval('eur(9375)') === '9.375,00' && w.eval('eur(1234567.5)') === '1.234.567,50', 'importi con separatore delle migliaia');

  suite('Sales Vault — storico contatti');
  openOpp('C');
  $('logType').value = 'Telefonata'; $('logText').value = 'Sentito il referente: interessati';
  $('logText').dispatchEvent(new w.KeyboardEvent('keydown', { key: 'Enter', bubbles: true }));
  await wait(400);
  ok(L('C').contactLog?.length === 1 && L('C').contactLog[0].type === 'Telefonata', 'contatto registrato con Invio');
  ok(/Sentito il referente/.test($('logList').textContent), 'il contatto compare nello storico della scheda');
  ok(R('C').contactLog?.length === 1, 'lo storico arriva su GitHub');
  type($('notes'), 'altre note'); await wait(1900);
  ok(L('C').contactLog?.length === 1, 'il salvataggio automatico del form non cancella lo storico');
  $('q').value = 'referente'; $('q').dispatchEvent(new w.Event('input'));
  ok(d.querySelectorAll('#oppList .item').length === 1, 'la ricerca trova anche il testo dello storico');
  $('q').value = ''; $('q').dispatchEvent(new w.Event('input'));
  confirmAnswer = true; $('logList').querySelector('.log-del').click(); await wait(300);
  ok(L('C').contactLog.length === 0, 'una voce dello storico si può eliminare');

  suite('Sales Vault — Da sistemare');
  const issues = JSON.parse(w.eval(`JSON.stringify(dataIssues().map(x=>x.opp.id+':'+x.check.id))`));
  ok(issues.includes('G:wonNoInvoice'), 'segnala la vinta senza fatture');
  ok(issues.includes('G:noCost') && !issues.some(x => x.startsWith('B:noCost')), 'costo mancante segnalato, ma non sull\'incarico splittato');
  ok(issues.includes('H:noNextAction'), 'segnala l\'aperta senza prossima azione');
  ok(issues.includes('I:plannedPast') && issues.includes('I:invoiceDiff'), 'segnala fattura pianificata scaduta e importo diverso dal previsto');
  ok(!issues.some(x => x.startsWith('A:') || x.startsWith('E:')), 'nessuna segnalazione sulle opportunità in ordine');
  ok($('fixBadge').textContent !== '0' && $('fixBadge').style.display !== 'none', 'il numero da sistemare compare sul pulsante');
  $('fixBtn').click();
  ok(!$('modal').classList.contains('hidden') && /Vinta senza fatture/.test($('modalBody').textContent), 'la finestra elenca i problemi per tipo');
  $('modalBody').querySelector('.fix-ignore[data-id="H"][data-check="noNextAction"]').click(); await wait(300);
  ok(!JSON.parse(w.eval(`JSON.stringify(dataIssues().map(x=>x.opp.id+':'+x.check.id))`)).includes('H:noNextAction') && L('H').ignoredChecks.includes('noNextAction'),
    '"Ignora" toglie la segnalazione e lo ricorda nell\'opportunità');
  $('modalBody').querySelector('.fix-open[data-id="G"]').click(); await wait(200);
  ok($('modal').classList.contains('hidden') && $('oppName').value === 'Vinta senza fatture', '"Apri" porta direttamente alla scheda');

  suite('Sales Vault — finestre');
  w.eval('showReportModal()');
  $('repG1').dispatchEvent(new w.MouseEvent('mousedown', { bubbles: true }));
  $('modal').dispatchEvent(new w.MouseEvent('click', { bubbles: true }));
  ok(!$('modal').classList.contains('hidden'), 'selezionare trascinando oltre il riquadro non chiude la finestra');
  d.dispatchEvent(new w.KeyboardEvent('keydown', { key: 'Escape' }));
  ok($('modal').classList.contains('hidden'), 'Esc chiude la finestra');

  suite('Sales Vault — scheda compatta e intestazione');
  ok(!$('leadContactName') && !$('leadPhone') && !$('leadEmail') && !!$('lead'), 'nella scheda resta solo il Cliente (via referente, telefono, email)');
  openOpp('C');
  ok(/OPP-\d\d-003/.test($('oppHeading').textContent) && /Opportunità C rinominata/.test($('oppHeading').textContent), 'intestazione: numero e nome dell\'opportunità aperta');
  type($('oppName'), 'Nome cambiato al volo');
  ok(/Nome cambiato al volo/.test($('oppHeading').textContent), 'l\'intestazione segue il nome mentre lo scrivi');
  await wait(1900);
  w.eval('newOpp()');
  ok($('oppHeading').textContent.trim() === 'Nuova opportunità', 'senza opportunità selezionata: "Nuova opportunità"');
  w.eval(`db.leads.push({name:'Cliente Recapiti',contactName:'Mario Prova',phone:'030 000000',email:'prova@esempio.it',createdAt:'${now}',updatedAt:'${now}'}); saveDbLocal();`);
  openOpp('D'); type($('lead'), 'Cliente Recapiti'); $('lead').blur(); $('lead').dispatchEvent(new w.FocusEvent('focusout', { bubbles: true }));
  await wait(1900);
  const lr = local().leads.find(l => l.name === 'Cliente Recapiti');
  ok(L('D').lead === 'Cliente Recapiti' && lr.phone === '030 000000' && lr.email === 'prova@esempio.it' && lr.contactName === 'Mario Prova',
    'i recapiti già salvati in rubrica non vengono cancellati');

  suite('Sales Vault — fattura diversa dal valore previsto');
  const setInv = (kind, amt) => { $('invStatus').value = kind; $('invStatus').dispatchEvent(new w.Event('change', { bubbles: true }));
    if(kind === 'pianificata'){ $('invPlannedDate').value = `${Y+1}-03-01`; $('invPlannedAmount').value = amt; }
    else { $('invNumber').value = '99'; $('invDate').value = today; $('invAmount').value = amt; } };
  openOpp('C'); setInv('pianificata', '1400'); $('addInvBtn').click(); await wait(50);
  ok(!$('modal').classList.contains('hidden') && /1\.400,00/.test($('modalBody').textContent) && /1\.500,00/.test($('modalBody').textContent),
    'importo diverso: la finestra mostra importo inserito e valore previsto');
  $('_amtFill').click(); await wait(50);
  ok(L('C').invoices.length === 1 && L('C').invoices[0].plannedAmount === 1500, '"Uso il valore previsto" registra € 1.500');
  setInv('emessa', '200'); $('addInvBtn').click(); await wait(50);
  ok(!$('_amtFill'), 'se le altre fatture coprono già il previsto, resta solo "Confermo"');
  $('_amtKeep').click(); await wait(50);
  ok(L('C').invoices.length === 2 && L('C').invoices.some(i => i.amount === 200), '"Confermo" registra l\'importo inserito');
  openOpp('E'); w.eval(`db.opportunities.find(x=>x.id==='E').valueExpected=1500; saveDbLocal();`); openOpp('E');
  setInv('emessa', '100'); $('addInvBtn').click(); await wait(50);
  ok(/completa il previsto/.test($('modalBody').textContent) && /600,00/.test($('_amtFill').textContent), 'con altre fatture propone l\'importo che completa il previsto (€ 600)');
  $('_amtCancel').click(); await wait(50);
  ok(L('E').invoices.length === 1 && $('invAmount').value === '100', '"Annulla" non registra nulla e lascia i campi compilati');
  $('invAmount').value = '600'; $('addInvBtn').click(); await wait(50);
  ok($('modal').classList.contains('hidden') && L('E').invoices.length === 2, 'importo che torna con il previsto: nessuna domanda');

  suite('Sales Vault — report');
  w.eval(`clearAllFilters(false);`);
  for(const v of ['conseguita - non fatturata', 'proposta accettata - attesa CTR']) d.querySelector(`#phaseFilterBox input[value="${v}"]`).checked = true;
  for(const v of ['docente presenza', 'docente online']) d.querySelector(`#productFilterBox input[value="${v}"]`).checked = true;
  w.eval('renderAll()');
  w.eval('showReportModal()');
  ok($('repG1').value === 'phase' && $('repG2').value === 'product', 'suddivisione proposta in base ai filtri: Fase → Prodotto');
  $('repGo').click();
  const { JSDOM } = require('jsdom');
  const rep = hooks.lastWindow.html, rd = new JSDOM(rep).window.document;
  if(process.env.SAVE_REPORT) require('fs').writeFileSync(process.env.SAVE_REPORT, rep);
  const selTxt = rd.querySelector('.sel-table').textContent;
  ok(/Fase/.test(selTxt) && /conseguita - non fatturata/.test(selTxt) && /docente presenza/.test(selTxt), 'in alto le selezioni che hanno generato il report');
  ok([...rd.querySelectorAll('.group-v')].map(x => x.textContent).join('|') === 'proposta accettata - attesa CTR|conseguita - non fatturata', 'gruppi nell\'ordine delle fasi');
  const opps = JSON.parse(w.eval(`JSON.stringify(db.opportunities.map(normalizeOpp).filter(matchesFilters).map(o=>o.valueExpected))`));
  const expTot = opps.reduce((a, b) => a + b, 0);
  const grand = rd.querySelector('.grand-bar').textContent.replace(/\s+/g, ' ');
  ok(grand.includes(`${opps.length} opp.`) && grand.includes(w.eval(`eur(${expTot})`)), `totale generale coerente con le opportunità filtrate (${opps.length} opp.)`);
  ok(rd.querySelectorAll('.chart').length === 3, 'tre grafici nel report');
  ok(!/Dettagli aggiuntivi/.test(rep), 'senza la spunta niente sezioni di dettaglio');
  w.eval('showReportModal()'); $('repDetails').checked = true; $('repCharts').checked = false; $('repG1').value = 'none'; $('repGo').click();
  const rep2 = hooks.lastWindow.html;
  ok(/Dettagli aggiuntivi/.test(rep2) && /Riconciliazione/.test(rep2) && !/class="chart"/.test(rep2), 'con le spunte: dettagli sì, grafici no');

  suite('Sales Vault — Excel');
  w.XLSX = require('xlsx');
  let wbOut = null; const realWrite = w.XLSX.writeFile; w.XLSX.writeFile = (wb, name) => { wbOut = { wb, name }; };
  w.eval('showReportModal()'); $('repG1').value = 'phase'; $('repG2').value = 'none';
  await w.eval('downloadReportExcel()');
  w.XLSX.writeFile = realWrite;
  ok(wbOut && /^Report UP .*\.xlsx$/.test(wbOut.name), 'file Excel generato');
  ok(wbOut && wbOut.wb.SheetNames.join('|') === 'Selezioni|Opportunità|Totali per gruppo', 'tre fogli: Selezioni, Opportunità, Totali per gruppo');
  if(wbOut){
    const rows = w.XLSX.utils.sheet_to_json(wbOut.wb.Sheets['Opportunità'], { header: 1 });
    const last = rows[rows.length - 1];
    ok(rows.length - 2 === opps.length && last.includes(expTot), 'foglio Opportunità: una riga per opportunità e totale corretto');
  }
}

async function runSecondPc(){
  // Un PC che ha opportunità solo in locale (es. Silvia) si collega: devono arrivare su GitHub subito
  const remote = { data: seedDb(), puts: 0 };
  const loc = seedDb();
  loc.opportunities.push(opp('S1', 11, { owner: 'Silvia', name: 'Solo sul PC di Silvia', updatedAt: now }));
  loc.leads.push({ name: 'Cliente di Silvia', updatedAt: now, createdAt: now });
  const w = openPage({ file: 'index.html', inlineScripts: ['app.js'], remote,
    storage: { sales_vault_v1: loc, sales_vault_gh_config: { token: 't', owner: 'o', repo: 'r', path: 'data/s.json' } } });
  await wait(600);
  suite('Sales Vault — collegamento di un secondo PC');
  ok(remote.data.opportunities.some(o => o.id === 'S1') && remote.data.leads.some(l => l.name === 'Cliente di Silvia'),
    'le opportunità presenti solo su quel PC arrivano su GitHub appena si collega');
  const puts = remote.puts;
  w.eval('syncPull(true)'); await wait(400);
  ok(remote.puts === puts, 'se non c\'è niente di nuovo non ricarica nulla');
  w.close();
}

module.exports = { run: async () => { await run(); await runSecondPc(); }, seedDb };
if(require.main === module) module.exports.run().then(() => process.exit(require('./helpers').summary() ? 1 : 0));
