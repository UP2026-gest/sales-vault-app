// Controlli automatici di Meeting Vault (solo dati di prova)
const { openPage, ok, suite, wait, b64, unb64 } = require('./helpers');

// testo con accenti rovinati come li producevano le vecchie versioni ("già" → "giÃÂ ")
const broken = s => unescape(encodeURIComponent(unescape(encodeURIComponent(s))));
function seed(){
  const m = (id, o) => Object.assign({ id, code: '26-0' + id, title: 'Riunione ' + id, date: '2026-10-0' + id, topics: ['commerciale'],
    participants: ['Silvia'], agenda: [], actions: [], notes: '', updatedAt: '2026-10-01T10:00:00.000Z' }, o);
  return { meetings: [
    m('1', { notes: broken('già confermato, novità più avanti') }),
    m('2', { agenda: [{ text: 'Primo', notes: 'nota uno' }, { text: 'Secondo', notes: 'nota due' }, { text: 'Terzo', notes: '' }] }),
    m('3'),
  ], deleted: [] };
}

async function run(){
  const remote = { data: seed(), puts: 0 };
  let confirmAnswer = true, confirms = 0;
  const w = openPage({
    file: 'meeting-vault.html', remote,
    storage: { mv_cfg_v1: { users: [{ name: 'Renato', pin: '1234' }], adminPin: '0000' }, mv_remember_v1: 'Renato',
               mv_gh_v1: { tok: 't', own: 'o', repo: 'r', dir: 'data' } },
    onConfirm: () => { confirms++; return confirmAnswer; },
  });
  const d = w.document, $ = id => d.getElementById(id);
  const db = () => JSON.parse(w.localStorage.getItem('mv_db_renato_v1'));
  const M = id => db().meetings.find(m => m.id === id);
  const RM = id => remote.data.meetings.find(m => m.id === id);
  for(let i = 0; i < 6; i++) await wait(60);

  suite('Meeting Vault — accesso e dati');
  ok($('lockScreen').classList.contains('h'), 'accesso ricordato: entra senza chiedere il PIN');
  ok(M('1').notes === 'già confermato, novità più avanti', 'accenti rovinati riparati in locale');
  ok(/già confermato/.test(JSON.stringify(remote.data)), 'testo riparato riscritto su GitHub');

  suite('Meeting Vault — ricerca');
  const found = q => { $('searchQ').value = q; $('searchQ').dispatchEvent(new w.Event('input')); return w.eval('[...document.querySelectorAll("#meetList [data-id], .meet-item")].length'); };
  const onlyFound = q => { found(q); return w.eval(`JSON.stringify(db.meetings.filter(m=>meetingText(m).includes(_search)).map(m=>m.id))`); };
  ok(onlyFound('nota due') === '["2"]', 'trova le parole scritte nelle note dei punti');
  w.eval(`db.meetings.find(m=>m.id==='3').actions=[{id:'x',text:'Richiamare Nexi per il preventivo',who:'Silvia',done:false}]`);
  ok(onlyFound('NEXI') === '["3"]', 'trova le parole nelle azioni, maiuscole o minuscole');
  ok(onlyFound('novita') === '["1"]', 'gli accenti non contano (novita trova novità)');
  found('');
  suite('Meeting Vault — finestre');
  ok(/repository: r/.test($('ghStatus').textContent), 'la riga di stato mostra su quale repository salva');
  $('ghStatus').click();
  ok(!$('mGh').classList.contains('h') && $('fGhRepo').value === 'r', 'cliccando la riga di stato si aprono le impostazioni di Sync');
  $('mGhClose').click();
  w.eval(`_selId='3'; renderDetail(); openMeetModal('3');`);
  $('fMTitle').value = 'Titolo cambiato';
  $('fMTitle').dispatchEvent(new w.MouseEvent('mousedown', { bubbles: true }));
  $('mMeet').dispatchEvent(new w.MouseEvent('click', { bubbles: true }));
  ok(!$('mMeet').classList.contains('h'), 'selezione trascinata oltre il riquadro: la finestra resta aperta');
  confirmAnswer = false; confirms = 0;
  $('mMeet').dispatchEvent(new w.MouseEvent('mousedown', { bubbles: true }));
  $('mMeet').dispatchEvent(new w.MouseEvent('click', { bubbles: true }));
  ok(confirms === 1 && !$('mMeet').classList.contains('h'), 'clic sullo sfondo con modifiche: chiede conferma');
  confirmAnswer = true; $('mMeetSave').click(); await wait(200);
  ok(M('3').title === 'Titolo cambiato', 'titolo salvato dalla finestra');

  suite('Meeting Vault — note e modifica diretta');
  w.eval(`_selId='3'; renderDetail();`);
  $('notesArea').value = 'appunto è salvato'; $('notesArea').dispatchEvent(new w.Event('input'));
  await wait(1800);
  ok(M('3').notes === 'appunto è salvato' && /appunto è salvato/.test(JSON.stringify(remote.data)), 'note salvate da sole e arrivate su GitHub');
  $('notesArea').value = 'scritto e cambio riunione'; $('notesArea').dispatchEvent(new w.Event('input'));
  [...d.querySelectorAll('.meet-card')].find(c => c.dataset.id === '1').click(); await wait(100);
  ok(M('3').notes === 'scritto e cambio riunione', 'cambiando riunione le note vengono salvate');
  w.eval(`_selId='3'; renderDetail();`);
  d.querySelector('.inline-edit[data-field="title"]').click();
  let inp = d.querySelector('.inline-input'); inp.value = 'Titolo al volo';
  inp.dispatchEvent(new w.KeyboardEvent('keydown', { key: 'Enter' }));
  ok(M('3').title === 'Titolo al volo', 'titolo modificato direttamente nel pannello');

  suite('Meeting Vault — ordine del giorno e duplica');
  w.eval(`_selId='2'; renderDetail();`);
  const order = () => M('2').agenda.map(a => a.text + '|' + a.notes).join(' / ');
  d.querySelector('.ag-up[data-ai="2"]').click(); await wait(50);
  ok(order() === 'Primo|nota uno / Terzo| / Secondo|nota due', 'riordino con le frecce, le note seguono il loro punto');
  $('agNewInp').value = 'Quarto'; $('agNewInp').dispatchEvent(new w.KeyboardEvent('keydown', { key: 'Enter' })); await wait(50);
  ok(order().endsWith('Quarto|'), 'nuovo punto aggiunto dal pannello');
  const n0 = db().meetings.length;
  $('btnDuplica').click(); await wait(50);
  ok(!$('mMeet').classList.contains('h') && db().meetings.length === n0, 'Duplica apre la finestra senza creare subito la copia');
  $('fMTitle').value = 'Copia di prova'; $('mMeetSave').click(); await wait(100);
  const copy = db().meetings.find(m => m.title === 'Copia di prova');
  ok(copy && copy.agenda.some(a => a.notes === 'nota uno'), 'la copia mantiene punti e note dei punti');

  suite('Meeting Vault — sincronizzazione');
  const oldRemote = JSON.parse(JSON.stringify(remote.data));
  w.eval(`openMeetModal('1'); $('mMeetDel').click();`); await wait(300);
  remote.data = oldRemote;   // un altro PC ha ancora la riunione
  await w.eval('ghPull()'); await wait(300);
  ok(!M('1'), 'una riunione eliminata non ricompare');
  remote.data.meetings.push({ id: 'altro', title: 'Dal portatile', date: '2026-10-20', actions: [], updatedAt: new Date().toISOString() });
  w.eval('_selId="2"; renderDetail();');
  $('qaActionTxt').value = 'azione'; w.eval('doQuickAction()'); await wait(600);
  ok(M('altro') && RM('altro'), 'riunioni create su un altro PC vengono unite, non sovrascritte');
}

module.exports = { run };
if(require.main === module) run().then(() => process.exit(require('./helpers').summary() ? 1 : 0));
