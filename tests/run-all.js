// Esegue tutti i controlli automatici. Esce con errore se anche uno solo non passa,
// così GitHub segnala il problema (e manda una mail) a ogni modifica dei file.
const { summary } = require('./helpers');
(async () => {
  await require('./sales.test.js').run();
  await require('./meeting.test.js').run();
  const failed = summary();
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error('Errore durante i controlli:', e); process.exit(1); });
