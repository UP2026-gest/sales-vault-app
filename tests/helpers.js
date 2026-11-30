// Strumenti comuni ai controlli: apre una pagina in un browser simulato (jsdom)
// con un GitHub finto in memoria. Nessun dato reale, nessuna connessione esterna.
const { JSDOM } = require('jsdom');
const fs = require('fs');
const path = require('path');
const util = require('util');

const ROOT = path.resolve(__dirname, '..');
const results = [];
let currentSuite = '';
function suite(name){ currentSuite = name; console.log(`\n── ${name} ──`); }
function ok(cond, msg){ results.push({ suite: currentSuite, ok: !!cond, msg }); console.log((cond ? '  ✓ ' : '  ✗ ') + msg); }
const wait = ms => new Promise(r => setTimeout(r, ms));
const b64 = o => Buffer.from(JSON.stringify(o), 'utf8').toString('base64');
const unb64 = s => JSON.parse(Buffer.from(s, 'base64').toString('utf8'));

// remote = { data, puts } ; latency simula una rete lenta (salvataggi sovrapposti)
function openPage({ file, inlineScripts = [], storage = {}, remote, latency = 25, onConfirm, hooks = {} }){
  let html = fs.readFileSync(path.join(ROOT, file), 'utf8');
  for(const src of inlineScripts){
    html = html.replace(`<script src="${src}"></script>`, () => '<script>' + fs.readFileSync(path.join(ROOT, src), 'utf8') + '</script>');
  }
  const dom = new JSDOM(html, {
    runScripts: 'dangerously', url: 'https://example.github.io/vault/', pretendToBeVisual: true,
    beforeParse(w){
      w.TextDecoder = util.TextDecoder; w.TextEncoder = util.TextEncoder;
      for(const [k, v] of Object.entries(storage)) w.localStorage.setItem(k, typeof v === 'string' ? v : JSON.stringify(v));
      w.alert = () => {};
      w.confirm = (m) => onConfirm ? onConfirm(m) : true;
      w.open = () => { const win = { html: '', document: { write(h){ win.html += h; }, close(){} } }; hooks.lastWindow = win; return win; };
      w.fetch = async (url, opt = {}) => {
        await wait(latency);
        if(!remote) return { ok: false, status: 500, json: async () => ({}) };
        if((opt.method || 'GET') === 'GET'){
          if(remote.data === null) return { ok: false, status: 404, json: async () => ({ message: 'Not Found' }) };
          return { ok: true, status: 200, json: async () => ({ content: b64(remote.data), sha: 'sha' + remote.puts }) };
        }
        remote.puts++; remote.data = unb64(JSON.parse(opt.body).content);
        return { ok: true, status: 200, json: async () => ({ content: { sha: 'sha' + remote.puts } }) };
      };
      if(hooks.beforeParse) hooks.beforeParse(w);
    }
  });
  return dom.window;
}

function summary(){
  const failed = results.filter(r => !r.ok);
  console.log(`\n${results.length - failed.length} controlli superati su ${results.length}.`);
  if(failed.length){
    console.log('\nNON SUPERATI:'); failed.forEach(f => console.log(`  ✗ [${f.suite}] ${f.msg}`));
  }
  return failed.length;
}

module.exports = { openPage, ok, suite, wait, b64, unb64, summary, ROOT };
