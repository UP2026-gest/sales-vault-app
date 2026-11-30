# Controlli automatici

Questa cartella contiene i controlli automatici di **Sales Vault** e **Meeting Vault**.
Usano solo dati di prova inventati: nessun dato reale di clienti o riunioni.

**Quando partono:** da soli, a ogni modifica dei file del repository (scheda *Actions* su GitHub).
Si possono avviare anche a mano: *Actions → Collaudo Vault → Run workflow*.

**Come leggere il risultato:**
- ✓ verde accanto alla modifica: tutti i controlli superati.
- ✗ rossa: almeno un controllo non è passato. GitHub manda una mail; aprendo il dettaglio
  si legge in italiano quale controllo è fallito. In quel caso conviene tornare alla
  versione precedente dei file finché il problema non è risolto.

**Cosa controllano:** salvataggio automatico, sincronizzazione con GitHub (nessun dato perso
o resuscitato), MOL, filtri, report, Excel, pannello "Da sistemare", storico contatti,
accesso con PIN ricordato, note, ordine del giorno, duplicazione delle riunioni.
