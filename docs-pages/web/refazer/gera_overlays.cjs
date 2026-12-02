// Gera, para cada documento oficial, um PDF de sobreposição com a capa Lab Livre
// e o rodapé Lab Livre de cada página. Não toca no conteúdo: refaz_pdfs.py junta.
const { chromium } = require('playwright');
const fs = require('node:fs');
const lista = JSON.parse(fs.readFileSync('lista.json', 'utf8')).filter(d => d.pdf);
const css = fs.readFileSync('../tokens.css', 'utf8');
const esc = s => s.replace(/&/g, '&amp;').replace(/</g, '&lt;');
const capa = d => `
<div class="pg capa">
 <svg class="sh" viewBox="0 0 100 100" style="right:-1px;bottom:-1px;width:104mm;height:104mm;color:var(--primary-purple);transform:rotate(180deg)"><path fill="currentColor" d="M0 0h100a100 100 0 0 1-100 100z"/></svg>
 <svg class="sh" viewBox="0 0 266 100" style="left:-26mm;top:64mm;width:74mm;height:27.8mm;color:var(--bg-peach)"><rect width="266" height="100" rx="50" fill="currentColor"/></svg>
 <svg class="sh" viewBox="0 0 100 100" style="right:-12mm;top:22mm;width:40mm;height:40mm;color:var(--dark-navy)"><path fill="currentColor" fill-rule="evenodd" d="M50 0a50 50 0 1 0 0 100a50 50 0 1 0 0-100zM50 25.6a24.4 24.4 0 1 1 0 48.8a24.4 24.4 0 1 1 0-48.8z"/></svg>
 <img class="logo" src="logo/lab-livre-blue.svg">
 <div class="conteudo"><h1>${esc(d.titulo)}</h1>
 <p>Anexo ${d.anexo} do ${esc(d.relatorio.replace(' (', ', entregue em ').replace(')', ''))}. ${esc(d.meta_produto)}. TED nº 01/2026/SGE/SE/MINC.</p></div>
 <div class="parceiros"><img src="logo/unb-dark-outlined.svg"><img src="logo/govhub-black.svg"><img src="logo/cultura_positivo-defeso.svg"></div>
</div>`;
const rodape = (d, n) => `
<div class="pg rod"><div class="tampa"></div><div class="barra"></div>
 <div class="rodape"><span class="txt"><b>${n}</b>${esc(d.titulo)} · MinC · Lab Livre · UnB</span><img src="logo/borboleta-blue.svg"></div></div>`;
const base = `<style>${css}
@page{size:A4;margin:0} html,body{margin:0;background:transparent}
.pg{position:relative;width:210mm;height:297mm;overflow:hidden;page-break-after:always;font-family:var(--font-family-base)}
.capa{background:#fff;color:var(--dark-navy)} .sh{position:absolute;display:block}
.logo{position:absolute;left:20mm;top:20mm;height:12mm}
.conteudo{position:absolute;left:20mm;right:20mm;top:46%;transform:translateY(-30%)}
.conteudo h1{font-family:var(--font-family-heading);font-weight:700;text-transform:uppercase;font-size:46px;line-height:1.04;color:var(--dark-navy);margin:0 0 18px;max-width:14ch}
.conteudo p{font-size:14px;line-height:1.55;max-width:46ch;color:var(--text-body);margin:0}
.parceiros{position:absolute;left:20mm;bottom:16mm;display:flex;align-items:center;gap:24px}
.parceiros img{height:26px}
.tampa{position:absolute;left:0;right:0;bottom:0;height:27mm;background:#fff}
.barra{position:absolute;left:20mm;right:20mm;bottom:23mm;height:2px;background:var(--border-soft)}
.rodape{position:absolute;left:20mm;right:20mm;bottom:12mm;display:flex;align-items:center;justify-content:space-between}
.txt{font-size:9pt;color:var(--text-muted);display:flex;gap:10px;align-items:baseline}
.txt b{color:var(--dark-navy);font-weight:800;min-width:14px}
.rodape img{height:9.5mm}
</style>`;
(async () => {
const b = await chromium.launch(); const p = await b.newPage();
fs.mkdirSync('overlays', { recursive: true });
for (const d of lista) {
  // 3º relatório: o anexo começa pela capa Gov Hub, que é trocada (páginas 2..n ganham rodapé).
  // 2º relatório: o anexo começa em página de conteúdo; a capa é acrescentada (páginas 1..n ganham rodapé).
  const troca = d.relatorio.startsWith('3º');
  const nRod = troca ? d.paginas - 1 : d.paginas;
  let html = base + capa(d);
  for (let i = 0; i < nRod; i++) html += rodape(d, i + 2);
  fs.writeFileSync('_tmp.html', html);
  await p.goto('file://' + process.cwd() + '/_tmp.html', { waitUntil: 'networkidle' });
  await p.pdf({ path: `overlays/${d.slug}.pdf`, preferCSSPageSize: true, printBackground: true, omitBackground: true });
  console.log(d.slug, troca ? 'troca capa' : 'acrescenta capa', nRod + 1, 'páginas');
}
fs.unlinkSync("_tmp.html"); await b.close();
})();
