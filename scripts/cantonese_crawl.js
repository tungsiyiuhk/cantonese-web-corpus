#!/usr/bin/env node
'use strict';
/*
 * 網海拾粵 — 串流掃描 Common Crawl WET 語料
 * 用法：
 *   node cantonese_crawl.js --budget-mb=200 --concurrency=2   # 下載並分析
 *   node cantonese_crawl.js --report                          # 只重新產生報告
 * 特點：完全不儲存原始 WET 檔（邊下載邊解壓邊統計，記憶體同硬碟都用得好少）。
 */
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { Readable, Writable, Transform, pipeline } = require('stream');
const { promisify } = require('util');
const pipe = promisify(pipeline);

const OUT = process.env.OUT_DIR || path.join(__dirname, '..', 'data');
const STATE_F   = path.join(OUT, 'state.json');
const GRAMS_F   = path.join(OUT, 'grams.json');
const SAMPLES_F = path.join(OUT, 'samples.json');
const DOMAINS_F = path.join(OUT, 'domains.json');
const MARKERS_F = path.join(OUT, 'markers.json');
const REPORT_F  = path.join(OUT, 'report.html');
const CRAWL = 'CC-MAIN-2025-38';
const BASE = 'https://data.commoncrawl.org/';
const MAX_GRAM_KEYS = 120000;
const MAX_BODY = 2 * 1024 * 1024;
const TEXT_CAP = 60000;
const SAMPLE_CAP = 800;
const DOMAIN_CAP = 30000;

const args = {};
for (const a of process.argv.slice(2)) {
  const m = /^--([^=]+)=(.*)$/.exec(a);
  if (m) args[m[1]] = m[2]; else args[a.replace(/^--/, '')] = true;
}
const REPORT_ONLY = !!args.report;
const SAVE_RAW = !!args['save-raw'];
const RAW_F = path.join(OUT, 'raw_cantonese.jsonl');
const BUDGET = Number(args['budget-mb'] || 200) * 1024 * 1024;
const CONC = Math.max(1, Number(args['concurrency'] || 2));

fs.mkdirSync(OUT, { recursive: true });
const loadJson = (f, def) => { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch (e) { return def; } };
const saveJson = (f, o) => { fs.writeFileSync(f + '.tmp', JSON.stringify(o)); fs.renameSync(f + '.tmp', f); };

/* ---------------- 字元表 ---------------- */
const CANT = '嘅咗啲咁唔喺佢哋冇嗰噉乜嘢嚟睇畀攞啱嗌嘥攰瞓靚慳呃咩㗎喇喎噃啩啫吖嚿嗱揸㩒撳';
const SIMP = '这们吗么说时会来对开关车过还进让话题见观现点业动经产员将军农图实学电话语问间发从与种样为无东乐书买卖长门题风飞龙见贝页齐爱听写读认识处场边远达运选连钟铁银钱错镜闲闻阳阴队际陆险随难雾静顺须项顾预领频颜类显饭馆厅厂广应该请谢谁记论试证评议护报担拥择换据职联脑脸艺节药虽规视觉计详资赛';
const TRAD = '這們嗎麼說時會來對開關車過還進讓話題見觀現點業動經產員將軍農圖實學電話語問間發從與種樣為無東樂書買賣長門題風飛龍見貝頁齊愛聽寫讀認識處場邊遠達運選連鐘鐵銀錢錯鏡閒聞陽陰隊際陸險隨難霧靜順須項顧預領頻顏類顯飯飲館廳廠廣應該請謝誰記論試證評議護報擔擁擇換據職聯腦臉藝節藥雖規視覺計詳資賽';
const CANT_RE   = new RegExp('[' + CANT + ']', 'g');
const SIMP_RE   = new RegExp('[' + SIMP + ']', 'g');
const TRAD_RE   = new RegExp('[' + TRAD + ']', 'g');
const CJK_RE    = /[\u4e00-\u9fff]/g;
const CJK_RUN   = /[\u4e00-\u9fff]{2,}/g;
const KANA_RE   = /[\u3040-\u30ff]/g;
const HANGUL_RE = /[\uac00-\ud7af]/g;
const ASCII_RE  = /[A-Za-z]/g;
const cnt = (s, re) => { const m = s.match(re); return m ? m.length : 0; };
const MARKER_SET = new Set(CANT.split(''));
function markerStats(s) {
  const m = s.match(CANT_RE);
  if (!m) return { n: 0, d: 0 };
  const set = new Set();
  for (const ch of m) set.add(ch);
  return { n: m.length, d: set.size };
}

const SEED = ['唔該','多謝','點解','邊度','乜嘢','咁樣','呢個','嗰個','依家','而家','琴日','尋日','聽日','尋晚','琴晚','鍾意','識得','覺得','睇到','睇見','返工','放工','食飯','飲茶','叉燒','奶茶','菠蘿包','蛋撻','魚蛋','燒賣','腸粉','雲吞','牛雜','雞蛋仔','格仔餅','鴛鴦','檸茶','凍檸茶','小巴','巴士','地鐵','的士','渡輪','叮叮','電車','茶餐廳','大排檔','士多','街市','唐樓','劏房','公屋','居屋','八達通','落雨','打風','天文台','幾點','幾多','幾時','做乜','乜事','有冇','冇問題','唔使','唔好','唔知','唔識','唔明','好食','好睇','好聽','好靚','靚仔','靚女','後生','細路','細個','大個','阿爸','阿媽','阿爺','阿嫲','阿公','阿婆','老細','得閒','唔得閒','等陣','一陣','遲啲','早啲','快啲','慢啲','唔該晒','多謝晒','辛苦晒','係咪','啱啱','啱晒','搞掂','搞錯','好正','超正','勁正','好抵','好平','好貴','好遠','好近','好快','好慢','好多','好少','唔好食','好飲','唔好飲','邊個','邊位','點樣','點做','幾好','唔錯','冇所謂','唔緊要','唔記得','瞓覺','沖涼','刷牙','着衫','除衫','着鞋','行街','睇戲','打機','上網','傾偈','吹水','講嘢','食嘢','買嘢','賣嘢','搵嘢','搵錢','使錢','慳錢','搭車','揸車','泊車','塞車','過海','落車','上車','等車','地鐵站','巴士站','碼頭','維港','獅子山','太平山','山頂','淺水灣','赤柱','長洲','西貢','大埔','沙田','元朗','屯門','深水埗','旺角','尖沙咀','銅鑼灣','中環','灣仔','香港島','九龍','新界','離島'];

/* ---------------- 載入狀態 ---------------- */
let S = loadJson(STATE_F, {
  crawl: CRAWL, startedAt: Date.now(), bytes: 0, pages: 0,
  used: [], filesDone: 0,
  langs: { yue: 0, zh_trad: 0, zh_simp: 0, ja: 0, ko: 0, en: 0, other: 0 },
  cantPages: 0, cantChars: 0, seenSamples: 0,
  lastRun: null
});
S.langs = Object.assign({ yue: 0, zh_trad: 0, zh_simp: 0, ja: 0, ko: 0, en: 0, other: 0 }, S.langs || {});
S.used = S.used || [];
const usedSet = new Set(S.used);
let grams = new Map(Object.entries(loadJson(GRAMS_F, {})));
let samples = loadJson(SAMPLES_F, []);
let domainCounts = new Map(Object.entries(loadJson(DOMAINS_F, {})));
let markerFreq = loadJson(MARKERS_F, {});

function saveAll() {
  saveJson(STATE_F, S);
  saveJson(GRAMS_F, Object.fromEntries(grams));
  saveJson(SAMPLES_F, samples);
  saveJson(DOMAINS_F, Object.fromEntries(domainCounts));
  saveJson(MARKERS_F, markerFreq);
}

function domainOf(url) {
  try { return new URL(url).hostname.replace(/^www\./, ''); } catch (e) { return ''; }
}

function pruneGrams() {
  const arr = [...grams.entries()].sort((a, b) => b[1] - a[1]);
  grams = new Map(arr.slice(0, Math.floor(MAX_GRAM_KEYS * 0.7)));
}
function pruneDomains() {
  domainCounts = new Map([...domainCounts.entries()].sort((a, b) => b[1] - a[1]).slice(0, 10000));
}

/* ---------------- 頁面分析 ---------------- */
function processCantonese(url, text) {
  if (SAVE_RAW) fs.appendFileSync(RAW_F, JSON.stringify({ u: url, t: text }) + '\n');
  S.cantPages++;
  S.cantChars += text.length;
  const dom = domainOf(url);
  if (dom) {
    domainCounts.set(dom, (domainCounts.get(dom) || 0) + 1);
    if (domainCounts.size > DOMAIN_CAP) pruneDomains();
  }
  const body = text.length > TEXT_CAP ? text.slice(0, TEXT_CAP) : text;

  const ms = body.match(CANT_RE);
  if (ms) for (const ch of ms) markerFreq[ch] = (markerFreq[ch] || 0) + 1;

  CJK_RUN.lastIndex = 0;
  let m;
  while ((m = CJK_RUN.exec(body))) {
    const run = m[0], L = run.length;
    const maxN = Math.min(4, L);
    for (let n = 2; n <= maxN; n++) {
      for (let i = 0; i + n <= L; i++) {
        const g = run.slice(i, i + n);
        grams.set(g, (grams.get(g) || 0) + 1);
      }
    }
  }
  if (grams.size > MAX_GRAM_KEYS) pruneGrams();

  for (const raw of body.split(/[。！？\n\r]+/)) {
    const s = raw.trim();
    if (s.length < 12 || s.length > 80) continue;
    if (cnt(s, CJK_RE) < 8) continue;
    const mk = markerStats(s);
    if (mk.n < 3 || mk.d < 2) continue;
    S.seenSamples++;
    if (samples.length < SAMPLE_CAP) samples.push({ u: url, s });
    else {
      const j = Math.floor(Math.random() * S.seenSamples);
      if (j < SAMPLE_CAP) samples[j] = { u: url, s };
    }
  }
}

function processRecord(url, text) {
  if (!text || text.length < 20) return;
  S.pages++;
  if (text.length > TEXT_CAP) text = text.slice(0, TEXT_CAP);

  const len = text.length;
  const kana = cnt(text, KANA_RE);
  const hangul = cnt(text, HANGUL_RE);
  const cjk = cnt(text, CJK_RE);
  const ascii = cnt(text, ASCII_RE);

  let lang;
  if (kana >= 5 && kana > cjk * 0.15) lang = 'ja';
  else if (hangul >= 8) lang = 'ko';
  else {
    let cant = 0, distinct = 0;
    if (cjk >= 30) {
      const st = markerStats(text);
      cant = st.n; distinct = st.d;
    }
    if (cjk >= 30 && cant >= 5 && distinct >= 3 && cant / cjk > 0.008) lang = 'yue';
    else if (cjk >= 20) {
      const simp = cnt(text, SIMP_RE), trad = cnt(text, TRAD_RE);
      lang = simp > trad ? 'zh_simp' : 'zh_trad';
    } else if (ascii >= 100 && ascii / len > 0.5) lang = 'en';
    else lang = 'other';
  }
  S.langs[lang] = (S.langs[lang] || 0) + 1;
  if (lang === 'yue') processCantonese(url, text);
}

/* ---------------- WET 串流解析 ---------------- */
class WetParser extends Writable {
  constructor() {
    super();
    this.buf = Buffer.alloc(0);
    this.mode = 'header';
    this.remain = 0;
    this.chunks = [];
    this.url = '';
    this.isText = true;
    this.skip = false;
  }
  _write(chunk, enc, cb) {
    try {
      this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
      this._parse();
      cb();
    } catch (e) { cb(e); }
  }
  _parse() {
    for (;;) {
      if (this.mode === 'header') {
        const i = this.buf.indexOf('\r\n\r\n');
        if (i < 0) {
          if (this.buf.length > 65536) throw new Error('header too long');
          return;
        }
        const head = this.buf.subarray(0, i).toString('utf8');
        this.buf = this.buf.subarray(i + 4);
        const hm = /Content-Length:\s*(\d+)/i.exec(head);
        const um = /WARC-Target-URI:\s*(\S+)/i.exec(head);
        const tm = /WARC-Type:\s*(\S+)/i.exec(head);
        const len = hm ? parseInt(hm[1], 10) : 0;
        this.url = um ? um[1] : '';
        this.isText = !tm || tm[1].toLowerCase() === 'conversion';
        this.remain = len;
        this.chunks = [];
        this.skip = len > MAX_BODY;
        this.mode = 'body';
        if (this.remain === 0) this.mode = 'header';
      } else {
        if (this.remain === 0) { this.mode = 'header'; continue; }
        const take = Math.min(this.remain, this.buf.length);
        if (take === 0) return;
        if (!this.skip) this.chunks.push(this.buf.subarray(0, take));
        this.buf = this.buf.subarray(take);
        this.remain -= take;
        if (this.remain === 0) {
          if (!this.skip && this.isText && this.url) {
            processRecord(this.url, Buffer.concat(this.chunks).toString('utf8'));
          }
          this.chunks = [];
          this.mode = 'header';
        } else return;
      }
    }
  }
}

/* ---------------- 下載 ---------------- */
let wetPaths = null;
async function getPaths() {
  if (wetPaths) return wetPaths;
  const r = await fetch(BASE + 'crawl-data/' + CRAWL + '/wet.paths.gz');
  if (!r.ok) throw new Error('paths http ' + r.status);
  const buf = Buffer.from(await r.arrayBuffer());
  wetPaths = zlib.gunzipSync(buf).toString('utf8').trim().split('\n');
  return wetPaths;
}

function pickIndex(n) {
  for (let k = 0; k < 50; k++) {
    const i = Math.floor(Math.random() * n);
    if (!usedSet.has(i)) return i;
  }
  for (let i = 0; i < n; i++) if (!usedSet.has(i)) return i;
  return -1;
}

const runStat = { bytes: 0, files: 0, start: Date.now(), lastBytes: 0, lastT: Date.now() };

async function processOne(idx) {
  const url = BASE + wetPaths[idx];
  const ac = new AbortController();
  let watchdog = setTimeout(() => ac.abort(), 60000);
  const bump = () => { clearTimeout(watchdog); watchdog = setTimeout(() => ac.abort(), 60000); };
  const hardStop = setTimeout(() => ac.abort(), 240000);
  let res;
  try {
    res = await fetch(url, { signal: ac.signal, headers: { 'Accept-Encoding': 'identity' } });
  } catch (e) { clearTimeout(watchdog); clearTimeout(hardStop); throw e; }
  if (!res.ok) { clearTimeout(watchdog); clearTimeout(hardStop); throw new Error('http ' + res.status); }
  const counter = new Transform({
    transform(chunk, enc, cb) { runStat.bytes += chunk.length; S.bytes += chunk.length; bump(); cb(null, chunk); }
  });
  const parser = new WetParser();
  try {
    await pipe(Readable.fromWeb(res.body), counter, zlib.createGunzip(), parser);
  } finally { clearTimeout(watchdog); clearTimeout(hardStop); }
  S.filesDone++;
  if (!usedSet.has(idx)) usedSet.add(idx);
}

async function runFile(idx) {
  try { await processOne(idx); }
  catch (e) { console.error('[file ' + idx + '] error:', e.message); }
  S.used.push(idx);
  runStat.files++;
  saveAll();
}

async function main() {
  if (REPORT_ONLY) { generateReport(); return; }
  await getPaths();
  const n = wetPaths.length;
  console.log('WET files in crawl:', n, '| budget:', (BUDGET / 1048576).toFixed(1), 'MB | concurrency:', CONC);
  S.lastRun = { start: Date.now() };

  const progress = setInterval(() => {
    const now = Date.now();
    const dt = (now - runStat.lastT) / 1000;
    const sp = (runStat.bytes - runStat.lastBytes) / 1048576 / dt;
    runStat.lastBytes = runStat.bytes; runStat.lastT = now;
    console.log(
      '[' + ((now - runStat.start) / 1000).toFixed(0) + 's] ' +
      (runStat.bytes / 1048576).toFixed(1) + ' MB this run (' + (S.bytes / 1048576).toFixed(1) + ' MB total) | ' +
      sp.toFixed(2) + ' MB/s | files ' + runStat.files + ' | pages ' + S.pages +
      ' | yue ' + S.cantPages + ' | grams ' + grams.size + ' | langs ' + JSON.stringify(S.langs)
    );
  }, 8000);

  while (runStat.bytes < BUDGET) {
    if (usedSet.size >= n) break;
    const batch = [];
    for (let i = 0; i < CONC; i++) {
      const idx = pickIndex(n);
      if (idx < 0) break;
      usedSet.add(idx);
      batch.push(idx);
    }
    if (!batch.length) break;
    await Promise.all(batch.map(runFile));
  }
  clearInterval(progress);
  S.lastRun.end = Date.now();
  S.lastRun.bytes = runStat.bytes;
  S.lastRun.files = runStat.files;
  saveAll();

  const dur = (Date.now() - runStat.start) / 1000;
  console.log('\n=== 完成 ===');
  console.log('本次下載：' + (runStat.bytes / 1048576).toFixed(1) + ' MB，歷時 ' + dur.toFixed(0) + ' 秒，平均 ' + (runStat.bytes / 1048576 / Math.max(1, dur)).toFixed(2) + ' MB/s');
  console.log('累計下載：' + (S.bytes / 1048576).toFixed(1) + ' MB，頁面 ' + S.pages + '，粵語頁 ' + S.cantPages);
  console.log('語言分佈：' + JSON.stringify(S.langs));
  generateReport();
}

/* ---------------- 報告 ---------------- */
const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

function generateReport() {
  const langs = S.langs;
  const names = { yue: '粵語（廣東話）', zh_trad: '中文（繁體）', zh_simp: '中文（簡體）', ja: '日文', ko: '韓文', en: '英文', other: '其他' };
  const totalLang = Object.values(langs).reduce((a, b) => a + b, 0) || 1;
  const langRows = Object.keys(names).map(k => {
    const v = langs[k] || 0, p = v / totalLang * 100;
    return '<div class="bar"><span class="bl">' + names[k] + '</span>' +
      '<span class="bt"><i style="width:' + p.toFixed(2) + '%"></i></span>' +
      '<span class="bv">' + v.toLocaleString() + ' <em>' + p.toFixed(2) + '%</em></span></div>';
  }).join('');

  const markers = Object.entries(markerFreq).sort((a, b) => b[1] - a[1]);
  const markerMax = markers.length ? markers[0][1] : 1;
  const markerHtml = markers.slice(0, 20).map(([ch, v]) =>
    '<div class="chip"><b>' + esc(ch) + '</b><span>' + v.toLocaleString() + '</span><i style="width:' +
    Math.max(2, v / markerMax * 100).toFixed(1) + '%"></i></div>').join('');

  const gramArr = [...grams.entries()].sort((a, b) => b[1] - a[1]);
  const isMarked = g => { for (const ch of g) if (MARKER_SET.has(ch)) return true; return false; };
  const COMMON = new Set((CANT +
    '的一是不了人我在有他這中大來上國個到說們為子和你地出道也時年得就那要下以生會自著去之過家學對可她裡後小麼心多天而能好都然沒日於起還發成事只作當想看文無開手十用主行方又如前所本見經頭面公同三已老從動兩長知民樣現分將外但身些與高意進把法此實回二理美點月明其種聲全工己話兒者向情部正名定女問力機給等幾很業最間新什打便位因重被走電四第門相次東政海口使教西再平真聽世氣信北少關並內加化由卻代軍產入先山五太水萬市眼體別處總才場師書比住員九笑性通目華報立馬命張活難神數件安表原車白應路期叫死常提感金何更反合放做系計或司利受光王果親界及今京務制解各任至清物台象記邊共風戰干接它許八特覺望直服毛林題建南度統色字請交愛讓認算論百吃義科怎元社術結六功指思非流每青管夫連遠資隊跟帶花快條院變聯言權往展陽香港澳門台灣粵語廣東話人們這那裏裡嗎呢吧啊啦囉喎噃啩啫咩咪嘅咗啲咁唔喺佢哋冇嗰噉乜嘢嚟睇畀攞啱嗌嘥攰瞓靚慳呃㗎喇吖嚿嗱揸㩒撳條款紀錄自由百科點解邊度識得覺得鍾意而家依家聽日尋日琴日今晚今日等多陣轉頭遲早慢搞掂錯沖涼刷牙着衫鞋街機偈吹水講買賣錢車泊塞過海落站碼頭維獅子太平頂淺灣赤柱長洲西貢埔沙田元朗屯門深埗旺角尖咀銅鑼環仔島九龍新界離' +
    SEED.join('')).split(''));
  const marked = gramArr.filter(([g]) => isMarked(g) && [...g].every(ch => COMMON.has(ch))).slice(0, 120);
  const seedTop = SEED.map(w => [w, grams.get(w) || 0]).filter(x => x[1] > 0).sort((a, b) => b[1] - a[1]);
  const seedHtml = seedTop.slice(0, 80).map(([w, v]) =>
    '<span class="tag"><b>' + esc(w) + '</b>' + v.toLocaleString() + '</span>').join('');
  const markedHtml = marked.map(([g, v], i) =>
    '<div class="row"><span class="rk">' + (i + 1) + '</span><span class="wd">' + esc(g) + '</span>' +
    '<span class="cnt">' + v.toLocaleString() + '</span></div>').join('');

  const domArr = [...domainCounts.entries()].sort((a, b) => b[1] - a[1]).slice(0, 25);
  const domHtml = domArr.map(([d, v]) => '<tr><td>' + esc(d) + '</td><td>' + v.toLocaleString() + '</td></tr>').join('');

  const samp = samples.slice();
  for (let i = samp.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [samp[i], samp[j]] = [samp[j], samp[i]]; }
  const sampHtml = samp.slice(0, 16).map(o => {
    let host = ''; try { host = new URL(o.u).hostname.replace(/^www\./, ''); } catch (e) {}
    return '<blockquote>「' + esc(o.s) + '」<cite>— ' + esc(host) + '</cite></blockquote>';
  }).join('');

  const mb = S.bytes / 1048576;
  const gb = mb / 1024;
  const runInfo = S.lastRun ? ('上次執行：' + (S.lastRun.bytes / 1048576).toFixed(1) + ' MB / ' + S.lastRun.files + ' 個 WET 檔 / ' +
    ((S.lastRun.end - S.lastRun.start) / 1000).toFixed(0) + ' 秒') : '';

  const html = `<!doctype html>
<html lang="zh-Hant"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>網海拾粵 · 粵語網海採樣報告</title>
<style>
 :root{color-scheme:dark}
 *{box-sizing:border-box}
 body{margin:0;background:#070913;color:#dbe4ff;font:15px/1.7 "Noto Sans CJK TC",system-ui,sans-serif}
 .wrap{max-width:960px;margin:0 auto;padding:36px 20px 80px}
 h1{font:700 clamp(26px,5vw,42px)/1.2 "Noto Serif CJK TC",serif;letter-spacing:.14em;margin:0 0 6px;
    background:linear-gradient(90deg,#ff9ac4,#ffd28a,#8ff4ff);-webkit-background-clip:text;background-clip:text;color:transparent}
 .sub{color:#7f8ab8;letter-spacing:.2em;font-size:12px;margin-bottom:28px}
 .cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:12px;margin-bottom:28px}
 .card{background:#0e1226;border:1px solid #1e2547;border-radius:14px;padding:14px 16px}
 .card b{display:block;font-size:24px;color:#fff;font-weight:700}
 .card span{font-size:12px;color:#8a95c4;letter-spacing:.1em}
 h2{font:600 16px/1.4 "Noto Serif CJK TC",serif;letter-spacing:.2em;margin:34px 0 14px;color:#ffe2bd;border-left:3px solid #ff7ab0;padding-left:10px}
 .bar{display:flex;align-items:center;gap:10px;margin:6px 0;font-size:13px}
 .bl{width:110px;color:#aebaeb;flex:none}
 .bt{flex:1;height:8px;background:#121834;border-radius:99px;overflow:hidden}
 .bt i{display:block;height:100%;background:linear-gradient(90deg,#ff7ab0,#ffb86b);border-radius:99px}
 .bv{width:130px;text-align:right;color:#dfe6ff;flex:none}
 .bv em{color:#7f8ab8;font-style:normal;font-size:11px}
 .chips{display:grid;grid-template-columns:repeat(auto-fill,minmax(92px,1fr));gap:8px}
 .chip{background:#0e1226;border:1px solid #1e2547;border-radius:10px;padding:8px 10px;position:relative;overflow:hidden}
 .chip b{font-size:20px;color:#fff;display:inline-block;margin-right:6px}
 .chip span{font-size:11px;color:#8a95c4}
 .chip i{position:absolute;left:0;bottom:0;height:2px;background:#8ff4ff;display:block}
 .tags{display:flex;flex-wrap:wrap;gap:7px}
 .tag{background:#121a36;border:1px solid #26315c;border-radius:99px;padding:4px 11px;font-size:13px;color:#8a95c4}
 .tag b{color:#ffe2bd;font-weight:500;margin-right:5px}
 .grid2{display:grid;grid-template-columns:1fr 1fr;gap:0 28px}
 @media(max-width:640px){.grid2{grid-template-columns:1fr}}
 .row{display:flex;align-items:center;gap:10px;padding:5px 0;border-bottom:1px solid #141a33;font-size:14px}
 .rk{width:24px;color:#59638f;font-size:11px;text-align:right;flex:none}
 .wd{flex:1;color:#eaf0ff;letter-spacing:.06em}
 .cnt{color:#ffb86b;font-size:12px;flex:none}
 table{width:100%;border-collapse:collapse;font-size:13px}
 td{padding:5px 2px;border-bottom:1px solid #141a33}
 td:last-child{text-align:right;color:#ffb86b}
 td:first-child{word-break:break-all;color:#c7d2ff}
 blockquote{margin:0 0 12px;padding:10px 14px;background:#0e1226;border-left:2px solid #8ff4ff;border-radius:0 10px 10px 0;font-size:14px;color:#dfe6ff}
 cite{display:block;margin-top:4px;font-style:normal;font-size:11px;color:#6c78a8;text-align:right}
 footer{margin-top:44px;color:#59638f;font-size:11px;line-height:1.9;letter-spacing:.04em}
 .note{color:#8a95c4;font-size:12px;margin:-6px 0 12px}
</style></head><body><div class="wrap">
<h1>網海拾粵</h1>
<div class="sub">COMMON CRAWL 串流採樣報告 · ${esc(CRAWL)} · ${new Date().toLocaleString('zh-TW', { timeZone: 'Asia/Hong_Kong' })}</div>

<div class="cards">
 <div class="card"><b>${gb >= 1 ? gb.toFixed(2) + ' GB' : mb.toFixed(1) + ' MB'}</b><span>已下載數據</span></div>
 <div class="card"><b>${S.pages.toLocaleString()}</b><span>已掃描網頁</span></div>
 <div class="card"><b>${S.cantPages.toLocaleString()}</b><span>粵語網頁</span></div>
 <div class="card"><b>${grams.size.toLocaleString()}</b><span>詞組樣本</span></div>
 <div class="card"><b>${S.filesDone}</b><span>WET 檔案</span></div>
 <div class="card"><b>${(S.cantChars / Math.max(1, S.cantPages) / 1000).toFixed(1)}K</b><span>每粵語頁平均字數</span></div>
</div>

<h2>網頁語言分佈</h2>
${langRows}

<h2>粵語常見字（只計粵語頁）</h2>
<div class="chips">${markerHtml}</div>

<h2>粵語常用詞（固定詞表命中次數）</h2>
<div class="note">詞表由 200 幾個香港常用粵語詞組成；數字係喺已掃描嘅粵語網頁入面出現嘅總次數。</div>
<div class="tags">${seedHtml || '<span class="note">暫時未搵到</span>'}</div>

<h2>網海浮現嘅粵語詞組（含粵語字，按出現次數）</h2>
<div class="grid2">${markedHtml || '<span class="note">暫時未有</span>'}</div>

<h2>粵語網頁最多嘅網站</h2>
<table>${domHtml || '<tr><td colspan="2">暫時未有</td></tr>'}</table>

<h2>隨機抽樣例句</h2>
${sampHtml || '<span class="note">暫時未有</span>'}

<footer>
資料來源：Common Crawl ${esc(CRAWL)} WET（公開網絡語料，CC 授權）。<br>
方法：以 HTTPS 串流下載 WET 語料，即時 gzip 解壓同解析 WARC 記錄；原始數據唔會落地，只保留統計數字、詞頻同少量例句。<br>
語言判斷：以粵語特徵字（嘅、咗、啲、唔、喺、佢、哋、冇…）佔比作啟發式分類，數字僅供參考。<br>
${runInfo ? esc(runInfo) + '<br>' : ''}
由 DSH 原創工具 cantonese_crawl.js 產生。
</footer>
</div></body></html>`;

  fs.writeFileSync(REPORT_F, html);
  console.log('report ->', REPORT_F);
}

main().catch(e => { console.error('FATAL', e); process.exit(1); });
