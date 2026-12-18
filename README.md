# 網海拾粵 · 粵語網絡語料採樣器與報告
**Cantonese Web Corpus — streaming Common Crawl sampler & report**

[![Cantonese](https://img.shields.io/badge/language-粵語-a8321f)](#)
[![License: CC BY-NC-SA 4.0](https://img.shields.io/badge/License-CC%20BY--NC--SA%204.0-lightgrey)](https://creativecommons.org/licenses/by-nc-sa/4.0/)
[![Original work: DeepSeek](https://img.shields.io/badge/original%20work-DeepSeek-4d6bfe)](#授權與資料來源)

用串流方式掃描 **Common Crawl WET** 公開網絡語料，偵測粵語網頁、統計語言分佈、抽取粵語高頻字詞同例句，最後產生一份原創報告《網海拾粵》。原始 WET 檔案**唔會落地儲存**：邊下載、邊解壓、邊統計，適合頻寬充足但儲存空間有限嘅裝置。

> An original streaming pipeline and report for mining Cantonese web pages from Common Crawl WET files. Raw WET files are never stored; only aggregate statistics, n-grams, example sentences and the HTML report are kept.

## 報告
👉 **[閱讀報告（docs/report.html）](docs/report.html)** ｜ 如果開啟 GitHub Pages（Settings → Pages → Branch `main` / `/docs`），可以直接用 `https://<user>.github.io/<repo>/` 瀏覽。

### 是次採樣結果（2026-12-19）
| 項目 | 數量 |
|---|---:|
| 下載並串流處理嘅 WET 檔 | 285 個 |
| 已下載內容 | 20.04 GiB（約 21.52 GB；未計 HTTPS 開銷） |
| 已掃描網頁 | 6,650,357 |
| 偵測為粵語嘅網頁 | 686 |
| 詞組樣本（n-gram map） | 88,814 |
| 粵語例句抽樣 | 800 句 |
| 語言分佈（節錄） | 英文 71.0%、其他 16.5%、日文 5.6%、簡體中文 4.2%、繁體中文 1.6%、粵語 0.01% |
| 粵語網站前列 | zh-yue.wikipedia.org、hk.cosme.net、hk.ulifestyle.com.hk、skypost.hk、baby-kingdom.com、openrice.com、forumd.hkgolden.com 等 |

## 目錄結構
```
cantonese-web-corpus/
├── README.md
├── LICENSE            # CC BY-NC-SA 4.0（僅適用原創工作，見末段聲明）
├── NOTICE.md
├── .gitignore
├── docs/
│   ├── index.html     # GitHub Pages 入口
│   └── report.html    # 《網海拾粵》完整報告（單一 HTML，可離線開）
├── scripts/
│   └── cantonese_crawl.js   # 串流下載、解壓、解析 WARC/WET、統計、產生報告
└── data/
    ├── state.json     # 進度、累計 bytes、語言計數、lastRun
    ├── samples.json   # 800 句粵語例句（出自隨機水塘抽樣）
    ├── domains.json   # 粵語網頁域名計數
    ├── markers.json   # 粵語特徵字頻率
    └── grams.json     # 2–4 字詞組頻率（最多 12 萬鍵，會自動剪枝）
```
> `data/state.json` 記錄咗累計下載量同已處理檔案索引，下次再跑會自動接住累積。

## 報告內容
- **語言分佈**：以粵語特徵字比例、簡繁字比例、假名／諺文／拉丁字母比例作啟發式分類。
- **粵語常見字**：嘅 10,223、唔 4,076、啲 1,898、慳 1,849、睇 1,748、喺 1,727、佢 1,674、哋 1,339、咗 1,312、咁 1,244…
- **固定粵語詞表命中**：呢個、點樣、好多、快啲、覺得、公屋、點解、搵嘢、鍾意、有冇、慳錢、維港、地鐵、劏房、八達通…
- **網海浮現詞組**：我哋、你嘅、快啲、唔係、唔好、唔會、佢哋、自由嘅百科、呢啲、有冇、唔知、除咗、為咗、出嚟…
- **粵語網站排行、隨機例句**。

## 重新執行
要求：**Node.js 24+**（使用內建 `fetch`、`zlib`、`stream`，零 npm 依賴）、可連線到 `data.commoncrawl.org`。

```bash
# 由 repo 根目錄執行；輸出寫入 data/（可用 OUT_DIR 環境變數改路徑）
node scripts/cantonese_crawl.js --budget-mb=200 --concurrency=2

# 只重新產生 HTML 報告（讀 data/*.json）
node scripts/cantonese_crawl.js --report
# 之後如要更新網站，把 data/report.html 複製到 docs/report.html
```

參數：
- `--budget-mb=N`：本次下載預算（MiB）。每個 WET 檔約 70–80 MB，並行下載可能略為超出預算。
- `--concurrency=N`：同時處理嘅 WET 檔數（預設 2；實測 2–3 約 8–10 MB/s）。
- `--save-raw`：將命中嘅粵語頁面原文寫入 `data/raw_cantonese.jsonl`（每頁最多 60,000 字元；預設關閉）。
- 如要重設今次採樣，清空或刪除 `data/` 內嘅 JSON 再跑即可。

腳本特點：
1. 以普通 HTTPS GET 串流下載 `.warc.wet.gz`，預設唔會寫入原始檔案。
2. 即時以 `zlib.createGunzip()` 解壓，逐個 WARC record 解析（`Content-Length`、`WARC-Target-URI`、`WARC-Type: conversion`）。
3. 隨機抽選未處理嘅 WET 檔；斷線 watchdog（60 秒無進展中止）＋每檔 240 秒硬停止，失敗會跳過並記錄，進度以 JSON 斷點儲存。
4. 粵語頁面再抽取 2–4 字 n-gram、特徵字頻率、例句（水塘抽樣）同域名統計。
5. `grams`／`domains` map 設上限並按頻率剪枝，控制記憶體。

## 方法與限制
- **粵語判定**：要求粵語特徵字（嘅、咗、啲、咁、唔、喺、佢、哋、冇、嗰、噉、乜、嘢、嚟、睇、畀、攞、啱、嗌、嘥、攰、瞓、靚、慳、呃、咩、㗎、喇、喎、噃、啩、啫、吖、嚿、嗱、揸、㩒、撳）同時有 ≥3 個唔同字、≥5 次、且佔漢字 >0.8%。因此數字**只反映維基語料取樣嘅啟發式結果**，粵語頁面比例會低於實際（好多香港繁體中文頁面係標準書面語）。
- 網頁語言分類（英／日／韓／簡／繁）同樣係字元比例 heuristic，唔係專業語言辨識模型。
- 詞組係字面 n-gram，冇做分詞，所以會有「嘅條」「快啲加」等碎片。
- 已排除 `咪`（貓咪）等容易誤判嘅字，但無可避免仍有少量雜訊。
- 採樣期間曾遇一次 CDN 連線停滯（0.02 MB/s），已中止並自動續跑；總計用咗約 70 分鐘。

## 資料檔案
| 檔案 | 內容 |
|---|---|
| `data/state.json` | `bytes`、`pages`、`filesDone`、`used`（已處理 index）、`langs`、`cantPageCount` 等 |
| `data/samples.json` | `[{ u: 來源 URL, s: 例句 }]`，最多 800 句 |
| `data/markers.json` | 粵語特徵字 -> 出現次數 |
| `data/domains.json` | 域名 -> 粵語頁數 |
| `data/grams.json` | 2–4 字詞組 -> 次數（已剪枝） |

## 原始語料保留情況
- **冇保留原始 WET 檔或完整網頁全文**：採樣設計係串流下載→即時解壓／統計→丟棄原始檔，所以 20.04 GiB 原始 WET 同網頁正文並冇落地。
- **已保留**：800 句粵語原文例句（`data/samples.json`，共 32,865 字元，附來源 URL）、詞組頻率、域名統計、特徵字頻率同報告。
- **新增選項**：repo 內 `scripts/cantonese_crawl.js` 現已支援 `--save-raw`，下次採樣時會將命中嘅粵語頁面原文（每頁最多 60,000 字元）寫入 `data/raw_cantonese.jsonl`，方便日後保留原始文本；是次 20 GiB 採樣冇開啟呢個選項。

## 授權與資料來源
- **原創工作（代碼、報告文字、統計衍生資料）**：均由 **DeepSeek** 生成，依 **CC BY-NC-SA 4.0**（https://creativecommons.org/licenses/by-nc-sa/4.0/）授權；詳見 `LICENSE`。
- **授權範圍聲明**：本協議**僅適用於原創工作**；援引、引用或轉載之第三方資料僅供學術／語言學分析用途，其著作權仍屬原權利人，本倉庫不對其作出任何授權或再授權（版權法律避險）。詳見 `LICENSE` 末段及 `NOTICE.md`。
- **原始語料**：Common Crawl `CC-MAIN-2025-38` WET（https://data.commoncrawl.org/），使用請遵循 Common Crawl Foundation 嘅使用條款。本倉庫冇包含原始 WET 檔案。
- 例句版權屬原作者；只作語言研究同教學示例，並附出來源域名。
