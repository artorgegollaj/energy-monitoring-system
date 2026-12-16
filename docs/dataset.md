# Dataset-i historik i konsumit

Ky dokument përshkruan dataset-in historik që përdor projekti: burimin, licencën, formatin, vëllimin, problemet e gjetura dhe nëngrupin e zgjedhur. Të gjithë numrat vijnë nga output-i i skripteve `batch/profile_dataset.py` dhe `batch/select_meters.py`.

---

## 1. Burimi dhe licenca

| | |
|---|---|
| **Emri** | ElectricityLoadDiagrams20112014 |
| **Burimi** | UCI Machine Learning Repository, dataset 321: <https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014> |
| **Autori** | Trindade, A. (2015) |
| **DOI** | [10.24432/C58C86](https://doi.org/10.24432/C58C86) |
| **Licenca** | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (lejohet përdorimi dhe ndryshimi, me citim të burimit) |
| **Përmbajtja** | Konsumi i energjisë elektrike i 370 konsumatorëve në Portugali, çdo 15 minuta, 2011–2014 |

Dataset-i **nuk** futet në Git (`data/raw/` është në `.gitignore`). Shkarkohet me:

```bash
./data/download.sh
```

---

## 2. Formati

Skedari `data/raw/LD2011_2014.txt` është një CSV me këto veçori:

| Veçoria | Vlera |
|---|---|
| Ndarësi i kolonave | `;` |
| Presja dhjetore | `,` (p.sh. `2,538071`) |
| Kolona e parë | koha (`"2011-01-01 00:15:00"`), pa emër |
| Kolonat e tjera | një kolonë për matës: `MT_001` … `MT_370` |
| Tipi i vlerave | numra dhjetorë (të gjitha kolonat lexohen si `float64`) |
| Njësia | kW mesatare për intervalin 15-minutësh → **kWh = kW / 4** |
| Koha | ora lokale e Portugalisë (pa informacion për orën verore) |
| Kuptimi i kohës | koha shënon **fundin** e intervalit: `00:15` = 00:00–00:15 |

Formati është "i gjerë" (një kolonë për matës). Për bazën e të dhënave do të kthehet në format "të gjatë" (`meter_id, ts, kwh`) në ETL-në batch (detyra N3).

Shembull: vlera e parë jo-zero e `MT_001` është 3,8071 kW, pra 3,8071 / 4 = 0,9518 kWh për ato 15 minuta.

---

## 3. Vëllimi

| Matja | Vlera |
|---|---|
| Madhësia e skedarit | 711,0 MB (arkivi zip: 261,3 MB) |
| Rreshta (intervale 15-minutëshe) | 140 256 |
| Kolona (matës) | 370 |
| Vlera gjithsej | 51 894 720 |
| Periudha | 2011-01-01 00:15 → 2015-01-01 00:00 |
| Vlera për ditë | 96 (hapi është gjithmonë 15 minuta, pa boshllëqe) |

---

## 4. Problemet e gjetura

### 4.1 Vlerat që mungojnë dhe vlerat negative

Nuk ka asnjë vlerë që mungon (NaN) dhe asnjë vlerë negative. ETL-ja (N3) gjithsesi i kontrollon dhe i refuzon me arsyen përkatëse, që të mos varet nga ky supozim.

### 4.2 Zero para se matësi të fillonte

Kur një matës nuk ishte instaluar ende, vlerat e tij janë `0`. Këto nuk janë konsum zero, por mungesë të dhënash, prandaj nuk duhen përdorur për trajnim.

- Zero para vlerës së parë jo-zero: **9 958 262 vlera (19,2% e të gjitha vlerave)**
- Matës me të dhëna që nga dita e parë (2011-01-01): 158
- Asnjë matës nuk është zero gjatë gjithë periudhës

| Viti i vlerës së parë jo-zero | Numri i matësve |
|---|---|
| 2011 | 160 |
| 2012 | 173 |
| 2013 | 18 |
| 2014 | 19 |

333 matës kanë të dhëna para 2013-01-01.

### 4.3 Matës që ndalojnë së dërguari

Dy matës ndalojnë së dërguari para fundit: vlera e tyre e fundit jo-zero është më shumë se 1 ditë para fundit të dataset-it.

| Matësi | Vlera e fundit jo-zero |
|---|---|
| MT_223 | 2012-09-23 05:30 |
| MT_347 | 2014-12-18 12:45 |

### 4.4 Ndërrimi i orës verore

Çdo ditë ka 96 vlera, edhe ditët kur ndërrohet ora (dita e marsit ka realisht 23 orë dhe ajo e tetorit 25). UCI e përshkruan kështu: në mars vlerat 1:00–2:00 janë zero për të gjithë matësit, dhe në tetor ato vlera përmbajnë konsumin e dy orëve.

Kontrolli ynë krahason etiketat 01:00–01:45 të së dielës së fundit të marsit dhe të tetorit me të njëjtat etiketa 7 ditë më parë (vetëm matësit aktivë). Raporti 1 do të thotë "si zakonisht", 0 "asnjë konsum", 2 "dyfish".

| Dita | Matës aktivë | Raporti | Matës me 4 vlerat zero |
|---|---|---|---|
| Mars 2011-03-27 | 159 | 0,986 | 3 |
| Tetor 2011-10-30 | 160 | 0,898 | – |
| Mars 2012-03-25 | 321 | 0,037 | 202 |
| Tetor 2012-10-28 | 329 | 1,982 | – |
| Mars 2013-03-31 | 337 | 0,036 | 208 |
| Tetor 2013-10-27 | 347 | 1,916 | – |
| Mars 2014-03-30 | 368 | 0,004 | 250 |
| Tetor 2014-10-26 | 369 | 1,876 | – |

Çfarë gjetëm ndryshe nga përshkrimi i UCI:

- **Në mars jo të gjithë matësit janë zero.** Në 2012–2014 rreth 120 matës kanë vlera të vogla në ato 4 etiketa; konsumi total bie në 0,4%–3,7% të normales.
- **Në 2011 ndërrimi i orës nuk duket fare** (raporti 0,986 në mars dhe 0,898 në tetor).
- **Në tetor** vlerat janë afërsisht dyfish (1,88–1,98), siç e përshkruan UCI.

Pasojat për projektin: ETL-ja (N3) duhet ta trajtojë këtë kur e kthen kohën në UTC, sepse etiketat lokale të marsit 01:00–01:45 nuk ekzistojnë realisht dhe ato të tetorit përfaqësojnë dy orë. Kriteri i nëngrupit (seksioni 5) e toleron orën zero të marsit.

---

## 5. Nëngrupi i zgjedhur

Projekti nuk përdor të 370 matësit. Përdor **50 matës për periudhën 2013–2014**.

### 5.1 Kriteri

Kriteri është shkruar në kod te `batch/select_meters.py`. Një matës zgjidhet nëse:

1. ka të dhëna **para 2013-01-01** (pra është aktiv gjatë gjithë periudhës), dhe
2. brenda 2013–2014 **nuk ka më shumë se 4 zero radhazi** (4 × 15 min = 1 orë).

Nga matësit që e plotësojnë kriterin merren **50 të parët sipas ID-së**.

### 5.2 Rezultati

| Hapi | Numri i matësve |
|---|---|
| Gjithsej | 370 |
| Pa të dhëna para 2013-01-01 | 37 |
| Me më shumë se 4 zero radhazi në 2013–2014 | 83 |
| Që e plotësojnë kriterin | 250 |
| **Të zgjedhur** | **50 (MT_002 … MT_061)** |

Shembuj matësish të përjashtuar: `MT_001` ka 5 zero radhazi (75 minuta), `MT_003` ka 96 (një ditë e plotë) dhe `MT_012` ka 23 096 (rreth 240 ditë).

Konsumi mesatar ditor i 50 matësve të zgjedhur (2013–2014):

| | kWh në ditë |
|---|---|
| Minimumi | 159,34 |
| Mediana | 1 359,97 |
| Mesatarja | 2 700,33 |
| Maksimumi | 26 872,77 |

### 5.3 Arsyeja

- **2013–2014:** dy vite të plota, në të cilat shumica e matësve janë aktivë. Viti 2011 përjashtohet sepse vetëm 158 matës kanë të dhëna që nga fillimi i tij dhe ndërrimi i orës sillet ndryshe (seksioni 4.4). Dy vite mjaftojnë që modeli të mësojë sezonet dhe të testohet në muajt e fundit të 2014.
- **Pa zero të gjata:** zerot e gjata janë mungesë të dhënash, jo konsum. Nëse do të mbeteshin, modeli do të mësonte konsum zero që nuk ka ndodhur. Pragu prej 1 ore lejon vetëm orën zero të marsit.
- **50 matës:** 50 × 70 080 intervale = 3 504 000 lexime, një vëllim që përpunohet shpejt me Spark dhe PostgreSQL në një kompjuter lokal, por mjafton për parashikim dhe segmentim.
- **50 të parët sipas ID-së:** zgjedhje e thjeshtë dhe e riprodhueshme. Matësit e zgjedhur kanë konsum shumë të ndryshëm (nga 159 deri në 26 873 kWh në ditë), pra përfaqësojnë konsumatorë të vegjël dhe të mëdhenj.

### 5.4 `data/meters.csv`

Lista e matësve të zgjedhur është në Git te `data/meters.csv`. Kjo listë përdoret nga simulatori (A2) dhe nga të dhënat testuese të bazës (K2).

| Kolona | Kuptimi |
|---|---|
| `meter_id` | ID e matësit (`MT_002` …) |
| `first_day` | dita e parë me vlerë jo-zero në të gjithë dataset-in |
| `avg_daily_kwh` | konsumi mesatar ditor në kWh për 2013–2014 |

---

## 6. Hapat e përgatitjes

Për t'i riprodhuar të gjitha numrat e këtij dokumenti:

```bash
# 1. Shkarko dataset-in në data/raw/
./data/download.sh

# 2. Krijo mjedisin Python (3.11) dhe instalo varësitë
python3.11 -m venv .venv
.venv/bin/pip install -r batch/requirements.txt

# 3. Analiza: formati, vëllimi dhe problemet (seksionet 2-4)
.venv/bin/python batch/profile_dataset.py

# 4. Zgjedhja e nëngrupit dhe krijimi i data/meters.csv (seksioni 5)
.venv/bin/python batch/select_meters.py

# 5. Të dhënat e motit në data/raw/weather_<viti>.json (seksioni 7)
.venv/bin/python batch/fetch_weather.py
```

Hapat që vijnë në ETL-në batch (N3), bazuar në këto gjetje:

1. Leximi i CSV-së me `;` dhe presje dhjetore, vetëm për matësit e `data/meters.csv` dhe periudhën 2013–2014.
2. Kthimi nga format i gjerë në të gjatë (`meter_id, ts, kwh`) dhe konvertimi kW → kWh (pjesëtim me 4).
3. Heqja e zerove para ditës së parë të matësit.
4. Kthimi i kohës lokale në UTC, me trajtimin e ditëve të ndërrimit të orës (seksioni 4.4).

---

## 7. Të dhënat e motit

Moti është një nga veçoritë kryesore të modelit të parashikimit (p.sh. ngrohja dhe ftohja varen nga temperatura). Merret për të njëjtin vend dhe periudhë si nëngrupi i konsumit.

### 7.1 Burimi dhe parametrat

| | |
|---|---|
| **Burimi** | [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) |
| **Endpoint-i** | `https://archive-api.open-meteo.com/v1/archive` (endpoint-i historik, jo ai i parashikimit) |
| **Të dhënat bazë** | reanalizat ERA5 / ERA5-Land (Copernicus, ECMWF) |
| **Licenca** | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (me citim të Open-Meteo) |
| **Vendi** | Lisbona: `latitude=38.72`, `longitude=-9.14` |
| **Pika e rrjetës që kthen API-ja** | 38.69947, -9.196167, lartësia 64 m (pika më e afërt e rrjetës së modelit) |
| **Periudha** | 2013-01-01 deri 2014-12-31, një kërkesë për çdo vit |
| **Hapi** | 1 orë |
| **Zona kohore** | `timezone=UTC` |

| Ndryshorja | Njësia | Kuptimi |
|---|---|---|
| `temperature_2m` | °C | temperatura e ajrit 2 m mbi tokë |
| `relative_humidity_2m` | % | lagështia relative 2 m mbi tokë |
| `shortwave_radiation` | W/m² | rrezatimi diellor (mesatarja e orës paraardhëse) |

Skripti `batch/fetch_weather.py`:

- përdor `timeout` prej 30 s për çdo kërkesë;
- provon deri në 3 herë me pritje eksponenciale (2 s, pastaj 4 s) kur ka gabim rrjeti, timeout, HTTP 429 ose 5xx;
- ndalon menjëherë me gabim të qartë për HTTP 4xx tjetër, sepse një kërkesë e gabuar nuk rregullohet duke e përsëritur;
- ruan përgjigjet bruto në `data/raw/weather_2013.json` dhe `data/raw/weather_2014.json` (jashtë Git), që ETL-ja të mos varet nga rrjeti. Nëse skedarët ekzistojnë, nuk i shkarkon përsëri (`FORCE=1` për t'i rishkarkuar).

### 7.2 Kontrolli i plotësisë

| Viti | Orë të pritura | Orë të marra | Orë që mungojnë | Vlera null |
|---|---|---|---|---|
| 2013 | 8 760 | 8 760 | 0 | 0 |
| 2014 | 8 760 | 8 760 | 0 | 0 |

Ka një vlerë për secilën nga 17 520 orët e periudhës, për të tria ndryshoret, pa boshllëqe.

### 7.3 Kujdes me kohën

Moti është në **UTC**, ndërsa konsumi në dataset është në **orën lokale të Portugalisë** (UTC+0 në dimër, UTC+1 në verë). Para se të bashkohen, ETL-ja (N3/N4) e kthen kohën e konsumit në UTC (seksioni 4.4).
