# Kontrata e mesazhit Kafka

Ky dokument përcakton formatin e mesazheve që simulatori dërgon në Kafka dhe që Spark Streaming i lexon. Formati nuk ndryshohet pa u njoftuar të tre anëtarët e ekipit.

---

## 1. Topic-et

| Topic | Particione | Kush shkruan | Kush lexon | Përmbajtja |
|---|---|---|---|---|
| `meter-readings` | 3 | simulatori (A2) | Spark Streaming (A4) | leximet e matësve, sipas kësaj kontrate |
| `meter-readings-invalid` | 1 | Spark Streaming (A4) | (monitorim, debug) | leximet e refuzuara me arsyen (seksioni 5) |

Topic-et krijohen nga shërbimi `kafka-init` në `docker-compose.yml`.

---

## 2. Çelësi i mesazhit

Çelësi është `meter_id` (tekst UTF-8, p.sh. `MT_002`).

Kafka e zgjedh particionin nga hash-i i çelësit, prandaj të gjitha leximet e një matësi shkojnë në të njëjtin particion dhe lexohen me radhën që janë dërguar.

---

## 3. Vlera e mesazhit

Vlera është një objekt JSON i koduar në UTF-8:

```json
{"meter_id": "MT_002", "ts": "2026-11-30T10:15:00Z", "kwh": 1.84, "voltage": 229.6}
```

| Fusha | Tipi JSON | E detyrueshme | Njësia | Kufijtë e vlefshëm |
|---|---|---|---|---|
| `meter_id` | string | po | – | formati `MT_` + 3 shifra; duhet të ekzistojë në tabelën `meters` |
| `ts` | string | po | – | ISO 8601 në UTC me `Z`, me saktësi sekonde (`YYYY-MM-DDTHH:MM:SSZ`); jo më shumë se 5 minuta në të ardhmen |
| `kwh` | number | po | kWh | `0 <= kwh <= 10000`; jo `null`, jo tekst |
| `voltage` | number | jo | V | informative; vlera nominale 230 V ± 10% (207–253 V) |

Kuptimi i fushave:

- **`ts`** është koha e leximit, pra **fundi** i intervalit të matur, si te dataset-i historik (`docs/dataset.md`).
- **`kwh`** është energjia e konsumuar në një **interval 15-minutësh**, në të njëjtën njësi si dataset-i historik pas konvertimit (kW / 4). Kështu leximet në kohë reale krahasohen drejtpërdrejt me të dhënat historike dhe me profilin e matësit.
- **Kufiri 10 000 kWh** për 15 minuta është rreth 13 herë më i lartë se vlera maksimale reale e 50 matësve të zgjedhur në 2013–2014 (738,64 kWh, `MT_043`). Ai kap vetëm vlerat fizikisht të pamundura. Një vlerë e lartë por e mundshme (p.sh. 5–10 herë më shumë se zakonisht) është **e vlefshme**: nuk refuzohet, por kapet si anomali (A6).
- **Toleranca 5 minuta** për `ts` në të ardhmen lejon orët e kompjuterëve që nuk janë plotësisht të sinkronizuara.
- **`voltage`** mund të mungojë ose të jetë `null`; nuk është arsye refuzimi.

Fushat e tjera në JSON injorohen. Kështu një fushë e re mund të shtohet pa prishur konsumatorët ekzistues; shtimi i saj në DB kërkon ndryshim të kontratës.

---

## 4. Shembuj

**I vlefshëm:**

```json
{"meter_id": "MT_002", "ts": "2026-11-30T10:15:00Z", "kwh": 1.84, "voltage": 229.6}
```

**Të pavlefshëm:**

| Mesazhi | Problemi | Arsyeja e refuzimit |
|---|---|---|
| `{"meter_id": "MT_002", "ts": "2026-11-30T10:15:00Z", "kwh": -3.2, "voltage": 229.6}` | `kwh` negativ | `negative_kwh` |
| `{"ts": "2026-11-30T10:15:00Z", "kwh": 1.84, "voltage": 229.6}` | mungon `meter_id` | `missing_field` |
| `{"meter_id": "MT_002", "ts": "2030-01-01T00:00:00Z", "kwh": 1.84, "voltage": 229.6}` | `ts` shumë në të ardhmen | `future_ts` |

---

## 5. Arsyet e refuzimit

Spark Streaming (A4) kontrollon çdo mesazh me këto rregulla, me këtë radhë. Leximi i pavlefshëm ruhet në tabelën `rejected_readings` dhe në topic-un `meter-readings-invalid` me arsyen e parë që gjendet.

| Arsyeja | Kushti |
|---|---|
| `malformed_json` | vlera nuk është JSON i vlefshëm ose nuk është objekt JSON |
| `missing_field` | mungon `meter_id`, `ts` ose `kwh` |
| `null_kwh` | `kwh` është `null` |
| `negative_kwh` | `kwh < 0` |
| `kwh_above_limit` | `kwh > 10000` |
| `future_ts` | `ts` është më shumë se 5 minuta pas kohës së përpunimit |
| `unknown_meter` | `meter_id` nuk ekziston në tabelën `meters` |

Formati i mesazhit në `meter-readings-invalid`:

```json
{"raw_payload": "{\"meter_id\": \"MT_002\", \"ts\": \"2026-11-30T10:15:00Z\", \"kwh\": -3.2}", "reason": "negative_kwh", "received_at": "2026-11-30T10:15:02Z"}
```

`raw_payload` është vlera origjinale si tekst (edhe kur nuk është JSON i vlefshëm), që gabimi të mund të shqyrtohet më vonë.

---

## 6. Gabimet që simulon simulatori

Që validimi (A4) dhe alarmet (A6) të demonstrohen në mënyrë të kontrolluar, simulatori mund t'i kthejë disa lexime në mesazhe të gabuara (`simulator/errors.py`).

| Variabla | Kuptimi | Vlera e paracaktuar |
|---|---|---|
| `ERROR_RATE` | pjesa e leximeve që kthehen në gabim, nga 0 deri në 1 (p.sh. `0.1` = rreth 10%) | `0` (asnjë gabim) |
| `ERROR_TYPES` | llojet e lejuara, të ndara me presje; bosh = të gjitha | bosh |

Për çdo lexim, me probabilitet `ERROR_RATE` zgjidhet rastësisht një nga llojet e lejuara:

| Lloji | Çfarë dërgon simulatori | Çfarë pritet nga Spark Streaming |
|---|---|---|
| `null_kwh` | `"kwh": null` | refuzohet: `null_kwh` |
| `negative_kwh` | `kwh` me shenjë negative | refuzohet: `negative_kwh` |
| `spike` | `kwh` 5–10 herë më i lartë se zakonisht | **i vlefshëm** sipas kontratës (nën 10 000); ruhet dhe krijon alarm anomalie (A6) |
| `unknown_meter` | `"meter_id": "MT_999"` (dataset-i ka vetëm `MT_001` … `MT_370`) | refuzohet: `unknown_meter` |
| `future_ts` | `ts` 2–24 orë në të ardhmen | refuzohet: `future_ts` |
| `malformed_json` | JSON i prerë në mes | refuzohet: `malformed_json` |
| `missing_field` | mungon një nga `meter_id`, `ts`, `kwh` | refuzohet: `missing_field` |
| `duplicate` | i njëjti mesazh i vlefshëm dërgohet dy herë | ruhet një herë; kopja e dytë hiqet nga deduplikimi (`meter_id`, `ts`) |

Çelësi i mesazhit mbetet `meter_id` i matësit që e dërgoi, edhe kur gabimi ndryshon përmbajtjen.

Çdo gabim i injektuar shkruhet në log si objekt JSON, që të krahasohet me leximet që refuzon Spark-u:

```
WARNING simulator: {"event": "error_injected", "type": "negative_kwh", "meter_id": "MT_002", "ts": "2026-11-30T10:15:00Z"}
```

Kur simulatori ndalet, printon numrin e gabimeve për çdo lloj.

