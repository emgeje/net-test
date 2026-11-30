# NetMon – otthoni internetkapcsolat-figyelő

Dockerben futó kis program, ami folyamatosan méri az internetkapcsolatot, rögzíti a
kimaradásokat és lassulásokat, időnként sebességtesztet futtat, és webes felületen
mutatja az eredményt, valamint egy **nyomtatható/PDF-be menthető jelentést** készít,
amit a szolgáltatónak el lehet küldeni.

## Mit mér?

| Mérés | Gyakoriság | Mire jó |
|---|---|---|
| Ping 3 internetes célra (1.1.1.1, 8.8.8.8, 9.9.9.9), célonként 5 csomag | 10 mp-enként | kimaradás, válaszidő, jitter, csomagvesztés |
| Ping a saját routerre (automatikusan felismeri) | 10 mp-enként | **el tudja dönteni, hogy a hiba nálad van-e (router, WiFi, áram) vagy a szolgáltatónál** |
| DNS-feloldás | 10 mp-enként | DNS-hibák („van net, de nem jönnek be az oldalak”) |
| HTTP-lekérés | 10 mp-enként | tényleges elérhetőség |
| Publikus IP-cím | 5 percenként | IP-változás = újracsatlakozás (rövid szakadás jele, akkor is, ha a ping épp nem fogta meg) |
| Sebességteszt (Ookla Speedtest, tartalék: speedtest-cli) | óránként + kézzel + minden 1 percnél hosszabb kimaradás után | le/feltöltési sebesség |

Állapotok: **Rendben**, **Lassú / instabil** (≥5% csomagvesztés vagy ≥100 ms átlagos ping
3 egymást követő ciklusban, vagy DNS/HTTP-hiba), **Nincs internet** (router elérhető, internet nem → szolgáltatói hiba),
**Router nem elérhető** (helyi hiba – ez nem számít bele a szolgáltatói rendelkezésre állásba).

A sebességteszt alatt mért (természetesen megemelkedett) pingeket nem számolja romlásnak.

## Indítás

### A) Fordítás közvetlenül a GitHubról (git nem kell)

Ugyanaz a teljes beállításlista, mint a `docker-compose.yml`-ben, csak az image-et a gépeden fordítja le
a GitHubon lévő forrásból (klónozni nem kell).

```bash
mkdir netmon && cd netmon
curl -fsSLO https://raw.githubusercontent.com/emgeje/net-test/main/docker-compose.git-build.yml
curl -fsSL -o .env https://raw.githubusercontent.com/emgeje/net-test/main/.env.example
nano .env                           # jelszó
nano docker-compose.git-build.yml   # előfizetett / minimális sebességek stb.
docker compose -f docker-compose.git-build.yml up -d --build
```

Frissítés a legújabb verzióra: ugyanez az utolsó parancs újra.

### B) Klónozás és helyi fordítás

```bash
git clone https://github.com/emgeje/net-test.git netmon && cd netmon
cp .env.example .env      # és írd át benne a jelszót!
docker compose up -d --build
```

Felület: **http://<a-gép-IP-címe>:8080** – a böngésző felhasználónevet és jelszót kér (a `.env` fájlban megadottakat).

- **Sebességteszt most** gomb – kézi indítás
- időszak-választó (1 óra … 30 nap), grafikon a pingről/csomagvesztésről (piros sáv = kimaradás, narancs = romlott minőség)
- sebességteszt-grafikon az előfizetett és a minimális sebesség vonalával
- kimaradások és sebességtesztek táblázata, CSV export
- **élő napló** (folyamatosan frissül)
- **Jelentés a szolgáltatónak** – összefoglaló, napi bontás, összes kimaradás és mérés; böngészőből PDF-be menthető

Minden adat a `./data` mappába kerül:
- `netmon.db` – SQLite adatbázis (minden mérés)
- `netmon.log` – szöveges napló, naponta forgatva (`netmon.log.2026-11-29` stb.)

## Beállítások (docker-compose.yml → environment)

| Változó | Alapérték | Leírás |
|---|---|---|
| `SUBSCRIBED_DOWN_MBPS` / `SUBSCRIBED_UP_MBPS` | 0 | előfizetett (hirdetett) sebesség |
| `MIN_DOWN_MBPS` / `MIN_UP_MBPS` | 0 | szerződés szerinti **minimális / garantált** sebesség – a jelentés megszámolja, hány mérés volt ez alatt |
| `PING_TARGETS` | `1.1.1.1,8.8.8.8,9.9.9.9` | ping célok |
| `GATEWAY` | automatikus | router IP, ha a felismerés nem jó |
| `CHECK_INTERVAL` | 10 | mérési ciklus (mp) |
| `SPEEDTEST_INTERVAL_MIN` | 60 | automatikus sebességteszt (perc), 0 = csak kézi |
| `SPEEDTEST_SERVER_ID` | – | fix Speedtest szerver ID (összehasonlíthatóbb mérések; listázás: `docker exec netmon speedtest-ookla -L --accept-license --accept-gdpr`) |
| `SPEEDTEST_ENGINE` | auto | `ookla` / `speedtest-cli` |
| `SPEEDTEST_AFTER_OUTAGE` | 1 | kimaradás után automatikus sebességteszt |
| `SPEEDTEST_MIN_GAP_MIN` | 30 | automatikus tesztek között legalább ennyi perc (a kézi gombra nem vonatkozik) |
| `SPEEDTEST_LIMIT_COOLDOWN_MIN` | 120 | Ookla „Too many requests” után ennyi percig szünetel (ismétlődésnél duplázódik, max. 24 óra) |
| `LATENCY_WARN_MS` / `LOSS_WARN_PCT` | 100 / 5 | „romlott” küszöbök |
| `DEGRADED_AFTER` | 3 | ennyi egymást követő rossz ciklus kell a „romlott” állapothoz |
| `RETENTION_DAYS` | 365 | ennyi napig őrzi a nyers méréseket |
| `LOCATION_NAME` | – | a jelentés fejlécébe (pl. cím) |
| `PORT` | 8080 | webes port |
| `WEB_USER` / `WEB_PASSWORD` | admin / – | belépési adatok (a `.env` fájlban); a compose jelszó nélkül nem indul |

## Milyen sűrűn lehet sebességtesztet futtatni?

Az Ookla Speedtest CLI ingyenes, személyes használatra szól, és nem közli pontosan, mennyi tesztet enged.
Ha túl sűrűn fut, ideiglenesen letiltja a gépet („Limit reached: Too many requests received”).
Ajánlott: **60 percenként** (alapérték), ez naponta 24 mérés, panaszhoz bőven elég. 10–15 perc már tiltást okozhat.

Ha mégis tiltást kap, a NetMon magától kivár (alapból 2 óra, ismétlődésnél hosszabb), addig a tartalék
`speedtest-cli`-vel mér, a mérések között pedig mindig hagy legalább 30 percet (a kézi gombot ez nem korlátozza).
A folyamatos ping ettől független, az mindig fut – a kimaradásokat az rögzíti, nem a sebességteszt.

## Tippek, hogy a mérés bizonyító erejű legyen

1. **Kábelen mérj, ne WiFi-n.** A gép (Raspberry Pi, NAS, mini PC) Ethernet-kábellel legyen a routerre kötve,
   különben a szolgáltató joggal mondja, hogy a WiFi a hibás.
2. **Folyamatosan fusson** (NAS / Raspberry Pi ideális). A jelentés mutatja a „lefedettséget” is, vagyis hogy a figyelő
   mennyi ideig futott – a hiányzó időszakról nincs adat.
3. **Linuxon `network_mode: host`** (alapértelmezett a compose-ban). Windows/Mac Docker Desktopon a host hálózat
   másként működik: ott töröld a `network_mode: host` sort, tedd be a `ports: ["8080:8080"]` sort, és állítsd be
   kézzel a `GATEWAY` értékét a routered IP-jére (pl. 192.168.1.1).
4. **A hivatalos mérés:** Magyarországon panaszhoz az NMHH szélessávmérője (szelessav.net) számít hiteles mérésnek –
   ha a NetMon adatai alapján egyértelmű a probléma, érdemes azzal is mérni (szintén kábelen), és a NetMon
   jelentését kiegészítő bizonyítékként csatolni.
5. **Router naplója:** nézd meg a router / ONT / kábelmodem eseménynaplóját is (PPPoE újracsatlakozás, DOCSIS
   T3/T4 timeout, optikai jelszint). Ha ugyanazokban az időpontokban vannak bejegyzések, mint a NetMon kimaradásai,
   az erős bizonyíték.
6. **Panasz menete:** először írásban a szolgáltatónál (kérj hibajegy-számot), csatold a PDF jelentést és a CSV-ket.
   Ha nem orvosolják, következhet az NMHH / a békéltető testület.
7. **Jelszóvédelem:** a felület HTTP Basic Auth-tal védett, a sikertelen belépéseket naplózza. Mivel sima HTTP-n megy,
   otthoni hálózaton ez bőven elég, de az internetre közvetlenül ne tedd ki; ha kívülről is el akarod érni, használj
   VPN-t (pl. WireGuard, Tailscale) vagy HTTPS-es reverse proxyt. A jelszót később a `.env` átírása után
   `docker compose up -d` paranccsal érvényesítheted.

## Fejlesztés helyben (Docker nélkül)

```bash
pip install -r requirements.txt
DATA_DIR=./data WEB_PASSWORD=titok python app/main.py   # WEB_PASSWORD nélkül jelszó sem kell
```
(Kell hozzá a `ping` parancs; a sebességteszthez a `speedtest-cli` vagy az Ookla CLI `speedtest-ookla` néven.)
