# HopOpt - Sörreceptek és Komlópiac Üzleti Intelligencia Rendszer

A projekt kézműves sörök (BrewDog DIY Dog) receptjeit elemzi komlópiaci árak és termésmennyiségek (USDA National Hop Report + Yakima Valley Hops) tükrében, valamint kémiai és aromaprofil alapú komlóhelyettesítési javaslatokat és költségoptimalizációt nyújt.

---

## Futtatás

A projekt forráskódja és konfigurációja a GitHub repository-ban érhető el.

### 1. Adatbázis indítása (Docker)
```
docker compose up -d
```

(PostgreSQL 16 konténer: `localhost:5432`, adatbázis: `hopopt_dwh`, user: `hopopt`, jelszó: `hopopt_password`)

### 2. Python környezet és pipeline futtatása

```
pip install -r requirements.txt
python src/flow.py
pytest tests/
```

### 3. Power BI riport megnyitása
A `report/HopOpt.pbip` projektfájl közvetlenül megnyitható a Power BI Desktopban. A kapcsolat helyi PostgreSQL Import módban olvassa a Gold réteg adatait.

---

## Architektúra

A projektben háromrétegű medallion architektúrát alkalmaztam:
- **Bronze réteg:** Nyers, félstrukturált adatok.
- **Silver réteg:** Adattisztítás, típuskonverziók, entitásfeloldás és 3NF relációs normalizáció után keletkezett adatok.
- **Gold réteg:** Elemzésre és a vizualizációk támogatására tervetett csillagséma.

---

### Bronze réteg

Négy egymást kiegészítő adathalmazra építettem a rendszert:
1. **BrewDog DIY Dog:** >300 kézműves sörrecept JSON formátumban (komlóadagolási időkkel, grammban megadott mennyiségekkel, IBU és ABV értékekkel).
2. **HopDatabase:** >200 komlófajta kémiai profilja (alfa-sav, béta-sav, olajtartalom stb.) és 9 dimenziós aroma-intenzitása (citrus, gyümölcsös, virágos, fűszeres, gyantás/fenyős stb.).
3. **USDA National Hop Report (2021–2025):** Az Egyesült Államok Mezőgazdasági Minisztériumának (USDA NASS) hivatalos éves jelentései a fajtánkénti termésmennyiségekről és termőterületekről.
4. **Yakima Valley Hops:** Valós piaci komlóárak a globális kézműves piac egyik legnagyobb kereskedőjétől.

Először kézzel letöltöttem a BrewDog DIY Dog recepteket, a HopDatabase-t és az USDA reportot.
Hamar kiderült, hogy az USDA report sajnos csak megyékre (State) bontva tartalmazza a komlóárakat, így szükségem volt a negyedik adatforrásra, a Yakima Valley Hops-ra is, ami tartalmaz komlófajta szerinti bontást is.

Az USDA minden év végén (decemberben) publikálja az éves összesített komlópiaci jelentést, így a rendszer időről időre frissíthető az új év adataival. Nemsokára kijön a 2026-os jelentés is.

Miután meghatároztam a végleges adatforrásokat, felmerült, hogy ennyi forrásfájlt későbbi frissítéseknél kényelmetlen lenne manuálisan letölteni és másolgatni. Ezért készítettem egy automatizált adatletöltő modult (`src/pipelines/bronze_ingestion.py`), ami a forrásokból letölti és kicsomagolja az adatokat a `data/bronze/` könyvtárba.

---

### Silver réteg

A nyers adatok feldolgozása és normalizálása során két fő nehézség merült fel:
1. **Mértékegységek és pénznemek heterogenitása:** Az amerikai források birodalmi mértékegységeket (font/lbs, hold/acre) és USD-t használtak, míg a receptek metrikusak (gramm, liter). A feldolgozás során **konverziós konstansokkal** egységesítettem az adatokat metrikus rendszerre (kg, hektár) és euróra (EUR) (2026. október 20-i, 1 USD = 0.92 EUR árfolyammal).
2. **Entitásfeloldás és névelérések (Entity Resolution):** A receptekben, a kémiai adatbázisban és az USDA statisztikákban ugyanaz a komló gyakran más néven szerepel (pl. *"Centennial"* vs. *"Centennial (US)"*, *"Fuggle"* vs. *"Fuggles"*, *"First Gold"* kis- és nagybetűs eltérései). Erre egy tisztító és kanonizáló algoritmust építettem, amely közös `hop_key` azonosítókra képezte le a fajtákat.

A specifikációban is említett adatminőségi teszteket a `tests/` könyvtárban Pytest segítségével valósítottam meg:
- **`test_hop_chemistry_ranges`:** Ellenőrzi, hogy a sav- és olajtartalmak a valós biológiai tartományba esnek (alfa-sav: 0–25%, béta-sav: 0–20%, olaj: 0–10 ml/100g).
- **`test_hop_market_volume_sanity`:** Ellenőrzi, hogy a termésmennyiségek és területek szigorúan pozitívak, a hozam (kg/ha) pedig reális határokon belül mozog.
- **`test_recipe_hop_amounts_positive`:** Minden recept összetevőnél a felhasznált komlómennyiség szigorúan nagyobb mint 0 gramm.

A silver réteg normalizált (3NF) adatait a helyi PostgreSQL adatbázis `silver` sémájába töltjük be (`hops`, `hop_substitutions`, `hop_market`, `recipes`, `recipe_hops`). A pipeline vezérlését a Prefect orchestrator látja el.

---

### Gold réteg

A normalizált adatokból először meghatároztam a két üzleti folyamathoz tartozó ténytáblát és azok szemcsézettségét (grain):
- **fact_beer_cost:** Szemcsézettség: 1 sor = 1 recept egy adott komlóhozzáadása egy adott év piaci árain.  
  *Indoklás:* Ez a finom szemcsézettség szükséges ahhoz, hogy a sörfőző összetevőnként (pl. keserű vs. hidegkomló fázisban) lássa a költséget, és komponensenként szűrhesse az olcsóbb helyettesítő komló megtakarítását és ízkockázatát.
- **fact_hop_market:** *Szemcsézettség: 1 sor = 1 komlófajta termelési és árstatisztikája 1 naptári évben.*  
  *Indoklás:* A mezőgazdasági terméshozamok, területek és piaci árak éves szinten aggregáltak, így a piaci kockázat és volatilitás ezen a szinten elemezhető.

#### Ténytáblák:
- **`fact_beer_cost`:**
  - `amount_g`, `amount_kg`: Felhasznált komlómennyiség az adott fázisban.
  - `hop_price_eur_per_kg`, `substitute_price_eur_per_kg`: Eredeti és helyettesítő komló egységára.
  - `hop_cost_eur`, `substitute_cost_eur`: Számított költségek.
  - `potential_savings_eur`: Elérhető megtakarítás euróban.
  - `flavor_risk_score`: Ízprofil-eltérés kockázati pontszáma (0.0 = tökéletes egyezés, 1.0 = jelentős eltérés).
- **`fact_hop_market`:**
  - `production_mt`, `harvested_ha`, `yield_kg_per_ha`: Termésmennyiség tonnában, terület hektárban és fajlagos hozam.
  - `price_eur_per_kg`: Piaci egységár.
  - `yoy_production_change_pct`, `yoy_price_change_pct`: Éves bázisú termés- és árváltozás százalékban.
  - `price_volatility_5yr`: 5 éves árvolatilitási mutató.

#### Dimenziótáblák:
- **`dim_time`:** Idődimenzió (`year` 2021–2025).
- **`dim_hop`:** Komlótörzs (fajtanév, származási ország, főzési cél: bitter/aroma/dual, alfa/béta savak, 9 aromaintenzitás).
- **`dim_recipe`:** Sörreceptek törzse (receptnév, szlogen, ABV, IBU, 20 literes sarzsméret).
- **`dim_hop_substitution`:** Helyettesítési relációk a forrás- és célkomlók között kémiai hasonlósági pontszámmal (`similarity_score`) és ajánlással (`is_recommended`).

#### Tesztek

A specifikációban is említett adatminőségi tesztek:
- **`test_gold_cost_consistency`:** A recept szintű aggregált komlóköltség pontosan egyezik az összetevők költségeinek összegével.
- **`test_gold_time_range`:** Az idődimenzió fedi a vizsgált 2021–2025-ös éveket.

---

## Vizualizáció

A vizualizációt Power BI Desktopban valósítottam meg (`report/HopOpt.pbip`), amely közvetlenül a PostgreSQL `gold` csillagsémájához kapcsolódik. A projekt egy kezdőoldalból és három specifikus tematikus riportoldalból áll.

---

### Kezdőoldal

A Kezdőoldalon a felhasználó kiválaszthatja a vizsgálni kívánt referenciaévet, valamint kijelölheti egy adott kézműves sörfőzde saját termékportfólióját a receptlistából.

A két szeletelő szinkronizálva van a többi riportoldallal, így az itt kiválasztott sörök és év automatikusan átszűrik az összes részletes kimutatást.

![Kezdőlap](dokumentacio/kezdolap.png)

---

### Költség- és Trend riport

A riport célja a sörreceptek komlóköltségeinek összehasonlítása, a legdrágább receptek azonosítása és a költségeloszlás vizsgálata stílusok és évek szerint.

A felső KPI kártyák az átlagos receptköltséget és a kijelölt receptek összköltségét mutatják, az alsó táblázat pedig összefoglalja a receptek alkoholfokát (ABV), keserűségét (IBU) és komlóköltségét.

![Költség- és Trend Riport](dokumentacio/koltseg.png)

---

### Helyettesítés szimulátor

A riport célja egy kiválasztott sörrecept összetevőnkénti költségelemzése, valamint olcsóbb komlóhelyettesítők szimulációja a megtakarítás és az ízprofil-kockázat figyelembevételével.

A táblázatban megjelennek az egyes forralási és hidegkomlózási lépések, az eredeti komló ára, a rendszer által javasolt helyettesítő komló, valamint a csere esetén elérhető euró megtakarítás és az ízkockázat mértéke. Külön szűrővel komlófajtára is rá lehet szűrni a népszerű vagy drága komlók célzott cseréjéhez.

![Helyettesítés Szimulátor](dokumentacio/helyettesites.png)

---

### Komlópiaci kockázatelemzés

A riport célja a globális komlópiaci trendek és a terménykockázatok felmérése az amerikai termésmennyiségek, termőterületek és árak változásának tükrében.

A középponti szórásdiagram (Scatter chart) a termésmennyiség éves változását (`yoy_production_change_pct`) veti össze az árváltozással (`yoy_price_change_pct`). Azok a komlók, amelyek a bal felső kvadránsba esnek (csökkenő termelés, meredeken emelkedő ár), magas beszerzési kockázatot jelentenek a sörfőzdék számára, és elsődleges jelöltek a Helyettesítés szimulátorban történő kiváltásra.

![Komlópiaci Kockázatelemzés](dokumentacio/kockazat.png)
