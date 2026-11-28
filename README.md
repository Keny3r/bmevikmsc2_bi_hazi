# HopOpt - Sörreceptek és Komlópiac Üzleti Intelligencia Rendszer

A projekt a kézműves sörök (BrewDog DIY Dog) receptjeit elemzi a globális komlópiaci árak és termésmennyiségek (USDA National Hop Report + Yakima Valley Hops) tükrében, valamint kémiai és aromaprofil alapú komlóhelyettesítési szimulációt és költségoptimalizációt nyújt.

---

## 1. Architektúra és Technológiák

- **Adatforrások (Bronze):**
  - BrewDog DIY Dog receptgyűjtemény (325 sörrecept JSON)
  - Hop Database (214 komlófajta kémiai sav- és 9D aromaprofilja)
  - USDA National Hop Report 2021–2025 (termésmennyiségek és termőterületek)
  - Yakima Valley Hops piaci árkatalógus (2021–2025 piaci egységárak)
- **Adattárház (DWH):** PostgreSQL (Docker)
  - `silver` séma: normalizált, relációs formára hozott, tisztított köztes táblák
  - `gold` séma: Kimball csillagséma (Star Schema) surrogate key-ekkel
- **ETL & Orchestration:** Python (Pandas, SQLAlchemy) + Prefect
- **Minőségbiztosítás:** Pytest (a specifikáció mind az 5 adatminőségi tesztjével)
- **Megjelenítés:** Power BI Project (`report/HopOpt.pbip`)

---

## 2. Futtatás és Használat

### A) Adatbázis indítása (Docker)
```powershell
docker compose up -d
```
*(PostgreSQL konténer: `localhost:5432`, adatbázis: `hopopt_dwh`, user: `hopopt`, jelszó: `hopopt_password`)*

### B) Teljes ETL Pipeline futtatása (Prefect)
A virtuális környezetből futtatható a teljes Bronze -> Silver -> Tesztek -> Gold -> Tesztek pipeline:
```powershell
.\.venv\Scripts\python.exe src/flow.py
```

Külön-külön rétegenként is futtatható:
```powershell
# Csak Bronze réteg letöltése:
.\.venv\Scripts\python.exe src/pipelines/bronze_ingestion.py

# Csak Silver réteg tisztítása és betöltése:
.\.venv\Scripts\python.exe src/pipelines/silver_transformation.py

# Csak Gold csillagséma építése:
.\.venv\Scripts\python.exe src/pipelines/gold_loading.py
```

### C) Adatminőségi tesztek futtatása
```powershell
.\.venv\Scripts\python.exe -m pytest -v tests/
```

### D) Prefect Dashboard indítása (opcionális felületi követéshez)
```powershell
.\.venv\Scripts\prefect.exe server start
```
*(Böngészőben elérhető: `http://127.0.0.1:4200`)*

---

## 3. Power BI Riport (`report/HopOpt.pbip`)

A `report/HopOpt.pbip` fájl közvetlenül megnyitható Power BI Desktopban:
- **Csatlakozás:** Import mód a helyi PostgreSQL `gold` sémájához (`localhost:5432 / hopopt_dwh`).
- **Első megnyitás:** A felső sávban kattints a **Refresh** (Frissítés) gombra. Ha kéri a hitelesítést:
  - Felhasználónév: `hopopt`
  - Jelszó: `hopopt_password`
  - Titkosítás nélküli kapcsolat jóváhagyása.

### Riportoldalak:
1. **Költség- és Trend Riport:**
   - Sörstílus és év szűrők
   - Átlagos receptköltség KPI kártya
   - Legdrágább receptek rangsora (Bar chart)
   - Receptek alapadatai és költségtáblázata
2. **Helyettesítés Szimulátor:**
   - Dinamikus sörrecept választó
   - Eredeti költség vs. Javasolt megtakarítás KPI kártyák
   - Összetevők költségbontása és komlócserék javaslata (új ár, megtakarítás, ízkockázat)
3. **Komlópiaci Kockázatelemzés:**
   - Év szűrő
   - Termésváltozás (%) vs. Árváltozás (%) szóródása és piaci kockázata (Scatter chart)
   - Komlópiaci termelési, területi és árváltozási statisztikák táblázata
