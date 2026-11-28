# HopOpt - Sörreceptek és Komlópiac Üzleti Intelligencia Rendszer

A projektem a kézműves sörök (BrewDog DIY Dog) receptjeit elemzi a globális komlópiaci árak és termésmennyiségek (USDA National Hop Report + Yakima Valley Hops) tükrében, valamint kémiai és aromaprofil alapú komlóhelyettesítési szimulációt és költségoptimalizációt nyújt.

## Futtatás

A projekt Githubon érhető el. // ezt majd linkeljük be
[Nagyon röviden, pl. docker parancs futtatható].

## Architektúra

A projektben három rétegű medallion architektúrát alkalmaztam.
A bronz réteg tartalmazza a nyers adatokat.
A silver rétegben 3NF-ben vannak a normalizált adatok.
A gold réteg pedig a ripotokhoz szükséges csillag sémára épül.

### Bronze réteg

Először [ilyen és olyan adatokat] töltöttem le kézzel.
Bár ez jó kiindulási pont volt, hamar kiderült, hogy [erre és arra] nem lesz alkalmas.

További kutakodás után rábukkantam a [valamilyen] adathalmazokra, amelyek [ezért és azért] már lefedték az igényeimet.

Az [ilyen és olyan adathalmaz] minden év végén publikálja a adatokat. Az év vége felé közeledünk, úgyhogy lassan frissülhet is a riport, hogy friss adatokkal szolgáljon a következő év elejére.

Miután meghatároztam a végleges adatforrásokat, felmerült bennem, hogy ennyi fájlt későbbi frissítéseknél kényelmetlen lesz manuálisan letölteni és a megfelelő helyre másolgatni.
Készítettem egy automata adatbetöltő pipeline-t, ami minden forrásból letölti a szükséges friss adatokat.

Az adatokat a data mappa bronze almappájában tároljuk.

### Silver réteg

Az adatok normalizálása során felmerült [max 2 nehézség, amit így és úgy oldottam meg].

A specifikációban részletezett teszteket is megvalósítottam.
- **[a tesztek felsorolása]:** [plusz egy pár szavas konkrétum, ami jelzi, hogy tényleg megcsináltam]

A silver réteg adatait postgresql adatbázisba [erre a helyre] töltjük be.
A job-ok menedzselésére a prefect eszközt alkalmaztam, ami egy egyszerűen tanulható, python alapú eszköz.

### Gold réteg

A normalizált adatokból először meghatároztam a ténytáblákat és azok szemcsézettségét:
- **[táblák]:** [szemcsézettség - és indoklás, hogy miért ekkorát választottam]

Eztán kialakítottam a csillag sémát, amely jelenleg így épül fel:

**Tény táblák:**
- **[tény tábla]:**
    - [oszlopok és 1-6 érdekesebb oszlophoz pár szavas leírás]

**Dimenzió táblák:**
- **[dimenzió tábla]:**
    - [oszlopok és a legérdekesebbekhez leírás]  

**Kapcsoló táblák:**
...

### Vizualizáció

A vizualizációt PowerBI-ban valósítottam meg.
Jelenleg 3 ripot és egy kezdőoldal található benne.

#### Kezdőoldal

A felhasználó kiválaszthatja az éppen releváns évet és a "kézműves sörfőzdéje" szempontjából releváns recepteket.

A slicer-ek szinkronizálnak a többi kimutatással is.

[Kép hivatkozás beillesztése]

#### Költség- és Trend riport

[A riport céljának 1-2 mondatos bemutatása]

[Kép hivatkozás beillesztése]

#### Helyettesítés szimulátor

[A riport céljának 1-2 mondatos bemutatása]

A riportban komlófajtára is lehet szűrni, hogy lehetővé tegyük a kockázatos vagy népszerű komlófajták elemzését a kiválasztott receptekben.

[Kép hivatkozás beillesztése]

#### Komlópiaci elemzés

[A riport céljának 1-2 mondatos bemutatása kitérve arra, hogy hova esnek a kokcázatos komlófajták a diagramon]

[Kép hivatkozás beillesztése]

