# Stuhl-Tracker

Überwacht den Bestand des [Esszimmerstuhls BREUM](https://jysk.de/esszimmer/esszimmerstuhle/esszimmerstuhl-breum-white-stoff-naturl-eichenfarbe) in allen JYSK-Filialen im Umkreis von 100 km um Berlin und im Onlineshop. Sobald er irgendwo wieder verfügbar ist, kommt eine Nachricht per [NTFY](https://ntfy.sh).

- GitHub Actions prüft alle 5 Minuten ([check.yml](.github/workflows/check.yml)). GitHub startet geplante Läufe oft verspätet.
- Das Dashboard liegt auf GitHub Pages (`docs/`), der aktuelle Stand im Branch `data`.
- Das NTFY-Thema steht im Secret `NTFY_TOPIC`.

Lokal starten: `python3 tracker.py`, Tests: `python3 test_tracker.py`. Einstellungen wie Artikel, Radius und Mittelpunkt stehen oben in `tracker.py`.

Privates Projekt ohne Verbindung zu JYSK.
