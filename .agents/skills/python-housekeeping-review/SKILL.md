---
name: python-housekeeping-review
description: >-
  Führt ein strikt rein lesendes Housekeeping-Review für TradeManager durch
  (Vereinfachung, DRY, Altlasten, Performance, Fehlerbehandlung, Abhängigkeiten,
  Tests, Doku) und liefert ein priorisiertes Backlog mit Befund-IDs (HK-01…).
  Ändert keine Dateien und setzt nichts um. Verwenden für Read-Only-Triage und
  Aufräum-Planung vor /refactor. Nicht verwenden für Gate-Scoring (python-auditor),
  Dead-Code-Umsetzung (/audit-dead-code), Security-Audits (python-security) oder
  akutes Bug-Debugging.
---

> [!IMPORTANT]
> Strikt einhalten: [workspace.md](../../rules/workspace.md), [AGENTS.md](../../AGENTS.md)
> (Step 1: [architecture.md](../../../architecture.md) + [references/architecture.md](../../../references/architecture.md)),
> [python.md](../../rules/python.md) und [concise.md](../../rules/concise.md).

# Python Housekeeping Review (Read-Only)

## Arbeitsmodus (strikt Read-Only)

* **Erlaubt:** Dateien lesen, Code suchen (`rg`, `find`, `wc`), rein lesende Git-Befehle
  (`git status --porcelain`, `git diff`, `git log`) sowie cache- und bytecode-freie
  statische Analyse aus `.venv/bin/`:
  * `.venv/bin/ruff check --no-fix --no-cache <scope>`
  * `.venv/bin/mypy --no-incremental --cache-dir=/dev/null <scope>`
  * `PYTHONDONTWRITEBYTECODE=1 .venv/bin/vulture` *(immer **ohne** Pfadargument aufrufen, damit `[tool.vulture]` aus `pyproject.toml` inkl. `vulture_whitelist.py` und Cross-Module-Aufrufe in `app/` aktiv bleiben; Ausgabe bei Teil-Scope nachträglich filtern)*
  * `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B .agents/skills/python-auditor/scripts/scan_dead_code.py` *(Scope: `app/`)*
  * `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B .agents/skills/architecture-sync/scripts/check_sync.py` *(Scope: `app/` vs. `architecture.md`)*
* **Verboten:**
  * Dateien erstellen, ändern, verschieben, formatieren oder löschen
  * Mutierende Flags (`--fix`, Formatter, Paketinstallationen, Migrationen)
  * Git-Schreiboperationen (Commits, Branches, Resets, Stashes)
  * Ausführen von `pytest`, App-Skripten oder Profilern ohne expliziten Auftrag
* **Fremde Änderungen:** Lokale uncommittete Änderungen bleiben unangetastet.

## Grundprinzipien & TradeManager-Invarianten

1. **Verhalten erhalten:** Bestehendes Verhalten (Rückgabewerte, Seiteneffekte,
   Exceptions, Timing, öffentliche APIs, CLI/Exit-Codes, Env-Vars, Serialisierung,
   relevantes Logging) bleibt Leitlinie. Jede mögliche Verhaltensänderung markieren.
2. **TradeManager-Domänenschutz (unverhandelbar):** Keine Vorschläge, die folgende
   Invarianten aufweichen:
   * `Decimal`-Präzision (niemals `float` für Geld/Preise/Mengen)
   * Functional Core / Imperative Shell-Trennung ([python.md §8](../../rules/python.md))
   * Fail-Closed-Guardrails (Reauth-Wait, Margin-Cushion, BaFin-Cash-Budget,
     `perm_id`-Preservation, SQLite-WAL & `ON UPDATE CASCADE`)
   * `ib_async`-Callbacks & TWS-Order-Attribute (`transmit`, `whatIf`, `ocaGroup`)
   * Änderungen an öffentlichen `app/`-Symbolen erfordern Gate-5-Sync in `architecture.md`
     — diesen Folgeaufwand stets bei Risiko/Aufwand ausweisen.
3. **Messbarkeit statt Bauchgefühl:** Schwellenwerte aus [python.md §3.4 & §9](../../rules/python.md)
   als Single Source of Truth anwenden (keine eigenen Zahlen erfinden). Bewusste
   Ausnahmen in [pyproject.toml](../../../pyproject.toml) (`N802/N803`, `PLC0415`) respektieren.
   Keine neuen Abstraktionen, wenn lokaler Code klarer ist; kein Stil-Rauschen.
   **YAGNI / Single-Process-Realismus:** TradeManager läuft als Single-Process-Bot;
   Architektur- oder Concurrency-Umbauten (z. B. DI für Modul-Locks/Registries) nur bei
   konkretem Schmerz vorschlagen — nicht als rein theoretische Multi-Instanz-Härtung
   mit hohem Verdrahtungs-Boilerplate bewerten.
4. **Belege & Evidenzstufen:** Jeder Befund braucht `Pfad:Zeile`, Symbol und Stufe:
   * **Bestätigt:** direkt durch Code, Config oder Tool-Ausgabe belegt.
   * **Wahrscheinlich:** durch sichtbaren Code nahegelegt, nicht voll verifizierbar.
   * **Zu prüfen:** erfordert Laufzeitwissen, Tests oder externen Kontext.
5. **Dynamische Nutzung prüfen:** Vor jedem Löschvorschlag `getattr`, `importlib`,
   Decorators, `ib_async`-Events, CLI-Einstiegspunkte, `vulture_whitelist.py` und
   Deploy-/Config-Dateien prüfen. Bei Zweifel Status `Zu prüfen`, nicht „löschbar“.
6. **Performance ohne Spekulation:** Keine Speedup-Versprechen ohne Messung. Trennen
   zwischen offensichtlich unnötiger Arbeit, skalierungsabhängigem Potenzial und
   ungemessener Hypothese.
7. **Signal vor Masse:** Max. 10–15 relevante Befunde; wiederkehrende Muster bündeln;
   keine künstlichen Befunde bei sauberen Bereichen.

## Prüfbereiche (6 Kategorien)

1. **Vereinfachung & Kontrollfluss:** Überkomplexe Pfade, unnötige Wrapper, doppelte
   Umwandlungen, Überschreitung der Komplexitäts-/Nesting-Grenzen (`python.md §3.4`),
   Standardbibliothek statt Eigenbau.
2. **DRY & Struktur:** Doppelte Geschäfts-/Validierungs-/Formatierungslogik, überladene
   Module/Funktionen (`python.md §3.4`), mutabler globaler Zustand.
   Nur bei fachlicher Kopplung bündeln; Nachteile benennen.
3. **Ungenutzter Code & Altlasten:** Ungenutzte Imports/Symbole/Konstanten/Module,
   veraltete TODOs/Skripte, Python-Altlasten ggü. Zielversion `py313` (`pyproject.toml`).
4. **Performance & Ressourcen:** Wiederholte Arbeit in Schleifen, redundante
   I/O-/SQLite-Zugriffe, unnötige Materialisierung großer Datenmengen, unpassende
   Datenstrukturen.
5. **Fehlerbehandlung & Schnittstellen:** Zu breite `try`-Blöcke, verschluckte
   Exceptions, inkonsistente Fehlerpfade, API-/CSV-/Env-Var-Kompatibilitätsrisiken.
6. **Abhängigkeiten, Konfiguration, Tests & Doku:** Ungenutzte/redundante Pakete in
   [requirements.txt](../../../requirements.txt) / [requirements-dev.txt](../../../requirements-dev.txt),
   Config-Drift in [pyproject.toml](../../../pyproject.toml), duplizierte Test-Fixtures,
   Doku-Drift ggü. [architecture.md](../../../architecture.md).

## Vorgehen

### Schritt 1: Baseline & Scope bestimmen
* Baseline erfassen: `git status --porcelain` (für das Abschluss-Gate merken).
* Excludes: `.venv/`, `__pycache__/`, `.git/`, `build/`, `dist/`, `.mypy_cache/`,
  `.ruff_cache/`, `.pytest_cache/`, `data/`, `archive/`, DB-Migrationen (nur Kontext).
* **Scope-Regel:**
  * Wurde ein Teilbereich benannt (Paket, Pfad, Diff), nur diesen plus direkte
    Aufrufstellen prüfen.
  * Ohne Angabe gilt **`app/`** als Default-Scope (`tests/` nur gezielt für Referenzen
    oder auf expliziten Wunsch).
  * Umfasst ein angeforderter Scope `> 50` Python-Dateien ohne Teilbereich, zuerst
    kompaktes Paket-Inventar erstellen und Nutzer um Scope-Auswahl bitten (außer bei
    explizitem Vollscan-Auftrag).

### Schritt 2: Statische Vorprüfung & gezieltes Lesen
* Rein lesende CLI-Tools aus `.venv/bin/` gezielt auf den Scope anwenden.
* Jede Tool- oder AST-Meldung gegen den Quellcode verifizieren — nie blind übernehmen
  (insbesondere `elif`-Ketten im Python-AST nicht als tiefe Verschachtelung fehlzählen).
* Zentrale Module, Einstiegspunkte und Hotspots im Kontext lesen.

### Schritt 3: Validieren & Bewerten
* Aufrufstellen, Config und dynamische Nutzung repo-weit prüfen.
* **Test-Blast-Radius prüfen:** Vor der Bewertung von Signatur- oder Helfer-Umbauten
  direkte Treffer in `tests/` zählen (`rg -c "<symbol>" tests/`); Symbole mit stark
  unterschiedlichem Migrationsaufwand nicht in einem Befund bündeln.
* **DRY-Zielort prüfen:** Bei modulübergreifenden Extraktionen ein konkretes,
  zyklenfreies Zielmodul anhand der bestehenden Import-Richtungen benennen.
* Unabhängig bewerten:
  * **Nutzen:** `Hoch` | `Mittel` | `Niedrig`
  * **Risiko:** `Hoch` | `Mittel` | `Niedrig`
  * **Aufwand:** `S` (`< 30 Min`, lokal) | `M` (modulübergreifend) | `L` (architekturrelevant)
* `Hoch`-Nutzen + `Hoch`-Risiko klar kennzeichnen statt herabzustufen.
* Sortierung: Nutzen absteigend, bei gleichem Nutzen Risiko aufsteigend.

### Schritt 4: Bericht erstellen & Abschluss-Gate
* Ausgabe strikt nach [references/report-template.md](./references/report-template.md)
  (kompakt gemäß `concise.md`).
* **Deterministisches Abschluss-Gate vor Ausgabe:**
  1. `git status --porcelain` erneut ausführen — Ausgabe muss **identisch** zur
     Baseline aus Schritt 1 sein (keine geänderten oder neuen Arbeitsverzeichnis-Dateien).
     Cache- und Bytecode-Freiheit wird über die verpflichtenden Flags (`--no-cache`,
     `--cache-dir=/dev/null`, `-B`, `PYTHONDONTWRITEBYTECODE=1`) sichergestellt.
  2. Jede Fundstelle hat `Pfad:Zeile`, Symbol, Evidenzstufe, Risiken & offene Prüfung.
  3. IDs fortlaufend (`HK-01`…max. `HK-15`), keine unbewiesenen Lösch-/Speedup-Aussagen.
