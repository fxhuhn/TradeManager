# Python Housekeeping Review — Report Template

> Kompakt gemäß `.agents/rules/concise.md`. Irrelevante Einzelfelder weglassen;
> **Risiko & Verhalten** sowie **Offene Prüfung** niemals weglassen.

```markdown
# Python Housekeeping Review

## Zusammenfassung
* **Geprüfter Scope:** Pfade/Module, Dateianzahl, aktive Excludes
* **Befunde:** Gesamt (Hoch: X | Mittel: Y | Niedrig: Z)
* **Zentrale Chancen & Risiken:** 2–3 Kernaussagen
* **Offene Lücken:** Nicht ausgeführte Prüfungen (z. B. `pytest`, Profiling)

## Vorschläge

### [HK-01] Kurzer Titel
* **Bereich:** Vereinfachung & Kontrollfluss | DRY & Struktur | Ungenutzter Code & Altlasten | Performance & Ressourcen | Fehlerbehandlung & Schnittstellen | Abhängigkeiten, Konfiguration, Tests & Doku
* **Fundstelle:** `pfad/zur/datei.py:Zeile` (`Symbolname`)
* **Status:** Bestätigt | Wahrscheinlich | Zu prüfen
* **Bewertung:** Nutzen: Hoch/Mittel/Niedrig | Risiko: Hoch/Mittel/Niedrig | Aufwand: S/M/L
* **Befund:** Konkrete Beobachtung im Code (inkl. `python.md`-Metrik, falls relevant)
* **Vorschlag:** Konkrete Maßnahme für einen separaten Umsetzungsschritt
* **Nutzen:** Erwarteter Vorteil (bei Performance: betroffene Arbeit + Relevanz)
* **Risiko & Verhalten:** Auswirkungen auf Verhalten, API, `architecture.md`-Sync, Lesbarkeit, Speicher
* **Offene Prüfung:** Was vor einer Umsetzung verifiziert werden muss

## Nicht bestätigte Kandidaten
Auffälligkeiten ohne ausreichende Evidenz inkl. fehlender Prüfinformation (oder „Keine“).

## Geprüfte Bereiche ohne Befund
Nur tatsächlich im Scope geprüfte Bereiche nennen.

## Werkzeuge & nicht ausgeführte Prüfungen
* **Ausgeführt (Read-Only):** Exakter Befehl + Scope
* **Nicht ausgeführt:** Tool/Prüfung + Grund
* **Read-Only-Nachweis:** `git status --porcelain` vor/nach Lauf identisch

## Empfohlene Umsetzungsreihenfolge
Knappe Sequenzierung anhand der Befund-IDs (z. B. risikoarme Quick Wins zuerst, danach verhaltensrelevante Punkte nach Testlauf).
```
