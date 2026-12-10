# Lindenprotokoll 0.4.45

## Statistik-Intervalle
- Neue Presets: letzte 30 Tage und aktueller Monat.
- Option „Intervall für alle Statistiken übernehmen“ synchronisiert Strom, Wasser und Kraftstoff.
- Wärmepumpen-Presets 3/7/14/30 zählen rückwärts ab dem letzten vorhandenen echten Tagesmesswert.

## Wärmepumpen-Datenqualität
- Fehlende Tage zwischen echten Messwerten werden linear interpoliert.
- Vor dem ersten und nach dem letzten echten Messwert wird nicht extrapoliert; diese Tage bleiben fehlend.
- Fehlende und interpolierte Tage werden separat aufgelistet und gezählt.
- Wärmepumpen-Kennzahlen verwenden nur verfügbare Werte; fehlende Tage zählen weder als Null noch im Durchschnittsnenner.
- Gesamtverbrauchsvergleich und Durchschnitt verwenden nur Kalendertage, für die beide Reihen verfügbar sind.
\n## Wärmepumpe: Zeitraum-Ende korrigiert\n- Der Wärmepumpen-Graph endet bei allen Intervallarten am letzten echten Tagesmesswert. Nachlaufende Tage ohne Messwert werden nicht mehr als 0 kWh dargestellt.\n