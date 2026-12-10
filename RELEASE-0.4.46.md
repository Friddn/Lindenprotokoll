# Lindenprotokoll 0.4.46

## Wärmepumpen-Statistik
- Der Graph verwendet denselben effektiven Zeitraum wie die Wärmepumpen-Kennzahlen.
- Bei rollierenden Intervallen endet die Auswertung am letzten echten Wärmepumpen-Tagesmesswert; spätere Tage ohne Messwert werden nicht angezeigt.
- Ein Hinweis erklärt, warum das Ende des Wärmepumpen-Zeitraums von anderen Statistiken abweichen kann.
- Das Monatsintervall wird auch für die Wärmepumpen-Auswertung korrekt am letzten echten Messwert ausgerichtet.

## Statistik-Intervalle
- Ergänzte Presets „Letzte 30 Tage“ und „Aktueller Monat“ für Strom, Wasser und Kraftstoff.
- Die Option „Intervall für alle Statistiken übernehmen“ synchronisiert die Auswahl aus Strom mit Wasser und Kraftstoff. „Alle“ wird nicht automatisch übertragen.

## Datenqualität
- Die bisherigen Regeln für interpolierte und fehlende Wärmepumpenwerte bleiben erhalten: Interpolation nur zwischen echten Messwerten; keine Extrapolation nach vorne oder hinten.
