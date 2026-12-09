# Lindenprotokoll 0.4.42

## Statistik-Diagramme und Wärmepumpenvergleich
- Datumsbasierte Diagramme erzwingen Tages-Ticks; keine irreführende Stundenachse (12AM, 4AM usw.) mehr.
- Die X-Achse verwendet vollständige Tagesbeschriftungen.
- Wenn der Wärmepumpenverbrauch den interpolierten Gesamtverbrauch übersteigt, wird „Ohne Wärmepumpe“ als Datenlücke dargestellt statt fälschlich auf 0 begrenzt.

## Enthaltene Änderungen
- Alle Statistik-Zeiträume schließen den aktuellen Kalendertag aus.
- Presets für 3, 7 und 14 vollständige Tage.
- Wasser-Statistik-Fix.
- OCR-Fix für Stromverbrauch und thermische Energie.
