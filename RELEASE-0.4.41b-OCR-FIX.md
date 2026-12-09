# Lindenprotokoll 0.4.41b – OCR field mapping fix

- Fixed OCR parsing for Tesseract PSM 11 output that inserts blank lines between detected text blocks.
- Keeps the value immediately preceding each metric label attached to that label.
- Regression-tested against the 08.12.2026 heat-pump screenshot: Stromverbrauch 17.6 kWh, Thermische Energie 83.5 kWh.
- No database schema or stored-data changes.
