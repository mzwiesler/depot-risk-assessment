# What a provider returns: one row per holding of an ETF, Wert in EUR
HOLDING_COLUMNS = ["ISIN", "Emittententicker", "Name", "Sektor", "Standort", "Wert"]
# What the pipeline writes to depot_merged.csv
OUTPUT_COLUMNS = ["Emittententicker", "Name", "Sektor", "Standort", "Wert", "Type"]
