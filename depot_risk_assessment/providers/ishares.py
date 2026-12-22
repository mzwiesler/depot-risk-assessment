import pathlib

import pandas as pd

from depot_risk_assessment.providers._base import register, require_columns, to_holdings


class ISharesProvider:
    editor_name = "iShares"

    def read(self, file_path: pathlib.Path) -> pd.DataFrame:
        df = pd.read_csv(file_path, header="infer", sep=",", skiprows=2)
        return require_columns(df, ["Name", "Gewichtung (%)"], file_path)

    def normalize(self, df: pd.DataFrame, total_value: float) -> pd.DataFrame:
        df = df.rename(columns={"Gewichtung (%)": "Gewichtung", "Sector": "Sektor"})
        weights = df["Gewichtung"].str.replace("%", "").str.replace(",", ".").astype(float)
        return to_holdings(df.assign(Gewichtung=weights), total_value)


register(ISharesProvider())
