import pathlib

import pandas as pd

from depot_risk_assessment.providers._base import register, require_columns, to_holdings


class AmundiProvider:
    editor_name = "amundi"

    def read(self, file_path: pathlib.Path) -> pd.DataFrame:
        df = pd.read_csv(file_path, header="infer", skiprows=19, sep=",")
        df = require_columns(df, ["Name", "Gewichtung"], file_path)
        df = df[~df["Gewichtung"].isna()]
        return df

    def normalize(self, df: pd.DataFrame, total_value: float) -> pd.DataFrame:
        df = df.assign(Name=df["Name"].fillna(df["Anlageklasse"])).rename(columns={"Land": "Standort"})
        return to_holdings(df, total_value)


register(AmundiProvider())
