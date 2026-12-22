import pathlib

import pandas as pd

from depot_risk_assessment.providers._base import register, require_columns, to_holdings


class XtrackersProvider:
    editor_name = "xtrackers"

    def read(self, file_path: pathlib.Path) -> pd.DataFrame:
        df = pd.read_csv(file_path, header="infer", skiprows=3, sep=",")
        return require_columns(df, ["Name", "Weighting"], file_path)

    def normalize(self, df: pd.DataFrame, total_value: float) -> pd.DataFrame:
        columns = {"Weighting": "Gewichtung", "Country": "Standort", "Industry Classification": "Sektor"}
        return to_holdings(df.rename(columns=columns), total_value)


register(XtrackersProvider())
