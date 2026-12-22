import pathlib

import pandas as pd

from depot_risk_assessment.providers._base import cut_par_value, register, require_columns, to_holdings


class HanetfProvider:
    editor_name = "hanetf"

    def read(self, file_path: pathlib.Path) -> pd.DataFrame:
        df = pd.read_csv(file_path, header="infer", skiprows=3)
        return require_columns(df, ["Security Description", "Weight"], file_path)

    def normalize(self, df: pd.DataFrame, total_value: float) -> pd.DataFrame:
        columns = {"Security Description": "Name", "Weight": "Gewichtung", "Exposure Country": "Standort"}
        return to_holdings(cut_par_value(df.rename(columns=columns)), total_value)


register(HanetfProvider())
