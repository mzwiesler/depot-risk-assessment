import pathlib

import pandas as pd

from depot_risk_assessment.providers._base import cut_par_value, register, require_columns, to_holdings


class InvescoProvider:
    editor_name = "invesco"

    def read(self, file_path: pathlib.Path) -> pd.DataFrame:
        df = pd.read_csv(file_path, header=1, skiprows=4)
        return require_columns(df, ["Full name", "Weight"], file_path)

    def normalize(self, df: pd.DataFrame, total_value: float) -> pd.DataFrame:
        columns = {"Full name": "Name", "Weight": "Gewichtung"}
        return to_holdings(cut_par_value(df.rename(columns=columns)), total_value)


register(InvescoProvider())
