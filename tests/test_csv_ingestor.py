import pandas as pd
import pytest

from pipeline_platform.sources.csv_ingestor import CSVIngestor

def test_csv_ingestor_reads_csv(tmp_path):
    csv_file = tmp_path / "sample.csv"
    csv_file.write_text("id,name\n1,Ada\n2,Tobi\n", encoding="utf-8")

    ingestor = CSVIngestor()
    df = ingestor.read(str(csv_file))

    assert list(df.columns) == ["id", "name"]
    assert len(df) == 2
    assert df.iloc[0]["name"] == "Ada"

def test_csv_ingestor_raises_for_missing_file():
    ingestor = CSVIngestor()

    with pytest.raises(FileNotFoundError):
        ingestor.read("missing_file.csv")