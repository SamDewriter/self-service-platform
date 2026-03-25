from __future__ import annotations

import pandas as pd
import requests


class APIIngestor:
    def read(self, endpoint: str) -> pd.DataFrame:
        response = requests.get(endpoint, timeout=30)
        response.raise_for_status()
        payload = response.json()

        if not isinstance(payload, list):
            raise ValueError("API response must be a JSON array of objects")

        return pd.DataFrame(payload)