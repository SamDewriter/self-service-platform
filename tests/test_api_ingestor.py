from unittest.mock import Mock, patch

from pipeline_platform.sources.api_ingestor import APIIngestor

@patch("pipeline_platform.sources.api_ingestor.requests.get")
def test_api_ingestor_reads_json_array(mock_get):
    mock_response = Mock()
    mock_response.json.return_value = [
        {"id": 1, "name": "Ada"},
        {"id": 2, "name": "Tobi"},
    ]
    mock_response.raise_for_status.return_value = None
    mock_get.return_value = mock_response

    ingestor = APIIngestor()
    df = ingestor.read("https://example.com/api/users")

    assert len(df) == 2
    assert list(df.columns) == ["id", "name"]