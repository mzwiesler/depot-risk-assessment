"""The only place that sends HTTP requests to a provider."""

import requests

from depot_risk_assessment.errors import DownloadError


def fetch(url: str, json: dict | None = None, headers: dict[str, str] | None = None) -> bytes:
    """GET the url, or POST json to it, and return the answer."""
    try:
        response = requests.request("POST" if json else "GET", url, json=json, headers=headers, timeout=60)
        response.raise_for_status()
    except requests.HTTPError as e:
        raise DownloadError(f"the site answered {e.response.status_code} {e.response.reason}") from e
    except requests.RequestException as e:
        raise DownloadError(f"request failed: {e}") from e
    return response.content
