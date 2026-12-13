"""Client for a home print service that receives the morning sleep numbers."""

from typing import Any

import dagster as dg
import requests

REQUEST_TIMEOUT_SECONDS = 10
ACCEPTED_STATUS_CODES = (200, 201)


class PrintServiceResource(dg.ConfigurableResource):
    """A home print service reached over HTTP with a bearer token.

    Attributes
    ----------
    url : str
        Base URL of the service. A trailing slash is optional.
    token : str
        Bearer token. Never written to logs or exception text.
    """

    url: str
    token: str

    def post_sleep(self, body: dict[str, Any]) -> int:
        """Send one night's sleep numbers.

        Parameters
        ----------
        body : dict[str, Any]
            JSON-serialisable body for ``POST <url>/v1/sleep``.

        Returns
        -------
        int
            The HTTP status code (200 or 201).

        Raises
        ------
        RuntimeError
            If the service answers with any other status, or cannot be
            reached. The message names the status code only: it never
            contains the token or any value from ``body``.
        """
        endpoint = f"{self.url.rstrip('/')}/v1/sleep"
        try:
            response = requests.post(
                endpoint,
                json=body,
                headers={"Authorization": f"Bearer {self.token}"},
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
        except requests.RequestException as exc:
            # Raised from None: the original text can echo the request URL.
            raise RuntimeError(
                f"Print service request failed ({type(exc).__name__})"
            ) from None
        if response.status_code not in ACCEPTED_STATUS_CODES:
            raise RuntimeError(f"Print service returned HTTP {response.status_code}")
        return response.status_code
