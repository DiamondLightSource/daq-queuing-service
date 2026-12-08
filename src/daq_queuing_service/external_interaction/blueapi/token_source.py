import os

import requests

from daq_queuing_service.log import LOGGER


class UDCTokenSource:
    """Implements 'get_valid_access_token' to get a token using a sealed secret."""

    def __init__(
        self,
        fedid_to_impersonate: str | None = None,
        secret_variable_name: str = "UDC_SECRET",
        client_id_variable_name: str = "UDC_CLIENT_ID",
    ):
        self._secret_variable_name = secret_variable_name
        self._client_id_variable_name = client_id_variable_name
        self._fedid = fedid_to_impersonate

    def get_valid_access_token(self) -> str:
        token_url = (
            "https://identity.diamond.ac.uk/realms/dls/protocol/openid-connect/token"
        )

        client_id = os.environ.get(self._client_id_variable_name)
        client_secret = os.environ.get(self._secret_variable_name)

        if not client_secret:
            LOGGER.debug("No UDC secret found")
            return ""
        if not client_id:
            LOGGER.debug("No UDC client ID found")
            return ""

        LOGGER.debug("Found UDC secret")

        post_data = {
            "client_id": client_id,
            "client_secret": client_secret,
            "grant_type": "client_credentials",
        }
        if self._fedid:
            post_data["impersonate-fedid"] = self._fedid

        response = requests.post(token_url, data=post_data)
        response.raise_for_status()
        token = response.json().get("access_token")
        LOGGER.debug("Returning token")
        return token
