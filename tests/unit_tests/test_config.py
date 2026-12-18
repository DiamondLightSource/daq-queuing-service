from unittest.mock import MagicMock

import pytest

from daq_queuing_service.app.config import (
    AppConfig,
    BlueapiConfig,
    ImpersonationConfig,
    PluginConfig,
)


def test_app_config_raises_error_if_impersonation_enabled_but_no_oidc_config():
    with pytest.raises(ValueError) as exc:
        AppConfig(
            impersonation=ImpersonationConfig(enabled=True),
            oidc=None,
            blueapi=MagicMock(spec=BlueapiConfig),
            plugin=MagicMock(spec=PluginConfig),
        )
    assert (
        "Cannot do impersonation without OIDC config as users will not be authenticated"
        in str(exc.value)
    )
