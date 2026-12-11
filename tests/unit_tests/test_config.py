from unittest.mock import MagicMock

import pytest

from daq_queuing_service.app.config import AppConfig, ImpersonationConfig


def test_app_config_raises_error_if_impersonation_enabled_but_no_oidc_config():
    with pytest.raises(ValueError):
        AppConfig(
            impersonation=ImpersonationConfig(enabled=True),
            oidc=None,
            blueapi=MagicMock(),
            plugin=MagicMock(),
        )
