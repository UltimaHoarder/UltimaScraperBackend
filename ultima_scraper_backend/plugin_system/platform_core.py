"""What the plugin platform's mixins rely on from the assembled platform.

PluginExtensions, PluginInstallations and PluginServices are mixins of
PluginPlatform (platform.py), which provides these stores and methods. Declaring
them here gives the mixins their types; PluginPlatform's own definitions
override the stubs below.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from ..helpers.errors import UnsupportedObjectError

if TYPE_CHECKING:
    from .grants import PluginCapabilityGrantStore
    from .http_transport import HTTPResponse
    from .manifest import PluginManifest
    from .permissions import PluginCapability
    from .postgres_repository import PostgresPluginRepository
    from .registry import PluginRecord, PluginRegistry
    from .repository import PluginRepository
    from .secrets import SecretManager
    from .state_store import PluginStateStore


class HttpRequest(Protocol):
    """One bounded plugin HTTP exchange (see http_transport.default_http_request)."""

    async def __call__(
        self,
        method: str,
        url: str,
        payload: bytes | None,
        headers: dict[str, str],
        *,
        timeout: float = 30.0,
    ) -> HTTPResponse: ...


class PlatformCore:
    repository: PluginRepository
    registry: PluginRegistry
    secrets: SecretManager
    state: PluginStateStore
    capability_grants: PluginCapabilityGrantStore
    plugins_dir: Path
    http_request: HttpRequest
    runtime_started: bool
    _usr_version: str

    def postgres_repository(self) -> PostgresPluginRepository:
        """The repository, for operations that need the PostgreSQL store."""
        from .postgres_repository import PostgresPluginRepository

        if not isinstance(self.repository, PostgresPluginRepository):
            raise UnsupportedObjectError("This plugin operation requires PostgreSQL")
        return self.repository

    # -- provided by PluginPlatform -------------------------------------------
    async def validate_http_target(
        self, manifest: PluginManifest, url: str, *, require_enabled: bool = True
    ) -> None:
        raise NotImplementedError

    def _sync_catalog_from_repository(self) -> None:
        raise NotImplementedError

    def _publish_catalog_change(self) -> None:
        raise NotImplementedError

    def _schedule_runtime_reconcile(self) -> None:
        raise NotImplementedError

    def submit_job(
        self, plugin_id: str, task_type: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        raise NotImplementedError

    def enable_plugin(self, plugin_id: str) -> dict[str, Any]:
        raise NotImplementedError

    def disable_plugin(self, plugin_id: str) -> dict[str, Any]:
        raise NotImplementedError

    def purge_plugin_data(self, plugin_id: str, confirmation: str) -> dict[str, Any]:
        raise NotImplementedError

    def list_plugins(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    def preflight_plugin(self, plugin_id: str) -> dict[str, Any]:
        raise NotImplementedError

    def _plugin_view(self, record: PluginRecord) -> dict[str, Any]:
        raise NotImplementedError

    def has_plugin_capability(self, record: PluginRecord, capability: PluginCapability) -> bool:
        raise NotImplementedError

    def get_state(self, plugin_id: str, key: str) -> Any | None:
        raise NotImplementedError

    def set_state(
        self,
        plugin_id: str,
        key: str,
        value: Any,
        *,
        actor: str = "plugin",
        reason: str = "",
    ) -> None:
        raise NotImplementedError

    def require_enabled(self, plugin_id: str) -> PluginRecord:
        raise NotImplementedError

    def require_known(self, plugin_id: str) -> PluginRecord:
        raise NotImplementedError

    def _write_manifest_atomically(
        self, manifest_path: Path, manifest_data: dict[str, Any]
    ) -> None:
        raise NotImplementedError

    def _init_secrets_for_plugin(self, record: PluginRecord) -> None:
        raise NotImplementedError

    # -- provided by sibling mixins (PluginServices, PluginInstallations) -----
    @staticmethod
    def configuration_schema(manifest: PluginManifest) -> dict[str, Any] | None:
        raise NotImplementedError

    def configuration(self, manifest: PluginManifest) -> dict[str, Any]:
        raise NotImplementedError

    def require_outbound_scope(
        self, plugin_id: str, url: str, *, require_enabled: bool = True
    ) -> None:
        raise NotImplementedError

    def submit_execution(
        self,
        plugin_id: str,
        task_type: str,
        payload: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        raise NotImplementedError

    def is_uninstalled(self, plugin_id: str) -> bool:
        raise NotImplementedError
