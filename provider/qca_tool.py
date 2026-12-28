"""Provider credential validation for the QCA tool."""

from typing import Any

from dify_plugin import ToolProvider
from dify_plugin.errors.tool import ToolProviderCredentialValidationError
from pydantic import ValidationError

from lib.credentials import QcaCredentials


class QcaToolProvider(ToolProvider):
    def _validate_credentials(self, credentials: dict[str, Any]) -> None:
        """Parse once through the typed model, with no network call.

        Validation stays local because a probe has to pick a session
        namespace and the two modes do not share one. Identities and
        templates live under ``forward`` only, so probing an identity list
        ties provider setup to a Forward entitlement a Managed-only tenant
        may not hold, and the provider then refuses to save for a mode it
        supports. The PAT is proven on the first node run instead, where the
        node's mode says which namespace to address.
        """
        try:
            QcaCredentials.model_validate(dict(credentials))
        except ValidationError as exc:
            fields = ", ".join(str(error["loc"][0]) for error in exc.errors())
            raise ToolProviderCredentialValidationError(
                f"invalid tool credentials: {fields}"
            ) from exc
