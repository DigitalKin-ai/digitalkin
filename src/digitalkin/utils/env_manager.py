"""Turn a module process's environment into the runtime configuration it needs."""

from argparse import ArgumentParser
from collections.abc import Sized
from typing import ClassVar

from pydantic import AliasChoices, AliasPath, SecretStr
from pydantic_settings import BaseSettings

from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig, ClientCredentials
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.certificate import get_certificate_settings
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.server.server import get_server_settings
from digitalkin.models.settings.utils.channel import Credentials, SecurityMode


class EnvManager:
    """Environment-driven configuration shared by every module.

    A module declares nothing: the SDK reads ``SERVICE_MODE``, the ``CLIENT_*``
    settings and, in secure mode, the ``CERTIFICATE_*`` volumes, then hands the
    resulting :class:`ClientConfig` to the module server and to every remote
    service strategy that did not receive one explicitly.

    The config is built once per process because it reads certificates from
    disk and is requested on every strategy instantiation.
    """

    _client_config: ClassVar[ClientConfig | None] = None

    @classmethod
    def services_mode(cls) -> ServicesMode:
        """Execution mode of the service strategies.

        The ``-d/--dev-mode`` flag wins over ``SERVICE_MODE`` — a module is
        usually launched with the flag — so the server and the servicer agree
        on the mode before the servicer parses its own arguments. An
        unrecognised flag value falls through to the environment and is
        reported by the servicer's own ``choices`` check.

        Returns:
            ``ServicesMode.REMOTE`` in remote mode, else ``ServicesMode.LOCAL``.
        """
        parser = ArgumentParser(add_help=False)
        parser.add_argument("-d", "--dev-mode", dest="services_mode", default=None)
        flag = parser.parse_known_args()[0].services_mode
        if flag is not None:
            try:
                return ServicesMode(str(flag).lower())
            except ValueError:
                pass
        return get_module_settings().services_mode

    @classmethod
    def client_config(cls) -> ClientConfig:
        """Process-wide ``ClientConfig`` built from the environment.

        Host, port, mode, security, compression, channel options and retry
        policy come from ``ClientSettings``. In secure mode the credentials are
        resolved from the services-provider certificate volume unless
        ``CLIENT_CHANNEL_CREDENTIALS__*`` already names them.

        Returns:
            The shared ``ClientConfig`` instance.
        """
        # Bound to EnvManager, not to cls: the config is process-wide, so a
        # module-specific subclass must not build a second one.
        if EnvManager._client_config is not None:
            return EnvManager._client_config

        channel = get_client_settings().channel
        credentials: ClientCredentials | None = None
        if channel.security == SecurityMode.SECURE:
            if channel.credentials is not None and channel.credentials.root_cert_path is not None:
                credentials = ClientCredentials(
                    root_cert_path=channel.credentials.root_cert_path,
                    client_key_path=channel.credentials.key_path,
                    client_cert_path=channel.credentials.cert_path,
                )
            else:
                key, cert, ca = get_certificate_settings().get_client_certificate_paths(mtls=channel.mtls)
                credentials = ClientCredentials(root_cert_path=ca, client_key_path=key, client_cert_path=cert)

        EnvManager._client_config = ClientConfig(credentials=credentials)
        return EnvManager._client_config

    @classmethod
    def server_credentials(cls) -> Credentials:
        """Key, certificate and root CA the module serves with in secure mode.

        Mirrors :meth:`client_config`: ``SERVER_CHANNEL_CREDENTIALS__*`` names
        the files explicitly, otherwise they are read from the
        ``CERTIFICATE_CERT_VOLUME`` directory. The root CA is returned only
        when ``SERVER_CHANNEL_MTLS`` is set, because handing it to gRPC turns
        on client authentication; under mTLS an explicit key pair without an
        explicit root takes the volume's ``ca.crt``.

        Resolved on demand rather than cached: the server reads it once at
        startup.

        Returns:
            The server credentials.
        """
        channel = get_server_settings().channel
        credentials = channel.credentials
        if credentials is None or not (credentials.key_path and credentials.cert_path):
            key, cert, ca = get_certificate_settings().get_server_certificate_paths(mtls=channel.mtls)
            credentials = Credentials(key_path=key, cert_path=cert, root_cert_path=ca)
        elif not channel.mtls and credentials.root_cert_path is not None:
            # TODO(validate): SERVER-ROOT-WITHOUT-MTLS an explicit root CA no longer demands client certificates
            logger.warning(
                "[VALIDATE SERVER-ROOT-WITHOUT-MTLS] SERVER_CHANNEL_MTLS is off: root CA %s dropped, "
                "clients are not authenticated; set SERVER_CHANNEL_MTLS=true to require client certificates",
                credentials.root_cert_path,
            )
            credentials = credentials.model_copy(update={"root_cert_path": None})
        elif channel.mtls and credentials.root_cert_path is None:
            credentials = credentials.model_copy(
                update={"root_cert_path": get_certificate_settings().get_server_ca_path()}
            )
        if channel.mtls:
            # TODO(validate): SERVER-MTLS-FAIL-CLOSED an mTLS server authenticates clients, or refuses to start
            logger.info(
                "[VALIDATE SERVER-MTLS-FAIL-CLOSED] SERVER_CHANNEL_MTLS: clients authenticated against %s",
                credentials.root_cert_path,
            )
        return credentials

    @classmethod
    def variable_name(cls, settings: type[BaseSettings], field_name: str) -> str:
        """Environment variable a settings field is read from, as pydantic-settings reads it.

        The validation alias replaces the prefixed field name (the first choice
        of an ``AliasChoices``, the first key of an ``AliasPath``); the
        serialization ``alias`` is never read. The name keeps its case only in
        a ``case_sensitive`` class.

        Args:
            settings: The settings class declaring the field.
            field_name: The field's attribute name.

        Returns:
            The variable name.
        """
        field = settings.model_fields[field_name]
        name = field.validation_alias
        if not isinstance(name, str | None):
            # TODO(validate): ENV-NAME-ALIAS-CHOICES an AliasChoices or AliasPath field is named by its first variable
            logger.debug("[VALIDATE ENV-NAME-ALIAS-CHOICES] %s.%s: %r", settings.__name__, field_name, name)
            if isinstance(name, AliasChoices):
                name = name.choices[0]
            if isinstance(name, AliasPath):
                name = str(name.path[0])
        if field.alias not in {None, name}:
            # TODO(validate): ENV-NAME-VALIDATION-ALIAS a field with alias and validation_alias is named by the latter
            logger.debug("[VALIDATE ENV-NAME-VALIDATION-ALIAS] %s.%s read as %s", settings.__name__, field_name, name)
        name = name or f"{settings.model_config.get('env_prefix', '')}{field_name}"
        if settings.model_config.get("case_sensitive"):
            # TODO(validate): ENV-NAME-CASE-SENSITIVE a case_sensitive class is named in its exact case
            logger.debug("[VALIDATE ENV-NAME-CASE-SENSITIVE] %s.%s read as %s", settings.__name__, field_name, name)
            return name
        return name.upper()

    @classmethod
    def unset_required(cls, *settings: BaseSettings) -> list[str]:
        """Names of the ``env_required`` variables left empty in the given settings.

        Composed settings (a field holding another ``BaseSettings``) are walked too, each under its own prefix,
        exactly as the template renders them.

        The same marker drives the minimum ``.env`` template, so what the
        template calls required is exactly what a module refuses to boot without.

        Args:
            settings: Settings instances to inspect.

        Returns:
            The environment variable names whose value is empty: ``None``, or an empty string or collection.
        """
        missing: list[str] = []
        for instance in settings:
            fields = type(instance).model_fields
            for field_name, value in instance:
                if isinstance(value, BaseSettings):
                    # Composed settings carry their own prefix, as the template renders them under their own class.
                    # TODO(validate): ENV-UNSET-REQUIRED-NESTED unset_required reports what .env.minimum lists
                    logger.debug(
                        "[VALIDATE ENV-UNSET-REQUIRED-NESTED] descending into %s.%s",
                        type(instance).__name__,
                        field_name,
                    )
                    missing += cls.unset_required(value)
                    continue
                extra = fields[field_name].json_schema_extra
                if not isinstance(extra, dict) or not extra.get("env_required"):
                    continue
                secret = value.get_secret_value() if isinstance(value, SecretStr) else value
                if secret is None or (isinstance(secret, Sized) and not secret):
                    missing.append(cls.variable_name(type(instance), field_name))
                elif not secret:
                    # TODO(validate): ENV-REQUIRED-FALSY-SET a required variable set to 0 or false lets the module boot
                    logger.info(
                        "[VALIDATE ENV-REQUIRED-FALSY-SET] %s.%s=%r counts as set",
                        type(instance).__name__,
                        field_name,
                        secret,
                    )
        return missing

    @classmethod
    def reset(cls) -> None:
        """Drop the cached ``ClientConfig``. Tests must call this after mutating env."""
        EnvManager._client_config = None
