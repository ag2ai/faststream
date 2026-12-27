import ssl
from asyncio import AbstractEventLoop
from typing import Literal

from aiokafka.abc import AbstractTokenProvider
from typing_extensions import TypedDict


class AdminClientConnectionParams(TypedDict, total=False):
    """A class to represent the connection parameters for an admin client.

    Attributes:
        bootstrap_servers : Required. The bootstrap servers to connect to.
        loop : Optional. The event loop to use for asynchronous operations.
        client_id : The client ID to use for the connection.
        request_timeout_ms : The timeout for network requests in milliseconds.
        retry_backoff_ms : The backoff time in milliseconds for retrying failed requests.
        metadata_max_age_ms : The maximum age of metadata in milliseconds.
        security_protocol : The security protocol to use for the connection. Must be one of "SSL" or "PLAINTEXT".
        connections_max_idle_ms : The maximum idle time in milliseconds before closing a connection.
        ssl_context : Pre-configured SSLContext for wrapping socket connections.
        sasl_mechanism : The SASL mechanism to use for authentication. Must be one of "PLAIN", "GSSAPI", "SCRAM-SHA-256", "SCRAM-SHA-512", or "OAUTHBEARER".
        sasl_plain_password : The password to use for PLAIN SASL mechanism.
        sasl_plain_username : The username to use for PLAIN SASL mechanism.
        sasl_kerberos_service_name : Service name to include in GSSAPI sasl mechanism handshake.
        sasl_kerberos_domain_name : Kerberos domain name to use in GSSAPI sasl mechanism handshake.
        sasl_oauth_token_provider : OAuthBearer token provider instance.
    """

    bootstrap_servers: str | list[str]
    loop: AbstractEventLoop | None
    client_id: str
    request_timeout_ms: int
    retry_backoff_ms: int
    metadata_max_age_ms: int
    security_protocol: Literal[
        "SSL",
        "PLAINTEXT",
    ]
    connections_max_idle_ms: int
    sasl_mechanism: Literal[
        "PLAIN",
        "GSSAPI",
        "SCRAM-SHA-256",
        "SCRAM-SHA-512",
        "OAUTHBEARER",
    ]
    sasl_plain_password: str
    sasl_plain_username: str
    sasl_kerberos_service_name: str
    sasl_kerberos_domain_name: str
    ssl_context: ssl.SSLContext
    sasl_oauth_token_provider: AbstractTokenProvider


class ConsumerCommonParams(TypedDict, total=False):
    """Consumer connection parameters shared by all supported aiokafka versions.

    Attributes:
        bootstrap_servers : Required. The bootstrap servers to connect to.
        loop : Optional. The event loop to use for asynchronous operations.
        client_id : The client ID to use for the connection.
        group_instance_id : Name of the group instance ID used for static membership (KIP-345).
        request_timeout_ms : The timeout for network requests in milliseconds.
        retry_backoff_ms : The backoff time in milliseconds for retrying failed requests.
        metadata_max_age_ms : The maximum age of metadata in milliseconds.
        security_protocol : The security protocol to use for the connection. Must be one of "SSL" or "PLAINTEXT".
        connections_max_idle_ms : The maximum idle time in milliseconds before closing a connection.
        ssl_context : Pre-configured SSLContext for wrapping socket connections.
        sasl_mechanism : The SASL mechanism to use for authentication. Must be one of "PLAIN", "GSSAPI", "SCRAM-SHA-256", "SCRAM-SHA-512", or "OAUTHBEARER".
        sasl_plain_password : The password to use for PLAIN SASL mechanism.
        sasl_plain_username : The username to use for PLAIN SASL mechanism.
        sasl_kerberos_service_name : Service name to include in GSSAPI sasl mechanism handshake.
        sasl_kerberos_domain_name : Kerberos domain name to use in GSSAPI sasl mechanism handshake.
        sasl_oauth_token_provider : OAuthBearer token provider instance.
    """

    bootstrap_servers: str | list[str]
    group_instance_id: str | None
    loop: AbstractEventLoop | None
    client_id: str
    request_timeout_ms: int
    retry_backoff_ms: int
    metadata_max_age_ms: int
    security_protocol: Literal[
        "SSL",
        "PLAINTEXT",
    ]
    connections_max_idle_ms: int
    sasl_mechanism: Literal[
        "PLAIN",
        "GSSAPI",
        "SCRAM-SHA-256",
        "SCRAM-SHA-512",
        "OAUTHBEARER",
    ]
    sasl_plain_password: str
    sasl_plain_username: str
    sasl_kerberos_service_name: str
    sasl_kerberos_domain_name: str
    ssl_context: ssl.SSLContext
    sasl_oauth_token_provider: AbstractTokenProvider


class ConsumerVersionParams(TypedDict, total=False):
    """Consumer options gated by the installed aiokafka version."""

    api_version: str
    client_rack: str


class ConsumerConnectionParams(ConsumerCommonParams, ConsumerVersionParams, total=False):
    """All connection parameters accepted by a Kafka consumer."""
