class EtlError(Exception):
    """Base class for pipeline errors."""


class AuthError(EtlError):
    """Credentials rejected. Never retried."""


class ApiError(EtlError):
    """The source API failed after all retries."""


class SecretError(EtlError):
    """A secret could not be resolved."""
