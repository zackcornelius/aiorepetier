"""Exceptions for the aiorepetier library."""


class RepetierError(Exception):
    """Base exception for all aiorepetier errors."""


class RepetierConnectionError(RepetierError):
    """Raised when connecting to or communicating with Repetier-Server fails."""


class RepetierAuthenticationError(RepetierError):
    """Raised when Repetier-Server rejects the provided API key."""


class RepetierResponseError(RepetierError):
    """Raised when Repetier-Server returns an unexpected or malformed response."""


class RepetierCommandError(RepetierError):
    """Raised when a Repetier-Server command fails or times out."""
