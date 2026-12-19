"""Who pays for a request, when each caller pays from their own balance."""

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Payer:
    """The caller a request is paid by.

    `account` is the paying backend's own record of the caller, exactly as that backend admitted
    them. Only that backend reads it, so nothing between admission and payment can widen what the
    caller may do.
    """

    id: str
    account: object = field(repr=False)
