class WorkdayRaasError(Exception):
    """Base exception for tap-workday-raas."""


class WorkdayRaasAuthenticationError(WorkdayRaasError):
    """Raised when OAuth authentication fails (e.g. HTTP 401/403) or token refresh cannot be completed."""


class WorkdayRaasReportChangedError(WorkdayRaasError):
    """Raised when a retried report no longer starts with the rows already sent."""
