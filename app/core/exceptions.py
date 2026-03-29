"""Custom application exceptions with clean HTTP semantics."""


class DocProcessorError(Exception):
    """Base error for all application exceptions."""


class JobNotFoundError(DocProcessorError):
    """Raised when a job_id doesn't exist in the store."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"Job '{job_id}' not found.")
        self.job_id = job_id


class FileTooLargeError(DocProcessorError):
    """Raised when an uploaded file exceeds the configured limit."""

    def __init__(self, size_mb: float, limit_mb: int) -> None:
        super().__init__(f"File size {size_mb:.1f} MB exceeds limit of {limit_mb} MB.")


class UnsupportedFileTypeError(DocProcessorError):
    """Raised for disallowed file extensions."""

    def __init__(self, ext: str, allowed: list[str]) -> None:
        super().__init__(f"Extension '.{ext}' not allowed. Allowed: {allowed}.")
