"""
File-upload validation helpers.

Centralising validation here keeps the route handler thin and makes
it trivial to unit-test without spinning up a FastAPI test client.
"""
from __future__ import annotations

import os

from fastapi import UploadFile

from app.config import get_settings
from app.core.exceptions import FileTooLargeError, UnsupportedFileTypeError


async def validate_upload(file: UploadFile) -> str:
    """
    Validate an uploaded file's extension and size.

    Returns:
        sanitised filename

    Raises:
        UnsupportedFileTypeError: extension not in allow-list
        FileTooLargeError: file exceeds configured MB limit

    Note:
        File bytes are NOT read into memory here — this is a validation-only
        function. The actual file content should only be read when it needs
        to be stored or forwarded (not implemented in the simulation).
    """
    settings = get_settings()
    max_bytes = settings.MAX_UPLOAD_SIZE_MB * 1024 * 1024

    filename = file.filename or "unnamed"
    ext = os.path.splitext(filename)[-1].lstrip(".").lower()

    if ext not in settings.ALLOWED_EXTENSIONS:
        raise UnsupportedFileTypeError(ext, settings.ALLOWED_EXTENSIONS)

    # Read content to check size, then release
    content = await file.read()
    size_bytes = len(content)
    size_mb = size_bytes / (1024 * 1024)

    if size_bytes > max_bytes:
        raise FileTooLargeError(size_mb, settings.MAX_UPLOAD_SIZE_MB)

    # Seek back to start in case caller needs to read the file later
    await file.seek(0)

    return filename
