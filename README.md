`adb_files` and `local_files` are async functions and can scan concurrently:

```python
import asyncio
from pathlib import Path

from adbclone.io import Adb, local_files


async def scan():
    adb = Adb()
    return await asyncio.gather(
        adb.list_files("/sdcard/source"),
        local_files(Path("destination")),
    )
```

Both functions run blocking operations in worker threads. Cancelling an await
does not stop a scan or an adb subprocess that is already running.

Use `await copy_files(source, target, files)` from `adbclone.transfer` to copy
the relative names returned by `files_to_copy`. It uses up to five concurrent
`adb pull -a` processes by default; pass `streams` to change the limit. The
destination directories are created as needed. Transfer failures are raised
as an `ExceptionGroup`, and other active transfers are cancelled.

Run `uv run poe tests` to format and lint the code, check types, and run tests.
The individual tasks are `format`, `type`, and `test`. The `format` task
modifies files using Ruff.