# Copyright Micha Schoell 2026
"""Copy files from an adb source to a local destination based on time and file size."""

from __future__ import annotations

import asyncio
import signal
import sys
from argparse import ArgumentParser
from logging import getLogger
from pathlib import Path

from adbclone.io import Adb
from adbclone.progress import RichProgress
from adbclone.transfer import Interrupted, copy

GRACE_SECONDS = 15.0
logger = getLogger("adbclone")

def main() -> None:
    """Main entry point for the adbclone command line tool."""
    parser = ArgumentParser(
        description="Copy files from an adb source to a local destination based on time and file size."
    )
    parser.add_argument("source", help="The source adb path")
    parser.add_argument("target", type=Path, help="The target local path")
    device = parser.add_mutually_exclusive_group()
    device.add_argument(
        "-d",
        dest="device",
        action="store_const",
        const=("-d",),
        help="use the only USB-connected device",
    )
    device.add_argument(
        "-e",
        dest="device",
        action="store_const",
        const=("-e",),
        help="use the only running emulator",
    )
    device.add_argument(
        "-s", dest="serial", metavar="SERIAL", help="use the device with this serial"
    )
    device.add_argument(
        "-t",
        dest="transport_id",
        metavar="ID",
        help="use the device with this transport id",
    )
    args = parser.parse_args()

    if args.serial:
        selection: tuple[str, ...] = ("-s", args.serial)
    elif args.transport_id:
        selection = ("-t", args.transport_id)
    else:
        selection = args.device or ()

    adb = Adb(cwd=args.source, device=selection)
    try:
        asyncio.run(_run(adb, args.source, args.target))
    except Interrupted as e:
        print(f"Interrupted: {e}")
        sys.exit(130)
    except asyncio.CancelledError:
        print("Interrupted")
        sys.exit(130)
    except Exception as e:  # noqa: BLE001
        logger.exception("Error during copy")
        print(f"Error: {e}")
        
        sys.exit(1)


async def _run(adb: Adb, source: str, target: Path) -> None:
    """Run the copy; the first Ctrl+C stops gracefully, the second cancels."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    main_task = asyncio.current_task()

    def on_sigint(signum: int, frame: object) -> None:
        if stop.is_set():
            if main_task is not None:
                loop.call_soon_threadsafe(main_task.cancel)
            return
        loop.call_soon_threadsafe(stop.set)

    previous = signal.signal(signal.SIGINT, on_sigint)
    try:
        await copy(adb, target, RichProgress(), stop, GRACE_SECONDS)
    finally:
        signal.signal(signal.SIGINT, previous)


if __name__ == "__main__":
    main()
