# Copyright Micha Schoell 2026
"""Copy files from an adb source to a local destination based on time and file size."""

from __future__ import annotations

import asyncio
import sys
from argparse import ArgumentParser
from pathlib import Path

from adbclone.io import Adb
from adbclone.progress import RichProgress
from adbclone.transfer import copy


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

    adb = Adb(device=selection)
    try:
        asyncio.run(copy(adb, args.source, args.target, RichProgress()))
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
