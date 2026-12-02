"""The ``btmc`` command, which every other command is under"""

import click
from rich.console import Console

from btmc.cli.fetch import fetch
from btmc.cli.mount import mount
from btmc.cli.zip import zip_
from btmc.config import Config, LogLevel
from btmc.logging import init_logger


@click.group("btmc")
@click.option(
    "-v",
    "--verbose",
    count=True,
    help="Log more: -v for tracker announces and the like, -vv for peers",
)
@click.pass_context
def main(ctx: click.Context, verbose: int) -> None:
    """
    btmc - bittorrent microclient

    Settings are read from btmc.toml in the current directory, if there is one.
    """
    # progress, logs and status go to stderr, so what commands print to stdout can be piped
    console = Console(stderr=True)
    levels = [LogLevel.WARNING, LogLevel.INFO, LogLevel.DEBUG]
    config = Config.from_toml(logging={"level_stderr": levels[min(verbose, len(levels) - 1)]})
    # sets up btmc's logging first, through the console the progress bars are drawn on
    init_logger("cli", config, console=console)
    ctx.obj = console


main.add_command(fetch)
main.add_command(zip_)
main.add_command(mount)
