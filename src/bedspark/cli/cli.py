from handlers.handlers import handler_chain 

from typing import Annotated

import typer
from rich import print
from rich.console import Console
from rich.table import Table
from pyspark.sql import SparkSession


app = typer.Typer()
console = Console()
    
# Init spark session
spark = SparkSession.builder.master("local[*]").appName("BedSpark: fast bed query engine").getOrCreate()


@app.command()
def cli(
        bed: Annotated[str, typer.Argument(help="Bed Input file")],
        output: Annotated[str, typer.Argument(help="Output path to write to"), ],
        db: Annotated[str, typer.Option("--db", "-d", help="path the the db")] = "sql://",

    ) -> None:
    print("[green]RUNNING BEDPSPARK[/green]")
    table = Table("Arguments", "Value")
    table.add_row("bed", bed)
    table.add_row("output", output)
    table.add_row("db", db)
    print(table)
    handler_chain(bed, output)