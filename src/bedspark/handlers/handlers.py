from handlers.handler_utils import CompressionLevel, FileSystemChecker, NormalBedQueryKind
from bed_io.bed_io import BedKindError, BedKind, BedLoader

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Generic, Tuple, TypeVar

import typer
import pandas as pd
from pyspark.logger import PySparkLogger
from pyspark.sql.dataframe import DataFrame

T = TypeVar("T")
# TODO: Bind B to some
B = TypeVar("B")

logger = PySparkLogger.getLogger("HandlerLogger")

class AbstractHandler(ABC, Generic[T]):
    @abstractmethod
    def handle(self) -> Generic[T]:
        raise NotImplementedError


class CliArgumentHandler(AbstractHandler):
    """
    Validate cli arguments in this handler seperately
    """
    def __init__(
            self,
            bed: str,
            output: str
            ) -> None:
        self.bed = bed
        self.output = output

    def _validate_str_path(self, path: str, file_system_checker: FileSystemChecker) -> Path:
        """
        Validator to any path
        """
        logger.info(f"Validating Some(str_path) arg from CLI; bed: {path}")
        pathified_str_path = Path(path)

        if not pathified_str_path.resolve().exists():
            raise typer.BadParameter(f"The path: {path} does not exist, please check if it exists")

        if file_system_checker == FileSystemChecker.file and not pathified_str_path.resolve().is_file():
            raise typer.BadParameter(f"The path: {path} is not a file, please check that your path is correct")
    
        if file_system_checker == FileSystemChecker.dir and not pathified_str_path.resolve().is_dir():
            raise typer.BadParameter(f"The path: {path} is not a valid dir or a file, please check that the given path is an existen directory")
    
        return pathified_str_path

    
    def handle(self) -> Tuple[Path, Path]:
        bed_path_checked = self._validate_str_path(self.bed, FileSystemChecker.file)
        output_path_checked = self._validate_str_path(self.output, FileSystemChecker.dir)

        return (bed_path_checked, output_path_checked)


class CompressionHandler(AbstractHandler):
    def __init__(self, input_path: Path | str ) -> None:
        self.input_path = input_path

    def handle(self) -> CompressionLevel:
        if isinstance(self.input_path, Path):
            stringified_path = str(self.input_path)
        elif isinstance(self.input):
            stringified_path = self.input_path

        match compression_level := stringified_path.split(".")[-1]:
            case "gz":
                return CompressionLevel.gz
            case _:
                return CompressionLevel.none


class BedIoHandler(AbstractHandler, Generic[B]):
    def __init__(self, bed: Generic[B]) -> None:
        self.bed = bed
    
    def handle(self) -> DataFrame:
        bed_io = BedLoader(self.bed)
        bed_kind = bed_io.get_bed_kind()
        bed_df = bed_io.load_bed(bed_kind=bed_kind)    
        
        return bed_df
    

class QueryHandler(AbstractHandler):
    def __init__(self,
                df: DataFrame,
                bed_kind: BedKind,
                query: str | NormalBedQueryKind # For now we will leave this as a string
                ) -> None:
        self.df = df
        self.bed_kind = bed_kind
        self.query = query

    def handle(self) -> None:
        pass



def handler_chain(bed_path: str | Path, output_path: str | Path):
    bed_path_checked, output_path_checked = CliArgumentHandler(bed_path, output_path).handle()
    logger.info(f"Checked CLI Arguments:\n BED: {bed_path_checked}\nOUTPUT: {output_path_checked}")
    bed_compression_level = CompressionHandler(bed_path_checked).handle()
    match bed_compression_level:
        case CompressionLevel.gz:
            logger.info(f"For bed: {bed_path_checked}, found compression level: '.gz'")
        case CompressionLevel.none:
            logger.info(f"No compression found for {bed_path_checked}")
    
    bed_io_handler = BedIoHandler(bed_path)
    cur_df = bed_io_handler.handle()
    cur_df.show()
