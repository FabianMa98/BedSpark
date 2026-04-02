from enum import StrEnum
from pathlib import Path

import pyspark
from pyspark.logger import PySparkLogger
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import CharType, IntegerType, StringType, StructField, StructType

logger =  PySparkLogger.getLogger("IoLogger")

class BedKind(StrEnum):
    bed = "normal"
    methyl= "methyl"

class BedKindError(Exception):
    pass

class BedLoader: 
    def __init__(
        self,
        input_bed: Path,
        validate: bool = False,
    ) -> None:
        self.input_bed = input_bed

        self._validate = validate
        #self._bed_kind = None

    def get_bed_kind(self) -> BedKind | BedKindError:
        # Get file extension, this makes some assumptions but im fine with that
        match self.input_bed.split(".")[-1]:
            case "bed":
                return BedKind.bed
            case "bedmethyl":
                return BedKind.methyl
            case _:
                raise BedKindError(f"Found unknown bed format {self.input_bed.split(".")[-1]} from path {self.input_bed}")

    
    def _get_schema_from_bed_kind(self, bed_kind: BedKind) -> StructType:
        match bed_kind:
            case BedKind.bed:
                schema = StructType([
                    StructField("chrom", StringType(), False),
                    StructField("chromStart", IntegerType(), False),
                    StructField("chromEnd", IntegerType(), False),
                    StructField("name", StringType(), False),
                    StructField("score", StringType(), False),
                    # This is usually just "." or disregarded at least in bed methyl
                    StructField("strand", StringType(), False),
                    StructField("thickStart", IntegerType(), False),
                    StructField("thickEnd", IntegerType(), False),
                    StructField("color", StringType(), False),
                ])

                return schema
            case BedKind.methyl:
                schema = StructType([
                    StructField("chrom", StringType(), False),
                    StructField("chromStart", IntegerType(), False),
                    StructField("chromEnd", IntegerType(), False),
                    StructField("name", StringType(), False),
                    StructField("score", StringType(), False),
                    # This is usually just "." or disregarded at least in bed methyl
                    StructField("strand", StringType(), False),
                    StructField("thickStart", IntegerType(), False),
                    StructField("thickEnd", IntegerType(), False),
                    StructField("color", StringType(), False),
                    ...
                ])

                return schema
            case _:
                raise ValueError("Invalid BedKind Variant found")
            

    def _get_or_create_bed_db(self):
        ...


    def load_bed(self, bed_kind: BedKind) -> DataFrame:
        """
        TODO: Figure out what to exactly implement here and what comes out
        """
        from cli.cli import spark

        logger.info(f"Trying to load normal bed file from {self.input_bed}")

        schema = self._get_schema_from_bed_kind(bed_kind)
        # Sinced_ we do not have any other tables like delta table, a csv wit delim \t should suffice
        df =  (
            spark.read
            .option("header", "false")
            .option("delimiter", "\t")
            .schema(schema)
            .csv(self.input_bed)
        )

        if self._validate:
            self._validate_bed_fields(df, bed_kind)

        return df
    
    def _validate_bed_fields(self, df: pyspark.sql.DataFrame, bed_kind: BedKind) -> bool:
        """
        OPTIONAL: after loading a bed field should be validated, as we do not know whether a user has given at least somewhat sensible inputs
        Especially a color mishap should be caught earlier.
        """
        ...
        # TODO: Write proper vlaidation for some fields

        


