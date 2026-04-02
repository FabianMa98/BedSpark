from enum import Enum, StrEnum

class CompressionLevel(Enum):
    gz = "gz"
    none = "none"


class FileSystemChecker(StrEnum):
    file = "file"
    dir = "dir"


class NormalBedQueryKind(StrEnum):
    chrom = "chrom"
    chromStart = "chromStart"
    chromEnd = "chromEnd"
    name = "name"
    score = "score"
    strand = "strand"
    thickStart = "thickStart"
    thickEnd = "thickEnd"
    color = "color"