import logging

from src.tpc_di_spark.load_source.simple_files_loader import load_simple_files
from src.tpc_di_spark.load_source.xml_loader import load_xml_files
from src.tpc_di_spark.load_source.finwire_loader import load_finwire_files

logger = logging.getLogger(__name__)

def source_loader(spark, settings):

    load_simple_files(spark=spark, settings=settings)

    load_xml_files(spark=spark, settings=settings)

    load_finwire_files(spark=spark, settings=settings)

    logger.info("========== Source loading finished ==========")

    return spark
