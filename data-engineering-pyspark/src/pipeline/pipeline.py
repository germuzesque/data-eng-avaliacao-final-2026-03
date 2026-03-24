from pyspark.sql import SparkSession
from io_utils.data_handler import DataHandler
from processing.transformations import Transformation
import logging

logger = logging.getLogger(__name__)


class Pipeline:
    """
    Encapsula a lógica de execução do pipeline de dados.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.data_handler = DataHandler(self.spark)
        self.transformer = Transformation()

    def run(self, config):
        """
        Executa o pipeline completo: carga, transformação, e salvamento.
        """
        logger.info("Pipeline iniciado...")

        logger.info("Abrindo o dataframe de pagamentos")
        path_pgto = config["paths"]["pagamentos"]
        logger.info(f"Obtido o path de pagamentos: {path_pgto}")
        pgto_df = self.data_handler.load_pgto(path=path_pgto)
        pgto_df.show(5, truncate=False)

        logger.info("Abrindo o dataframe de pedidos")
        path_pedidos = config["paths"]["pedidos"]
        compression_pedidos = config["file_options"]["pedidos_csv"]["compression"]
        header_pedidos = config["file_options"]["pedidos_csv"]["header"]
        separator_pedidos = config["file_options"]["pedidos_csv"]["sep"]

        logger.info(
            f"""
        Obtidos os seguintes parâmetros de pedidos: 
        - path: {path_pedidos}
        - compression: {compression_pedidos}
        - header: {header_pedidos}
        - separator: {separator_pedidos}
        """
        )

        pedidos_df = self.data_handler.load_pedidos(
            path=path_pedidos,
            compression=compression_pedidos,
            header=header_pedidos,
            sep=separator_pedidos,
        )

        logger.info("Filtrando apenas pedidos de 2025 no dataframe de pedidos")
        pedidos_df = self.transformer.filter_pedidos(pedidos_df)
        pedidos_df.show(5, truncate=False)
        
        logger.info("Filtrando apenas pedidos recusados sem fraude no dataframe de pagamentos")
        pgto_df = self.transformer.filter_pgto(pgto_df)
        pgto_df.show(5, truncate=False)

        logger.info("Fazendo a junção dos dataframes")
        relatorio_final = self.transformer.join_pedidos_pgto(
            pedidos_df, pgto_df
        )
        relatorio_final.show(20, truncate=False)

        logger.info("Escrevendo o resultado em parquet")
        path_output = config["paths"]["output"]
        logger.info(f"Obtido o path de saída: {path_output}")
        self.data_handler.write_parquet(
            df=relatorio_final, path=path_output
        )

        logger.info("Pipeline concluído com sucesso!")