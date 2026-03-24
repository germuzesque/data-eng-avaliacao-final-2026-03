from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class Transformation:
    """
    Classe que contém as transformações e regras de negócio da aplicação.
    """

    def filter_pedidos(self, pedidos_df: DataFrame) -> DataFrame:
        """Filtra apenas pedidos de 2025 para dataframe de pedidos"""
        return pedidos_df.filter(
            F.date_format(F.col("data_criacao"), 'yyyy-MM-dd') >= '2025-01-01'
        )
        
    def filter_pgto(self, pgto_df: DataFrame) -> DataFrame:
        """Filtra apenas pedidos recusados sem fraude no dataframe de pagamentos"""
        return pgto_df.filter(
            (F.col("status") == False) & (F.col("avaliacao_fraude.fraude") == False)
        )
    
    def join_pedidos_pgto(
        self, pedidos_df: DataFrame, pgto_df: DataFrame
    ) -> DataFrame:
        """Faz a junção entre os DataFrames de pedidos e pagamentos."""
        return pedidos_df.join(
            pgto_df, pgto_df.id_pedido == pedidos_df.id_pedido, "inner"
        ).select(
            pedidos_df.id_pedido,
            pedidos_df.uf,
            pgto_df.forma_pagamento,
            pgto_df.valor_pagamento,
            pedidos_df.data_criacao
        ).orderBy(F.col("uf"), F.col("forma_pagamento"), F.col("data_criacao"))