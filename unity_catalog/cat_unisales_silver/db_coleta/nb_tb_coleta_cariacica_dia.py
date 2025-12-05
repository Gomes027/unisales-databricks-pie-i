# Databricks notebook source
# MAGIC %md
# MAGIC # Objetivo
# MAGIC Este notebook tem como objetivo **gerar a tabela Silver Explodida por Dia** da coleta de lixo de Cariacica,
# MAGIC a partir da tabela Silver principal `tb_coleta_cariacica`.
# MAGIC
# MAGIC A camada Silver Explodida é fundamental para:
# MAGIC - facilitar análises por dia da semana,
# MAGIC - permitir filtros diretos (`WHERE ds_dia = 'SEG'`),
# MAGIC - melhorar a interpretação e precisão do Genie,
# MAGIC - habilitar visualizações e métricas por dia da coleta.
# MAGIC
# MAGIC ---
# MAGIC ## Dados de Origem
# MAGIC - **Catálogo**: cat_unisales_silver  
# MAGIC - **Schema**: db_coleta  
# MAGIC - **Tabela**: tb_coleta_cariacica  
# MAGIC
# MAGIC ---
# MAGIC ## Dados de Destino
# MAGIC - **Catálogo**: cat_unisales_silver  
# MAGIC - **Schema**: db_coleta  
# MAGIC - **Tabela**: tb_coleta_cariacica_dia  
# MAGIC
# MAGIC ---
# MAGIC ## Estratégia de Ingestão
# MAGIC - Tipo de carga: `overwrite`
# MAGIC - Escrita Delta otimizada (`optimizeWrite`, `autoCompact`)
# MAGIC - Explode do array `ds_dias_coleta`
# MAGIC - Criação de chave substituta via UUID
# MAGIC - Inclusão de metadados temporais e de auditoria
# MAGIC
# MAGIC ---
# MAGIC ## Transformações Aplicadas
# MAGIC - `explode()` em `ds_dias_coleta`
# MAGIC - Padronização do dia extraído (`ds_dia`)
# MAGIC - Criação do campo `sk_coleta_dia`
# MAGIC - Manutenção de todas as colunas analíticas relevantes
# MAGIC

# COMMAND ----------

# DBTITLE 1,Bibliotecas
import sys, logging
from pyspark.sql import functions as F
from pyspark.sql.functions import current_timestamp

# COMMAND ----------

# DBTITLE 1,Widgets de Configuração
dbutils.widgets.dropdown("modo_save", "overwrite", ["append", "overwrite"], "1. Modo de Save")
modo_save = dbutils.widgets.get("modo_save")

dbutils.widgets.text("catalogo_silver","cat_unisales_silver","2. Catálogo Silver")
catalogo_silver = dbutils.widgets.get("catalogo_silver")

dbutils.widgets.text("schema","db_coleta","3. Schema")
schema = dbutils.widgets.get("schema")

dbutils.widgets.text("tabela_origem","tb_coleta_cariacica","4. Tabela Origem")
tabela_origem = dbutils.widgets.get("tabela_origem")

dbutils.widgets.text("tabela_destino","tb_coleta_cariacica_dia","5. Tabela Destino")
tabela_destino = dbutils.widgets.get("tabela_destino")

table_path = f"{catalogo_silver}.{schema}.{tabela_destino}"

# COMMAND ----------

# DBTITLE 1,Logging
logger = logging.getLogger("tb_coleta_cariacica_dia_silver")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    logger.addHandler(h)

logger.info("Iniciando processamento da Silver Explodida da Coleta...")

# COMMAND ----------

# DBTITLE 1,Leitura da Silver Principal
df_silver = spark.table(f"{catalogo_silver}.{schema}.{tabela_origem}")
logger.info(f"Linhas lidas da Silver principal: {df_silver.count()}")

# COMMAND ----------

# DBTITLE 1,Transformações (Explode por Dia)
df_explode = (
    df_silver
        .withColumn("ds_dia", F.explode("ds_dias_coleta"))
        .withColumn("ds_dia", F.upper(F.trim(F.col("ds_dia"))))
        .withColumn("sk_coleta_dia", F.expr("uuid()"))
        .withColumn("ts_processamento_brt", current_timestamp())
        .select(
            "sk_coleta_dia",
            "nm_bairro",
            "tp_area",
            "nu_freq_semana",
            "ds_dia",
            "tp_turno",
            "ts_processamento_brt"
        )
)

logger.info(f"Linhas após o explode: {df_explode.count()}")

# COMMAND ----------

# DBTITLE 1,Escrita da Tabela Silver Explodida
logger.info(f"Salvando tabela Silver Explodida em {table_path}")

(
    df_explode.write
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
        .format("delta")
        .mode(modo_save)
        .saveAsTable(table_path)
)

logger.info("Tabela Silver Explodida salva com sucesso.")

# COMMAND ----------

# DBTITLE 1,Aplicando Comentários
column_descriptions = {
    "sk_coleta_dia": "Chave substituta única do registro explodido por dia.",
    "nm_bairro": "Nome do bairro padronizado.",
    "tp_area": "Tipo da área: URBANA ou RURAL.",
    "nu_freq_semana": "Quantidade de coletas semanais no bairro.",
    "ds_dia": "Dia da semana explodido: SEG, TER, QUA, QUI, SEX, SAB.",
    "tp_turno": "Turno da coleta: DIA ou NOITE.",
    "ts_processamento_brt": "Timestamp de processamento da camada Silver Explodida."
}

for col, desc in column_descriptions.items():
    spark.sql(f"ALTER TABLE {table_path} ALTER COLUMN {col} COMMENT '{desc}'")

spark.sql(f"""
ALTER TABLE {table_path}
SET TBLPROPERTIES (
    'comentario' = 'Tabela Silver Explodida por Dia contendo uma linha por bairro/dia de coleta. Ideal para análises e para uso no Genie.'
)
""")

logger.info("Comentários aplicados com sucesso.")

# COMMAND ----------

logger.info("Processo Silver Explodido finalizado com sucesso 🚀")
