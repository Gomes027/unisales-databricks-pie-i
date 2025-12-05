# Databricks notebook source
# MAGIC %md
# MAGIC # Objetivo
# MAGIC Este notebook tem como objetivo **processar a tabela de Coleta de Lixo de Cariacica** na **camada Silver**, 
# MAGIC utilizando como fonte a tabela RAW/Semi-bronze já carregada no catálogo da Unisales.  
# MAGIC
# MAGIC A camada Silver padroniza o dataset para uso analítico e consumo posterior pelo **Genie**, aplicando:
# MAGIC - limpeza e normalização de campos,
# MAGIC - padronização snake_case,
# MAGIC - criação de colunas de apoio,
# MAGIC - enriquecimento com datas e chaves substitutas.
# MAGIC
# MAGIC ---
# MAGIC ## Dados de Origem
# MAGIC - **Catálogo**: `cat_unisales_bronze`
# MAGIC - **Schema**: `db_coleta`
# MAGIC - **Tabela**: `tb_coleta_cariacica` (RAW estruturada)
# MAGIC
# MAGIC ---
# MAGIC ## Dados de Destino
# MAGIC - **Catálogo**: `cat_unisales_silver`
# MAGIC - **Schema**: `db_coleta`
# MAGIC - **Tabela**: `tb_coleta_cariacica`
# MAGIC
# MAGIC ---
# MAGIC ## Estratégia de Ingestão
# MAGIC - Tipo de carga: `overwrite`
# MAGIC - Escrita Delta otimizada (`optimizeWrite`, `autoCompact`)
# MAGIC - Normalização:
# MAGIC   - `nm_bairro`: texto padronizado
# MAGIC   - `tp_area`: URBANA/RURAL
# MAGIC   - `nu_freq_semana`: inteiro
# MAGIC   - `ds_dias_coleta`: array padronizado (SEG, TER, QUA, QUI, SEX, SAB)
# MAGIC   - `tp_turno`: DIA/NOITE
# MAGIC - Criação de chave substituta (`sk_coleta_bairro`)
# MAGIC - Inclusão de audit columns (`ts_processamento_brt`)
# MAGIC - Comentários de tabela e colunas para governança e Genie
# MAGIC
# MAGIC ---
# MAGIC ## Transformações Aplicadas
# MAGIC - Normalização textual com `upper()`, `trim()`
# MAGIC - Conversão para array real dos dias da semana
# MAGIC - Conversão da frequência para inteiro
# MAGIC - Coluna `sk_coleta_bairro` via UUID
# MAGIC - Inclusão de metadados de data (ano, mês, semana)
# MAGIC

# COMMAND ----------

# DBTITLE 1,Bibliotecas
import re, sys, logging, unicodedata
from pyspark.sql import Window, DataFrame
from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T
from pyspark.sql.functions import current_timestamp

# COMMAND ----------

# DBTITLE 1,Widgets de Configuração
dbutils.widgets.dropdown("modo_save", "overwrite", ["append", "overwrite"], "1. Modo de Save")
modo_save = dbutils.widgets.get("modo_save")

dbutils.widgets.text("catalogo_bronze","cat_unisales_bronze","2. Catálogo Bronze")
catalogo_bronze = dbutils.widgets.get("catalogo_bronze")

dbutils.widgets.text("catalogo_silver","cat_unisales_silver","3. Catálogo Silver")
catalogo_silver = dbutils.widgets.get("catalogo_silver")

dbutils.widgets.text("schema","db_coleta","4. Schema")
schema = dbutils.widgets.get("schema")

dbutils.widgets.text("tabela_origem","tb_coleta_cariacica","5. Tabela Origem")
tabela_origem = dbutils.widgets.get("tabela_origem")

dbutils.widgets.text("tabela_destino","tb_coleta_cariacica","6. Tabela Destino")
tabela_destino = dbutils.widgets.get("tabela_destino")

table_path = f"{catalogo_silver}.{schema}.{tabela_destino}"

# COMMAND ----------

# DBTITLE 1,Logging
logger = logging.getLogger("tb_coleta_cariacica_silver")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
    logger.addHandler(h)

logger.info("Iniciando processamento da Silver de Coleta...")

# COMMAND ----------

# DBTITLE 1,Leitura da RAW
df_raw = spark.table(f"{catalogo_bronze}.{schema}.{tabela_origem}")
logger.info(f"Linhas lidas da RAW: {df_raw.count()}")

# COMMAND ----------

# DBTITLE 1,Transformações da Silver
df_silver = (
    df_raw
    .withColumn("nm_bairro", F.upper(F.trim(F.col("bairro"))))
    .withColumn("tp_area", F.upper(F.trim(F.col("area"))))
    .withColumn("nu_freq_semana", F.col("frequencia_semana").cast("int"))
    .withColumn(
        "ds_dias_coleta",
        F.split(
            F.regexp_replace(
                F.regexp_replace("dias_coleta", "[\\[\\]\\' ]", ""),
                "\\s+", ""
            ),
            ","
        )
    )
    .withColumn("tp_turno", F.upper(F.trim(F.col("turno"))))
    .withColumn("sk_coleta_bairro", F.expr("uuid()"))
    .withColumn("ts_processamento_brt", F.current_timestamp())
    .withColumn("ano", F.year("ts_processamento_brt"))
    .withColumn("mes", F.month("ts_processamento_brt"))
    .withColumn("semana_ano", F.weekofyear("ts_processamento_brt"))
    .select(
        "sk_coleta_bairro",
        "nm_bairro",
        "tp_area",
        "nu_freq_semana",
        "ds_dias_coleta",
        "tp_turno",
        "ts_processamento_brt",
        "ano",
        "mes",
        "semana_ano"
    )
)

logger.info(f"Linhas após transformação: {df_silver.count()}")

# COMMAND ----------

# DBTITLE 1,Escrita da tabela Silver
logger.info(f"Salvando tabela Silver em {table_path}")

(
    df_silver.write
    .option("delta.autoOptimize.optimizeWrite", "true")
    .option("delta.autoOptimize.autoCompact", "true")
    .format("delta")
    .mode(modo_save)
    .saveAsTable(table_path)
)

logger.info("Tabela Silver salva com sucesso.")

# COMMAND ----------

# DBTITLE 1,Aplicar Comentários (Governança)
column_descriptions = {
    "sk_coleta_bairro": "Chave substituta única para identificação do registro.",
    "nm_bairro": "Nome do bairro padronizado.",
    "tp_area": "Tipo de área: URBANA ou RURAL.",
    "nu_freq_semana": "Quantidade de coletas semanais no bairro.",
    "ds_dias_coleta": "Lista de dias da semana com coleta: SEG, TER, QUA, QUI, SEX, SAB.",
    "tp_turno": "Turno da coleta: DIA ou NOITE.",
    "ts_processamento_brt": "Timestamp de processamento da camada Silver.",
    "ano": "Ano do processamento.",
    "mes": "Mês do processamento.",
    "semana_ano": "Semana do ano."
}

for col, desc in column_descriptions.items():
    spark.sql(f"ALTER TABLE {table_path} ALTER COLUMN {col} COMMENT '{desc}'")

spark.sql(f"""
ALTER TABLE {table_path}
SET TBLPROPERTIES (
    'comentario' = 'Tabela Silver contendo informações limpas e padronizadas de coleta de lixo do município de Cariacica.'
)
""")

logger.info("Comentários aplicados com sucesso.")

# COMMAND ----------

logger.info("Processo finalizado com sucesso 🚀")
