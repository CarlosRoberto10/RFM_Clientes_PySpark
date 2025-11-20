# 🏗️ PySpark ETL Pipeline: Análise RFM de E-commerce

### 1. Visão Geral do Projeto
Este projeto consiste em um pipeline de Engenharia de Dados desenvolvido com **Apache Spark (PySpark)**. O objetivo foi processar logs brutos de transações de um e-commerce, limpar os dados, aplicar regras de negócio complexas e calcular a matriz **RFM (Recência, Frequência, Monetário)** para segmentação de clientes.

### Dataset: https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci

O resultado final é um Data Lake otimizado em formato **Parquet**, pronto para ser consumido por ferramentas de Dashboards ou modelos de Machine Learning.

### 2. Arquitetura e Tecnologias
* **Linguagem:** Python 3
* **Processamento Distribuído:** PySpark (SparkSQL & DataFrame API)
* **Armazenamento:** Parquet 
* **Ambiente:** Google Colab

### 3. Etapas do Pipeline (ETL)

#### 🔹 1. Extract (Extração)
* Ingestão de dados brutos em formato CSV (`inferSchema=True`).
* Análise exploratória inicial de schema e volumetria.

#### 🔹 2. Transform (Transformação e Limpeza)
Esta foi a etapa mais intensiva do projeto, envolvendo:
* **Data Quality:** Remoção de registros nulos críticos (IDs de clientes) e filtragem de transações negativas (cancelamentos/erros).
* **Type Casting:** Conversão otimizada de tipos de dados para performance do Spark.
* **Window Functions:** Utilização de funções de janela (`Window.partitionBy`) e função `lag` para calcular a diferença de tempo entre compras consecutivas de um mesmo cliente (Análise Temporal).
* **Agregação RFM:** Redução do dataset transacional para uma visão única por cliente:
    * **R**ecency: Dias desde a última compra.
    * **F**requency: Total de compras realizadas.
    * **M**onetary: Valor total gasto.

#### 🔹 3. Load (Carga)
* Armazenamento dos dados processados em formato **Parquet**.
* Utilização do modo `overwrite` para garantir idempotência do pipeline.

### 4. Trecho de Código (Destaque)
O uso de *Window Functions* permitiu analisar o comportamento do cliente ao longo do tempo sem a necessidade de loops custosos:

```python
# Janela particionada por Cliente e ordenada por Data
window_customer = Window.partitionBy("Customer ID").orderBy("InvoiceDate")

# Identificando a data da compra anterior (Lag)
df_lag = df_cleaned.withColumn("Last_Purchase_Date", lag("InvoiceDate").over(window_customer))