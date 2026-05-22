from typing import Dict 
from pyspark.sql import DataFrame 
from pyspark.sql import functions as F
from simpel.interface.dao import IJobDAO 
from simpel.decorator.log import logger 
 
@logger 
def transform_raw_to_silver_sales(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_RAW_TO_SILVER_SALES") 
   md_dict = job_obj.data_dict 
 
   # Associate 2 adds logic here 
 
   job_obj.logger.info("Completed T_RAW_TO_SILVER_SALES") 
   return md_dict 
 
 
@logger 
def transform_raw_to_silver_customer(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_RAW_TO_SILVER_CUSTOMER") 
   return job_obj.data_dict 
 
 
@logger 
def transform_raw_to_silver_product(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_RAW_TO_SILVER_PRODUCT") 
   return job_obj.data_dict 
 
 
@logger 
def transform_raw_to_silver_promotion(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_RAW_TO_SILVER_PROMOTION") 
   return job_obj.data_dict 
 
 
@logger 
def transform_raw_to_silver_finance(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_RAW_TO_SILVER_FINANCE") 
   return job_obj.data_dict 
 
 
@logger 
def transform_silver_to_gold_sales_kpi(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_SILVER_TO_GOLD_SALES_KPI") 
   return job_obj.data_dict 
 
 
@logger 
def transform_gold_to_semantic(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_GOLD_TO_SEMANTIC") 
   return job_obj.data_dict 
 
 
@logger 
def transform_dq_srm_validation(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]: 
   job_obj.logger.info("Starting T_DQ_SRM_VALIDATION") 
   return job_obj.data_dict 


@logger
def transform_silver_to_gold_srm_eval(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
   job_obj.logger.info(f"Starting T_SILVER_TO_GOLD_SRM_EVAL for {process_date}")
   spark = job_obj.spark

   # ensure target DB
   spark.sql("CREATE DATABASE IF NOT EXISTS mini_srm_gold")

   sales = spark.table("mini_srm_silver.silver_sales").filter(F.col("process_date") == process_date)
   customer = spark.table("mini_srm_silver.silver_customer")
   product = spark.table("mini_srm_silver.silver_product")
   promo = spark.table("mini_srm_silver.silver_promotion")
   finance = spark.table("mini_srm_silver.silver_finance").filter(F.col("process_date") == process_date)

   sales_by_market = (
      sales.groupBy("market", "sales_date", "process_date")
      .agg(
         F.sum("sales_amount").alias("total_sales"),
         F.sum("quantity").alias("total_quantity"),
         F.countDistinct("transaction_id").alias("total_transactions")
      )
   )

   sales_by_product = (
      sales.groupBy("market", "product_id", "process_date")
      .agg(
         F.sum("sales_amount").alias("total_sales"),
         F.sum("quantity").alias("total_quantity"),
         F.countDistinct("transaction_id").alias("total_transactions")
      )
   )

   sales_by_customer = (
      sales.groupBy("market", "customer_id", "process_date")
      .agg(
         F.sum("sales_amount").alias("total_sales"),
         F.sum("quantity").alias("total_quantity"),
         F.countDistinct("transaction_id").alias("total_transactions")
      )
   )

   promo = (
      promo
      .withColumn("start_date", F.to_date("start_date"))
      .withColumn("end_date", F.to_date("end_date"))
      .withColumn("discount_pct", F.col("discount_pct").cast("double"))
   )

   promo_effectiveness = (
      sales.alias("s")
      .join(
         promo.alias("p"),
         (F.col("s.product_id") == F.col("p.product_id")) &
         (F.col("s.customer_id") == F.col("p.customer_id")) &
         (F.col("s.sales_date").between(F.col("p.start_date"), F.col("p.end_date"))) &
         (F.col("s.market") == F.col("p.market")),
         "inner"
      )
      .groupBy(
         F.col("s.market").alias("market"),
         F.col("p.promotion_id"),
         F.col("s.product_id"),
         F.col("s.customer_id"),
         F.col("p.discount_pct"),
         F.col("s.process_date")
      )
      .agg(
         F.sum("s.sales_amount").alias("promo_sales"),
         F.countDistinct("s.transaction_id").alias("total_transactions")
      )
   )

   finance_summary = (
      finance
      .withColumn("gsv", F.col("gsv").cast("double"))
      .withColumn("nsv", F.col("nsv").cast("double"))
      .withColumn("cogs", F.col("cogs").cast("double"))
      .withColumn("trade_spend", F.col("trade_spend").cast("double"))
      .withColumn("gross_margin", F.col("nsv") - F.col("cogs") - F.col("trade_spend"))
      .withColumn(
         "margin_pct",
         F.when(F.col("nsv") != 0, F.col("gross_margin") / F.col("nsv")).otherwise(F.lit(0))
      )
   )

   gold_outputs = {
      "sales_by_market": sales_by_market,
      "sales_by_product": sales_by_product,
      "sales_by_customer": sales_by_customer,
      "promo_effectiveness": promo_effectiveness,
      "finance_summary": finance_summary
   }

   for name, df in gold_outputs.items():
      path = f"/FileStore/srm_eval/gold/{name}"

      (
         df.write
         .mode("overwrite")
         .format("delta")
         .option("path", path)
         .saveAsTable(f"mini_srm_gold.{name}")
      )

      job_obj.logger.info(f"Created mini_srm_gold.{name}")

   job_obj.logger.info(f"Completed T_SILVER_TO_GOLD_SRM_EVAL for {process_date}")
   return job_obj.data_dict