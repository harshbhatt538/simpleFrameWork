from pyspark.sql.functions import col, sum, max, lit, when, first, last, year
from pyspark.sql.types import FloatType
from simpel.decorator.log import logger
from pyspark.sql import DataFrame, Window
from simpel.utils.dataframe_utils import DataframeUtils as du


@logger
def select_columns(df: DataFrame, cols: list) -> DataFrame:
    """
    Function to select columns from a dataframe.
    Args:
        df: Dataframe
        cols: list of columns

    Returns: Dataframe
    """
    df = df.select(*cols)

    return df


@logger
def change_inf_to_null(df: DataFrame) -> DataFrame:
    """
    Function to change pandas Nan values to spark null values
    Args:
        df: DataFrame

    Returns: DataFrame
    """
    for col_ in df.columns:
        df = df.withColumn(col_, when(col(col_) == float("inf"), lit(None)).otherwise(col(col_)))

    return df


@logger
def sell_join_sales(df_sellin: DataFrame, df_sales: DataFrame) -> DataFrame:
    """
    Function to join sellin with sales data
    Args:
        df_sellin: sellin data
        df_sales: sales data

    Returns: Dataframe
    """
    df_sellin = df_sellin.join(df_sales.drop('country_code', 'end_dt'), on='sales_id', how='inner')

    return df_sellin


@logger
def sales_join_product(df_sell: DataFrame, df_prod: DataFrame) -> DataFrame:
    """
    Function to join sales data with product data
    Args:
        df_sell: sales data
        df_prod: product data

    Returns: Dataframe
    """
    fact_secondary_sell_in = df_sell.join(df_prod.drop('country_code'), on='prd_id', how='inner')

    fact_secondary_sell_in = (fact_secondary_sell_in
                              .withColumn("parent_sku_cd", col('parent_sku_cd').cast(FloatType()))
                              .withColumn("volume", col('parent_sku_cd') * col('invoice_qty') / 1000)
                              .withColumn("value", col('invoice_qty') * col('purchase_price'))
                              .withColumn("volume_units", col('invoice_qty'))
                              .withColumn("mrp_value", col('mrp') * col('invoice_qty')))

    return fact_secondary_sell_in


@logger
def map_gold_product_id(fact_secondary_sell_in: DataFrame, df_local_products: DataFrame,
                        df_dim_product: DataFrame) -> DataFrame:
    """
    Function to map gold layer product id's
    Args:
        fact_secondary_sell_in: sellin DataFrame
        df_local_products: Local Products Dataframe
        df_dim_product: dim product dataframe

    Returns: Dataframe
    """
    fact_secondary_sell_in = (fact_secondary_sell_in
                              .join(df_local_products.select('prd_id', 'lc_promo').distinct(), 'prd_id', 'inner'))
    df_dim_product = df_dim_product.filter(col('product_level') == 'local_ppg')

    fact_secondary_sell_in = (fact_secondary_sell_in
                              .join(df_dim_product.selectExpr('local_ppg as lc_promo', 'product_id').distinct(),
                                    on='lc_promo', how='inner'))

    return fact_secondary_sell_in


@logger
def sellin_renamed_cols(fact_secondary_sell_in: DataFrame) -> DataFrame:
    """
    Function to rename column names
    Args:
        fact_secondary_sell_in: sellin Dataframe

    Returns: DataFrame
    """
    fact_secondary_sell_in = fact_secondary_sell_in \
        .select(col('country_code'),
                col('cust_sales_unit_id').cast('string').alias('customer_id'),
                col('product_id').cast('string').alias('product_id'),
                col('lc_promo'),
                col('invoice_dt').cast('timestamp').alias('invoice_start'),
                col('end_dt').cast('timestamp').alias('invoice_end'),
                col('volume').cast('double'),
                col('value').cast('double').alias('value'),
                col('volume_units').cast('double').alias('volume_units'),
                col('mrp_value').cast('double').alias('mrp_value'))

    return fact_secondary_sell_in


@logger
def aggregate_sellin_data(fact_secondary_sell_in: DataFrame) -> DataFrame:
    """
    Function to aggregate data at customer and product level
    Args:
        fact_secondary_sell_in: sellin data

    Returns: Dataframe
    """

    fact_secondary_sell_in = (fact_secondary_sell_in.filter(col('volume') > 0)
                              .filter(col("value") >= 0)
                              .filter(col("volume_units") >= 0))
    
    fact_secondary_sell_in = fact_secondary_sell_in.groupBy('country_code', 'customer_id',
                                                            'product_id', 'lc_promo', 'invoice_start').agg(
        max(col('invoice_end')).alias('invoice_end'),
        sum('volume').alias('volume'),
        sum('value').alias('value'),
        sum('volume_units').alias('volume_units'),
        sum('mrp_value').alias('mrp_value')
    )
    fact_secondary_sell_in = fact_secondary_sell_in.withColumn('geo_id', lit(103))

    return fact_secondary_sell_in


@logger
def map_distributor_and_customer(df_cust_sales_unit: DataFrame, fact_secondary_sell_in: DataFrame,
                                 dim_customer: DataFrame, dim_intermediary_customer: DataFrame) -> DataFrame:
    """
    Function to map customer and distributor id's
    Args:
        df_cust_sales_unit: Customer Sales Unit Data
        fact_secondary_sell_in: Sellin Data
        dim_customer: Dim customer data
        dim_intermediary_customer: dim intermediary customer data

    Returns: Dataframe
    """
    fact_secondary_sell_in = fact_secondary_sell_in.join(
        df_cust_sales_unit.selectExpr('cust_sales_unit_id as customer_id', 'distrb_id').distinct(),
        on='customer_id', how='inner')

    dim_customer = (dim_customer.filter(col('local_customer_channel').isin(['GT', 'SPT']))
                    .select('customer_id').distinct())
    fact_secondary_sell_in = fact_secondary_sell_in.join(dim_customer, on='customer_id', how='inner')
    fact_secondary_sell_in = du.rename_columns(fact_secondary_sell_in, {"distrb_id": "intermediary_customer_id"})
    fact_secondary_sell_in = (fact_secondary_sell_in
                              .join(dim_intermediary_customer.select('intermediary_customer_id').distinct(),
                                    on='intermediary_customer_id', how='inner'))
    
    return fact_secondary_sell_in


@logger
def calculate_market_price(fact_secondary_sell_in: DataFrame) -> DataFrame:
    """
    Function to calculate market price at intermediary customer, customer, ppg and start date level.
    Args:
        fact_secondary_sell_in: Sellin Data

    Returns: Dataframe
    """
    market_price_df = (fact_secondary_sell_in
                       .groupBy("intermediary_customer_id", "customer_id", "lc_promo", "invoice_start")
                       .agg(sum('volume_units').alias('volume_units'),
                            sum('mrp_value').alias('mrp_value')))
    market_price_df = (market_price_df.withColumn("market_price", col("mrp_value") / col("volume_units"))
                       .select("intermediary_customer_id", "customer_id", "lc_promo", "invoice_start", "market_price"))

    window_bfill = (Window.partitionBy("intermediary_customer_id", "customer_id", "lc_promo")
                    .orderBy("invoice_start").rowsBetween(0, Window.unboundedFollowing))
    window_ffill = (Window.partitionBy("intermediary_customer_id", "customer_id", "lc_promo")
                    .orderBy("invoice_start").rowsBetween(Window.unboundedPreceding, 0))

    market_price_df = market_price_df.withColumn("market_price", first("market_price", ignorenulls=True)
                                                 .over(window_bfill))
    market_price_df = market_price_df.withColumn("market_price", last("market_price", ignorenulls=True)
                                                 .over(window_ffill))

    fact_secondary_sell_in = (fact_secondary_sell_in
                              .join(market_price_df, on=["intermediary_customer_id", "customer_id",
                                                         "lc_promo", "invoice_start"], how="left")
                              .select("geo_id", "customer_id", "intermediary_customer_id", "product_id",
                                      "invoice_start", "invoice_end", "volume", "value", "volume_units", "market_price",
                                      "country_code"))

    return fact_secondary_sell_in
