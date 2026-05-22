from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, last, rank, dayofweek, lit, expr, udf, explode, datediff, when, row_number, \
    min as min_, first, sequence, sum as sum_, to_date, round as round_, sum,current_date,year
from datetime import timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import LongType


from pyspark.sql.types import ArrayType, DateType, StructField, StringType, Row, StructType, DoubleType
from simpel.decorator.log import logger


@logger
def convert_long_to_str(df: DataFrame, col_: col) -> DataFrame:
    """
    Function to change a long type column to string type
    Args:
        df: DataFrame
        col_: column name

    Returns: DataFrame

    """
    df = df.withColumn(col_, col(col_).cast('string'))

    return df


@logger
def product_au_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product au

    df: DataFrame

    Returns: DataFrame

    """
    df = df.select(
        col("product_id"),  # Leave product_id as string
        col("global_product_code").cast("string"),
        col("global_product_description").cast("string"),
        col("global_manufacturer").cast("string"),
        col("global_brand").cast("string"),
        col("global_brand_tech").cast("string"),
        col("global_sub_brand").cast("string"),
        col("global_segment").cast("string"),
        col("global_animal_type").cast("string"),
        col("global_portfolio").cast("string"),
        col("global_type").cast("string"),
        col("global_price_segment").cast("string"),
        col("global_pack_size").cast("string"),
        col("global_pack_type").cast("string"),
        col("global_pack_format").cast("string"),
        col("global_flavour").cast("string"),
        col("global_ppg_code").cast("string"),
        col("global_weight").cast("string"),
        col("global_uom").cast("string"),
        col("global_size").cast("string"),
        col("global_is_competitor").cast("string"),
        col("global_parent_product_code").cast("string"),  # Convert integer to string
        col("local_product_code").cast("string"),
        col("local_product_description").cast("string"),
        col("local_ean_upc_code").cast("string"),
        col("local_price_segment").cast("string"),
        col("local_battlefield").cast("string"),
        col("local_pack_type_desc").cast("string"),
        col("local_number_in_pack").cast("string"),
        col("local_pack_format_desc").cast("string"),
        col("local_brand").cast("string"),
        col("local_brand_tech").cast("string"),
        col("local_sub_brand").cast("string"),
        col("local_manufacturer").cast("string"),
        col("local_flavour").cast("string"),  # Convert integer to string
        col("local_category").cast("string"),
        col("local_ppg").cast("string"),
        col("local_animal_type").cast("string"),
        col("local_product_type").cast("string"),
        col("local_ger_price_tier").cast("string"),  # Convert integer to string
        col("local_life_stage").cast("string"),
        col("local_prescription").cast("string"),  # Convert integer to string
        col("local_special_needs").cast("string"),  # Convert integer to string
        col("local_organic").cast("string"),  # Convert integer to string
        col("local_grain_free").cast("string"),  # Convert integer to string
        col("local_pet_size").cast("string"),  # Convert integer to string
        col("local_form").cast("string"),  # Convert integer to string
        col("local_function").cast("string"),  # Convert integer to string
        col("local_natural").cast("string"),  # Convert integer to string
        col("local_scent").cast("string"),  # Convert integer to string
        col("product_level").cast("string"),
        col("kgs_per_unit"),  # Leave this as double (no conversion needed)
        col("geo_id"),  # Leave this as double (no conversion needed)
        col("country_code")
    )

    return df


@logger
def product_uk_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product uk

    df: DataFrame

    Returns: DataFrame

    """
    df = df.select(
        col("product_id"),  # Leave product_id as string
        col("global_product_code").cast("string"),
        col("global_product_description").cast("string"),
        col("global_manufacturer").cast("string"),
        col("global_brand").cast("string"),
        col("global_brand_tech").cast("string"),
        col("global_sub_brand").cast("string"),
        col("global_segment").cast("string"),
        col("global_animal_type").cast("string"),
        col("global_portfolio").cast("string"),
        col("global_type").cast("string"),
        col("global_price_segment").cast("string"),
        col("global_pack_size").cast("string"),
        col("global_pack_type").cast("string"),
        col("global_pack_format").cast("string"),
        col("global_flavour").cast("string"),
        col("global_ppg_code").cast("string"),
        col("global_weight").cast("string"),
        col("global_uom").cast("string"),
        col("global_size").cast("string"),
        col("global_is_competitor").cast("string"),
        col("global_parent_product_code").cast("string"),  # Convert integer to string
        col("local_product_code").cast("string"),
        col("local_product_description").cast("string"),
        col("local_ean_upc_code").cast("string"),
        col("local_price_segment").cast("string"),
        col("local_battlefield").cast("string"),
        col("local_pack_type_desc").cast("string"),
        col("local_number_in_pack").cast("string"),
        col("local_pack_format_desc").cast("string"),
        col("local_brand").cast("string"),
        col("local_brand_tech").cast("string"),
        col("local_sub_brand").cast("string"),
        col("local_manufacturer").cast("string"),
        col("local_flavour").cast("string"),  # Convert integer to string
        col("local_category").cast("string"),
        col("local_ppg").cast("string"),
        col("local_animal_type").cast("string"),
        col("local_product_type").cast("string"),
        col("local_ger_price_tier").cast("string"),  # Convert integer to string
        col("local_life_stage").cast("string"),
        col("local_prescription").cast("string"),  # Convert integer to string
        col("local_special_needs").cast("string"),  # Convert integer to string
        col("local_organic").cast("string"),  # Convert integer to string
        col("local_grain_free").cast("string"),  # Convert integer to string
        col("local_pet_size").cast("string"),  # Convert integer to string
        col("local_form").cast("string"),  # Convert integer to string
        col("local_function").cast("string"),  # Convert integer to string
        col("local_natural").cast("string"),  # Convert integer to string
        col("local_scent").cast("string"),  # Convert integer to string
        col("product_level").cast("string"),
        col("kgs_per_unit"),  # Leave this as double (no conversion needed)
        col("geo_id"),  # Leave this as double (no conversion needed)
        col("country_code")
    )

    return df


@logger
def product_mx_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product mx

    df: DataFrame

    Returns: DataFrame

    """

    if "country_code" not in df.columns:
        df = df.withColumn("country_code", lit("MX"))

        df = df.select(
            col("product_id"),  # Leave product_id as string
            col("global_product_code").cast("string"),
            col("global_product_description").cast("string"),
            col("global_manufacturer").cast("string"),
            col("global_brand").cast("string"),
            col("global_brand_tech").cast("string"),
            col("global_sub_brand").cast("string"),
            col("global_segment").cast("string"),
            col("global_animal_type").cast("string"),
            col("global_portfolio").cast("string"),
            col("global_type").cast("string"),
            col("global_price_segment").cast("string"),
            col("global_pack_size").cast("string"),
            col("global_pack_type").cast("string"),
            col("global_pack_format").cast("string"),
            col("global_flavour").cast("string"),
            col("global_ppg_code").cast("string"),
            col("global_weight").cast("string"),
            col("global_uom").cast("string"),
            col("global_size").cast("string"),
            col("global_is_competitor").cast("string"),
            col("global_parent_product_code").cast("string"),  # Convert integer to string
            col("local_product_code").cast("string"),
            col("local_product_description").cast("string"),
            col("local_ean_upc_code").cast("string"),
            col("local_price_segment").cast("string"),
            col("local_battlefield").cast("string"),
            col("local_pack_type_desc").cast("string"),
            col("local_number_in_pack").cast("string"),
            col("local_pack_format_desc").cast("string"),
            col("local_brand").cast("string"),
            col("local_brand_tech").cast("string"),
            col("local_sub_brand").cast("string"),
            col("local_manufacturer").cast("string"),
            col("local_flavour").cast("string"),  # Convert integer to string
            col("local_category").cast("string"),
            col("local_ppg").cast("string"),
            col("local_animal_type").cast("string"),
            col("local_product_type").cast("string"),
            col("local_ger_price_tier").cast("string"),  # Convert integer to string
            col("local_life_stage").cast("string"),
            col("local_prescription").cast("string"),  # Convert integer to string
            col("local_special_needs").cast("string"),  # Convert integer to string
            col("local_organic").cast("string"),  # Convert integer to string
            col("local_grain_free").cast("string"),  # Convert integer to string
            col("local_pet_size").cast("string"),  # Convert integer to string
            col("local_form").cast("string"),  # Convert integer to string
            col("local_function").cast("string"),  # Convert integer to string
            col("local_natural").cast("string"),  # Convert integer to string
            col("local_scent").cast("string"),  # Convert integer to string
            col("product_level").cast("string"),
            col("kgs_per_unit"),  # Leave this as double (no conversion needed)
            col("geo_id"),
            col("country_code")
        )
    else:

        df = df.select(
            col("product_id"),  # Leave product_id as string
            col("global_product_code").cast("string"),
            col("global_product_description").cast("string"),
            col("global_manufacturer").cast("string"),
            col("global_brand").cast("string"),
            col("global_brand_tech").cast("string"),
            col("global_sub_brand").cast("string"),
            col("global_segment").cast("string"),
            col("global_animal_type").cast("string"),
            col("global_portfolio").cast("string"),
            col("global_type").cast("string"),
            col("global_price_segment").cast("string"),
            col("global_pack_size").cast("string"),
            col("global_pack_type").cast("string"),
            col("global_pack_format").cast("string"),
            col("global_flavour").cast("string"),
            col("global_ppg_code").cast("string"),
            col("global_weight").cast("string"),
            col("global_uom").cast("string"),
            col("global_size").cast("string"),
            col("global_is_competitor").cast("string"),
            col("global_parent_product_code").cast("string"),  # Convert integer to string
            col("local_product_code").cast("string"),
            col("local_product_description").cast("string"),
            col("local_ean_upc_code").cast("string"),
            col("local_price_segment").cast("string"),
            col("local_battlefield").cast("string"),
            col("local_pack_type_desc").cast("string"),
            col("local_number_in_pack").cast("string"),
            col("local_pack_format_desc").cast("string"),
            col("local_brand").cast("string"),
            col("local_brand_tech").cast("string"),
            col("local_sub_brand").cast("string"),
            col("local_manufacturer").cast("string"),
            col("local_flavour").cast("string"),  # Convert integer to string
            col("local_category").cast("string"),
            col("local_ppg").cast("string"),
            col("local_animal_type").cast("string"),
            col("local_product_type").cast("string"),
            col("local_ger_price_tier").cast("string"),  # Convert integer to string
            col("local_life_stage").cast("string"),
            col("local_prescription").cast("string"),  # Convert integer to string
            col("local_special_needs").cast("string"),  # Convert integer to string
            col("local_organic").cast("string"),  # Convert integer to string
            col("local_grain_free").cast("string"),  # Convert integer to string
            col("local_pet_size").cast("string"),  # Convert integer to string
            col("local_form").cast("string"),  # Convert integer to string
            col("local_function").cast("string"),  # Convert integer to string
            col("local_natural").cast("string"),  # Convert integer to string
            col("local_scent").cast("string"),  # Convert integer to string
            col("product_level").cast("string"),
            col("kgs_per_unit"),  # Leave this as double (no conversion needed)
            col("geo_id"),
            col("country_code")
        )

    return df


@logger
def final_own_sales_transformation(own_sales: DataFrame, ssp: DataFrame) -> DataFrame:
    """
    Function to join own sales enriched with ssp calendar
    own_sales: DataFrame
    ssp: DataFrame

    Returns: DataFrame

    """
    join_cond = (
            (own_sales.customer_id == ssp.customer_id) &
            (own_sales.product_id == ssp.product_id) &
            (ssp.start_date <= own_sales.date_start)
    )

    df_joined = (
        own_sales.join(ssp, join_cond, "left")
        # For example, drop the right side's columns we don't need:
        .drop(ssp["customer_id"])
        .drop(ssp["product_id"])
        .drop(ssp["intermediary_customer_id"])
        .drop(ssp["geo_id"])
        # .drop(SSP_CALENDAR_df["reference_standard_shelf_price"])

        # Keep other columns as is
    )
    w = Window.partitionBy(
        df_joined["customer_id"],
        df_joined["product_id"],
        df_joined["date_start"]
    ).orderBy(df_joined["start_date"].desc())

    df_ranked = df_joined.withColumn("rank", rank().over(w))

    df_asof = (
        df_ranked
        .filter("rank = 1")  # keep only the row with the largest start_date <= date_start
        .drop("rank")
    )

    # Forward fill
    window_forward = (
        Window.partitionBy("customer_id", "product_id")
        .orderBy("date_start")
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    df_filled_fwd = df_asof.withColumn(
        "ShelfPrice_ff",
        last("reference_standard_shelf_price", ignorenulls=True).over(window_forward)
    )

    # Backward fill
    window_backward = (

        Window.partitionBy("customer_id", "product_id")
        .orderBy(col("date_start").desc())
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    df_filled = df_filled_fwd.withColumn(
        "ShelfPrice_filled",
        last("ShelfPrice_ff", ignorenulls=True).over(window_backward)
    )

    # Rename final column to "reference_standard_shelf_price"
    df_filled = (
        df_filled
        .drop("reference_standard_shelf_price", "ShelfPrice_ff")
        .withColumnRenamed("ShelfPrice_filled", "reference_standard_shelf_price")
    )

    df_filled = df_filled.withColumn(
        "non_promo_volume", col("volume") - col("promo_volume")
    ).withColumn(
        "non_promo_volume_units", col("volume_units") - col("promo_volume_units")
    ).withColumn(
        "non_promo_value", col("value") - col("promo_value")
    )

    df_filled = df_filled.fillna({
        "display_distribution": 0,
        "feature_distribution": 0,
        "feature_display_distribution": 0,
        "total_distribution_points": 0,
        "numerical_distribution": 0,
        "pc_weighted_distribution": 0
    })

    df_filled = df_filled.select(
        "geo_id",
        "customer_id",
        "intermediary_customer_id",
        "product_id",
        "date_start",
        "frequency",
        "volume",
        "value",
        "volume_units",
        "average_price",
        col("reference_standard_shelf_price").alias("standard_shelf_price"),
        "promo_volume",
        "promo_volume_units",
        "promo_value",
        "non_promo_volume",
        "non_promo_volume_units",
        "non_promo_value",
        "numerical_distribution",
        "pc_weighted_distribution",
        "display_distribution",
        "feature_distribution",
        "feature_display_distribution",
        "total_distribution_points"
    )

    return df_filled


@logger
def final_own_sales_transformation_in(own_sales: DataFrame, ssp: DataFrame) -> DataFrame:
    """
    Function to join own sales enriched with ssp calendar
    own_sales: DataFrame
    ssp: DataFrame

    Returns: DataFrame

    """
    join_cond = (
            (own_sales.customer_id == ssp.customer_id) &
            (own_sales.product_id == ssp.product_id) &
            (own_sales.intermediary_customer_id == ssp.intermediary_customer_id) &
            (ssp.start_date <= own_sales.date_start)
    )

    df_joined = (
        own_sales.join(ssp, join_cond, "left")
        # For example, drop the right side's columns we don't need:
        .drop(ssp["customer_id"])
        .drop(ssp["product_id"])
        .drop(ssp["intermediary_customer_id"])
        .drop(ssp["geo_id"])
        # .drop(SSP_CALENDAR_df["reference_standard_shelf_price"])

        # Keep other columns as is
    )
    w = Window.partitionBy(
        df_joined["customer_id"],
        df_joined["intermediary_customer_id"],
        df_joined["product_id"],
        df_joined["date_start"]
    ).orderBy(df_joined["start_date"].desc())

    df_ranked = df_joined.withColumn("rank", rank().over(w))

    df_asof = (
        df_ranked
        .filter("rank = 1")  # keep only the row with the largest start_date <= date_start
        .drop("rank")
    )

    # Forward fill
    window_forward = (
        Window.partitionBy("customer_id", "product_id", "intermediary_customer_id")
        .orderBy("date_start")
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    df_filled_fwd = df_asof.withColumn(
        "ShelfPrice_ff",
        last("reference_standard_shelf_price", ignorenulls=True).over(window_forward)
    )

    # Backward fill
    window_backward = (

        Window.partitionBy("customer_id", "product_id", "intermediary_customer_id")
        .orderBy(col("date_start").desc())
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    df_filled = df_filled_fwd.withColumn(
        "ShelfPrice_filled",
        last("ShelfPrice_ff", ignorenulls=True).over(window_backward)
    )

    # Rename final column to "reference_standard_shelf_price"
    df_filled = (
        df_filled
        .drop("reference_standard_shelf_price", "ShelfPrice_ff")
        .withColumnRenamed("ShelfPrice_filled", "reference_standard_shelf_price")
    )

    df_filled = df_filled.withColumn(
        "non_promo_volume", col("volume") - col("promo_volume")
    ).withColumn(
        "non_promo_volume_units", col("volume_units") - col("promo_volume_units")
    ).withColumn(
        "non_promo_value", col("value") - col("promo_value")
    )

    df_filled = df_filled.fillna({
        "display_distribution": 0,
        "feature_distribution": 0,
        "feature_display_distribution": 0,
        "total_distribution_points": 0,
        "numerical_distribution": 0,
        "pc_weighted_distribution": 0
    })

    df_filled = df_filled.select(
        "geo_id",
        "customer_id",
        "intermediary_customer_id",
        "product_id",
        "date_start",
        "frequency",
        "volume",
        "value",
        "volume_units",
        "average_price",
        col("reference_standard_shelf_price").alias("standard_shelf_price"),
        "promo_volume",
        "promo_volume_units",
        "promo_value",
        "non_promo_volume",
        "non_promo_volume_units",
        "non_promo_value",
        "numerical_distribution",
        "pc_weighted_distribution",
        "display_distribution",
        "feature_distribution",
        "feature_display_distribution",
        "total_distribution_points"
    )

    return df_filled


@logger
def final_comp_sales_transformation(comp_sales: DataFrame, ssp: DataFrame) -> DataFrame:
    """
    Function to join own sales enriched with ssp calendar
    own_sales: DataFrame
    ssp: DataFrame

    Returns: DataFrame

    """
    join_cond = (
            (comp_sales.customer_id == ssp.customer_id) &
            (comp_sales.product_id == ssp.product_id) &
            (ssp.start_date <= comp_sales.date_start)
    )

    df_joined = (
        comp_sales.join(ssp, join_cond, "left")
        # For example, drop the right side's columns we don't need:
        .drop(ssp["customer_id"])
        .drop(ssp["product_id"])

        .drop(ssp["intermediary_customer_id"])
        .drop(ssp["geo_id"])
    )

    w = Window.partitionBy(
        df_joined["customer_id"],
        df_joined["product_id"],
        df_joined["date_start"]
    ).orderBy(df_joined["start_date"].desc())

    df_ranked = df_joined.withColumn("rank", rank().over(w))

    df_asof = (
        df_ranked
        .filter("rank = 1")  # keep only the row with the largest start_date <= date_start
        .drop("rank")
    )

    # Forward fill
    window_forward = (
        Window.partitionBy("customer_id", "product_id")
        .orderBy("date_start")
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    df_filled_fwd = df_asof.withColumn(
        "ShelfPrice_ff",
        last("reference_standard_shelf_price", ignorenulls=True).over(window_forward)
    )

    # Backward fill
    window_backward = (

        Window.partitionBy("customer_id", "product_id")
        .orderBy(col("date_start").desc())
        .rowsBetween(Window.unboundedPreceding, 0)
    )

    df_filled = df_filled_fwd.withColumn(
        "ShelfPrice_filled",
        last("ShelfPrice_ff", ignorenulls=True).over(window_backward)
    )

    # Rename final column to "reference_standard_shelf_price"
    df_filled = (
        df_filled
        .drop("reference_standard_shelf_price", "ShelfPrice_ff")
        .withColumnRenamed("ShelfPrice_filled", "reference_standard_shelf_price")
    )

    df_filled = df_filled.withColumn(
        "non_promo_volume", col("volume") - col("promo_volume")
    ).withColumn(
        "non_promo_volume_units", col("volume_units") - col("promo_volume_units")
    ).withColumn(
        "non_promo_value", col("value") - col("promo_value")
    )

    df_filled = df_filled.fillna({
        "display_distribution": 0,
        "feature_distribution": 0,
        "feature_display_distribution": 0,
        "total_distribution_points": 0,
        "numerical_distribution": 0,
        "pc_weighted_distribution": 0
    })
    df_filled = df_filled.select(
        "geo_id",
        "customer_id",
        "intermediary_customer_id",
        "product_id",
        "date_start",
        "frequency",
        "volume",
        "value",
        "volume_units",
        "average_price",
        col("reference_standard_shelf_price").alias("standard_shelf_price"),
        "promo_volume",
        "promo_volume_units",
        "promo_value",
        "non_promo_volume",
        "non_promo_volume_units",
        "non_promo_value",
        "numerical_distribution",
        "pc_weighted_distribution",
        "display_distribution",
        "feature_distribution",
        "feature_display_distribution",
        "total_distribution_points"
    )

    return df_filled


def date_range_udf(start, end):
    if start is None or end is None:
        return []
    current = start
    dates = []
    while current <= end:
        dates.append(current)
        current += timedelta(weeks=1)
    return dates


date_range_udf = udf(date_range_udf, ArrayType(DateType()))


@logger
def filter_min_date_and_day(df_own_sales: DataFrame, fact_promotions_df: DataFrame) -> DataFrame:
    """
    Function to fetch min date and week day from own sales enriched data

    df: DataFrame

    Returns: DataFrame

    """
    # Fetch the minimum date and its corresponding weekday
    min_date_start = df_own_sales.agg(
        min_(col("date_start")).cast("date").alias("min_date_start")
    ).collect()[0]["min_date_start"]

    weekday_start = df_own_sales.select(
        dayofweek(lit(min_date_start)).alias("day_of_week")
    ).first()[0]

    # Update the `date_start_week` and `date_end_week` columns to shift to the nearest past weekday
    fact_promotions_df = fact_promotions_df.withColumn(
        'date_start_week',
        expr(f"""
            CASE
                WHEN dayofweek(promo_start_date) = {weekday_start} THEN promo_start_date
                ELSE date_add(promo_start_date, -((dayofweek(promo_start_date) - {weekday_start}) % 7))
            END
        """)
    )

    fact_promotions_df = fact_promotions_df.withColumn(
        'date_end_week',
        expr(f"""
            CASE
                WHEN dayofweek(promo_end_date) = {weekday_start} THEN promo_end_date
                ELSE date_add(promo_end_date, -((dayofweek(promo_end_date) - {weekday_start}) % 7))
            END
        """)
    )

    return fact_promotions_df


@logger
def create_date_ranges_promotions(fact_promotions_df: DataFrame) -> DataFrame:
    """
    Function to create date start columns using date ranges in promotions data

    fact_promotions_df: DataFrame

    Returns: DataFrame

    """
    # Add the `date_ranges` column
    fact_promotions_df_exploded = fact_promotions_df.withColumn(
        "date_ranges",
        date_range_udf(col("date_start_week"), col("date_end_week"))
    )

    # Explode the `date_ranges` column and cast to timestamp
    fact_promotions_df_exploded = fact_promotions_df_exploded.withColumn("DATE_START", explode(col("date_ranges"))) \
        .withColumn("DATE_START", col("DATE_START").cast("timestamp"))

    fact_promotions_df_exploded = fact_promotions_df_exploded.withColumnRenamed("DATE_START", "Weekly_event_date")

    return fact_promotions_df_exploded


@logger
def create_clipped_date(fact_promotions_df_exploded: DataFrame) -> DataFrame:
    """
    Function to create clipeed dates in promotions data

    fact_promotions_df_exploded: DataFrame

    Returns: DataFrame

    """

    # Add the start and end of the week
    fact_promotions_df_clipped = fact_promotions_df_exploded.withColumn(
        "week_end_date",
        col("Weekly_event_date") + expr("INTERVAL 6 DAYS")
    )

    # Clip the PROMO_START_DATE to the lower bound of the week
    fact_promotions_df_clipped = fact_promotions_df_clipped.withColumn(
        "clipped_start_date",
        when(
            col("promo_start_date") < col("Weekly_event_date"),  # If start date is before the week
            col("Weekly_event_date")
        ).otherwise(col("promo_start_date"))  # Use the start date if it's within the week
    )

    # Clip the PROMO_END_DATE to the upper bound of the week
    fact_promotions_df_clipped = fact_promotions_df_clipped.withColumn(
        "clipped_end_date",
        when(
            col("promo_end_date") > col("week_end_date"),  # If end date is after the week
            col("week_end_date")
        ).otherwise(col("promo_end_date"))  # Use the end date if it's within the week
    )

    # Calculate the number of days in promotion within the week
    fact_promotions_df_clipped = fact_promotions_df_clipped.withColumn(
        "days_in_promo_this_week",
        datediff(col("clipped_end_date"), col("clipped_start_date")) + 1
    )

    # Drop unnecessary intermediate columns if needed
    fact_promotions_df_clipped = fact_promotions_df_clipped.drop("week_end_date", "clipped_start_date",
                                                                 "clipped_end_date")

    return fact_promotions_df_clipped


@logger
def final_promo_data(fact_promotions_df_clipped: DataFrame, gicp_cols: list) -> DataFrame:
    """
    Function to aggregate final data and select required columns

    fact_promotions_df_clipped: DataFrame
    gicp_cols: list of aggregated columns

    Returns: DataFrame

    """

    # Define the columns for grouping
    grouping_columns = gicp_cols

    # Create a window to sort by "days_in_promo_this_week" in descending order for each group
    window_spec = Window.partitionBy(*grouping_columns).orderBy(col("days_in_promo_this_week").desc())

    # Add a row number based on the sorting order within each group
    fact_promotions_df_row_filter = fact_promotions_df_clipped.withColumn(
        "row_num", row_number().over(window_spec)
    )

    # Filter to keep only the first row (the one with the highest "days_in_promo_this_week") for each group
    fact_promotions_df_row_filter = fact_promotions_df_row_filter.filter(col("row_num") == 1)

    # Drop the helper column used for filtering
    fact_promotions_df_row_filter = fact_promotions_df_row_filter.drop("row_num")
    final_df = fact_promotions_df_row_filter.select(
        "event_id",
        "geo_id",
        "customer_id",
        "intermediary_customer_id",
        lit('customer_id').alias("customer_type"),
        "product_id",
        "promo_desc",
        "promo_name",
        "status",
        "Weekly_event_date",
        "promo_start_date",
        "promo_end_date",
        "discount_tactic",
        "discount_mechanic",
        "recommended_standard_shelf_price",
        "promo_price",
        "promo_depth_decimal",
        "is_loyalty",
        "feature_mechanic",
        "display_mechanic"
    )

    return final_df


@logger
def create_schema_table(spark, dfs: list[DataFrame]) -> DataFrame:
    """
  Creates a DataFrame that contains the column names and table names
  derived from a list of DataFrames.

  Args:
    dfs: A list of PySpark DataFrames.

  Returns:
    A PySpark DataFrame with columns "table_name" and "column_name".
  """

    schema_data = []
    for df in dfs:
        # Dynamically get the variable name of the DataFrame (for table name)
        table_name = [k for k, v in locals().items() if v is df and not k.startswith("_")][0]

        for column_name in df.columns:
            schema_data.append(Row(table_name=table_name, column_name=column_name))

    schema = StructType([
        StructField("table_name", StringType(), False),
        StructField("column_name", StringType(), False)
    ])

    schema_df = spark.createDataFrame(schema_data, schema)

    return schema_df


@logger
def pivot_finance_data_ca(fact_df: DataFrame, own_sales_df: DataFrame,
                          join_cols: list, group_by_cols: list,
                          pivot_col: list, agg_col: list, kpi_list: list, dim_customer_ca: DataFrame):
    """
    Join two dataframes and pivot the resulting dataframe.

    Parameters:
        kpi_list: list of kpis
        fact_df (DataFrame): The FACT_FINANCE dataframe.
        own_sales_df (DataFrame): The OWN_SALES_FINAL dataframe.
        join_cols (list): List of columns to join on.
        group_by_cols (list): List of columns to group by.
        pivot_col (str): Column to pivot.
        agg_col (str): Column to aggregate.

    Returns:
        DataFrame: The pivoted dataframe.
    """
    dim_customer_ca.display()
    dim_customer_ca = dim_customer_ca.select("customer_id", "customer_name")

    fact_df = fact_df.join(dim_customer_ca, on="customer_id", how="left")
    own_sales_df = own_sales_df.join(dim_customer_ca, on="customer_id", how="left").drop("customer_id").select(
        "customer_name", "product_id")

    joined_df = fact_df.join(own_sales_df, on=["customer_name", "product_id"], how="inner")

    pivoted_df = joined_df.groupBy(*group_by_cols) \
        .pivot(pivot_col) \
        .agg(first(agg_col))

    pivoted_df = pivoted_df.fillna(0, subset=kpi_list)

    return pivoted_df


@logger
def pivot_finance_data(fact_df: DataFrame, own_sales_df: DataFrame,
                       join_cols: list, group_by_cols: list,
                       pivot_col: list, agg_col: list, kpi_list: list):
    """
    Join two dataframes and pivot the resulting dataframe.

    Parameters:
        kpi_list: list of kpis
        fact_df (DataFrame): The FACT_FINANCE dataframe.
        own_sales_df (DataFrame): The OWN_SALES_FINAL dataframe.
        join_cols (list): List of columns to join on.
        group_by_cols (list): List of columns to group by.
        pivot_col (str): Column to pivot.
        agg_col (str): Column to aggregate.

    Returns:
        DataFrame: The pivoted dataframe.
    """
    joined_df = fact_df.join(own_sales_df.select(*join_cols), join_cols)
    pivoted_df = joined_df.groupBy(*group_by_cols) \
        .pivot(pivot_col) \
        .agg(first(agg_col))

    pivoted_df = pivoted_df.fillna(0, subset=kpi_list)

    return pivoted_df


@logger
def calculate_kgs_per_unit_finance(finance_pivot: DataFrame, dim_product: DataFrame) -> DataFrame:
    """
    Calculate the units per finance data based on kilograms per unit.

    Parameters:
        finance_pivot (DataFrame): DataFrame containing finance data with a "product_id" column.
        dim_product (DataFrame): DataFrame containing product data with "product_id" and "kgs_per_unit" columns.

    Returns:
        DataFrame: Updated finance DataFrame with calculated "Units" column.
    """
    finance_pivot = finance_pivot.join(dim_product.select("product_id", "kgs_per_unit"), on=["product_id"], how="left")
    finance_pivot = finance_pivot.withColumn("Units", col("Volume (Tonnes)") / (col("kgs_per_unit") / lit(1000)))
    finance_pivot = finance_pivot.fillna({"Units": 0})
    return finance_pivot


@logger
def prepare_finance_daily_level_data(df_finance_data: DataFrame, kpi_list: list) -> DataFrame:
    """
    Prepare finance data at a daily level by exploding date ranges and calculating KPIs per day.

    Parameters:
        df_finance_data (DataFrame): Input DataFrame with finance data and date ranges.

    Returns:
        DataFrame: Transformed DataFrame with daily finance data.
    """
    # Generate daily dates and explode the DataFrame
    finance_pivot_div = df_finance_data.withColumn(
        "daily_fin_date",
        explode(
            sequence(col("DATE_START"), col("DATE_END"), expr("interval 1 day"))
        ),
    )

    # Calculate the number of days between DATE_START and DATE_END
    finance_pivot_div = finance_pivot_div.withColumn(
        "num_days", datediff(col("DATE_END"), col("DATE_START")) + 1
    )

    # Divide financial KPIs by the number of days
    for kpi in kpi_list:
        finance_pivot_div = finance_pivot_div.withColumn(
            kpi, col(kpi) / col("num_days")
        )

    # Drop the num_days column if it's not needed
    finance_pivot_div = finance_pivot_div.drop("num_days")

    return finance_pivot_div


@logger
def prepare_finance_at_weekly_level(own_sales_final: DataFrame, finance_pivot_div: DataFrame,
                                    finance_weekly_sum_kpis: list, gicp_cols: list):
    """
    Prepares the finance data at a weekly level by performing necessary transformations and aggregations.

    Parameters:
    OWN_SALES_FINAL (DataFrame): The DataFrame containing own sales data.
    finance_pivot_div (DataFrame): The DataFrame containing finance pivot data.

    Returns:
    DataFrame: The transformed and aggregated finance data at a weekly level.
    """
    # Cast date_start to date type
    OWN_SALES_FINAL = own_sales_final.withColumn("DATE_START", col("date_start").cast("date"))

    # Get the weekday number of the minimum date
    weekday_start_nb = OWN_SALES_FINAL.select(min_(col("DATE_START")).alias("min_date")).selectExpr(
        "dayofweek(min_date) - 1").collect()[0][0]

    # Columns to sum

    # Aggregations
    aggregations = [sum_(col).alias(col) for col in finance_weekly_sum_kpis]

    # Add weekly_fin_date column
    finance_pivot_div = finance_pivot_div.withColumn(
        "weekly_fin_date",
        expr(f"""
            date_sub(daily_fin_date,
                     (dayofweek(daily_fin_date) - 1 - {weekday_start_nb} + 7) % 7
            )
        """)
    )

    # Group by and aggregate
    finance_pivot_group = finance_pivot_div.groupBy(
        *gicp_cols, "date_start", "date_end", "weekly_fin_date"
    ).agg(*aggregations)

    return finance_pivot_group


@logger
def merge_finance_sales_weekly_data(df_finance_weekly_data: DataFrame, own_sales_final: DataFrame,
                                    gicp_cols: list) -> DataFrame:
    """
    Merge finance data with sales data on a weekly basis.

    Parameters:
        df_finance_weekly_data:  DataFrame
        own_sales_final (DataFrame): DataFrame containing sales data with "date_start" column.
        gicp_cols : list
    Returns:
        DataFrame: Merged DataFrame with finance and sales data.
    """
    own_sales_final = own_sales_final.withColumnRenamed("date_start", "weekly_fin_date")
    own_sales_final = own_sales_final.withColumn("weekly_fin_date", to_date("weekly_fin_date"))
    merge_finance_sales = df_finance_weekly_data.join(
        own_sales_final.select(*gicp_cols, "weekly_fin_date"),
        ["geo_id", "customer_id", "intermediary_customer_id", "product_id", "weekly_fin_date"],
        "inner"
    )
    return merge_finance_sales


@logger
def merge_finance_sales_weekly_data_ca(df_finance_weekly_data: DataFrame, own_sales_final: DataFrame,
                                       gicp_cols: list, dim_customer_ca: DataFrame) -> DataFrame:
    """
    Merge finance data with sales data on a weekly basis.

    Parameters:
        df_finance_weekly_data:  DataFrame
        own_sales_final (DataFrame): DataFrame containing sales data with "date_start" column.
        gicp_cols : list
    Returns:
        DataFrame: Merged DataFrame with finance and sales data.
    """
    dim_customer_ca = dim_customer_ca.select("customer_id", "customer_name")
    df_finance_weekly_data = df_finance_weekly_data.join(dim_customer_ca, on="customer_id", how="left")
    own_sales_final = own_sales_final.join(dim_customer_ca, on="customer_id", how="left")

    own_sales_final = own_sales_final.withColumnRenamed("date_start", "weekly_fin_date")

    own_sales_final = own_sales_final.withColumn("weekly_fin_date", to_date("weekly_fin_date"))
    merge_finance_sales = df_finance_weekly_data.join(
        own_sales_final.select(*gicp_cols, "weekly_fin_date", "customer_name").drop("customer_id"),
        ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "weekly_fin_date"],
        "inner"
    ).drop("customer_name")
    return merge_finance_sales


@logger
def add_vat_rate_finance(merge_finance_sales: DataFrame, fact_costs_and_taxes: DataFrame):
    """
    Adds the latest VAT rate to the finance data by merging with the FACT_COSTS_AND_TAXES dataframe.

    Parameters:
    merge_finance_sales (DataFrame): The finance sales data.
    fact_costs_and_taxes (DataFrame): The costs and taxes data.

    Returns:
    DataFrame: The finance data with the latest VAT rate added.
    """
    fact_costs_and_taxes = fact_costs_and_taxes.filter(col("cost_name") == "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed("cost_value", "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed("date_start", "vat_date")

    window_spec = Window.partitionBy("geo_id", "product_id").orderBy(col("vat_date").desc())

    semantic_finance_with_vat = (
        merge_finance_sales
        .join(fact_costs_and_taxes, on=["geo_id", "product_id"], how="left")
        .filter(col("vat_date") <= col("date_start"))
        .withColumn("latest_vat_rate", last("vat_rate", ignorenulls=True).over(window_spec))
        .drop("vat_date", "vat_rate", "cost_name")
        .withColumnRenamed("latest_vat_rate", "vat_rate")
        .distinct()
    )

    return semantic_finance_with_vat


@logger
def prepare_finance_pivoted_data(df_final_semantic_finance: DataFrame) -> DataFrame:
    """
    Function to prepare final finance pivoted data.
    Args:
        df_final_semantic_finance: DataFrame

    Returns: DataFrame

    """
    df_final_semantic_finance = df_final_semantic_finance.drop("Promotion Discounts Total", "kgs_per_unit")

    df_final_semantic_finance = df_final_semantic_finance.withColumn("weekly_fin_date",
                                                                     col("weekly_fin_date").cast("timestamp"))

    # Get all integer columns in the DataFrame
    double_columns = [col for col, dtype in df_final_semantic_finance.dtypes if
                      isinstance(df_final_semantic_finance.schema[col].dataType, DoubleType)]

    # Apply rounding to each integer column (if desired)
    for column in double_columns:
        # If you want to apply rounding (although it will have no effect on integer columns)
        df_final_semantic_finance = df_final_semantic_finance.withColumn(column, round_(column, 2))

    return df_final_semantic_finance


@logger
def apply_schema_change_promotions_enriched_in(df: DataFrame) -> DataFrame:
    """
    Function to apply schema change for promotions data fro IN
    Args:
        df: DataFrame

    Returns: DataFrame

    """
    df = df.withColumn("is_loyalty", col("is_loyalty").cast("string"))

    return df


@logger
def product_in_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to apply schema changes for IN product
    Args:
        df: DataFrame

    Returns:DataFrame

    """

    df = df.withColumn("co", lit(103))

    return df


@logger
def product_ca_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product au

    df: DataFrame

    Returns: DataFrame

    """
    if "country_code" not in df.columns:
        df = df.withColumn("country_code", lit("CA"))
    df = df.select(
        col("product_id"),  # Leave product_id as string
        col("global_product_code").cast("string"),
        col("global_product_description").cast("string"),
        col("global_manufacturer").cast("string"),
        col("global_brand").cast("string"),
        col("global_brand_tech").cast("string"),
        col("global_sub_brand").cast("string"),
        col("global_segment").cast("string"),
        col("global_animal_type").cast("string"),
        col("global_portfolio").cast("string"),
        col("global_type").cast("string"),
        col("global_price_segment").cast("string"),
        col("global_pack_size").cast("string"),
        col("global_pack_type").cast("string"),
        col("global_pack_format").cast("string"),
        col("global_flavour").cast("string"),
        col("global_ppg_code").cast("string"),
        col("global_weight").cast("string"),
        col("global_uom").cast("string"),
        col("global_size").cast("string"),
        col("global_is_competitor").cast("string"),
        col("global_parent_product_code").cast("string"),  # Convert integer to string
        col("local_product_code").cast("string"),
        col("local_product_description").cast("string"),
        col("local_ean_upc_code").cast("string"),
        col("local_price_segment").cast("string"),
        col("local_battlefield").cast("string"),
        col("local_pack_type_desc").cast("string"),
        col("local_number_in_pack").cast("string"),
        col("local_pack_format_desc").cast("string"),
        col("local_brand").cast("string"),
        col("local_brand_tech").cast("string"),
        col("local_sub_brand").cast("string"),
        col("local_manufacturer").cast("string"),
        col("local_flavour").cast("string"),  # Convert integer to string
        col("local_category").cast("string"),
        col("local_ppg").cast("string"),
        col("local_animal_type").cast("string"),
        col("local_product_type").cast("string"),
        col("local_ger_price_tier").cast("string"),  # Convert integer to string
        col("local_life_stage").cast("string"),
        col("local_prescription").cast("string"),  # Convert integer to string
        col("local_special_needs").cast("string"),  # Convert integer to string
        col("local_organic").cast("string"),  # Convert integer to string
        col("local_grain_free").cast("string"),  # Convert integer to string
        col("local_pet_size").cast("string"),  # Convert integer to string
        col("local_form").cast("string"),  # Convert integer to string
        col("local_function").cast("string"),  # Convert integer to string
        col("local_natural").cast("string"),  # Convert integer to string
        col("local_scent").cast("string"),  # Convert integer to string
        col("product_level").cast("string"),
        col("kgs_per_unit"),  # Leave this as double (no conversion needed)
        col("geo_id"),  # Leave this as double (no conversion needed)
        col("country_code")
    )

    return df


@logger
def merge_finance_sales_weekly_data_frde(df_finance_weekly_data: DataFrame, own_sales_final: DataFrame,
                                         dim_customer: DataFrame,
                                         gicp_cols: list) -> DataFrame:
    """
    Merge finance data with sales data on a weekly basis.

    Parameters:
        df_finance_weekly_data:  DataFrame
        own_sales_final (DataFrame): DataFrame containing sales data with "date_start" column.
        gicp_cols : list
    Returns:
        DataFrame: Merged DataFrame with finance and sales data.
    """
    own_sales_final = own_sales_final.withColumnRenamed("date_start", "weekly_fin_date")
    own_sales_final = own_sales_final.withColumn("weekly_fin_date", to_date("weekly_fin_date")).distinct()

    own_sales_final = dim_customer.select('customer_id', 'customer_name') \
        .join(own_sales_final, 'customer_id', 'inner').drop("customer_id").distinct()

    own_sales_final = own_sales_final.groupBy('geo_id', 'customer_name', 'product_id', 'intermediary_customer_id',
                                              'weekly_fin_date').sum()

    merge_finance_sales = df_finance_weekly_data.join(
        own_sales_final.select(*gicp_cols, "weekly_fin_date"),
        ["geo_id", "customer_name", "product_id", "intermediary_customer_id", 'weekly_fin_date'],
        "left"
    )

    return merge_finance_sales


@logger
def prepare_finance_pivoted_data_frde(df_final_semantic_finance: DataFrame, df_dim_customer: DataFrame,
                                      finance_pivoted_selected_columns: list) -> DataFrame:
    """
    Function to prepare final finance pivoted data.
    Args:
        df_final_semantic_finance: DataFrame

    Returns: DataFrame

    """

    df_final_semantic_finance = df_final_semantic_finance.join(
        df_dim_customer.filter(col('customer_level') == 'customer_name').select('customer_id', 'customer_name'),
        on=["customer_name"],
        how="inner").drop('customer_name').drop(df_final_semantic_finance["customer_id"])

    df_final_semantic_finance = df_final_semantic_finance.select(finance_pivoted_selected_columns)

    df_final_semantic_finance = df_final_semantic_finance.withColumn("weekly_fin_date",
                                                                     col("weekly_fin_date").cast("timestamp"))

    double_columns = [col for col, dtype in df_final_semantic_finance.dtypes if
                      isinstance(df_final_semantic_finance.schema[col].dataType, DoubleType)]

    for column in double_columns:
        df_final_semantic_finance = df_final_semantic_finance.withColumn(column, round_(column, 2))

    return df_final_semantic_finance


def product_fr_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product au

    df: DataFrame

    Returns: DataFrame

    """
    df = df.select(
        col("product_id"),
        col("global_product_code").cast("string"),
        col("global_product_description").cast("string"),
        col("global_manufacturer").cast("string"),
        col("global_brand").cast("string"),
        col("global_brand_tech").cast("string"),
        col("global_sub_brand").cast("string"),
        col("global_segment").cast("string"),
        col("global_animal_type").cast("string"),
        col("global_portfolio").cast("string"),
        col("global_type").cast("string"),
        col("global_price_segment").cast("string"),
        col("global_pack_size").cast("string"),
        col("global_pack_type").cast("string"),
        col("global_pack_format").cast("string"),
        col("global_flavour").cast("string"),
        col("global_ppg_code").cast("string"),
        col("global_weight").cast("string"),
        col("global_uom").cast("string"),
        col("global_size").cast("string"),
        col("global_is_competitor").cast("string"),
        col("global_parent_product_code").cast("string"),
        col("local_product_code").cast("string"),
        col("local_product_description").cast("string"),
        col("local_ean_upc_code").cast("string"),
        col("local_price_segment").cast("string"),
        col("local_battlefield").cast("string"),
        col("local_pack_type_desc").cast("string"),
        col("local_number_in_pack").cast("string"),
        col("local_pack_format_desc").cast("string"),
        col("local_brand").cast("string"),
        col("local_brand_tech").cast("string"),
        col("local_sub_brand").cast("string"),
        col("local_manufacturer").cast("string"),
        col("local_flavour").cast("string"),
        col("local_category").cast("string"),
        col("local_ppg").cast("string"),
        col("local_animal_type").cast("string"),
        col("local_product_type").cast("string"),
        col("local_ger_price_tier").cast("string"),
        col("local_life_stage").cast("string"),
        col("local_prescription").cast("string"),
        col("local_special_needs").cast("string"),
        col("local_organic").cast("string"),
        col("local_grain_free").cast("string"),
        col("local_pet_size").cast("string"),
        col("local_form").cast("string"),
        col("local_function").cast("string"),
        col("local_natural").cast("string"),
        col("local_scent").cast("string"),
        col("product_level").cast("string"),
        col("kgs_per_unit"),
        col("geo_id"),
        col("country_code"),
    )

    return df


def product_de_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product de

    df: DataFrame

    Returns: DataFrame

    """
    df = df.select(
        col("product_id"),
        col("global_product_code").cast("string"),
        col("global_product_description").cast("string"),
        col("global_manufacturer").cast("string"),
        col("global_brand").cast("string"),
        col("global_brand_tech").cast("string"),
        col("global_sub_brand").cast("string"),
        col("global_segment").cast("string"),
        col("global_animal_type").cast("string"),
        col("global_portfolio").cast("string"),
        col("global_type").cast("string"),
        col("global_price_segment").cast("string"),
        col("global_pack_size").cast("string"),
        col("global_pack_type").cast("string"),
        col("global_pack_format").cast("string"),
        col("global_flavour").cast("string"),
        col("global_ppg_code").cast("string"),
        col("global_weight").cast("string"),
        col("global_uom").cast("string"),
        col("global_size").cast("string"),
        col("global_is_competitor").cast("string"),
        col("global_parent_product_code").cast("string"),
        col("local_product_code").cast("string"),
        col("local_product_description").cast("string"),
        col("local_ean_upc_code").cast("string"),
        col("local_price_segment").cast("string"),
        col("local_battlefield").cast("string"),
        col("local_pack_type_desc").cast("string"),
        col("local_number_in_pack").cast("string"),
        col("local_pack_format_desc").cast("string"),
        col("local_brand").cast("string"),
        col("local_brand_tech").cast("string"),
        col("local_sub_brand").cast("string"),
        col("local_manufacturer").cast("string"),
        col("local_flavour").cast("string"),
        col("local_category").cast("string"),
        col("local_ppg").cast("string"),
        col("local_animal_type").cast("string"),
        col("local_product_type").cast("string"),
        col("local_ger_price_tier").cast("string"),
        col("local_life_stage").cast("string"),
        col("local_prescription").cast("string"),
        col("local_special_needs").cast("string"),
        col("local_organic").cast("string"),
        col("local_grain_free").cast("string"),
        col("local_pet_size").cast("string"),
        col("local_form").cast("string"),
        col("local_function").cast("string"),
        col("local_natural").cast("string"),
        col("local_scent").cast("string"),
        col("product_level").cast("string"),
        col("kgs_per_unit"),
        col("geo_id"),
        col("country_code"),
    )

    return df


def pivot_finance_data_frde(
        fact_finance_fr: DataFrame,
        fact_own_sales_enriched_fr: DataFrame,
        dim_customer: DataFrame,
        join_cols_sales_cust: list,
        group_by_cols_finance_pivot: list,
        pivot_col: list,
        agg_col_finance_pivoted: list,
        kpi_list_fill_na: list,
        group_by_cols_sales_pivot: list,
        sum_columns_sellout_agg: list
):
    """
    Join two dataframes and pivot the resulting dataframe.

    Parameters:
        kpi_list_fill_na: list of kpis
        fact_finance_fr (DataFrame): The FACT_FINANCE dataframe.
        fact_own_sales_enriched_fr (DataFrame): The OWN_SALES_FINAL dataframe.
        join_cols_sales_cust (list): List of columns to join on.
        group_by_cols (list): List of columns to group by.
        pivot_col (str): Column to pivot.
        agg_col (str): Column to aggregate.

    Returns:
        DataFrame: The pivoted dataframe.
    """

    owned_cust_joined = (
        dim_customer.select(join_cols_sales_cust)
        .join(fact_own_sales_enriched_fr, 'customer_id', 'inner')
        .drop('customer_id')
        .groupBy(*group_by_cols_sales_pivot)
        .agg(*[sum(col(c)).alias(c) for c in sum_columns_sellout_agg])
    )

    fact_cust_joined = (
        dim_customer.select(join_cols_sales_cust)
        .join(fact_finance_fr, 'customer_id', 'inner')
        .groupBy(*group_by_cols_finance_pivot)
        .pivot(pivot_col)
        .agg(first(agg_col_finance_pivoted))
    )

    joined_df = fact_cust_joined.join(owned_cust_joined, group_by_cols_sales_pivot, 'left')
    pivoted_df = joined_df

    pivoted_df = pivoted_df.fillna(0, subset=kpi_list_fill_na)

    return pivoted_df


@logger
def calculate_kgs_per_unit_finance_frde(finance_pivot: DataFrame, dim_product: DataFrame) -> DataFrame:
    """
    Calculate the units per finance data based on kilograms per unit.

    Parameters:
        finance_pivot (DataFrame): DataFrame containing finance data with a "product_id" column.
        dim_product (DataFrame): DataFrame containing product data with "product_id" and "kgs_per_unit" columns.

    Returns:
        DataFrame: Updated finance DataFrame with calculated "Units" column.
    """
    finance_pivot = finance_pivot.join(dim_product.select("product_id", "kgs_per_unit"), on=["product_id"], how="left")
    finance_pivot = finance_pivot.withColumn("Units", col("Volume (Tonnes)") / (col("kgs_per_unit") / lit(1000)))
    finance_pivot = finance_pivot.fillna({"Units": 0})
    return finance_pivot


@logger
def prepare_finance_daily_level_data_frde(df_finance_data: DataFrame, kpi_list: list) -> DataFrame:
    """
    Prepare finance data at a daily level by exploding date ranges and calculating KPIs per day.

    Parameters:
        df_finance_data (DataFrame): Input DataFrame with finance data and date ranges.

    Returns:
        DataFrame: Transformed DataFrame with daily finance data.
    """
    # Generate daily dates and explode the DataFrame
    finance_pivot_div = df_finance_data.withColumn(
        "daily_fin_date",
        explode(
            sequence(col("DATE_START"), col("DATE_END"), expr("interval 1 day"))
        ),
    )

    # Calculate the number of days between DATE_START and DATE_END
    finance_pivot_div = finance_pivot_div.withColumn(
        "num_days", datediff(col("DATE_END"), col("DATE_START")) + 1
    )

    # Divide financial KPIs by the number of days
    for kpi in kpi_list:
        finance_pivot_div = finance_pivot_div.withColumn(
            kpi, col(kpi) / col("num_days")
        )

    # Drop the num_days column if it's not needed
    finance_pivot_div = finance_pivot_div.drop("num_days")

    return finance_pivot_div


@logger
def prepare_finance_at_weekly_level_frde(own_sales_final: DataFrame, finance_pivot_div: DataFrame,
                                         finance_weekly_sum_kpis: list, gicp_cols: list):
    """
    Prepares the finance data at a weekly level by performing necessary transformations and aggregations.

    Parameters:
    OWN_SALES_FINAL (DataFrame): The DataFrame containing own sales data.
    finance_pivot_div (DataFrame): The DataFrame containing finance pivot data.

    Returns:
    DataFrame: The transformed and aggregated finance data at a weekly level.
    """
    # Cast date_start to date type
    OWN_SALES_FINAL = own_sales_final.withColumn("DATE_START", col("date_start").cast("date"))

    # Get the weekday number of the minimum date
    weekday_start_nb = OWN_SALES_FINAL.select(min_(col("DATE_START")).alias("min_date")).selectExpr(
        "dayofweek(min_date) - 1").collect()[0][0]

    # Columns to sum

    # Aggregations
    aggregations = [sum_(col).alias(col) for col in finance_weekly_sum_kpis]

    # Add weekly_fin_date column
    finance_pivot_div = finance_pivot_div.withColumn(
        "weekly_fin_date",
        expr(f"""
            date_sub(daily_fin_date,
                     (dayofweek(daily_fin_date) - 1 - {weekday_start_nb} + 7) % 7
            )
        """)
    )

    # Group by and aggregate
    finance_pivot_group = finance_pivot_div.groupBy(
        *gicp_cols, "date_start", "date_end", "weekly_fin_date"
    ).agg(*aggregations)

    return finance_pivot_group


@logger
def add_vat_rate_finance_frde(merge_finance_sales: DataFrame, fact_costs_and_taxes: DataFrame):
    """
    Adds the latest VAT rate to the finance data by merging with the FACT_COSTS_AND_TAXES dataframe.

    Parameters:
    merge_finance_sales (DataFrame): The finance sales data.
    fact_costs_and_taxes (DataFrame): The costs and taxes data.

    Returns:
    DataFrame: The finance data with the latest VAT rate added.
    """
    fact_costs_and_taxes = fact_costs_and_taxes.filter(col("cost_name") == "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed("cost_value", "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed("date_start", "vat_date")

    window_spec = Window.partitionBy("geo_id", "product_id").orderBy(col("vat_date").desc())

    semantic_finance_with_vat = (
        merge_finance_sales
        .join(fact_costs_and_taxes, on=["geo_id", "product_id"], how="left")
        .filter(col("vat_date") <= col("date_start"))
        .withColumn("latest_vat_rate", last("vat_rate", ignorenulls=True).over(window_spec))
        .drop("vat_date", "vat_rate", "cost_name")
        .withColumnRenamed("latest_vat_rate", "vat_rate")
        .distinct()
    )

    return semantic_finance_with_vat

@logger
def filter_min_date_and_day_bss(
    df_own_sales: DataFrame, fact_promotions_df: DataFrame
) -> DataFrame:
    """
    Function to fetch min date and week day from own sales enriched data

    df: DataFrame

    Returns: DataFrame

    """
    # Fetch the minimum date and its corresponding weekday
    min_date_start = df_own_sales.agg(
        min_(col("date_start")).cast("date").alias("min_date_start")
    ).collect()[0]["min_date_start"]

    weekday_start = df_own_sales.select(
        dayofweek(lit(min_date_start)).alias("day_of_week")
    ).first()[0]

    # Update the `date_start_week` and `date_end_week` columns to shift to the nearest past weekday
    fact_promotions_df = fact_promotions_df.withColumn(
        "date_start_week",
        expr(
            f"""
            CASE
                WHEN dayofweek(promo_start_date) = {weekday_start} THEN promo_start_date
                ELSE date_add(promo_start_date, -((dayofweek(promo_start_date) - {weekday_start} + 7) % 7))
            END
        """
        ),
    )

    fact_promotions_df = fact_promotions_df.withColumn(
        "date_end_week",
        expr(
            f"""
            CASE
                WHEN dayofweek(promo_end_date) = {weekday_start} THEN promo_end_date
                ELSE date_add(promo_end_date, -((dayofweek(promo_end_date) - {weekday_start} + 7) % 7))
            END
        """
        ),
    )

    return fact_promotions_df

def fact_own_promotions_enriched_schema_transformation_bss(
    own_promotions_enriched: DataFrame,
) -> DataFrame:
    """
    Function to drop a column in fact_own_promotions_enriched

    df: DataFrame

    Returns: DataFrame

    """
    own_promotions_enriched = own_promotions_enriched.drop("local_event_code")

    return own_promotions_enriched


def pivot_finance_data_bss(
    fact_finance_bss: DataFrame,
    fact_own_sales_enriched_bss: DataFrame,
    dim_customer: DataFrame,
    join_cols_sales_cust: list,
    group_by_cols_finance_pivot: list,
    pivot_col: list,
    agg_col_finance_pivoted: list,
    kpi_list_fill_na: list,
    group_by_cols_sales_pivot: list,
    sum_columns_sellout_agg: list,
):
    """
    Join two dataframes and pivot the resulting dataframe.

    Parameters:
        kpi_list_fill_na: list of kpis
        fact_finance_bss (DataFrame): The FACT_FINANCE dataframe.
        fact_own_sales_enriched_bss (DataFrame): The OWN_SALES_FINAL dataframe.
        join_cols_sales_cust (list): List of columns to join on.
        group_by_cols (list): List of columns to group by.
        pivot_col (str): Column to pivot.
        agg_col (str): Column to aggregate.

    Returns:
        DataFrame: The pivoted dataframe.
    """

    owned_cust_joined = (
        dim_customer.select(join_cols_sales_cust)
        .join(fact_own_sales_enriched_bss, "customer_id", "inner")
        .drop("customer_id")
        .groupBy(*group_by_cols_sales_pivot)
        .agg(*[sum(col(c)).alias(c) for c in sum_columns_sellout_agg])
    )

    fact_cust_joined = (
        dim_customer.select(join_cols_sales_cust)
        .join(fact_finance_bss, "customer_id", "inner")
        .groupBy(*group_by_cols_finance_pivot)
        .pivot(pivot_col)
        .agg(first(agg_col_finance_pivoted))
    )

    joined_df = fact_cust_joined.join(
        owned_cust_joined, group_by_cols_sales_pivot, "left"
    )
    pivoted_df = joined_df

    pivoted_df = pivoted_df.fillna(0, subset=kpi_list_fill_na)

    return pivoted_df


@logger
def calculate_kgs_per_unit_finance_bss(
    finance_pivot: DataFrame, dim_product: DataFrame
) -> DataFrame:
    """
    Calculate the units per finance data based on kilograms per unit.

    Parameters:
        finance_pivot (DataFrame): DataFrame containing finance data with a "product_id" column.
        dim_product (DataFrame): DataFrame containing product data with "product_id" and "kgs_per_unit" columns.

    Returns:
        DataFrame: Updated finance DataFrame with calculated "Units" column.
    """
    finance_pivot = finance_pivot.join(
        dim_product.select("product_id", "kgs_per_unit"), on=["product_id"], how="left"
    )
    finance_pivot = finance_pivot.withColumn(
        "Units", col("Volume (Tonnes)") / (col("kgs_per_unit") / lit(1000))
    )
    finance_pivot = finance_pivot.fillna({"Units": 0})
    return finance_pivot


@logger
def prepare_finance_daily_level_data_bss(
    df_finance_data: DataFrame, kpi_list: list
) -> DataFrame:
    """
    Prepare finance data at a daily level by exploding date ranges and calculating KPIs per day.

    Parameters:
        df_finance_data (DataFrame): Input DataFrame with finance data and date ranges.

    Returns:
        DataFrame: Transformed DataFrame with daily finance data.
    """
    # Generate daily dates and explode the DataFrame
    finance_pivot_div = df_finance_data.withColumn(
        "daily_fin_date",
        explode(sequence(col("DATE_START"), col("DATE_END"), expr("interval 1 day"))),
    )

    # Calculate the number of days between DATE_START and DATE_END
    finance_pivot_div = finance_pivot_div.withColumn(
        "num_days", datediff(col("DATE_END"), col("DATE_START")) + 1
    )

    # Divide financial KPIs by the number of days
    for kpi in kpi_list:
        finance_pivot_div = finance_pivot_div.withColumn(
            kpi, col(kpi) / col("num_days")
        )

    # Drop the num_days column if it's not needed
    finance_pivot_div = finance_pivot_div.drop("num_days")

    return finance_pivot_div


@logger
def prepare_finance_at_weekly_level_bss(
    own_sales_final: DataFrame,
    finance_pivot_div: DataFrame,
    finance_weekly_sum_kpis: list,
    gicp_cols: list,
):
    """
    Prepares the finance data at a weekly level by performing necessary transformations and aggregations.

    Parameters:
    OWN_SALES_FINAL (DataFrame): The DataFrame containing own sales data.
    finance_pivot_div (DataFrame): The DataFrame containing finance pivot data.

    Returns:
    DataFrame: The transformed and aggregated finance data at a weekly level.
    """
    # Cast date_start to date type
    OWN_SALES_FINAL = own_sales_final.withColumn(
        "DATE_START", col("date_start").cast("date")
    )

    # Get the weekday number of the minimum date
    weekday_start_nb = (
        OWN_SALES_FINAL.select(min_(col("DATE_START")).alias("min_date"))
        .selectExpr("dayofweek(min_date) - 1")
        .collect()[0][0]
    )

    # Columns to sum

    # Aggregations
    aggregations = [sum_(col).alias(col) for col in finance_weekly_sum_kpis]

    # Add weekly_fin_date column
    finance_pivot_div = finance_pivot_div.withColumn(
        "weekly_fin_date",
        expr(
            f"""
            date_sub(daily_fin_date,
                     (dayofweek(daily_fin_date) - 1 - {weekday_start_nb} + 7) % 7
            )
        """
        ),
    )

    # Group by and aggregate
    finance_pivot_group = finance_pivot_div.groupBy(
        *gicp_cols, "date_start", "date_end", "weekly_fin_date"
    ).agg(*aggregations)

    return finance_pivot_group


@logger
def add_vat_rate_finance_bss(
    merge_finance_sales: DataFrame, fact_costs_and_taxes: DataFrame
):
    """
    Adds the latest VAT rate to the finance data by merging with the FACT_COSTS_AND_TAXES dataframe.

    Parameters:
    merge_finance_sales (DataFrame): The finance sales data.
    fact_costs_and_taxes (DataFrame): The costs and taxes data.

    Returns:
    DataFrame: The finance data with the latest VAT rate added.
    """
    fact_costs_and_taxes = fact_costs_and_taxes.filter(col("cost_name") == "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed(
        "cost_value", "vat_rate"
    )
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed(
        "date_start", "vat_date"
    )

    window_spec = Window.partitionBy("geo_id", "product_id").orderBy(
        col("vat_date").desc()
    )

    semantic_finance_with_vat = (
        merge_finance_sales.join(
            fact_costs_and_taxes, on=["geo_id", "product_id"], how="left"
        )
        .filter(col("vat_date") <= col("date_start"))
        .withColumn(
            "latest_vat_rate", last("vat_rate", ignorenulls=True).over(window_spec)
        )
        .drop("vat_date", "vat_rate", "cost_name")
        .withColumnRenamed("latest_vat_rate", "vat_rate")
        .distinct()
    )

    return semantic_finance_with_vat


@logger
def merge_finance_sales_weekly_data_bss(
    df_finance_weekly_data: DataFrame,
    own_sales_final: DataFrame,
    dim_customer: DataFrame,
    gicp_cols: list,
) -> DataFrame:
    """
    Merge finance data with sales data on a weekly basis.

    Parameters:
        df_finance_weekly_data:  DataFrame
        own_sales_final (DataFrame): DataFrame containing sales data with "date_start" column.
        gicp_cols : list
    Returns:
        DataFrame: Merged DataFrame with finance and sales data.
    """
    own_sales_final = own_sales_final.withColumnRenamed("date_start", "weekly_fin_date")
    own_sales_final = own_sales_final.withColumn(
        "weekly_fin_date", to_date("weekly_fin_date")
    ).distinct()

    own_sales_final = (
        dim_customer.select("customer_id", "customer_name")
        .join(own_sales_final, "customer_id", "inner")
        .drop("customer_id")
        .distinct()
    )

    own_sales_final = own_sales_final.groupBy(
        "geo_id",
        "customer_name",
        "product_id",
        "intermediary_customer_id",
        "weekly_fin_date",
    ).sum()

    merge_finance_sales = df_finance_weekly_data.join(
        own_sales_final.select(*gicp_cols, "weekly_fin_date"),
        [
            "geo_id",
            "customer_name",
            "product_id",
            "intermediary_customer_id",
            "weekly_fin_date",
        ],
        "left",
    )

    return merge_finance_sales


@logger
def prepare_finance_pivoted_data_bss(
    df_final_semantic_finance: DataFrame,
    df_dim_customer: DataFrame,
    finance_pivoted_selected_columns: list,
) -> DataFrame:
    """
    Function to prepare final finance pivoted data.
    Args:
        df_final_semantic_finance: DataFrame

    Returns: DataFrame

    """

    df_final_semantic_finance = (
        df_final_semantic_finance.join(
            df_dim_customer.filter(col("customer_level") == "customer_name").select(
                "customer_id", "customer_name"
            ),
            on=["customer_name"],
            how="inner",
        )
        .drop("customer_name")
        .drop(df_final_semantic_finance["customer_id"])
    )

    df_final_semantic_finance = df_final_semantic_finance.select(
        finance_pivoted_selected_columns
    )

    df_final_semantic_finance = df_final_semantic_finance.withColumn(
        "weekly_fin_date", col("weekly_fin_date").cast("timestamp")
    )

    double_columns = [
        col
        for col, dtype in df_final_semantic_finance.dtypes
        if isinstance(df_final_semantic_finance.schema[col].dataType, DoubleType)
    ]

    for column in double_columns:
        df_final_semantic_finance = df_final_semantic_finance.withColumn(
            column, round_(column, 2)
        )

    return df_final_semantic_finance

def customer_schema_transformation_bss(
    df_customer: DataFrame, customer_selected_columns: list
) -> DataFrame:
    """
    Function to change data type for columns in dim product de

    df: DataFrame

    Returns: DataFrame

    """
    df_customer = df_customer.select(
        [col(c).cast("string") if t == "int" else col(c) for c, t in df_customer.dtypes]
    )
    dim_customer_semantic = df_customer.select(*customer_selected_columns)

    return dim_customer_semantic

def product_pl_schema_transformation(df: DataFrame) -> DataFrame:
    """
    Function to change data type for columns in dim product au

    df: DataFrame

    Returns: DataFrame

    """
    df = df.select(
        col("product_id"),
        col("global_product_code").cast("string"),
        col("global_product_description").cast("string"),
        col("global_manufacturer").cast("string"),
        col("global_brand").cast("string"),
        col("global_brand_tech").cast("string"),
        col("global_sub_brand").cast("string"),
        col("global_segment").cast("string"),
        col("global_animal_type").cast("string"),
        col("global_portfolio").cast("string"),
        col("global_type").cast("string"),
        col("global_price_segment").cast("string"),
        col("global_pack_size").cast("string"),
        col("global_pack_type").cast("string"),
        col("global_pack_format").cast("string"),
        col("global_flavour").cast("string"),
        col("global_ppg_code").cast("string"),
        col("global_weight").cast("string"),
        col("global_uom").cast("string"),
        col("global_size").cast("string"),
        col("global_is_competitor").cast("string"),
        col("global_parent_product_code").cast("string"),
        col("local_product_code").cast("string"),
        col("local_product_description").cast("string"),
        col("local_ean_upc_code").cast("string"),
        col("local_price_segment").cast("string"),
        col("local_battlefield").cast("string"),
        col("local_pack_type_desc").cast("string"),
        col("local_number_in_pack").cast("string"),
        col("local_pack_format_desc").cast("string"),
        col("local_brand").cast("string"),
        col("local_brand_tech").cast("string"),
        col("local_sub_brand").cast("string"),
        col("local_manufacturer").cast("string"),
        col("local_flavour").cast("string"),
        col("local_category").cast("string"),
        col("local_ppg").cast("string"),
        col("local_animal_type").cast("string"),
        col("local_product_type").cast("string"),
        col("local_ger_price_tier").cast("string"),
        col("local_life_stage").cast("string"),
        col("local_prescription").cast("string"),
        col("local_special_needs").cast("string"),
        col("local_organic").cast("string"),
        col("local_grain_free").cast("string"),
        col("local_pet_size").cast("string"),
        col("local_form").cast("string"),
        col("local_function").cast("string"),
        col("local_natural").cast("string"),
        col("local_scent").cast("string"),
        col("product_level").cast("string"),
        col("kgs_per_unit"),
        col("geo_id"),
        col("country_code"),
    )

    return df

@logger
def merge_finance_sales_weekly_data_pl(df_finance_weekly_data: DataFrame, own_sales_final: DataFrame,
                                         dim_customer: DataFrame,
                                         gicp_cols: list) -> DataFrame:
    """
    Merge finance data with sales data on a weekly basis.

    Parameters:
        df_finance_weekly_data:  DataFrame
        own_sales_final (DataFrame): DataFrame containing sales data with "date_start" column.
        gicp_cols : list
    Returns:
        DataFrame: Merged DataFrame with finance and sales data.
    """
    own_sales_final = own_sales_final.withColumnRenamed("date_start", "weekly_fin_date")
    own_sales_final = own_sales_final.withColumn("weekly_fin_date", to_date("weekly_fin_date")).distinct()

    own_sales_final = dim_customer.select('customer_id', 'customer_name') \
        .join(own_sales_final, 'customer_id', 'inner').drop("customer_id").distinct()

    own_sales_final = own_sales_final.groupBy('geo_id', 'customer_name', 'product_id', 'intermediary_customer_id',
                                              'weekly_fin_date').sum()

    merge_finance_sales = df_finance_weekly_data.join(
        own_sales_final.select(*gicp_cols, "weekly_fin_date"),
        ["geo_id", "customer_name", "product_id", "intermediary_customer_id", 'weekly_fin_date'],
        "left"
    )

    return merge_finance_sales


@logger
def prepare_finance_pivoted_data_pl(df_final_semantic_finance: DataFrame, df_dim_customer: DataFrame,
                                      finance_pivoted_selected_columns: list) -> DataFrame:
    """
    Function to prepare final finance pivoted data.
    Args:
        df_final_semantic_finance: DataFrame

    Returns: DataFrame

    """

    df_final_semantic_finance = df_final_semantic_finance.join(
        df_dim_customer.filter(col('customer_level') == 'customer_name').select('customer_id', 'customer_name'),
        on=["customer_name"],
        how="inner").drop('customer_name').drop(df_final_semantic_finance["customer_id"])

    df_final_semantic_finance = df_final_semantic_finance.select(finance_pivoted_selected_columns)

    df_final_semantic_finance = df_final_semantic_finance.withColumn("weekly_fin_date",
                                                                     col("weekly_fin_date").cast("timestamp"))

    double_columns = [col for col, dtype in df_final_semantic_finance.dtypes if
                      isinstance(df_final_semantic_finance.schema[col].dataType, DoubleType)]

    for column in double_columns:
        df_final_semantic_finance = df_final_semantic_finance.withColumn(column, round_(column, 2))

    return df_final_semantic_finance


def pivot_finance_data_pl(
        fact_finance_fr: DataFrame,
        fact_own_sales_enriched_fr: DataFrame,
        dim_customer: DataFrame,
        join_cols_sales_cust: list,
        group_by_cols_finance_pivot: list,
        pivot_col: list,
        agg_col_finance_pivoted: list,
        kpi_list_fill_na: list,
        group_by_cols_sales_pivot: list,
        sum_columns_sellout_agg: list
):
    """
    Join two dataframes and pivot the resulting dataframe.

    Parameters:
        kpi_list_fill_na: list of kpis
        fact_finance_fr (DataFrame): The FACT_FINANCE dataframe.
        fact_own_sales_enriched_fr (DataFrame): The OWN_SALES_FINAL dataframe.
        join_cols_sales_cust (list): List of columns to join on.
        group_by_cols (list): List of columns to group by.
        pivot_col (str): Column to pivot.
        agg_col (str): Column to aggregate.

    Returns:
        DataFrame: The pivoted dataframe.
    """

    fact_own_sales_enriched_fr = filter_last_years(fact_own_sales_enriched_fr,"date_start")

    owned_cust_joined = (
        dim_customer.select(join_cols_sales_cust)
        .join(fact_own_sales_enriched_fr, 'customer_id', 'inner')
        .drop('customer_id')
        .groupBy(*group_by_cols_sales_pivot)
        .agg(*[sum(col(c)).alias(c) for c in sum_columns_sellout_agg])
    )

    fact_finance_fr = filter_last_years(fact_finance_fr,"date_end")

    fact_cust_joined = (
        dim_customer.select(join_cols_sales_cust)
        .join(fact_finance_fr, 'customer_id', 'inner')
        .groupBy(*group_by_cols_finance_pivot)
        .pivot(pivot_col)
        .agg(first(agg_col_finance_pivoted))
    )

    joined_df = fact_cust_joined.join(owned_cust_joined, group_by_cols_sales_pivot, 'left')
    pivoted_df = joined_df

    pivoted_df = pivoted_df.fillna(0, subset=kpi_list_fill_na)

    return pivoted_df


@logger
def calculate_kgs_per_unit_finance_pl(finance_pivot: DataFrame, dim_product: DataFrame) -> DataFrame:
    """
    Calculate the units per finance data based on kilograms per unit.

    Parameters:
        finance_pivot (DataFrame): DataFrame containing finance data with a "product_id" column.
        dim_product (DataFrame): DataFrame containing product data with "product_id" and "kgs_per_unit" columns.

    Returns:
        DataFrame: Updated finance DataFrame with calculated "Units" column.
    """
    finance_pivot = finance_pivot.join(dim_product.select("product_id", "kgs_per_unit"), on=["product_id"], how="left")
    finance_pivot = finance_pivot.withColumn("Units", col("Volume (Tonnes)") / (col("kgs_per_unit") / lit(1000)))
    finance_pivot = finance_pivot.fillna({"Units": 0})
    return finance_pivot


@logger
def prepare_finance_daily_level_data_pl(df_finance_data: DataFrame, kpi_list: list) -> DataFrame:
    """
    Prepare finance data at a daily level by exploding date ranges and calculating KPIs per day.

    Parameters:
        df_finance_data (DataFrame): Input DataFrame with finance data and date ranges.

    Returns:
        DataFrame: Transformed DataFrame with daily finance data.
    """
    # Generate daily dates and explode the DataFrame
    finance_pivot_div = df_finance_data.withColumn(
        "daily_fin_date",
        explode(
            sequence(col("DATE_START"), col("DATE_END"), expr("interval 1 day"))
        ),
    )

    # Calculate the number of days between DATE_START and DATE_END
    finance_pivot_div = finance_pivot_div.withColumn(
        "num_days", datediff(col("DATE_END"), col("DATE_START")) + 1
    )

    # Divide financial KPIs by the number of days
    for kpi in kpi_list:
        finance_pivot_div = finance_pivot_div.withColumn(
            kpi, col(kpi) / col("num_days")
        )

    # Drop the num_days column if it's not needed
    finance_pivot_div = finance_pivot_div.drop("num_days")

    return finance_pivot_div


@logger
def prepare_finance_at_weekly_level_pl(own_sales_final: DataFrame, finance_pivot_div: DataFrame,
                                         finance_weekly_sum_kpis: list, gicp_cols: list):
    """
    Prepares the finance data at a weekly level by performing necessary transformations and aggregations.

    Parameters:
    OWN_SALES_FINAL (DataFrame): The DataFrame containing own sales data.
    finance_pivot_div (DataFrame): The DataFrame containing finance pivot data.

    Returns:
    DataFrame: The transformed and aggregated finance data at a weekly level.
    """
    # Cast date_start to date type
    OWN_SALES_FINAL = own_sales_final.withColumn("DATE_START", col("date_start").cast("date"))

    # Get the weekday number of the minimum date
    weekday_start_nb = OWN_SALES_FINAL.select(min_(col("DATE_START")).alias("min_date")).selectExpr(
        "dayofweek(min_date) - 1").collect()[0][0]

    # Columns to sum

    # Aggregations
    aggregations = [sum_(col).alias(col) for col in finance_weekly_sum_kpis]

    # Add weekly_fin_date column
    finance_pivot_div = finance_pivot_div.withColumn(
        "weekly_fin_date",
        expr(f"""
            date_sub(daily_fin_date,
                     (dayofweek(daily_fin_date) - 1 - {weekday_start_nb} + 7) % 7
            )
        """)
    )

    # Group by and aggregate
    finance_pivot_group = finance_pivot_div.groupBy(
        *gicp_cols, "date_start", "date_end", "weekly_fin_date"
    ).agg(*aggregations)

    return finance_pivot_group


@logger
def add_vat_rate_finance_pl(merge_finance_sales: DataFrame, fact_costs_and_taxes: DataFrame):
    """
    Adds the latest VAT rate to the finance data by merging with the FACT_COSTS_AND_TAXES dataframe.

    Parameters:
    merge_finance_sales (DataFrame): The finance sales data.
    fact_costs_and_taxes (DataFrame): The costs and taxes data.

    Returns:
    DataFrame: The finance data with the latest VAT rate added.
    """
    fact_costs_and_taxes = fact_costs_and_taxes.filter(col("cost_name") == "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed("cost_value", "vat_rate")
    fact_costs_and_taxes = fact_costs_and_taxes.withColumnRenamed("date_start", "vat_date")

    window_spec = Window.partitionBy("geo_id", "product_id").orderBy(col("vat_date").desc())

    semantic_finance_with_vat = (
        merge_finance_sales
        .join(fact_costs_and_taxes, on=["geo_id", "product_id"], how="left")
        .filter(col("vat_date") <= col("date_start"))
        .withColumn("latest_vat_rate", last("vat_rate", ignorenulls=True).over(window_spec))
        .drop("vat_date", "vat_rate", "cost_name")
        .withColumnRenamed("latest_vat_rate", "vat_rate")
        .distinct()
    )

    return semantic_finance_with_vat


def filter_last_years(df: DataFrame, date_col: str) -> DataFrame:
    """
    Keeps records where `date_col` falls within the current year
    and the previous 2 calendar years.
    """
    current_year = year(current_date())
    min_year = current_year - 2

    return (
        df
        .withColumn(date_col, col(date_col).cast("date"))
        .filter(col(date_col).isNotNull())
        .filter(year(col(date_col)).between(min_year, current_year))
    )


def convert_epoch_nanos_long_to_date(
    df: DataFrame,
    date_cols: list
) -> DataFrame:
    """
    Converts specified columns from epoch-nanoseconds (BIGINT)
    to DATE format.

    Args:
        df (DataFrame): Input PySpark DataFrame
        date_cols (list): List of column names to convert

    Returns:
        DataFrame: Updated DataFrame
    """
    for c in date_cols:
        if c in df.columns:
            df = df.withColumn(
                c,
                F.to_date(
                    F.from_unixtime(F.col(c) / 1_000_000_000)
                )
            )
            print(f"Converted column `{c}` from epoch nanos to DATE")
        else:
            print(f"Column `{c}` not found in DataFrame")

    return df

