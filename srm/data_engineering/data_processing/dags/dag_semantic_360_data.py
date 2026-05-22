from simpel.interface.dao import IJobDAO
from typing import Dict
from pyspark.sql import DataFrame
from simpel.decorator.log import logger
from pyspark.sql import functions as F
from data_engineering.data_processing.constants import DIM_GEO_SQL, DIM_GEO_AU_FINAL, DIM_GEO_AU, DIM_GEO_UK_FINAL, \
    DIM_GEO_UK, DIM_GEO_MX_FINAL, DIM_GEO_MX, DIM_PRODUCT_AU_FINAL, DIM_PRODUCT_AU, \
    DIM_PRODUCT_UK_FINAL, DIM_PRODUCT_UK_SQL, DIM_PRODUCT_UK, DIM_PRODUCT_AU_SQL, DIM_PRODUCT_MX_FINAL, \
    DIM_PRODUCT_MX_SQL, DIM_PRODUCT_MX, DIM_CUSTOMER_AU_FINAL, DIM_CUSTOMER_AU, DIM_CUSTOMER_SQL, DIM_CUSTOMER_UK_FINAL, \
    DIM_CUSTOMER_UK, DIM_CUSTOMER_MX_FINAL, DIM_CUSTOMER_MX, \
    DIM_INTERMEDIARY_CUSTOMER_SQL, DIM_INTERMEDIARY_CUSTOMER_AU_FINAL, DIM_INTERMEDIARY_CUSTOMER_UK_FINAL, \
    DIM_INTERMEDIARY_CUSTOMER_UK, FACT_OWN_PROMOTIONS_ENRICHED_AU_FINAL, \
    FACT_OWN_PROMOTIONS_ENRICHED_SQL, FACT_OWN_PROMOTIONS_ENRICHED_AU, FACT_OWN_PROMOTIONS_ENRICHED_UK, \
    FACT_OWN_PROMOTIONS_ENRICHED_UK_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_MX_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_MX, \
    FACT_EVENT_ANALYTICS_AU, FACT_EVENT_ANALYTICS_AU_FINAL, FACT_EVENT_ANALYTICS_SQL, FACT_EVENT_ANALYTICS_UK_FINAL, \
    FACT_EVENT_ANALYTICS_UK, FACT_EVENT_ANALYTICS_MX_FINAL, FACT_EVENT_ANALYTICS_MX, FACT_WEEKLY_ANALYTICS_SQL, \
    FACT_WEEKLY_ANALYTICS_AU_FINAL, FACT_WEEKLY_ANALYTICS_AU, FACT_WEEKLY_ANALYTICS_UK, FACT_WEEKLY_ANALYTICS_UK_FINAL, \
    FACT_WEEKLY_ANALYTICS_MX, FACT_WEEKLY_ANALYTICS_MX_FINAL, FACT_OWN_SALES_ENRICHED_AU, \
    DF_JOINED_OWN_SALES_SSP, FACT_OWN_SALES_ENRICHED_AU_FINAL, DF_SSP_CALENDAR_AU, FACT_OWN_SALES_ENRICHED_SQL, \
    FACT_OWN_SALES_ENRICHED_UK_FINAL, DF_SSP_CALENDAR_UK, FACT_OWN_SALES_ENRICHED_UK, FACT_OWN_SALES_ENRICHED_MX_FINAL, \
    DF_SSP_CALENDAR_MX, FACT_OWN_SALES_ENRICHED_MX, FACT_COMP_SALES_ENRICHED_SQL, DF_JOINED_COMP_SALES_SSP, \
    FACT_COMP_SALES_ENRICHED_AU, FACT_COMP_SALES_ENRICHED_AU_FINAL, FACT_COMP_SALES_ENRICHED_UK, \
    FACT_COMP_SALES_ENRICHED_UK_FINAL, FACT_COMP_SALES_ENRICHED_MX_FINAL, FACT_COMP_SALES_ENRICHED_MX, \
    FACT_PROMOTIONS_DF_EXPLODED, FACT_PROMOTIONS_DF_CLIPPED, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_AU_FINAL, \
    FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_SQL, gicp_cols, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_UK_FINAL, \
    FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_MX_FINAL, FACT_COSTS_AND_TAXES_AU, FACT_FINANCE_AU, \
    join_cols_finance_sales, group_by_cols_finance_pivot, pivot_col, agg_col_finance_pivoted, kpi_list_fill_na, \
    FINANCE_PIVOT, CALCULATE_KGS_PER_UNIT_FINANCE_DF, DF_PREPARE_FINANCE_DAILY_LEVEL_DATA, kpi_list_finance_pivoted, \
    DF_FINANCE_WEEKLY_DATA, finance_pivoted_weekly_sum_kpis, gicp_cols_finance_pivoted, \
    DF_MERGE_FINANCE_SALES_WEEKLY_DATA, DF_FINAL_SEMANTIC_FINANCE, FACT_FINANCE_PIVOTED_AU_FINAL, \
    FACT_COSTS_AND_TAXES_UK, FACT_FINANCE_PIVOTED_UK_FINAL, FACT_FINANCE_UK, FACT_COSTS_AND_TAXES_MX, \
    FACT_FINANCE_PIVOTED_MX_FINAL, FACT_FINANCE_MX, DIM_INTERMEDIARY_CUSTOMER_AU, \
    FACT_FINANCE_PIVOTED_SQL, DIM_GEO_IN_FINAL, DIM_GEO_IN, DIM_PRODUCT_IN, DIM_PRODUCT_IN_SQL, DIM_PRODUCT_IN_FINAL, \
    DIM_CUSTOMER_IN, DIM_CUSTOMER_IN_FINAL, DIM_INTERMEDIARY_CUSTOMER_IN, DIM_INTERMEDIARY_CUSTOMER_IN_FINAL, \
    FACT_OWN_PROMOTIONS_ENRICHED_IN_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_IN, FACT_OWN_SALES_ENRICHED_IN_FINAL, \
    FACT_OWN_SALES_ENRICHED_IN, DF_SSP_CALENDAR_IN, FACT_COMP_SALES_ENRICHED_IN, FACT_COMP_SALES_ENRICHED_IN_FINAL, \
    FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_IN_FINAL, \
    DIM_GEO_CA_FINAL, DIM_GEO_CA, DIM_PRODUCT_CA_FINAL, DIM_PRODUCT_CA, DIM_PRODUCT_CA_SQL, DIM_CUSTOMER_CA_FINAL, \
    DIM_CUSTOMER_CA, FACT_OWN_PROMOTIONS_ENRICHED_CA_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_CA, FACT_EVENT_ANALYTICS_CA, \
    FACT_EVENT_ANALYTICS_CA_FINAL, FACT_WEEKLY_ANALYTICS_CA_FINAL, FACT_WEEKLY_ANALYTICS_CA, FACT_OWN_SALES_ENRICHED_CA, \
    FACT_OWN_SALES_ENRICHED_CA_FINAL, DF_SSP_CALENDAR_CA, FACT_COMP_SALES_ENRICHED_CA, \
    FACT_COMP_SALES_ENRICHED_CA_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_CA_FINAL, FACT_COSTS_AND_TAXES_CA, \
    FACT_FINANCE_CA, FACT_FINANCE_PIVOTED_CA_FINAL, \
    DF_SSP_CALENDAR_FR, FACT_OWN_SALES_ENRICHED_FR, FACT_OWN_SALES_ENRICHED_FR_FINAL, FACT_COMP_SALES_ENRICHED_FR_FINAL, \
    FACT_COMP_SALES_ENRICHED_FR, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_FR_FINAL, \
    FACT_OWN_PROMOTIONS_ENRICHED_FR, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_IN_FINAL, DIM_PRODUCT_FR_FINAL, DIM_PRODUCT_FR, \
    DIM_PRODUCT_FR_SQL, DIM_GEO_FR_FINAL, DIM_GEO_FR, DIM_CUSTOMER_FR_FINAL, DIM_CUSTOMER_FR, \
    FACT_OWN_PROMOTIONS_ENRICHED_FR_FINAL, FACT_EVENT_ANALYTICS_FR_FINAL, FACT_EVENT_ANALYTICS_FR, \
    FACT_WEEKLY_ANALYTICS_FR_FINAL, \
    FACT_WEEKLY_ANALYTICS_FR, FACT_FINANCE_PIVOTED_FR_FINAL, FACT_COSTS_AND_TAXES_FR, FACT_FINANCE_FR, \
    DF_SSP_CALENDAR_DE, FACT_OWN_SALES_ENRICHED_DE, FACT_OWN_SALES_ENRICHED_DE_FINAL, FACT_COMP_SALES_ENRICHED_DE_FINAL, \
    FACT_COMP_SALES_ENRICHED_DE, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DE_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_DE, \
    FACT_FINANCE_PIVOTED_DE_FINAL, FACT_COSTS_AND_TAXES_DE, FACT_FINANCE_DE, \
    FACT_OWN_SALES_ENRICHED_DE_FINAL, FACT_OWN_SALES_ENRICHED_DE, DIM_PRODUCT_DE_SQL, DIM_PRODUCT_DE_SQL, \
    DIM_PRODUCT_DE, DIM_CUSTOMER_DE_FINAL, DIM_CUSTOMER_DE, FACT_OWN_PROMOTIONS_ENRICHED_DE, \
    FACT_OWN_PROMOTIONS_ENRICHED_DE_FINAL, FACT_EVENT_ANALYTICS_DE_FINAL, FACT_EVENT_ANALYTICS_DE, \
    FACT_WEEKLY_ANALYTICS_DE_FINAL, FACT_WEEKLY_ANALYTICS_DE, \
    DF_SSP_CALENDAR_DE, FACT_OWN_SALES_ENRICHED_DE_FINAL, FACT_OWN_SALES_ENRICHED_DE, DIM_CUSTOMER, DIM_GEO_DE_FINAL, \
    DIM_GEO_DE, DIM_PRODUCT_DE_FINAL, join_cols_sales_cust_frde, group_by_col_finance_pivot_frde, \
    gicp_cols_finance_pivoted_frde, finance_pivoted_selected_columns_frde, DIM_PRODUCT_FR, pivot_col_frde, \
    agg_col_finance_pivoted_frde, kpi_list_fill_na_frde, group_by_cols_sales_pivot_frde, sum_columns_sellout_agg_frde, \
    kpi_list_finance_pivoted_frde, finance_pivoted_weekly_sum_kpis_fr, gicp_col_finance_pivoted_weekly_frde, \
    finance_pivoted_weekly_sum_kpis_de, FACT_EVENT_ANALYTICS_IN_FINAL, FACT_EVENT_ANALYTICS_IN, \
    FACT_WEEKLY_ANALYTICS_IN_FINAL, FACT_WEEKLY_ANALYTICS_IN, FACT_FINANCE_IN, FACT_COSTS_AND_TAXES_IN, \
    FACT_FINANCE_PIVOTED_IN_FINAL, join_cols_finance_sales_in,FACT_EVENT_ANALYTICS_BE,FACT_EVENT_ANALYTICS_BE_FINAL,\
    DIM_GEO_BE_FINAL,DIM_GEO_BE,DIM_PRODUCT_BE,DIM_PRODUCT_BE_FINAL,\
    DIM_CUSTOMER_BE_FINAL,DIM_CUSTOMER_BE,FACT_OWN_SALES_ENRICHED_BE_FINAL,\
    DF_SSP_CALENDAR_BE,FACT_OWN_SALES_ENRICHED_BE,FACT_COMP_SALES_ENRICHED_BE_FINAL,DF_SSP_CALENDAR_BE,\
    FACT_COMP_SALES_ENRICHED_BE,FACT_OWN_PROMOTIONS_ENRICHED_BE,FACT_OWN_PROMOTIONS_ENRICHED_BE_FINAL,\
	JOIN_COLS_SALES_CUST_BSS,GROUP_BY_COL_FINANCE_PIVOT_BSS,PIVOT_COL_BSS,AGG_COL_FINANCE_PIVOTED_BSS,KPI_LIST_FILL_NA_BSS,GROUP_BY_COLS_SALES_PIVOT_BSS,\
    SUM_COLUMNS_SELLOUT_AGG_BSS,DIM_CUSTOMER_BE_ENRICHED,FACT_FINANCE_BE_ENRICHED,DIM_PRODUCT_BE_ENRICHED,KPI_LIST_FINANCE_PIVOTED_BSS,\
	DIM_PRODUCT_BE_ENRICHED,FINANCE_PIVOTED_WEEKLY_SUM_KPIS_BSS,GICP_COLS_FINANCE_PIVOTED_WEEKLY_BSS,GICP_COLS_FINANCE_PIVOTED_BSS,\
    FACT_FINANCE_PIVOTED_BE_FINAL,FACT_COSTS_AND_TAXES_BE,FINANCE_PIVOTED_SELECTED_COLUMNS_BSS,\
    FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_BE_FINAL,FACT_OWN_PROMOTIONS_ENRICHED_BE,\
    FACT_OWN_SALES_ENRICHED_BE,CUSTOMER_SELECTED_COLUMNS_BSS,FACT_WEEKLY_ANALYTICS_BE_FINAL,FACT_WEEKLY_ANALYTICS_BE,\
    DIM_GEO_SE_FINAL,DIM_GEO_SE,DIM_PRODUCT_SE,DIM_PRODUCT_SE_FINAL,\
    DIM_CUSTOMER_SE_FINAL,DIM_CUSTOMER_SE,FACT_OWN_SALES_ENRICHED_SE_FINAL,\
    DF_SSP_CALENDAR_SE,FACT_OWN_SALES_ENRICHED_SE,FACT_COMP_SALES_ENRICHED_SE_FINAL,DF_SSP_CALENDAR_SE,\
    FACT_COMP_SALES_ENRICHED_SE,FACT_OWN_PROMOTIONS_ENRICHED_SE,FACT_OWN_PROMOTIONS_ENRICHED_SE_FINAL,\
	DIM_CUSTOMER_SE_ENRICHED,FACT_FINANCE_SE_ENRICHED,DIM_PRODUCT_SE_ENRICHED,\
	DIM_PRODUCT_SE_ENRICHED,FACT_FINANCE_PIVOTED_SE_FINAL,FACT_COSTS_AND_TAXES_SE,\
    FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_SE_FINAL,FACT_OWN_PROMOTIONS_ENRICHED_SE,\
    FACT_OWN_SALES_ENRICHED_SE,CUSTOMER_SELECTED_COLUMNS_BSS,FACT_WEEKLY_ANALYTICS_SE_FINAL,FACT_WEEKLY_ANALYTICS_SE,FACT_EVENT_ANALYTICS_SE,FACT_EVENT_ANALYTICS_SE_FINAL,\
    DIM_GEO_ES_FINAL,DIM_GEO_ES,DIM_PRODUCT_ES,DIM_PRODUCT_ES_FINAL,\
    DIM_CUSTOMER_ES_FINAL,DIM_CUSTOMER_ES,FACT_OWN_SALES_ENRICHED_ES_FINAL,\
    DF_SSP_CALENDAR_ES,FACT_OWN_SALES_ENRICHED_ES,FACT_COMP_SALES_ENRICHED_ES_FINAL,DF_SSP_CALENDAR_ES,\
    FACT_COMP_SALES_ENRICHED_ES,FACT_OWN_PROMOTIONS_ENRICHED_ES,FACT_OWN_PROMOTIONS_ENRICHED_ES_FINAL,\
	DIM_CUSTOMER_ES_ENRICHED,FACT_FINANCE_ES_ENRICHED,DIM_PRODUCT_ES_ENRICHED,\
	DIM_PRODUCT_ES_ENRICHED,FACT_FINANCE_PIVOTED_ES_FINAL,FACT_COSTS_AND_TAXES_ES,\
    FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_ES_FINAL,FACT_OWN_PROMOTIONS_ENRICHED_ES,\
    FACT_OWN_SALES_ENRICHED_ES,FACT_WEEKLY_ANALYTICS_ES_FINAL,FACT_WEEKLY_ANALYTICS_ES,FACT_EVENT_ANALYTICS_ES,FACT_EVENT_ANALYTICS_ES_FINAL,DIM_PRODUCT_SEMANTIC_ES,DIM_CUSTOMER_SEMANTIC_ES,DIM_PRODUCT_PL, DIM_PRODUCT_PL_FINAL, DIM_GEO_PL, DIM_GEO_PL_FINAL, DIM_CUSTOMER_PL, DIM_CUSTOMER_PL_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_PL, FACT_OWN_PROMOTIONS_ENRICHED_PL_FINAL, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL_FINAL, FACT_PROMOTIONS_DF_EXPLODED, FACT_PROMOTIONS_DF_CLIPPED, FACT_EVENT_ANALYTICS_PL, FACT_EVENT_ANALYTICS_PL_FINAL, FACT_WEEKLY_ANALYTICS_PL, FACT_WEEKLY_ANALYTICS_PL_FINAL, FACT_OWN_SALES_ENRICHED_PL, FACT_OWN_SALES_ENRICHED_PL_FINAL, DF_SSP_CALENDAR_PL, DF_JOINED_OWN_SALES_SSP, FACT_COMP_SALES_ENRICHED_PL, FACT_COMP_SALES_ENRICHED_PL_FINAL, DF_JOINED_COMP_SALES_SSP, gicp_cols,join_cols_sales_cust_pl, group_by_col_finance_pivot_pl, \
    gicp_cols_finance_pivoted_pl, finance_pivoted_selected_columns_pl, DIM_PRODUCT_FR, pivot_col_pl, \
    agg_col_finance_pivoted_pl, kpi_list_fill_na_pl, group_by_cols_sales_pivot_pl, sum_columns_sellout_agg_pl, \
    kpi_list_finance_pivoted_pl, finance_pivoted_weekly_sum_kpis_pl, gicp_col_finance_pivoted_weekly_pl, FACT_OWN_SALES_ENRICHED_PL, \
    FACT_OWN_PROMOTIONS_ENRICHED_PL, FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_IN_FINAL, DIM_PRODUCT_PL_FINAL, DIM_PRODUCT_PL, \
    DIM_PRODUCT_PL_SQL, DIM_GEO_PL_FINAL, DIM_GEO_PL, DIM_CUSTOMER_PL_FINAL, DIM_CUSTOMER_PL, \
    FACT_OWN_PROMOTIONS_ENRICHED_PL_FINAL, FACT_EVENT_ANALYTICS_PL_FINAL, FACT_EVENT_ANALYTICS_PL, \
    FACT_WEEKLY_ANALYTICS_PL_FINAL, \
    FACT_WEEKLY_ANALYTICS_PL,FACT_FINANCE_PIVOTED_PL_FINAL,FACT_COSTS_AND_TAXES_PL,FACT_FINANCE_PL,scoped_customer_name_fr,scoped_customer_name_de

from data_engineering.data_processing.feature.feature_fact_secondary_sellin_in import \
    change_inf_to_null
from data_engineering.data_processing.feature.feature_semantic_360_data import \
    product_au_schema_transformation, product_uk_schema_transformation, merge_finance_sales_weekly_data_ca, \
    product_mx_schema_transformation, final_own_sales_transformation, \
    filter_min_date_and_day, create_date_ranges_promotions, pivot_finance_data_ca, \
    create_clipped_date, final_promo_data, pivot_finance_data, calculate_kgs_per_unit_finance, \
    prepare_finance_daily_level_data, prepare_finance_at_weekly_level, merge_finance_sales_weekly_data, \
    add_vat_rate_finance, prepare_finance_pivoted_data, apply_schema_change_promotions_enriched_in, \
    final_own_sales_transformation_in, final_comp_sales_transformation, product_ca_schema_transformation, \
    product_fr_schema_transformation, product_de_schema_transformation, pivot_finance_data_frde, \
    merge_finance_sales_weekly_data_frde, calculate_kgs_per_unit_finance_frde, prepare_finance_daily_level_data_frde, \
    prepare_finance_at_weekly_level_frde, add_vat_rate_finance_frde, prepare_finance_pivoted_data_frde,\
    customer_schema_transformation_bss,fact_own_promotions_enriched_schema_transformation_bss,prepare_finance_pivoted_data_bss,\
    add_vat_rate_finance_bss,merge_finance_sales_weekly_data_bss,prepare_finance_at_weekly_level_bss,\
    prepare_finance_daily_level_data_bss,calculate_kgs_per_unit_finance_bss,pivot_finance_data_bss,\
    filter_min_date_and_day_bss,create_date_ranges_promotions,create_clipped_date,final_promo_data,product_pl_schema_transformation,pivot_finance_data_pl,merge_finance_sales_weekly_data_pl, calculate_kgs_per_unit_finance_pl, prepare_finance_daily_level_data_pl,prepare_finance_at_weekly_level_pl, add_vat_rate_finance_pl, prepare_finance_pivoted_data_pl,filter_last_years,convert_epoch_nanos_long_to_date


from data_engineering.data_processing.feature.utils import union_dataframes, change_nan_to_null, \
    union_dataframes_dim_cust


@logger
def create_business_product_semantic_360_data_dim_geo_au(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_AU_FINAL] = md_dict[DIM_GEO_AU]

    return md_dict

def _clean_datetime2(colname):
    c = F.col(colname)

    # normalize bad placeholders to NULL
    c = F.when(c.isNull(), None) \
         .when(F.trim(c) == "", None) \
         .when(F.lower(F.trim(c)).isin("na", "n/a", "null", "none"), None) \
         .otherwise(c)

    # parse formats (supports your SQL example: 2026-01-02 09:24:57.0640093)
    return F.coalesce(
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss.SSSSSSS"),   # 7 fractional digits
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss.SSS"),       # milliseconds
        F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss"),           # seconds
        F.to_timestamp(c)                                   # fallback
    )

@logger
def create_business_product_semantic_360_data_dim_geo_uk(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    df = md_dict[DIM_GEO_UK]

    # ✅ FIX: make sure datetime2 columns are real timestamps or NULL
    if "created_at" in df.columns:
        df = df.withColumn("created_at", _clean_datetime2("created_at"))
    if "updated_at" in df.columns:
        df = df.withColumn("updated_at", _clean_datetime2("updated_at"))

    md_dict[DIM_GEO_UK_FINAL] = df
    return md_dict
# def create_business_product_semantic_360_data_dim_geo_uk(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
#     """This function is used to  process sp_spends data and drops duplicates (if any).

#     :param input_dict: This is the filtered input.json by process name
#     :param spark: Spark Session.
#     :return: Returns sp_spends dataframe
#     """
#     job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
#     md_dict = job_obj.data_dict

#     md_dict[DIM_GEO_UK_FINAL] = md_dict[DIM_GEO_UK]

#     return md_dict


@logger
def create_business_product_semantic_360_data_dim_geo_mx(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_MX_FINAL] = md_dict[DIM_GEO_MX]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_geo_in(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DIM_GEO_IN_FINAL] = md_dict[DIM_GEO_IN]
    return md_dict


@logger
def create_business_product_semantic_360_data_dim_product_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_AU] = product_au_schema_transformation(md_dict[DIM_PRODUCT_AU])

    md_dict[DIM_PRODUCT_AU_FINAL] = md_dict[DIM_PRODUCT_AU]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_product_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_UK] = product_uk_schema_transformation(md_dict[DIM_PRODUCT_UK])

    md_dict[DIM_PRODUCT_UK_FINAL] = md_dict[DIM_PRODUCT_UK]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_product_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_MX] = product_mx_schema_transformation(md_dict[DIM_PRODUCT_MX])

    md_dict[DIM_PRODUCT_MX_FINAL] = md_dict[DIM_PRODUCT_MX]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_product_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_IN] = change_inf_to_null(md_dict[DIM_PRODUCT_IN])

    md_dict[DIM_PRODUCT_IN_FINAL] = md_dict[DIM_PRODUCT_IN]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_AU_FINAL] = md_dict[DIM_CUSTOMER_AU]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_UK_FINAL] = md_dict[DIM_CUSTOMER_UK]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DIM_CUSTOMER_IN_FINAL] = md_dict[DIM_CUSTOMER_IN]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_MX_FINAL] = md_dict[DIM_CUSTOMER_MX]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_dates(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_intermediary_customer_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_INTERMEDIARY_CUSTOMER_AU_FINAL] = md_dict[DIM_INTERMEDIARY_CUSTOMER_AU]
    return md_dict


@logger
def create_business_product_semantic_360_data_dim_intermediary_customer_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_INTERMEDIARY_CUSTOMER_UK_FINAL] = md_dict[DIM_INTERMEDIARY_CUSTOMER_UK]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_intermediary_customer_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_INTERMEDIARY_CUSTOMER_IN_FINAL] = md_dict[DIM_INTERMEDIARY_CUSTOMER_IN]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_au(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_AU_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_AU]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_uk(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_UK_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_UK]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_mx(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_MX_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_MX]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_in(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    # md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN] = apply_schema_change_promotions_enriched_in(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_event_analytics_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_AU_FINAL] = md_dict[FACT_EVENT_ANALYTICS_AU]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_event_analytics_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_EVENT_ANALYTICS_UK_FINAL] = md_dict[FACT_EVENT_ANALYTICS_UK]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_event_analytics_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_EVENT_ANALYTICS_MX_FINAL] = md_dict[FACT_EVENT_ANALYTICS_MX]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_event_analytics_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_EVENT_ANALYTICS_IN_FINAL] = md_dict[FACT_EVENT_ANALYTICS_IN]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_AU_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_AU]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_UK_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_UK]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_MX_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_MX]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_IN_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_IN]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_AU],
                                                                      md_dict[DF_SSP_CALENDAR_AU])
    md_dict[FACT_OWN_SALES_ENRICHED_AU_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_UK],
                                                                      md_dict[DF_SSP_CALENDAR_UK])
    md_dict[FACT_OWN_SALES_ENRICHED_UK_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_MX],
                                                                      md_dict[DF_SSP_CALENDAR_MX])
    md_dict[FACT_OWN_SALES_ENRICHED_MX_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_SSP_CALENDAR_IN] = change_nan_to_null(md_dict[DF_SSP_CALENDAR_IN])
    md_dict[FACT_OWN_SALES_ENRICHED_IN] = change_nan_to_null(md_dict[FACT_OWN_SALES_ENRICHED_IN])

    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation_in(md_dict[FACT_OWN_SALES_ENRICHED_IN],
                                                                         md_dict[DF_SSP_CALENDAR_IN])
    md_dict[FACT_OWN_SALES_ENRICHED_IN_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_AU],
                                                                        md_dict[DF_SSP_CALENDAR_AU])
    md_dict[FACT_COMP_SALES_ENRICHED_AU_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_UK],
                                                                        md_dict[DF_SSP_CALENDAR_UK])
    md_dict[FACT_COMP_SALES_ENRICHED_UK_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_MX],
                                                                        md_dict[DF_SSP_CALENDAR_MX])
    md_dict[FACT_COMP_SALES_ENRICHED_MX_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_IN],
                                                                        md_dict[DF_SSP_CALENDAR_IN])
    md_dict[FACT_COMP_SALES_ENRICHED_IN_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_au(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_AU] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_AU],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_AU])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_AU])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_AU_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_uk(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_UK] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_UK],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_UK])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_UK])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_UK_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_mx(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_MX] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_MX],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_MX])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_MX])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_MX_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_in(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_IN],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_IN])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_IN_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_au(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data(md_dict[FACT_FINANCE_AU], md_dict[FACT_OWN_SALES_ENRICHED_AU],
                                                join_cols_finance_sales,
                                                group_by_cols_finance_pivot, pivot_col, agg_col_finance_pivoted,
                                                kpi_list_fill_na)

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance(md_dict[FINANCE_PIVOT],
                                                                                md_dict[DIM_PRODUCT_AU])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level(md_dict[FACT_OWN_SALES_ENRICHED_AU],
                                                                      md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                      finance_pivoted_weekly_sum_kpis,
                                                                      gicp_cols_finance_pivoted)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                  md_dict[FACT_OWN_SALES_ENRICHED_AU],
                                                                                  gicp_cols_finance_pivoted)
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                              md_dict[FACT_COSTS_AND_TAXES_AU])

    md_dict[FACT_FINANCE_PIVOTED_AU_FINAL] = prepare_finance_pivoted_data(md_dict[DF_FINAL_SEMANTIC_FINANCE])


    return md_dict


def create_business_product_semantic_360_data_fact_finance_pivoted_uk(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data(md_dict[FACT_FINANCE_UK], md_dict[FACT_OWN_SALES_ENRICHED_UK],
                                                join_cols_finance_sales,
                                                group_by_cols_finance_pivot, pivot_col, agg_col_finance_pivoted,
                                                kpi_list_fill_na)

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance(md_dict[FINANCE_PIVOT],
                                                                                md_dict[DIM_PRODUCT_UK])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level(md_dict[FACT_OWN_SALES_ENRICHED_UK],
                                                                      md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                      finance_pivoted_weekly_sum_kpis,
                                                                      gicp_cols_finance_pivoted)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                  md_dict[FACT_OWN_SALES_ENRICHED_UK],
                                                                                  gicp_cols_finance_pivoted)
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                              md_dict[FACT_COSTS_AND_TAXES_UK])

    md_dict[FACT_FINANCE_PIVOTED_UK_FINAL] = prepare_finance_pivoted_data(md_dict[DF_FINAL_SEMANTIC_FINANCE])

    return md_dict


def create_business_product_semantic_360_data_fact_finance_pivoted_in(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data(md_dict[FACT_FINANCE_IN], md_dict[FACT_OWN_SALES_ENRICHED_IN],
                                                join_cols_finance_sales_in,
                                                group_by_cols_finance_pivot, pivot_col, agg_col_finance_pivoted,
                                                kpi_list_fill_na)

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance(md_dict[FINANCE_PIVOT],
                                                                                md_dict[DIM_PRODUCT_IN])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level(md_dict[FACT_OWN_SALES_ENRICHED_IN],
                                                                      md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                      finance_pivoted_weekly_sum_kpis,
                                                                      gicp_cols_finance_pivoted)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                  md_dict[FACT_OWN_SALES_ENRICHED_IN],
                                                                                  gicp_cols_finance_pivoted)
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                              md_dict[FACT_COSTS_AND_TAXES_IN])

    md_dict[FACT_FINANCE_PIVOTED_IN_FINAL] = prepare_finance_pivoted_data(md_dict[DF_FINAL_SEMANTIC_FINANCE])

    return md_dict


def create_business_product_semantic_360_data_fact_finance_pivoted_mx(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data(md_dict[FACT_FINANCE_MX], md_dict[FACT_OWN_SALES_ENRICHED_MX],
                                                join_cols_finance_sales,
                                                group_by_cols_finance_pivot, pivot_col, agg_col_finance_pivoted,
                                                kpi_list_fill_na)

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance(md_dict[FINANCE_PIVOT],
                                                                                md_dict[DIM_PRODUCT_MX])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level(md_dict[FACT_OWN_SALES_ENRICHED_MX],
                                                                      md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                      finance_pivoted_weekly_sum_kpis,
                                                                      gicp_cols_finance_pivoted)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                  md_dict[FACT_OWN_SALES_ENRICHED_MX],
                                                                                  gicp_cols_finance_pivoted)
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                              md_dict[FACT_COSTS_AND_TAXES_MX])

    md_dict[FACT_FINANCE_PIVOTED_MX_FINAL] = prepare_finance_pivoted_data(md_dict[DF_FINAL_SEMANTIC_FINANCE])

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_geo_ca(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_CA_FINAL] = md_dict[DIM_GEO_CA]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_product_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_CA] = product_ca_schema_transformation(md_dict[DIM_PRODUCT_CA])

    md_dict[DIM_PRODUCT_CA_FINAL] = md_dict[DIM_PRODUCT_CA]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_CA_FINAL] = md_dict[DIM_CUSTOMER_CA]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_ca(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_CA_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_CA]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_event_analytics_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_CA_FINAL] = md_dict[FACT_EVENT_ANALYTICS_CA]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_CA_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_CA]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_CA],
                                                                      md_dict[DF_SSP_CALENDAR_CA])
    md_dict[FACT_OWN_SALES_ENRICHED_CA_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_CA],
                                                                        md_dict[DF_SSP_CALENDAR_CA])
    md_dict[FACT_COMP_SALES_ENRICHED_CA_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_ca(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_CA] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_CA],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_CA])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_CA])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_CA_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_ca(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data_ca(md_dict[FACT_FINANCE_CA], md_dict[FACT_OWN_SALES_ENRICHED_CA],
                                                   join_cols_finance_sales,
                                                   group_by_cols_finance_pivot, pivot_col, agg_col_finance_pivoted,
                                                   kpi_list_fill_na, md_dict[DIM_CUSTOMER_CA])

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance(md_dict[FINANCE_PIVOT],
                                                                                md_dict[DIM_PRODUCT_CA])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level(md_dict[FACT_OWN_SALES_ENRICHED_CA],
                                                                      md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                      finance_pivoted_weekly_sum_kpis,
                                                                      gicp_cols_finance_pivoted)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_ca(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                     md_dict[
                                                                                         FACT_OWN_SALES_ENRICHED_CA],
                                                                                     gicp_cols_finance_pivoted,
                                                                                     md_dict[DIM_CUSTOMER_CA])
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                              md_dict[FACT_COSTS_AND_TAXES_CA])

    md_dict[FACT_FINANCE_PIVOTED_CA_FINAL] = prepare_finance_pivoted_data(md_dict[DF_FINAL_SEMANTIC_FINANCE])

    return md_dict


def create_business_product_semantic_360_data_dim_product_fr(
        job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_FR] = product_fr_schema_transformation(md_dict[DIM_PRODUCT_FR])

    md_dict[DIM_PRODUCT_FR_FINAL] = md_dict[DIM_PRODUCT_FR]

    return md_dict


def create_business_product_semantic_360_data_dim_product_de(
        job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_DE] = product_de_schema_transformation(md_dict[DIM_PRODUCT_DE])

    md_dict[DIM_PRODUCT_DE_FINAL] = md_dict[DIM_PRODUCT_DE]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_geo_fr(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_FR_FINAL] = md_dict[DIM_GEO_FR]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_geo_de(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_DE_FINAL] = md_dict[DIM_GEO_DE]

    return md_dict


def create_business_product_semantic_360_data_dim_customer_fr(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_FR_FINAL] =  md_dict[DIM_CUSTOMER_FR]

    return md_dict


def create_business_product_semantic_360_data_dim_customer_de(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_DE_FINAL] =  md_dict[DIM_CUSTOMER_DE]

    return md_dict


def create_business_product_semantic_360_data_fact_own_promotions_enriched_fr(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR],["promo_start_date","promo_end_date"])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR]

    return md_dict


def create_business_product_semantic_360_data_fact_own_promotions_enriched_de(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE],["promo_start_date","promo_end_date"])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE]

    return md_dict


def create_business_product_semantic_360_data_fact_event_analytics_fr(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_FR_FINAL] = md_dict[FACT_EVENT_ANALYTICS_FR]

    return md_dict


def create_business_product_semantic_360_data_fact_event_analytics_de(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_DE_FINAL] = md_dict[FACT_EVENT_ANALYTICS_DE]

    return md_dict


def create_business_product_semantic_360_data_fact_weekly_analytics_fr(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_FR_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_FR]

    return md_dict


def create_business_product_semantic_360_data_fact_weekly_analytics_de(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_DE_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_DE]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_fr(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DF_SSP_CALENDAR_FR] = convert_epoch_nanos_long_to_date(md_dict[DF_SSP_CALENDAR_FR],["start_date"])

    md_dict[FACT_OWN_SALES_ENRICHED_FR] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_FR],["date_start"])

    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_FR],
                                                                      md_dict[DF_SSP_CALENDAR_FR])
    md_dict[FACT_OWN_SALES_ENRICHED_FR_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_de(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[DF_SSP_CALENDAR_DE] = convert_epoch_nanos_long_to_date(md_dict[DF_SSP_CALENDAR_DE],["start_date"])

    md_dict[FACT_OWN_SALES_ENRICHED_DE] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_DE],["date_start"])

    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_DE],
                                                                      md_dict[DF_SSP_CALENDAR_DE])
    md_dict[FACT_OWN_SALES_ENRICHED_DE_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]
    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_fr(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_COMP_SALES_ENRICHED_FR] = convert_epoch_nanos_long_to_date(md_dict[FACT_COMP_SALES_ENRICHED_FR],["date_start"])

    md_dict[DF_SSP_CALENDAR_FR] = convert_epoch_nanos_long_to_date(md_dict[DF_SSP_CALENDAR_FR],["start_date"])

    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_FR],
                                                                        md_dict[DF_SSP_CALENDAR_FR])
    md_dict[FACT_COMP_SALES_ENRICHED_FR_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_fr(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_SALES_ENRICHED_FR] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_FR],["date_start"])
    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR],["promo_start_date","promo_end_date"])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_FR],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_FR])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_FR_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)
    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_FR_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_FR_FINAL]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_de(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_COMP_SALES_ENRICHED_DE] = convert_epoch_nanos_long_to_date(md_dict[FACT_COMP_SALES_ENRICHED_DE],["date_start"])

    md_dict[DF_SSP_CALENDAR_DE] = convert_epoch_nanos_long_to_date(md_dict[DF_SSP_CALENDAR_DE],["start_date"])

    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_DE],
                                                                        md_dict[DF_SSP_CALENDAR_DE])
    md_dict[FACT_COMP_SALES_ENRICHED_DE_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_de(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_SALES_ENRICHED_DE] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_DE],["date_start"])
    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE],["promo_start_date","promo_end_date"])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_DE],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE])
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_DE])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DE_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)
    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DE_FINAL] =  md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DE_FINAL]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_fr(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data_frde(md_dict[FACT_FINANCE_FR], md_dict[FACT_OWN_SALES_ENRICHED_FR],
                                                     md_dict[DIM_CUSTOMER],
                                                     join_cols_sales_cust_frde,
                                                     group_by_col_finance_pivot_frde, pivot_col_frde,
                                                     agg_col_finance_pivoted_frde,
                                                     kpi_list_fill_na_frde, group_by_cols_sales_pivot_frde,
                                                     sum_columns_sellout_agg_frde)

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance_frde(md_dict[FINANCE_PIVOT],
                                                                                     md_dict[DIM_PRODUCT_FR])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data_frde(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted_frde)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level_frde(md_dict[FACT_OWN_SALES_ENRICHED_FR],
                                                                           md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                           finance_pivoted_weekly_sum_kpis_fr,
                                                                           gicp_col_finance_pivoted_weekly_frde)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_frde(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                       md_dict[
                                                                                           FACT_OWN_SALES_ENRICHED_FR],
                                                                                       md_dict[DIM_CUSTOMER],
                                                                                       gicp_cols_finance_pivoted_frde)
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance_frde(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                                   md_dict[FACT_COSTS_AND_TAXES_FR])

    md_dict[FACT_FINANCE_PIVOTED_FR_FINAL] = prepare_finance_pivoted_data_frde(md_dict[DF_FINAL_SEMANTIC_FINANCE],
                                                                               md_dict[DIM_CUSTOMER],
                                                                               finance_pivoted_selected_columns_frde)

    md_dict[FACT_FINANCE_PIVOTED_FR_FINAL] = md_dict[FACT_FINANCE_PIVOTED_FR_FINAL]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_de(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to process sp_spends data and drops duplicates (if any).

    :param job_obj: Job object containing logger and data_dict
    :param process_date: String representation of process date
    :return: Returns dictionary with updated dataframes
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data_frde(
        md_dict[FACT_FINANCE_DE],
        md_dict[FACT_OWN_SALES_ENRICHED_DE],
        md_dict[DIM_CUSTOMER],
        join_cols_sales_cust_frde,
        group_by_col_finance_pivot_frde,
        pivot_col_frde,
        agg_col_finance_pivoted_frde,
        kpi_list_fill_na_frde,
        group_by_cols_sales_pivot_frde,
        sum_columns_sellout_agg_frde
    )
    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance_frde(
        md_dict[FINANCE_PIVOT],
        md_dict[DIM_PRODUCT_DE]
    )
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data_frde(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF],
        kpi_list_finance_pivoted_frde
    )
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level_frde(
        md_dict[FACT_OWN_SALES_ENRICHED_DE],
        md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
        finance_pivoted_weekly_sum_kpis_de,
        gicp_col_finance_pivoted_weekly_frde
    )
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_frde(
        md_dict[DF_FINANCE_WEEKLY_DATA],
        md_dict[FACT_OWN_SALES_ENRICHED_DE],
        md_dict[DIM_CUSTOMER],
        gicp_cols_finance_pivoted_frde
    )
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance_frde(
        md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
        md_dict[FACT_COSTS_AND_TAXES_DE]
    )
    md_dict[FACT_FINANCE_PIVOTED_DE_FINAL] = prepare_finance_pivoted_data_frde(
        md_dict[DF_FINAL_SEMANTIC_FINANCE],
        md_dict[DIM_CUSTOMER],
        finance_pivoted_selected_columns_frde
    )
    md_dict[FACT_FINANCE_PIVOTED_DE_FINAL] = md_dict[FACT_FINANCE_PIVOTED_DE_FINAL]

    return md_dict

@logger
def create_business_product_semantic_360_data_dim_geo_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_BE_FINAL] = md_dict[DIM_GEO_BE]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_BE] = customer_schema_transformation_bss(
        md_dict[DIM_CUSTOMER_BE], CUSTOMER_SELECTED_COLUMNS_BSS
    )

    md_dict[DIM_CUSTOMER_BE_FINAL] = md_dict[DIM_CUSTOMER_BE]

    return md_dict

@logger
def create_business_product_semantic_360_data_dim_product_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_BE_FINAL] = md_dict[DIM_PRODUCT_BE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_OWN_SALES_ENRICHED_BE] = final_own_sales_transformation(
        md_dict[FACT_OWN_SALES_ENRICHED_BE], md_dict[DF_SSP_CALENDAR_BE]
    )
    md_dict[FACT_OWN_SALES_ENRICHED_BE_FINAL] = md_dict[FACT_OWN_SALES_ENRICHED_BE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_COMP_SALES_ENRICHED_BE] = final_comp_sales_transformation(
        md_dict[FACT_COMP_SALES_ENRICHED_BE], md_dict[DF_SSP_CALENDAR_BE]
    )
    md_dict[FACT_COMP_SALES_ENRICHED_BE_FINAL] = md_dict[FACT_COMP_SALES_ENRICHED_BE]
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE] = filter_min_date_and_day_bss(
        md_dict[FACT_OWN_SALES_ENRICHED_BE], md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE]
    )
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(
        md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE]
    )

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(
        md_dict[FACT_PROMOTIONS_DF_EXPLODED]
    )

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_BE_FINAL] = final_promo_data(
        md_dict[FACT_PROMOTIONS_DF_CLIPPED], gicp_cols
    )
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE] = fact_own_promotions_enriched_schema_transformation_bss(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_BE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data_bss(
        md_dict[FACT_FINANCE_BE_ENRICHED],
        md_dict[FACT_OWN_SALES_ENRICHED_BE],
        md_dict[DIM_CUSTOMER_BE_ENRICHED],
        JOIN_COLS_SALES_CUST_BSS,
        GROUP_BY_COL_FINANCE_PIVOT_BSS,
        PIVOT_COL_BSS,
        AGG_COL_FINANCE_PIVOTED_BSS,
        KPI_LIST_FILL_NA_BSS,
        GROUP_BY_COLS_SALES_PIVOT_BSS,
        SUM_COLUMNS_SELLOUT_AGG_BSS,
    )

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance_bss(
        md_dict[FINANCE_PIVOT], md_dict[DIM_PRODUCT_BE_ENRICHED]
    )
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data_bss(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], KPI_LIST_FINANCE_PIVOTED_BSS
    )
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level_bss(
        md_dict[FACT_OWN_SALES_ENRICHED_BE],
        md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
        FINANCE_PIVOTED_WEEKLY_SUM_KPIS_BSS,
        GICP_COLS_FINANCE_PIVOTED_WEEKLY_BSS,
    )
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_bss(
        md_dict[DF_FINANCE_WEEKLY_DATA],
        md_dict[FACT_OWN_SALES_ENRICHED_BE],
        md_dict[DIM_CUSTOMER_BE_ENRICHED],
        GICP_COLS_FINANCE_PIVOTED_BSS,
    )
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance_bss(
        md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA], md_dict[FACT_COSTS_AND_TAXES_BE]
    )

    md_dict[FACT_FINANCE_PIVOTED_BE_FINAL] = prepare_finance_pivoted_data_bss(
        md_dict[DF_FINAL_SEMANTIC_FINANCE],
        md_dict[DIM_CUSTOMER_BE_ENRICHED],
        FINANCE_PIVOTED_SELECTED_COLUMNS_BSS,
    )

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_BE_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_BE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_event_analytics_be(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_BE_FINAL] = md_dict[FACT_EVENT_ANALYTICS_BE]
    return md_dict

@logger
def create_business_product_semantic_360_data_dim_product_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_SE_FINAL] = md_dict[DIM_PRODUCT_SE]

    return md_dict

@logger
def create_business_product_semantic_360_data_dim_geo_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_SE_FINAL] = md_dict[DIM_GEO_SE]

    return md_dict

@logger
def create_business_product_semantic_360_data_dim_customer_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_SE] = customer_schema_transformation_bss(
        md_dict[DIM_CUSTOMER_SE], CUSTOMER_SELECTED_COLUMNS_BSS
    )

    md_dict[DIM_CUSTOMER_SE_FINAL] = md_dict[DIM_CUSTOMER_SE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_COMP_SALES_ENRICHED_SE] = final_comp_sales_transformation(
        md_dict[FACT_COMP_SALES_ENRICHED_SE], md_dict[DF_SSP_CALENDAR_SE]
    )
    md_dict[FACT_COMP_SALES_ENRICHED_SE_FINAL] = md_dict[FACT_COMP_SALES_ENRICHED_SE]
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_SE_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_SE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_event_analytics_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_SE_FINAL] = md_dict[FACT_EVENT_ANALYTICS_SE]
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_OWN_SALES_ENRICHED_SE] = final_own_sales_transformation(
        md_dict[FACT_OWN_SALES_ENRICHED_SE], md_dict[DF_SSP_CALENDAR_SE]
    )
    md_dict[FACT_OWN_SALES_ENRICHED_SE_FINAL] = md_dict[FACT_OWN_SALES_ENRICHED_SE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE] = fact_own_promotions_enriched_schema_transformation_bss(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE] = filter_min_date_and_day_bss(
        md_dict[FACT_OWN_SALES_ENRICHED_SE], md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE]
    )
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(
        md_dict[FACT_OWN_PROMOTIONS_ENRICHED_SE]
    )

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(
        md_dict[FACT_PROMOTIONS_DF_EXPLODED]
    )

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_SE_FINAL] = final_promo_data(
        md_dict[FACT_PROMOTIONS_DF_CLIPPED], gicp_cols
    )
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_se(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data_bss(
        md_dict[FACT_FINANCE_SE_ENRICHED],
        md_dict[FACT_OWN_SALES_ENRICHED_SE],
        md_dict[DIM_CUSTOMER_SE_ENRICHED],
        JOIN_COLS_SALES_CUST_BSS,
        GROUP_BY_COL_FINANCE_PIVOT_BSS,
        PIVOT_COL_BSS,
        AGG_COL_FINANCE_PIVOTED_BSS,
        KPI_LIST_FILL_NA_BSS,
        GROUP_BY_COLS_SALES_PIVOT_BSS,
        SUM_COLUMNS_SELLOUT_AGG_BSS,
    )

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance_bss(
        md_dict[FINANCE_PIVOT], md_dict[DIM_PRODUCT_SE_ENRICHED]
    )
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data_bss(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], KPI_LIST_FINANCE_PIVOTED_BSS
    )
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level_bss(
        md_dict[FACT_OWN_SALES_ENRICHED_SE],
        md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
        FINANCE_PIVOTED_WEEKLY_SUM_KPIS_BSS,
        GICP_COLS_FINANCE_PIVOTED_WEEKLY_BSS,
    )
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_bss(
        md_dict[DF_FINANCE_WEEKLY_DATA],
        md_dict[FACT_OWN_SALES_ENRICHED_SE],
        md_dict[DIM_CUSTOMER_SE_ENRICHED],
        GICP_COLS_FINANCE_PIVOTED_BSS,
    )
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance_bss(
        md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA], md_dict[FACT_COSTS_AND_TAXES_SE]
    )

    md_dict[FACT_FINANCE_PIVOTED_SE_FINAL] = prepare_finance_pivoted_data_bss(
        md_dict[DF_FINAL_SEMANTIC_FINANCE],
        md_dict[DIM_CUSTOMER_SE_ENRICHED],
        FINANCE_PIVOTED_SELECTED_COLUMNS_BSS,
    )

    return md_dict

@logger
def create_business_product_semantic_360_data_dim_geo_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_ES_FINAL] = md_dict[DIM_GEO_ES]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_customer_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_SEMANTIC_ES] = customer_schema_transformation_bss(
        md_dict[DIM_CUSTOMER_SEMANTIC_ES], CUSTOMER_SELECTED_COLUMNS_BSS
    )

    md_dict[DIM_CUSTOMER_ES_FINAL] = md_dict[DIM_CUSTOMER_SEMANTIC_ES]

    return md_dict

@logger
def create_business_product_semantic_360_data_dim_product_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe

    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[DIM_PRODUCT_ES_FINAL] = md_dict[DIM_PRODUCT_SEMANTIC_ES]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_OWN_SALES_ENRICHED_ES] = final_own_sales_transformation(
        md_dict[FACT_OWN_SALES_ENRICHED_ES], md_dict[DF_SSP_CALENDAR_ES]
    )
    md_dict[FACT_OWN_SALES_ENRICHED_ES_FINAL] = md_dict[FACT_OWN_SALES_ENRICHED_ES]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """

    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_COMP_SALES_ENRICHED_ES] = final_comp_sales_transformation(
        md_dict[FACT_COMP_SALES_ENRICHED_ES], md_dict[DF_SSP_CALENDAR_ES]
    )
    md_dict[FACT_COMP_SALES_ENRICHED_ES_FINAL] = md_dict[FACT_COMP_SALES_ENRICHED_ES]
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES] = filter_min_date_and_day_bss(
        md_dict[FACT_OWN_SALES_ENRICHED_ES], md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES]
    )
    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(
        md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES]
    )

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(
        md_dict[FACT_PROMOTIONS_DF_EXPLODED]
    )

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_ES_FINAL] = final_promo_data(
        md_dict[FACT_PROMOTIONS_DF_CLIPPED], gicp_cols
    )
    return md_dict

@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES] = fact_own_promotions_enriched_schema_transformation_bss(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_ES]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FINANCE_PIVOT] = pivot_finance_data_bss(
        md_dict[FACT_FINANCE_ES_ENRICHED],
        md_dict[FACT_OWN_SALES_ENRICHED_ES],
        md_dict[DIM_CUSTOMER_ES_ENRICHED],
        JOIN_COLS_SALES_CUST_BSS,
        GROUP_BY_COL_FINANCE_PIVOT_BSS,
        PIVOT_COL_BSS,
        AGG_COL_FINANCE_PIVOTED_BSS,
        KPI_LIST_FILL_NA_BSS,
        GROUP_BY_COLS_SALES_PIVOT_BSS,
        SUM_COLUMNS_SELLOUT_AGG_BSS,
    )

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance_bss(
        md_dict[FINANCE_PIVOT], md_dict[DIM_PRODUCT_ES_ENRICHED]
    )
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data_bss(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], KPI_LIST_FINANCE_PIVOTED_BSS
    )
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level_bss(
        md_dict[FACT_OWN_SALES_ENRICHED_ES],
        md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
        FINANCE_PIVOTED_WEEKLY_SUM_KPIS_BSS,
        GICP_COLS_FINANCE_PIVOTED_WEEKLY_BSS,
    )
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_bss(
        md_dict[DF_FINANCE_WEEKLY_DATA],
        md_dict[FACT_OWN_SALES_ENRICHED_ES],
        md_dict[DIM_CUSTOMER_ES_ENRICHED],
        GICP_COLS_FINANCE_PIVOTED_BSS,
    )
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance_bss(
        md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA], md_dict[FACT_COSTS_AND_TAXES_ES]
    )

    md_dict[FACT_FINANCE_PIVOTED_ES_FINAL] = prepare_finance_pivoted_data_bss(
        md_dict[DF_FINAL_SEMANTIC_FINANCE],
        md_dict[DIM_CUSTOMER_ES_ENRICHED],
        FINANCE_PIVOTED_SELECTED_COLUMNS_BSS,
    )

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_weekly_analytics_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_WEEKLY_ANALYTICS_ES_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_ES]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_event_analytics_es(
    job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict
    md_dict[FACT_EVENT_ANALYTICS_ES_FINAL] = md_dict[FACT_EVENT_ANALYTICS_ES]
    return md_dict

def create_business_product_semantic_360_data_dim_product_pl(
        job_obj: IJobDAO, process_date: str
) -> Dict[str, DataFrame]:
    """
    PL variant of dim_product processing.
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - dim_product)")
    md_dict = job_obj.data_dict

    # apply PL schema transformation
    md_dict[DIM_PRODUCT_PL] = product_pl_schema_transformation(md_dict[DIM_PRODUCT_PL])

    # final dataframe alias
    md_dict[DIM_PRODUCT_PL_FINAL] = md_dict[DIM_PRODUCT_PL]

    return md_dict


@logger
def create_business_product_semantic_360_data_dim_geo_pl(job_obj: IJobDAO, process_date: str) -> Dict[str, DataFrame]:
    """
    PL variant of dim_geo - simply forwards the dataframe to final.
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - dim_geo)")
    md_dict = job_obj.data_dict

    md_dict[DIM_GEO_PL_FINAL] = md_dict[DIM_GEO_PL]

    return md_dict


def create_business_product_semantic_360_data_dim_customer_pl(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    PL variant of dim_customer - simply forwards the dataframe to final.
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - dim_customer)")
    md_dict = job_obj.data_dict

    md_dict[DIM_CUSTOMER_PL_FINAL] = md_dict[DIM_CUSTOMER_PL]

    return md_dict


def create_business_product_semantic_360_data_fact_own_promotions_enriched_pl(job_obj: IJobDAO, process_date: str) -> \
        Dict[str, DataFrame]:
    """
    PL variant of fact_own_promotions_enriched - forwards to final.
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - fact_own_promotions_enriched)")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL],["promo_start_date","promo_end_date"])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL]

    return md_dict


def create_business_product_semantic_360_data_fact_event_analytics_pl(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    PL variant of fact_event_analytics - forwards to final.
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - fact_event_analytics)")
    md_dict = job_obj.data_dict

    md_dict[FACT_EVENT_ANALYTICS_PL_FINAL] = md_dict[FACT_EVENT_ANALYTICS_PL]

    return md_dict


def create_business_product_semantic_360_data_fact_weekly_analytics_pl(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    PL variant of fact_weekly_analytics - forwards to final.
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - fact_weekly_analytics)")
    md_dict = job_obj.data_dict

    md_dict[FACT_WEEKLY_ANALYTICS_PL_FINAL] = md_dict[FACT_WEEKLY_ANALYTICS_PL]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_sales_enriched_pl(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    PL variant of fact_own_sales_enriched:
    - Joins/enriches own sales with SSP calendar using final_own_sales_transformation
    - Sets the final dataframe key
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - fact_own_sales_enriched)")
    md_dict = job_obj.data_dict
    md_dict[DF_SSP_CALENDAR_PL] = convert_epoch_nanos_long_to_date(md_dict[DF_SSP_CALENDAR_PL],["start_date"])

    md_dict[FACT_OWN_SALES_ENRICHED_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_PL],["date_start"])
    
    md_dict[FACT_OWN_SALES_ENRICHED_PL] = filter_last_years(md_dict[FACT_OWN_SALES_ENRICHED_PL],"date_start")
    
    md_dict[DF_JOINED_OWN_SALES_SSP] = final_own_sales_transformation(md_dict[FACT_OWN_SALES_ENRICHED_PL],
                                                                      md_dict[DF_SSP_CALENDAR_PL])
    md_dict[FACT_OWN_SALES_ENRICHED_PL_FINAL] = md_dict[DF_JOINED_OWN_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_comp_sales_enriched_pl(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    PL variant of fact_comp_sales_enriched:
    - Joins/enriches competitor sales with SSP calendar using final_comp_sales_transformation
    - Sets the final dataframe key
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - fact_comp_sales_enriched)")
    md_dict = job_obj.data_dict
    md_dict[FACT_COMP_SALES_ENRICHED_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_COMP_SALES_ENRICHED_PL],["date_start"])

    md_dict[DF_SSP_CALENDAR_PL] = convert_epoch_nanos_long_to_date(md_dict[DF_SSP_CALENDAR_PL],["start_date"])

    md_dict[FACT_COMP_SALES_ENRICHED_PL] = filter_last_years(md_dict[FACT_COMP_SALES_ENRICHED_PL],"date_start")

    md_dict[DF_JOINED_COMP_SALES_SSP] = final_comp_sales_transformation(md_dict[FACT_COMP_SALES_ENRICHED_PL],
                                                                        md_dict[DF_SSP_CALENDAR_PL])
    md_dict[FACT_COMP_SALES_ENRICHED_PL_FINAL] = md_dict[DF_JOINED_COMP_SALES_SSP]

    return md_dict


@logger
def create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_pl(job_obj: IJobDAO,
                                                                                     process_date: str) -> Dict[
    str, DataFrame]:
    """
    PL variant of the weekly promotions enrichment pipeline.
    Steps (same as FR/DE originals):
     - filter_min_date_and_day using own sales enriched and promotions_enriched
     - explode promotions into date ranges
     - clip date ranges
     - generate final weekly promo data with final_promo_data (uses gicp_cols)
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks (PL - fact_own_promotions_enriched_weekly)")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_SALES_ENRICHED_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_PL],["date_start"])
    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL],["promo_start_date","promo_end_date"])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL] = filter_min_date_and_day(md_dict[FACT_OWN_SALES_ENRICHED_PL],
                                                                       md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL])

    md_dict[FACT_PROMOTIONS_DF_EXPLODED] = create_date_ranges_promotions(md_dict[FACT_OWN_PROMOTIONS_ENRICHED_PL])

    md_dict[FACT_PROMOTIONS_DF_CLIPPED] = create_clipped_date(md_dict[FACT_PROMOTIONS_DF_EXPLODED])

    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL_FINAL] = final_promo_data(md_dict[FACT_PROMOTIONS_DF_CLIPPED],
                                                                             gicp_cols)
    md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL_FINAL] = md_dict[FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL_FINAL]

    return md_dict

@logger
def create_business_product_semantic_360_data_fact_finance_pivoted_pl(job_obj: IJobDAO, process_date: str) -> Dict[
    str, DataFrame]:
    """
    This function is used to  process sp_spends data and drops duplicates (if any).

    :param input_dict: This is the filtered input.json by process name
    :param spark: Spark Session.
    :return: Returns sp_spends dataframe
    """
    job_obj.logger.info("INFO: advanced_features_zone building the lego blocks")
    md_dict = job_obj.data_dict

    md_dict[FACT_OWN_SALES_ENRICHED_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_OWN_SALES_ENRICHED_PL],["date_start"])
    md_dict[FACT_FINANCE_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_FINANCE_PL],["date_start","date_end"])
    md_dict[FACT_COSTS_AND_TAXES_PL] = convert_epoch_nanos_long_to_date(md_dict[FACT_COSTS_AND_TAXES_PL],["date_start"])


    md_dict[FINANCE_PIVOT] = pivot_finance_data_pl(md_dict[FACT_FINANCE_PL], md_dict[FACT_OWN_SALES_ENRICHED_PL],
                                                     md_dict[DIM_CUSTOMER],
                                                     join_cols_sales_cust_pl,
                                                     group_by_col_finance_pivot_pl, pivot_col_pl,
                                                     agg_col_finance_pivoted_pl,
                                                     kpi_list_fill_na_pl, group_by_cols_sales_pivot_pl,
                                                     sum_columns_sellout_agg_pl)

    md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF] = calculate_kgs_per_unit_finance_pl(md_dict[FINANCE_PIVOT],
                                                                                     md_dict[DIM_PRODUCT_PL])
    md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA] = prepare_finance_daily_level_data_pl(
        md_dict[CALCULATE_KGS_PER_UNIT_FINANCE_DF], kpi_list_finance_pivoted_pl)
    md_dict[DF_FINANCE_WEEKLY_DATA] = prepare_finance_at_weekly_level_pl(md_dict[FACT_OWN_SALES_ENRICHED_PL],
                                                                           md_dict[DF_PREPARE_FINANCE_DAILY_LEVEL_DATA],
                                                                           finance_pivoted_weekly_sum_kpis_pl,
                                                                           gicp_col_finance_pivoted_weekly_pl)
    md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA] = merge_finance_sales_weekly_data_pl(md_dict[DF_FINANCE_WEEKLY_DATA],
                                                                                       md_dict[
                                                                                           FACT_OWN_SALES_ENRICHED_PL],
                                                                                       md_dict[DIM_CUSTOMER],
                                                                                       gicp_cols_finance_pivoted_pl)
    md_dict[DF_FINAL_SEMANTIC_FINANCE] = add_vat_rate_finance_pl(md_dict[DF_MERGE_FINANCE_SALES_WEEKLY_DATA],
                                                                   md_dict[FACT_COSTS_AND_TAXES_PL])

    md_dict[FACT_FINANCE_PIVOTED_PL_FINAL] = prepare_finance_pivoted_data_pl(md_dict[DF_FINAL_SEMANTIC_FINANCE],
                                                                               md_dict[DIM_CUSTOMER],
                                                                               finance_pivoted_selected_columns_pl)

    md_dict[FACT_FINANCE_PIVOTED_PL_FINAL] = md_dict[FACT_FINANCE_PIVOTED_PL_FINAL]

    return md_dict