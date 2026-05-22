# from srm.data_engineering.data_processing.dags.dag_pre_checks import (
#     start_pre_checks_sales, start_pre_checks_promotions, start_pre_checks_finance
# )

# from srm.data_engineering.data_processing.dags.dag_dim_product import (
#     create_business_product_dimensions_dim_product_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_dim_product_pnl import (
#     create_dim_product_pnl_de, create_dim_product_pnl_fr
# )

# from srm.data_engineering.data_processing.dags.dag_dim_customer_pnl import (
#     create_business_product_dimensions_dim_customer_pnl_fr, ...
# )

# from srm.data_engineering.data_processing.dags.dag_dim_customer import (
#     create_business_product_dimensions_dim_customer_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_dim_geo import (
#     create_business_product_dimensions_dim_geo_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_dim_date import (
#     create_business_product_dimensions_dim_date_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_dim_intermediary_customer import (
#     create_business_product_dimensions_dim_intermediary_customer_in,
# )

# from srm.data_engineering.data_processing.dags.dag_fact_own_sellout import (
#     create_business_product_fact_own_sellout_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_fact_competitor_sellout import (
#     create_business_product_fact_competitor_sellout_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_fact_finance import (
#     create_business_product_fact_finance_au, ...
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_finance import (
#     create_business_product_fact_finance_table,
# )

# from srm.data_engineering.data_processing.dags.dag_fact_costs import (
#     create_business_product_fact_costs_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_fact_trade_activity import (
#     create_business_product_fact_trade_activity_au, ...
# )

# from srm.data_engineering.data_processing.dags.dag_fact_secondary_sellin import (
#     create_business_product_fact_secondary_sellin_in
# )

# from srm.data_engineering.ddl.ddl_business_product_creation import (
#     create_business_product_dimensions,
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_own_sellout import (
#     create_business_product_fact_own_sellout_table,
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_own_promotions import (
#     create_business_product_fact_own_promotions_table,
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_finance import (
#     create_business_product_fact_finance_table,
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_costs import (
#     create_business_product_fact_costs_table,
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_competitor_sellout import (
#     create_business_product_fact_competitor_sellout_table,
# )

# from srm.data_engineering.ddl.ddl_business_product_fact_secondary_sellin import \
#     create_business_product_fact_secondary_sellin_table

# from srm.data_engineering.ddl.ddl_business_product_fact_trade_activity import (
#     create_business_product_fact_trade_activity_table,
# )

from srm.data_engineering.data_processing.dags.dag_srm_eval import ( 
   transform_raw_to_silver_sales, 
   transform_raw_to_silver_customer, 
   transform_raw_to_silver_product, 
   transform_raw_to_silver_promotion, 
   transform_raw_to_silver_finance, 
   transform_silver_to_gold_sales_kpi, 
    transform_silver_to_gold_srm_eval, 
   transform_gold_to_semantic, 
   transform_dq_srm_validation 
) 

r"""
Legacy semantic 360 imports retained for reference only. These modules use a
different package layout and are not needed by the active SRM eval process.
from srm.data_engineering.data_processing.dags.dag_semantic_360_data import \
    create_business_product_semantic_360_data_dim_geo_au, create_business_product_semantic_360_data_dim_geo_uk \
    , create_business_product_semantic_360_data_dim_geo_mx, create_business_product_semantic_360_data_dim_product_au, \
    create_business_product_semantic_360_data_dim_product_uk, create_business_product_semantic_360_data_dim_customer_au, \
    create_business_product_semantic_360_data_dim_customer_uk, \
    create_business_product_semantic_360_data_dim_customer_mx, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_au, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_uk, \
    create_business_product_semantic_360_data_fact_event_analytics_au, \
    create_business_product_semantic_360_data_fact_event_analytics_uk, \
    create_business_product_semantic_360_data_fact_event_analytics_mx, \
    create_business_product_semantic_360_data_fact_weekly_analytics_au, \
    create_business_product_semantic_360_data_fact_weekly_analytics_mx, \
    create_business_product_semantic_360_data_fact_weekly_analytics_uk, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_mx, \
    create_business_product_semantic_360_data_dim_product_mx, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_au, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_uk, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_mx, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_au, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_uk, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_mx, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_au, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_uk, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_mx, \
    create_business_product_semantic_360_data_fact_finance_pivoted_au, \
    create_business_product_semantic_360_data_fact_finance_pivoted_uk, \
    create_business_product_semantic_360_data_fact_finance_pivoted_mx, \
    create_business_product_semantic_360_data_dim_dates, create_business_product_semantic_360_data_dim_geo_in, \
    create_business_product_semantic_360_data_dim_product_in, create_business_product_semantic_360_data_dim_customer_in, \
    create_business_product_semantic_360_data_dim_intermediary_customer_in, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_in, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_in, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_in, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_in, \
    create_business_product_semantic_360_data_dim_geo_ca, create_business_product_semantic_360_data_dim_product_ca, \
    create_business_product_semantic_360_data_dim_customer_ca, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_ca, \
    create_business_product_semantic_360_data_fact_event_analytics_ca, \
    create_business_product_semantic_360_data_fact_weekly_analytics_ca, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_ca, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_ca, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_ca, \
    create_business_product_semantic_360_data_fact_finance_pivoted_ca, \
    create_business_product_semantic_360_data_dim_product_fr, \
    create_business_product_semantic_360_data_fact_finance_pivoted_fr, \
    create_business_product_semantic_360_data_fact_finance_pivoted_de, \
    create_business_product_semantic_360_data_dim_customer_fr, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_fr, \
    create_business_product_semantic_360_data_fact_event_analytics_fr, \
    create_business_product_semantic_360_data_fact_weekly_analytics_fr, \
    create_business_product_semantic_360_data_dim_geo_de, create_business_product_semantic_360_data_dim_product_de, \
    create_business_product_semantic_360_data_dim_customer_de, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_de, \
    create_business_product_semantic_360_data_fact_event_analytics_de, \
    create_business_product_semantic_360_data_fact_weekly_analytics_de, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_fr, \
    create_business_product_semantic_360_data_fact_own_sales_enriched_de, \
    create_business_product_semantic_360_data_dim_geo_fr, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_fr, \
    create_business_product_semantic_360_data_fact_comp_sales_enriched_de, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_fr, \
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_de, \
    create_business_product_semantic_360_data_fact_event_analytics_in, \
    create_business_product_semantic_360_data_fact_weekly_analytics_in, \
    create_business_product_semantic_360_data_fact_finance_pivoted_in,\
    create_business_product_semantic_360_data_dim_product_be,\
    create_business_product_semantic_360_data_dim_customer_be,\
    create_business_product_semantic_360_data_dim_geo_be,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_be,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_be,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_be,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_be,\
    create_business_product_semantic_360_data_fact_weekly_analytics_be,\
    create_business_product_semantic_360_data_fact_event_analytics_be,\
    create_business_product_semantic_360_data_fact_finance_pivoted_be,\
    create_business_product_semantic_360_data_dim_product_se,\
    create_business_product_semantic_360_data_dim_customer_se,\
    create_business_product_semantic_360_data_dim_geo_se,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_se,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_se,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_se,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_se,\
    create_business_product_semantic_360_data_fact_weekly_analytics_se,\
    create_business_product_semantic_360_data_fact_event_analytics_se,\
    create_business_product_semantic_360_data_fact_finance_pivoted_se,\
    create_business_product_semantic_360_data_dim_product_es,\
    create_business_product_semantic_360_data_dim_customer_es,\
    create_business_product_semantic_360_data_dim_geo_es,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_es,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_es,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_es,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_es,\
    create_business_product_semantic_360_data_fact_weekly_analytics_es,\
    create_business_product_semantic_360_data_fact_event_analytics_es,\
    create_business_product_semantic_360_data_fact_finance_pivoted_es,\
    create_business_product_semantic_360_data_dim_geo_pl,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_pl,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_pl,\
    create_business_product_semantic_360_data_dim_product_pl,\
    create_business_product_semantic_360_data_dim_customer_pl,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_pl,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_pl,\
    create_business_product_semantic_360_data_fact_event_analytics_pl,\
    create_business_product_semantic_360_data_fact_weekly_analytics_pl,\
    create_business_product_semantic_360_data_fact_finance_pivoted_pl,\
    create_business_product_semantic_360_data_dim_product_no,\
    create_business_product_semantic_360_data_dim_customer_no,\
    create_business_product_semantic_360_data_dim_geo_no,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_no,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_no,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_no,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_no,\
    create_business_product_semantic_360_data_fact_weekly_analytics_no,\
    create_business_product_semantic_360_data_fact_event_analytics_no,\
    create_business_product_semantic_360_data_fact_finance_pivoted_no,\
    create_business_product_semantic_360_data_dim_product_ro,\
    create_business_product_semantic_360_data_dim_customer_ro,\
    create_business_product_semantic_360_data_dim_geo_ro,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_ro,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_ro,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_ro,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_ro,\
    create_business_product_semantic_360_data_fact_weekly_analytics_ro,\
    create_business_product_semantic_360_data_fact_event_analytics_ro,\
    create_business_product_semantic_360_data_fact_finance_pivoted_ro,\
    create_business_product_semantic_360_data_dim_product_dk,\
    create_business_product_semantic_360_data_dim_customer_dk,\
    create_business_product_semantic_360_data_dim_geo_dk,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_dk,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_dk,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_dk,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_dk,\
    create_business_product_semantic_360_data_fact_weekly_analytics_dk,\
    create_business_product_semantic_360_data_fact_event_analytics_dk,\
    create_business_product_semantic_360_data_fact_finance_pivoted_dk,\
    create_business_product_semantic_360_data_dim_product_cz,\
    create_business_product_semantic_360_data_dim_customer_cz,\
    create_business_product_semantic_360_data_dim_geo_cz,\
    create_business_product_semantic_360_data_fact_own_sales_enriched_cz,\
    create_business_product_semantic_360_data_fact_comp_sales_enriched_cz,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_cz,\
    create_business_product_semantic_360_data_fact_own_promotions_enriched_cz,\
    create_business_product_semantic_360_data_fact_weekly_analytics_cz,\
    create_business_product_semantic_360_data_fact_event_analytics_cz,\
    create_business_product_semantic_360_data_fact_finance_pivoted_cz
"""

"""
Demonstration of Simpel ETL Process Orchestration

This script demonstrates how to orchestrate and execute ETL (Extract, Transform, Load) processes
using the Simpel framework. It showcases the usage of the PROCESS dictionary to define and manage
different ETL processes.

Usage:
    1. Ensure that the required modules and classes are imported.
    2. Modify the PROCESS dictionary to define your ETL processes, transformations, and DDL scripts.
    3. Run the script to execute the ETL processes.

Prerequisites:
    - Simpel framework is installed.
    - Required transformation functions (test_transform_1, test_transform_2) and DDL scripts
      (test_create_dll_1, test_create_dll_2) are available in the respective modules.
    - Each ETL process should have a corresponding transformation and DDL script defined.

PROCESS Dictionary:
    The PROCESS dictionary defines the ETL processes along with their associated transformations and DDL scripts.
    Each process is identified by a unique key, and the dictionary structure is as follows:

    'PROCESS_NAME': {
        'transform': transform_function,  # Specify the transformation function for this process
        'ddl': ddl_script_function        # Specify the DDL script function for this process
    }

    Consolidated Process:
    To consolidate multiple processes, you can create a consolidated process entry. In this case, the key
    points to a list of individual process names that should be executed sequentially. For example:

    'CONSOLIDATED_PROCESS_NAME': ['PROCESS_NAME1', 'PROCESS_NAME2']

Steps:
1. Import the required transformation functions and DDL scripts.
2. Define the PROCESS dictionary to configure the ETL processes and their associated functions.
3. Run the script to execute the defined ETL processes. Each process will go through the following steps:
   a. Execute the transformation function.
   b. Execute the DDL script function.

Note:
- Ensure that the transformation functions and DDL scripts are correctly implemented in the respective modules.
- Modify the PROCESS dictionary to match the processes you want to execute.
- You can add more processes by following the same dictionary structure.
- The script showcases the basic usage of Simpel's process orchestration capabilities.

Author: Simpel Governance Team
Date: 25-08-2023
"""

PROCESS = {
    "T_RAW_TO_SILVER_SALES": { 
       "transform": transform_raw_to_silver_sales, 
       "ddl": None
   }, 
   "T_RAW_TO_SILVER_CUSTOMER": { 
       "transform": transform_raw_to_silver_customer, 
       "ddl": None 
   }, 
   "T_RAW_TO_SILVER_PRODUCT": { 
       "transform": transform_raw_to_silver_product, 
       "ddl": None
   }, 
   "T_RAW_TO_SILVER_PROMOTION": { 
       "transform": transform_raw_to_silver_promotion, 
       "ddl": None
   }, 
   "T_RAW_TO_SILVER_FINANCE": { 
       "transform": transform_raw_to_silver_finance, 
       "ddl": None
   }, 
   "T_SILVER_TO_GOLD_SALES_KPI": { 
       "transform": transform_silver_to_gold_sales_kpi, 
       "ddl": None
   }, 
   "T_SILVER_TO_GOLD_SRM_EVAL": {
       "transform": transform_silver_to_gold_srm_eval,
       "ddl": None
   },
   "T_GOLD_TO_SEMANTIC": { 
       "transform": transform_gold_to_semantic, 
       "ddl": None
   }, 
   "T_DQ_SRM_VALIDATION": { 
       "transform": transform_dq_srm_validation, 
       "ddl": None
   }, 
}

r"""
Legacy process definitions below are retained as reference, but their source
modules are not present in this trimmed checkout.

    "PRE_CHECK_SALES_AU": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_AU": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_AU": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "PRE_CHECK_SALES_CA": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_CA": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_CA": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "PRE_CHECK_SALES_MX": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_MX": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_MX": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "PRE_CHECK_SALES_DE": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_DE": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_DE": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "PRE_CHECK_SALES_UK": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_UK": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_UK": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "PRE_CHECK_SALES_IN": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_IN": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_IN": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_DATE_AU": {
        "transform": create_business_product_dimensions_dim_date_au,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_AU": {
        "transform": create_business_product_dimensions_dim_geo_au,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_AU": {
        "transform": create_business_product_dimensions_dim_customer_au,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_AU": {
        "transform": create_business_product_dimensions_dim_product_au,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_CA": {
        "transform": create_business_product_dimensions_dim_product_ca,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_CA": {
        "transform": create_business_product_dimensions_dim_customer_ca,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_CA": {
        "transform": create_business_product_dimensions_dim_geo_ca,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_AU": {
        "transform": create_business_product_fact_own_sellout_au,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_CA": {
        "transform": create_business_product_fact_own_sellout_ca,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_CA": {
        "transform": create_business_product_fact_competitor_sellout_ca,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    # "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_PROMOTIONS_AU": {
    #     "transform": create_business_product_fact_own_promotions_au,
    #     "ddl": create_business_product_fact_own_promotions_table,
    # },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_AU": {
        "transform": create_business_product_fact_finance_au,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_CA": {
        "transform": create_business_product_fact_finance_ca,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_MX": {
        "transform": create_business_product_fact_finance_mx,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_AU": {
        "transform": create_business_product_fact_costs_au,
        "ddl": create_business_product_fact_costs_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_CA": {
        "transform": create_business_product_fact_costs_ca,
        "ddl": create_business_product_fact_costs_table,
    },

    "T_RAW_SILVER_BUSINESS_POD_DIM_DATE_UK": {
        "transform": create_business_product_dimensions_dim_date_uk,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_UK": {
        "transform": create_business_product_dimensions_dim_geo_uk,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_UK": {
        "transform": create_business_product_dimensions_dim_customer_uk,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_UK": {
        "transform": create_business_product_dimensions_dim_product_uk,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_DATE_IN": {
        "transform": create_business_product_dimensions_dim_date_in,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_IN": {
        "transform": create_business_product_dimensions_dim_geo_in,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_IN": {
        "transform": create_business_product_dimensions_dim_customer_in,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_INTERMEDIARY_CUSTOMER_IN": {
        "transform": create_business_product_dimensions_dim_intermediary_customer_in,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_IN": {
        "transform": create_business_product_dimensions_dim_product_in,
        "ddl": create_business_product_dimensions,
    },

    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_UK": {
        "transform": create_business_product_fact_own_sellout_uk,
        "ddl": create_business_product_fact_own_sellout_table,
    },

    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_MX": {
        "transform": create_business_product_fact_own_sellout_mx,
        "ddl": create_business_product_fact_own_sellout_table,
    },

    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_UK": {
        "transform": create_business_product_fact_competitor_sellout_uk,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_AU": {
        "transform": create_business_product_fact_competitor_sellout_au,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_UK": {
        "transform": create_business_product_fact_finance_uk,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_IN": {
        "transform": create_business_product_fact_finance_in,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_UK": {
        "transform": create_business_product_fact_costs_uk,
        "ddl": create_business_product_fact_costs_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_MX": {
        "transform": create_business_product_fact_costs_mx,
        "ddl": create_business_product_fact_costs_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_TRADE_ACTIVITY_AU": {
        "transform": create_business_product_fact_trade_activity_au,
        "ddl": create_business_product_fact_trade_activity_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_TRADE_ACTIVITY_CA": {
        "transform": create_business_product_fact_trade_activity_ca,
        "ddl": create_business_product_fact_trade_activity_table,
    },

    "T_RAW_SILVER_BUSINESS_POD_FACT_TRADE_ACTIVITY_UK": {
        "transform": create_business_product_fact_trade_activity_uk,
        "ddl": create_business_product_fact_trade_activity_table,
    },

    "T_RAW_SILVER_BUSINESS_POD_FACT_TRADE_ACTIVITY_IN": {
        "transform": create_business_product_fact_trade_activity_in,
        "ddl": create_business_product_fact_trade_activity_table,
    },

    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_MX": {
        "transform": create_business_product_dimensions_dim_geo_mx,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_MX": {
        "transform": create_business_product_dimensions_dim_customer_mx,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_MX": {
        "transform": create_business_product_dimensions_dim_product_mx,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_SECONDARY_SELLIN_IN": {
        "transform": create_business_product_fact_secondary_sellin_in,
        "ddl": create_business_product_fact_secondary_sellin_table
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_AU": {
        "transform": create_business_product_semantic_360_data_dim_geo_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_UK": {
        "transform": create_business_product_semantic_360_data_dim_geo_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_MX": {
        "transform": create_business_product_semantic_360_data_dim_geo_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_IN": {
        "transform": create_business_product_semantic_360_data_dim_geo_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_DATES": {
        "transform": create_business_product_semantic_360_data_dim_dates,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_AU": {
        "transform": create_business_product_semantic_360_data_dim_product_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_UK": {
        "transform": create_business_product_semantic_360_data_dim_product_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_MX": {
        "transform": create_business_product_semantic_360_data_dim_product_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_IN": {
        "transform": create_business_product_semantic_360_data_dim_product_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_AU": {
        "transform": create_business_product_semantic_360_data_dim_customer_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_UK": {
        "transform": create_business_product_semantic_360_data_dim_customer_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_MX": {
        "transform": create_business_product_semantic_360_data_dim_customer_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_IN": {
        "transform": create_business_product_semantic_360_data_dim_customer_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_INTERMEDIARY_CUSTOMER_IN": {
        "transform": create_business_product_semantic_360_data_dim_intermediary_customer_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_AU": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_UK": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_MX": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_IN": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_AU": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_UK": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_MX": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_IN": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_AU": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_UK": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_MX": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_IN": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_AU": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_UK": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_MX": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_IN": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_AU": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_UK": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_MX": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_IN": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_AU": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_UK": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_MX": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_mx,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_IN": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_AU": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_au,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_UK": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_uk,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_IN": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_in,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_MX": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_mx,
        "ddl": ""
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_FR": {
        "transform": create_business_product_fact_own_sellout_fr,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_PL": {
        "transform": create_business_product_fact_own_sellout_pl,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_FR": {
        "transform": create_business_product_fact_costs_fr,
        "ddl": create_business_product_fact_costs_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_DE": {
        "transform": create_business_product_fact_costs_de,
        "ddl": create_business_product_fact_costs_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_FR": {
        "transform": create_business_product_fact_competitor_sellout_fr,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_DE": {
        "transform": create_business_product_fact_competitor_sellout_de,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_PL": {
        "transform": create_business_product_fact_competitor_sellout_pl,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_MX": {
        "transform": create_business_product_fact_competitor_sellout_mx,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_FR": {
        "transform": create_business_product_dimensions_dim_customer_fr,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_DE": {
        "transform": create_business_product_dimensions_dim_customer_de,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_PL": {
        "transform": create_business_product_dimensions_dim_customer_pl,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_OWN_SELLOUT_DE": {
        "transform": create_business_product_fact_own_sellout_de,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_FR": {
        "transform": create_business_product_dimensions_dim_product_fr,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_DE": {
        "transform": create_business_product_dimensions_dim_product_de,
        "ddl": create_business_product_dimensions,
    },
        "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_PL": {
        "transform": create_business_product_dimensions_dim_product_pl,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_FR": {
        "transform": create_business_product_fact_finance_fr,
        "ddl": create_business_product_fact_finance_table,
    },
        "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_PL": {
        "transform": create_business_product_fact_finance_pl,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_DE": {
        "transform": create_business_product_fact_finance_de,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_CA": {
        "transform": create_business_product_semantic_360_data_dim_geo_ca,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_CA": {
        "transform": create_business_product_semantic_360_data_dim_product_ca,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_CA": {
        "transform": create_business_product_semantic_360_data_dim_customer_ca,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_CA": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_ca,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_CA": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_ca,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_CA": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_ca,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_CA": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_ca,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_CA": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_ca,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_CA": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_ca,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_CA": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_ca,
        "ddl": ""
    },

    "T_RAW_SILVER_BUSINESS_POD_FACT_TRADE_ACTIVITY_FR": {
        "transform": create_business_product_fact_trade_activity_fr,
        "ddl": create_business_product_fact_trade_activity_table
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_TRADE_ACTIVITY_DE": {
        "transform": create_business_product_fact_trade_activity_de,
        "ddl": create_business_product_fact_trade_activity_table
    },

    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_FR": {
        "transform": create_business_product_dimensions_dim_geo_fr,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_DE": {
        "transform": create_business_product_dimensions_dim_geo_de,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_DATE_FR": {
        "transform": create_business_product_dimensions_dim_date_fr,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_DATE_DE": {
        "transform": create_business_product_dimensions_dim_date_de,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_FR": {
        "transform": create_business_product_semantic_360_data_dim_geo_fr,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_FR": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_fr,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_FR": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_fr,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_FR": {
        "transform": create_business_product_semantic_360_data_dim_product_fr,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_DE": {
        "transform": create_business_product_semantic_360_data_dim_product_de,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_DE": {
        "transform": create_business_product_semantic_360_data_dim_geo_de,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_DE": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_de,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_DE": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_de,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_FR": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_fr,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DE": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_de,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_FR": {
        "transform": create_business_product_semantic_360_data_dim_customer_fr,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_PL": {
        "transform": create_business_product_semantic_360_data_dim_customer_pl,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_DE": {
        "transform": create_business_product_semantic_360_data_dim_customer_de,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_FR": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_fr,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_DE": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_de,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_FR": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_fr,
        "ddl": ""
    },

    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_DE": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_de,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_FR": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_fr,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_DE": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_de,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_FR": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_fr,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_DE": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_de,
        "ddl": ""
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_BE": {
        "transform": create_business_product_dimensions_dim_date_be,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_BE": {
        "transform": create_business_product_dimensions_dim_geo_be,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_BE": {
        "transform": create_business_product_dimensions_dim_customer_be,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_BE": {
        "transform": create_business_product_dimensions_dim_product_be,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_BE": {
        "transform": create_business_product_fact_finance_be,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_BE": {
        "transform": create_business_product_fact_own_sellout_be,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_BE": {
        "transform": create_business_product_fact_competitor_sellout_be,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_BE": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_BE": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_BE": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_BE": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_BE": {
        "transform": create_business_product_semantic_360_data_dim_customer_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_BE": {
        "transform": create_business_product_semantic_360_data_dim_product_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_BE": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_BE": {
        "transform": create_business_product_semantic_360_data_dim_geo_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_BE": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_be,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_BE": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_be,
        "ddl": "",
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_SE": {
        "transform": create_business_product_dimensions_dim_date_se,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_SE": {
        "transform": create_business_product_dimensions_dim_geo_se,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_SE": {
        "transform": create_business_product_dimensions_dim_customer_se,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_SE": {
        "transform": create_business_product_dimensions_dim_product_se,
        "ddl": create_business_product_dimensions,
    },
    
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_SE": {
        "transform": create_business_product_fact_finance_se,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_SE": {
        "transform": create_business_product_fact_own_sellout_se,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_SE": {
        "transform": create_business_product_fact_competitor_sellout_se,
        "ddl": create_business_product_fact_competitor_sellout_table,
        },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_SE": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_SE": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_SE": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_SE": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_SE": {
        "transform": create_business_product_semantic_360_data_dim_customer_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_SE": {
        "transform": create_business_product_semantic_360_data_dim_product_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_SE": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_SE": {
        "transform": create_business_product_semantic_360_data_dim_geo_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_SE": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_se,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_SE": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_se,
        "ddl": "",
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_ES": {
        "transform": create_business_product_dimensions_dim_customer_es,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_ES": {
        "transform": create_business_product_fact_finance_es,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_ES": {
        "transform": create_business_product_fact_competitor_sellout_es,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_ES": {
        "transform": create_business_product_fact_own_sellout_es,
        "ddl": create_business_product_fact_own_sellout_table,
    },
        "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_ES": {
        "transform": create_business_product_dimensions_dim_product_es,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_ES": {
        "transform": create_business_product_dimensions_dim_date_es,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_ES": {
        "transform": create_business_product_dimensions_dim_geo_es,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_ES": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_ES": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_ES": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_ES": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_ES": {
        "transform": create_business_product_semantic_360_data_dim_customer_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_ES": {
        "transform": create_business_product_semantic_360_data_dim_product_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_ES": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_ES": {
        "transform": create_business_product_semantic_360_data_dim_geo_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_ES": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_es,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_ES": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_es,
        "ddl": "",
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_GEO_PL": {
        "transform": create_business_product_dimensions_dim_geo_pl,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_DATE_PL": {
        "transform": create_business_product_dimensions_dim_date_pl,
        "ddl": create_business_product_dimensions,
    },
    "PRE_CHECK_SALES_FR": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_FR": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_FR": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },    
    "PRE_CHECK_SALES_PL": {
        "transform": start_pre_checks_sales,
        "ddl": None
    },
    "PRE_CHECK_PROMOTIONS_PL": {
        "transform": start_pre_checks_promotions,
        "ddl": None
    },
    "PRE_CHECK_FINANCE_PL": {
        "transform": start_pre_checks_finance,
        "ddl": None
    },
    "T_RAW_SEMANTIC_PNL_FINANCE_DATA_AU": {
        "transform": create_semantic_pnl_direct_indirect_kpi_data,
        "ddl": ""
    },
     "T_RAW_SEMANTIC_PNL_FINANCE_DATA_UK": {
        "transform": create_semantic_pnl_direct_indirect_kpi_data,
        "ddl": ""
    },
      "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_PNL_AU": {
        "transform": create_business_product_fact_finance_pnl_au,
        "ddl": None,
    },
         "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_PNL_UK": {
        "transform": create_business_product_fact_finance_pnl_uk,
        "ddl": None,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_PNL_AU": {
        "transform": create_business_product_dimensions_dim_product_pnl_au,
        "ddl": create_business_product_dimensions,
    },
     "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_PNL_UK": {
        "transform": create_business_product_dimensions_dim_product_pnl_uk,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_PNL_DE": {
        "transform": create_business_product_fact_finance_pnl_de,
        "ddl": create_business_product_fact_finance_pnl_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_FINANCE_PNL_FR": {
        "transform": create_business_product_fact_finance_pnl_fr,
        "ddl": create_business_product_fact_finance_pnl_table,
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_PNL_DE": {
        "transform": create_dim_product_pnl_de,
        "ddl": "",
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_PRODUCT_PNL_FR": {
        "transform": create_dim_product_pnl_fr,
        "ddl": "",
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_PNL_FR":
    {
        "transform": create_business_product_dimensions_dim_customer_pnl_fr,
        "ddl": "",
    },
    "T_RAW_SILVER_BUSINESS_POD_DIM_CUSTOMER_PNL_DE":
    {
        "transform": create_business_product_dimensions_dim_customer_pnl_de,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_PNL_FINANCE_DATA_DE": {
        "transform": create_semantic_pnl_direct_indirect_kpi_data,
        "ddl": ""
    },
    "T_RAW_SEMANTIC_PNL_FINANCE_DATA_FR": {
        "transform": create_semantic_pnl_direct_indirect_kpi_data,
        "ddl": ""
    },
     "T_RAW_SEMANTIC_360_DATA_DIM_GEO_PL": {
    "transform": create_business_product_semantic_360_data_dim_geo_pl,
    "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_PL": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_PL": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_PL": {
        "transform": create_business_product_semantic_360_data_dim_product_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_PL": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_PL": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_PL": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_pl,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_PL": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_pl,
        "ddl": "",
    },
    "T_RAW_SILVER_BUSINESS_POD_FACT_COSTS_PL": {
        "transform": create_business_product_fact_costs_pl,
        "ddl": create_business_product_fact_costs_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_NO": {
        "transform": create_business_product_dimensions_dim_customer_no,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_NO": {
        "transform": create_business_product_fact_own_sellout_no,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_NO": {
        "transform": create_business_product_fact_competitor_sellout_no,
        "ddl": create_business_product_fact_competitor_sellout_table,
        },
    "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_NO": {
        "transform": create_business_product_dimensions_dim_product_no,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_NO": {
        "transform": create_business_product_fact_finance_no,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_NO": {
        "transform": create_business_product_dimensions_dim_geo_no,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_NO": {
        "transform": create_business_product_dimensions_dim_date_no,
        "ddl": create_business_product_dimensions,
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_NO": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_NO": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_NO": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_NO": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_NO": {
        "transform": create_business_product_semantic_360_data_dim_customer_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_NO": {
        "transform": create_business_product_semantic_360_data_dim_product_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_NO": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_NO": {
        "transform": create_business_product_semantic_360_data_dim_geo_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_NO": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_no,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_NO": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_no,
        "ddl": "",
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_RO": {
        "transform": create_business_product_dimensions_dim_product_ro,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_RO": {
        "transform": create_business_product_dimensions_dim_customer_ro,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_RO": {
        "transform": create_business_product_dimensions_dim_geo_ro,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_RO": {
        "transform": create_business_product_fact_competitor_sellout_ro,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_RO": {
        "transform": create_business_product_fact_own_sellout_ro,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_RO": {
        "transform": create_business_product_dimensions_dim_date_ro,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_RO": {
        "transform": create_business_product_fact_finance_ro,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_RO": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_RO": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_RO": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_RO": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_RO": {
        "transform": create_business_product_semantic_360_data_dim_customer_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_RO": {
        "transform": create_business_product_semantic_360_data_dim_product_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_RO": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_RO": {
        "transform": create_business_product_semantic_360_data_dim_geo_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_RO": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_ro,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_RO": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_ro,
        "ddl": "",
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_DK": {
        "transform": create_business_product_dimensions_dim_customer_dk,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_DK": {
        "transform": create_business_product_fact_own_sellout_dk,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_DK": {
        "transform": create_business_product_fact_competitor_sellout_dk,
        "ddl": create_business_product_fact_competitor_sellout_table,
        },
    "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_DK": {
        "transform": create_business_product_dimensions_dim_product_dk,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_DK": {
        "transform": create_business_product_dimensions_dim_geo_dk,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_DK": {
        "transform": create_business_product_dimensions_dim_date_dk,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_DK": {
        "transform": create_business_product_fact_finance_dk,
        "ddl": create_business_product_fact_finance_table,
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_DK": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_DK": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_DK": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_DK": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_DK": {
        "transform": create_business_product_semantic_360_data_dim_customer_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_DK": {
        "transform": create_business_product_semantic_360_data_dim_product_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DK": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_DK": {
        "transform": create_business_product_semantic_360_data_dim_geo_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_DK": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_DK": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_dk,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_FINANCE_PIVOTED_CZ": {
        "transform": create_business_product_semantic_360_data_fact_finance_pivoted_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_CZ": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_SALES_ENRICHED_CZ": {
        "transform": create_business_product_semantic_360_data_fact_own_sales_enriched_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_COMP_SALES_ENRICHED_CZ": {
        "transform": create_business_product_semantic_360_data_fact_comp_sales_enriched_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_CUSTOMER_CZ": {
        "transform": create_business_product_semantic_360_data_dim_customer_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_PRODUCT_CZ": {
        "transform": create_business_product_semantic_360_data_dim_product_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_CZ": {
        "transform": create_business_product_semantic_360_data_fact_own_promotions_enriched_weekly_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_DIM_GEO_CZ": {
        "transform": create_business_product_semantic_360_data_dim_geo_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_WEEKLY_ANALYTICS_CZ": {
        "transform": create_business_product_semantic_360_data_fact_weekly_analytics_cz,
        "ddl": "",
    },
    "T_RAW_SEMANTIC_360_DATA_FACT_EVENT_ANALYTICS_CZ": {
        "transform": create_business_product_semantic_360_data_fact_event_analytics_cz,
        "ddl": "",
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_PRODUCT_CZ": {
        "transform": create_business_product_dimensions_dim_product_cz,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_CUSTOMER_CZ": {
        "transform": create_business_product_dimensions_dim_customer_cz,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_GEO_CZ": {
        "transform": create_business_product_dimensions_dim_geo_cz,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_COMPETITOR_SELLOUT_CZ": {
        "transform": create_business_product_fact_competitor_sellout_cz,
        "ddl": create_business_product_fact_competitor_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_OWN_SELLOUT_CZ": {
        "transform": create_business_product_fact_own_sellout_cz,
        "ddl": create_business_product_fact_own_sellout_table,
    },
    "T_Bronze_Gold_BUSINESS_POD_DIM_DATE_CZ": {
        "transform": create_business_product_dimensions_dim_date_cz,
        "ddl": create_business_product_dimensions,
    },
    "T_Bronze_Gold_BUSINESS_POD_FACT_FINANCE_CZ": {
        "transform": create_business_product_fact_finance_cz,
        "ddl": create_business_product_fact_finance_table,
    }
}
"""
