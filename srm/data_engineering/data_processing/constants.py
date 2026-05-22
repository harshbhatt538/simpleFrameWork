MOCK_DATA= {
    "CONSTANT_1": "Value1",
    "CONSTANT_2": "Value2",
}

country_dict = {'AU': 101, 'UK': 102, 'IN': 103, 'MX': 104, 'CA':115, 'FR': 105, 'DE':106, 'PL':108}

########################################################

cols_to_drop_mx_product = [  # mostly metadata
    "start_dt", "end_dt", "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts",
    "source_id", "job_id", "created_by", "updated_by", "start_dt", "end_dt",
    "country_code", "key_hash", "data_hash", "row_latest_ind"
]
DF_PRODUCT_MASTER = "df_product_master"
banner_mapping_data = [
     ("LOBLAWS COMPANIES CG", "LCL NATIONAL MARKET DIVISION"),
    ("LOBLAWS COMPANIES CG", "LCL QUEBEC HARD DISCOUNT DIV"),
    ("LOBLAWS COMPANIES CG", "SDM NATIONAL"),
    ("LOBLAWS COMPANIES CG", "RCSS TOTAL WEST (TL RCSS)"),
    ("LOBLAWS COMPANIES CG", "RCSS ONTARIO (TL RCSS)"),
    ("LOBLAWS COMPANIES CG", "RASS MARITIMES"),
    ("LOBLAWS COMPANIES CG", "NO FRILLS NATIONAL"),
    ("LOBLAWS COMPANIES CG", "FORTINO'S"),
    ("SOBEYS CG", "SOBEYS INC DISCOUNT"),
    ("SOBEYS CG", "SOBEYS INC QUEBEC"),
    ("SOBEYS CG", "SOBEYS FULL SERVICE NATIONAL INCL NFLD EX QUEBEC"),
    ("SOBEYS CG", "SOBEYS COMMUNITY EX QUEBEC INCL THRIFTY FOODS"),
]
canada_customer_filter_list = [
    "CANADIAN TIRE CORP CG",
    "LOBLAWS COMPANIES CG",
    "SOBEYS CG",
    "WAL-MART ONTARIO CG"
]
sobeys_mapping =  {'Freshco': 'SOBEYS INC DISCOUNT',
 'IGA': 'SOBEYS INC QUEBEC',
  'IAG': 'SOBEYS INC QUEBEC',
 'National': 'SOBEYS FULL SERVICE NATIONAL INCL NFLD EX QUEBEC',
  }

df_promo_banner_split_dict = [
    ("IGA_QUEBEC_CYCLE_5_IAMS_CAT_DRY_MEDIUM_SAVE_NOV7 TO JAN8_PLANNED", "NO FRILLS NATIONAL"),
    ("IGA_QUEBEC_CYCLE_5_IAMS_CAT_DRY_MEDIUM_SAVE_NOV7 TO JAN8_PLANNED", "RASS MARITIMES")
]

combine_banner_dict_ca = {
    "SOBEYS COMMUNITY EX QUEBEC INCL THRIFTY FOODS": "NATIONAL COMM SOBEYS",
    "SOBEYS FULL SERVICE NATIONAL INCL NFLD EX QUEBEC": "NATIONAL COMM SOBEYS",
    "RCSS TOTAL WEST (TL RCSS)" : "LOBLAWS SUPERSTORE",
    "RASS MARITIMES" : "LOBLAWS SUPERSTORE",
    "RCSS ONTARIO (TL RCSS)" : "LOBLAWS SUPERSTORE",
}  
DF_MAPPED_BANNERS = "df_mapped_banners"  
DF_PROMO_TACTIC = "df_promo_tactic"
DF_SPLIT_BANNERS = "df_split_banners"
DF_PROMO_SPLIT_MAPPING = "df_promo_split_mapping"
canada_customer_filter_list = [
    "CANADIAN TIRE CORP CG",
    "LOBLAWS COMPANIES CG",
    "SOBEYS CG",
    "WAL-MART ONTARIO CG"
]
DF_FACT_SALES = "df_fact_sales"



tpr_promo_mech_list = {
  "PricePoint_ _Feature": "value_off_feature",
    "Empty_Feature": "dummy_mechanic",
    "Multiples_DirectDiscount_Feature": "dummy_mechanic",
    "Multiples_Feature": "dummy_mechanic",
    "PricePoint_Feature": "value_off_feature",
    "null": "dummy_mechanic",
    "PricePoint_ _Display": "value_off_display",
    "$Off_Null": "value_off",
    "Multiples_MustBuy_Feature": "dummy_mechanic",
    "$Off_Feature": "value_off_feature",
    "PricePoint_ _Empty": "value_off",
    "PricePoint_Empty": "value_off",
    "$Off_$Off_Feature": "value_off_feature",
    "SpendSave_Null": "spend_save",
    "PricePoint_Feature&Display": "value_off_feature_display",
    "Empty_Empty": "dummy_mechanic",
    "%Off_Feature": "percentage_off_feature",
    "Multiples_Null": "dummy_mechanic",
    "$Off_$Off_Feature&Display": "value_off_feature_display",
    "PricePoint_Display": "value_off_display",
    "%Off_SingleProduct_Feature": "percentage_off_feature",
    "PricePoint_Null": "value_off",
    "Multiples_Empty": "dummy_mechanic",
    "Multiples_MustBuy_Null": "dummy_mechanic",
    "$Off_$Off_ ": "value_off",
    "$Off_$Off_Display": "value_off_display",
    "PricePoint_ _ ": "value_off",
    "$Off_$Off_Null": "value_off",
    "PricePoint_ _Feature&Display": "value_off_feature_display",
    "%Off_RangeOfProductEntireBrand_Empty": "percentage_off",
    " _ ": "dummy_mechanic",
    " _ _ ": "dummy_mechanic",
    "$Off_ _Feature": "value_off_feature",
    "Multiples_DirectDiscount_Feature&Display": "dummy_mechanic",
    "PricePoint_ ": "value_off",
    "Multiples_MustBuy_Empty": "dummy_mechanic",
    "$Off_$Off_Empty": "value_off",
    "$Off_ _Null": "value_off",
    "%Off_SingleProduct_Empty": "percentage_off",
    "$Off_Empty": "value_off",
    "Multiples_MustBuy_Display": "dummy_mechanic",
    "Multiples_DirectDiscount_Null": "dummy_mechanic",
    "PricePoint_ _Null": "value_off",
    "$Off_Feature&Display": "value_off_feature_display",
    " _Feature": "dummy_mechanic",
    "BuyGet_Feature": "dummy_mechanic",
    "SpendSave_$sOff_Feature": "spend_save",
    "Multiples_MustBuy_Feature&Display": "dummy_mechanic",
    "BuyGet_FreeDifferentProduct_Empty": "dummy_mechanic"
}
financial_transactions_select_columns_ca = ["fin_rep_line_id", "geo_id", "cust_id", "prd_id", "trans_amount",
                                         "fin_trans_pd_id","fin_trans_start_dt","fin_trans_end_dt"] 


mappings = {
    "prd_id": "product_id",
    "prd_guid": "prd_guid",
    "lc_prd_cd": "local_product_code",
    "lc_prd_desc": "local_product_description",
    "lc_ean_upc_cd": "local_ean_upc_code",
    "lc_price_segment": "local_price_segment",
    "lc_battle_field": "local_battlefield",
    "lc_pack_type_desc": "local_pack_type_desc",
    "lc_no_in_pack": "local_number_in_pack",
    "lc_pack_format_desc": "local_pack_format_desc",
    "lc_brand": "local_brand",
    "lc_sub_brand": "local_sub_brand",
    "lc_brand_tech": "local_brand_tech",
    "lc_mfg": "local_manufacturer",
    "lc_flavour": "local_flavour",
    "lc_category": "local_category",
    "lc_animal_type": "local_animal_type",
    "lc_prd_type": "local_product_type",
    "lc_price_class": "local_ger_price_tier",
    "lc_prd_short_grp": "local_life_stage",
    "lc_prescription": "local_prescription",
    "lc_special_needs": "local_special_needs",
    "lc_organic": "local_organic",
    "lc_grain_free": "local_grain_free",
    "lc_pet_size": "local_pet_size",
    "lc_form": "local_form",
    "lc_function": "local_function",
    "lc_natural": "local_natural",
    "lc_scent": "local_scent",
    "lc_prd_short_desc": "local_ppg",  # @datapod open issue with DDF redirect lc_prd_short_desc into lc_promo
    "lc_weight_pz": "kgs_per_unit",
    "gl_prd_cd": "global_product_code",
    "gl_prd_desc": "global_product_description",
    "gl_prd_short_desc": "global_ppg",
    "gl_mfg": "global_manufacturer",
    "gl_brand": "global_brand",
    "gl_brand_tech": "global_brand_tech",
    "gl_sub_brand": "global_sub_brand",
    "gl_segment": "global_segment",
    "gl_animal_type": "global_animal_type",
    "gl_portfolio": "global_portfolio",
    "gl_type": "global_type",
    "gl_price_segment": "global_price_segment",
    "gl_pack_size": "global_pack_size",
    "gl_pack_type": "global_pack_type",
    "gl_pack_format": "global_pack_format",
    # "gl_arche_type": "",
    "gl_flavour": "global_flavour",
    "gl_ppg_cd": "global_ppg_code",
    "gl_promo": "global_promo",
    "gl_weight": "global_weight",
    "gl_uom": "global_uom",
    "gl_size": "global_size",
    "gl_is_competitor": "global_is_competitor",
    "gl_parent_prd_cd": "global_parent_product_code",
    "product_level": "product_level"
}

final_columns_list_mx_product = [
    'product_id', 'global_product_code', 'global_product_description', 'global_manufacturer',
    'global_brand', 'global_brand_tech', 'global_sub_brand', 'global_segment', 'global_animal_type',
    'global_portfolio', 'global_type', 'global_price_segment', 'global_pack_size', 'global_pack_type',
    'global_pack_format', 'global_flavour', 'global_ppg_code', 'global_weight', 'global_uom',
    'global_size', 'global_is_competitor', 'global_parent_product_code', 'local_product_code',
    'local_product_description', 'local_ean_upc_code', 'local_price_segment', 'local_battlefield',
    'local_pack_type_desc', 'local_number_in_pack', 'local_pack_format_desc', 'local_brand',
    'local_brand_tech', 'local_sub_brand', 'local_manufacturer', 'local_flavour', 'local_category',
    'local_ppg', 'local_animal_type', 'local_product_type', 'local_ger_price_tier', 'local_life_stage',
    'local_prescription', 'local_special_needs', 'local_organic', 'local_grain_free', 'local_pet_size',
    'local_form', 'local_function', 'local_natural', 'local_scent', 'product_level', 'kgs_per_unit',
    'country_code'
]

DF_LOCAL = "df_local"
DF_GLOBAL = "df_global"
DF_LOCAL_HARMONIZED = "df_local_harmonized"
DF_GLOBAL_HARMONIZED = "df_global_harmonized"
DF_LOCAL_EAN = "df_local_ean"
DF_COMBINED_EAN = "df_combined_ean"
DF_PPG = "df_ppg_agg"
DF_COMBINED_EAN_PPG = "df_union"
DF_COMBINED_PROCESSED = "df_combined_processed"
DF_CATALOG_MAPPING_UK = "df_catalog_mapping_uk"
DF_CATALOG_MAPPING_MX = "df_catalog_mapping_mx"

DF_MAPPING_PPG = "df_mapping_ppg"
ZREP_LEVEL_DF="zrep_level_df"
DF_MAPPING_PPG_UPDATED = "df_mapping_ppg_updated"


DF_KAUFLAND_SELL_OUT = 'df_kaufland_sell_out',
DF_KAUFLAND_CONTRIBUTION = 'df_kaufland_contribution',
DF_COMBINE_SALES_SELL_OUT_ALL = 'df_combine_sales_sell_out_all',

#########################################################
cols_to_drop = [
    "start_dt", "end_dt", "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts",
    "source_id", "job_id", "created_by", "updated_by", "start_dt", "end_dt",
    "cntry_cd", "key_hash", "data_hash", "row_latest_ind"
]

silver_customer_col_rename_dict = {
    'cust_id': 'customer_id',
    'cust_name': 'customer_desc',
    'cust_type_id': 'customer_type',
    'retailer_name': 'customer',
    'gl_channel_hier_id': 'channel',
    'strategic_cust_seg': 'segment'
}

silver_customer_sales_unit_col_rename_dict = {
    'cust_sales_unit_id': 'customer_id',
    'cust_sales_unit_desc': 'customer_desc',
    'cust_type': 'customer_type',
    'cust_sales_unit_name': 'customer',
    'lc_channel': 'channel',
    'segment': 'segment'
}

gold_to_databricks = {
    "customer_type": "group",
    "channel": "global_customer_channel",
    "customer": "customer_name",
}

CUSTOMER_MASTER_FILTERED = "customer_master_filtered"
CUSTOMER_SALES_UNIT_MASTER_FILTERED = "customer_sales_unit_master_filtered"
DF_JOINED_MAPPING = "df_joined"
DF_DIM_CUSTOMER_WRITE = "df_dim_customer_write"
DIM_CUSTOMER_IN_TRANSFORMED = "dim_customer_in_transformed"
######################################################
DF_DIM_FINANCIAL_WRITE = "df_dim_financial_write"
DF_FINANCIAL_REPORTING_LINE = "df_financial_reporting_line"
DF_FINANCIAL_TRANSACTIONS = "df_financial_transactions"
DF_FINANCIAL_TRANSACTIONS_PERIOD = "df_financial_transactions_period"
# constants for dim finance tables
financial_transactions_select_columns = ["fin_rep_line_id", "geo_id", "cust_id", "prd_id", "trans_amount",
                                         "fin_trans_pd_id"]
financial_reporting_line_select_columns = ["rep_line_desc", "fin_rep_line_id", "category"]

join_key_finance = ["fin_rep_line_id"]
join_type_finance = "inner"
DIM_CUSTOMER_FIN_UC = "df_dim_customer_fin_uc"
drop_duplicate_granularity_columns = ["customer_id", "geo_id", "product_id", "reporting_line_id", "fin_trans_pd_id"]

financial_renamed_columns = {
    "fin_rep_line_id": "reporting_line_id",
    "cust_id": "customer_id",
    "prd_id": "product_id",
    "trans_amount": "value",
    "rep_line_desc": "reporting_line_description"
}

### MX
BASE_FINANCE_DATES = "base_finance_dates"
DF_FINANCE_GENERATE_PERIODS = "df_finance_generate_periods"
DF_RECALCULATE_GSV_COGS = "df_recalculate_gsv_cogs"
MELT_FINANCE_DF = "melt_finance_df"
DF_MAPPING_CUSTOMER = "df_mapping_customer"
DF_CLEAN_FINANCE_DATA = "df_clean_finance_data"
DF_DIM_CUSTOMER = "df_dim_customer"

PROCESS_FINANCE_WITH_CUSTOMER_MAPPING_DF = "process_finance_with_customer_mapping_df"
MAP_CUST_ID_TO_FINANCE_DF = "map_cust_id_to_finance_df"
GOLD_FINANCIALS_FINAL_DIM_PRD_JOINED = "gold_financials_final_dim_prd_joined"

rep_line_filter = ['MAC', 'Tons', 'NSV 3prty', 'GSV', 'COGS', 'Trade Expenditure', 'Trade Disc']

finance_mx_pivot_group_cols = ["customer_id", "product_id", "fin_trans_pd_id", "geo_id", "date_start", "year", "period"]
id_vars_finance_melt = ['customer_id', 'product_id', 'fin_trans_pd_id', 'geo_id', 'date_start', 'year', 'period']
value_vars_finance_melt = ['GSV', 'MAC', 'NSV 3prty', 'Tons', 'Trade Disc', 'COGS', 'Trade Expenditure']
grouping_keys_finance_X_customer = [
    "geo_id", "customer_desc", "intermediary_customer_id", "product_id", "date_start",
    "reporting_line_description", "reporting_line_id"
]
reporting_line_to_categ = {
    "COGS": "Conversion Costs",
    "GSV": "GSV",
    "MAC": "Margin after Conversion",
    "NSV 3prty": "Net Sales",
    "Tons": "Volume",
    "Trade Disc": "Trade Expenditure",
    "Trade Expenditure": "Trade Expenditure",
    "Trade: Promo Disc": "Trade Expenditure"
}

proper_reporting_line = {
    "COGS": "COGS",
    "GSV": "GSV 3rd pty",
    "MAC": "MAC",
    "NSV 3prty": "NSV 3rd pty",
    "Tons": "Volume (Tonnes)",
    "Trade Disc": "Promotion Discounts Total",
    "Trade Expenditure": "Trade Expenditure"
}

clean_customers = {
    "WALMART": "WALMART_PARTIAL",
    "SAMS": "SAMS_PARTIAL"
}

renaming_customers = {
    "CITY FRESKO": "CITY FRESKO",
    "HEB": "HEB",
    "CASA LEY": "CASA LEY",
    "CHEDRAUI": "CHEDRAUI",
    "SORIANA": "SORIANA",
    "BODEGA": "WALMART",
    "MARCAS PRIVADAS": "SAMS"
}
DF_DIM_DATE_WRITE = "df_dim_date_write"
DF_PROMO_CAL_DATES = "df_promo_cal_dates"
DF_CREATE_FINANCIAL_TRN_DATES = "df_create_financial_trn_dates"

DATE_SELECT_COLS = [
    "cal_id", "cal_date", "cal_day", "cal_yrmth", "cal_yr",
    "cal_qtr", "cal_mth", "cal_wkyr", "cal_dayyr",
    "cal_daymth", "cal_daywk", "mars_yrpd", "mars_qtr",
    "mars_pd", "mars_wkyr", "mars_wkpd", "mars_daypd",
    "mars_daywk", "mars_busdaypd", "mars_busdaywk",
    "mars_yrpdwk_desc", "mars_wk_seq", "mars_yrpd_desc",
    "first_daypd", "first_daywk", "sap_mars_yrpd", "cal_wk",
    "fiscal_yr_variant", "fiscal_yrpd", "posting_pd",
    "fiscal_yr"]

DF_DIM_GEO_WRITE = "df_dim_geo_write"
DF_GEOGRAPHY = "df_geography"

GEO_SELECT_COLUMNS = [
    "geo_id", "region", "operating_entity", "cluster",
    "geo_cd", "submarket"
]

DF_CUSTOMER_SALES_UNIT = "df_customer_sales_unit"
DF_CUSTOMERS = "df_customers"

customer_join_key = "cust_id"
customer_join_type = "inner"

customer_renamed_columns_fr = {
    "cust_id": "customer_id",
    "cust_name": "customer_name",
    "gl_channel": "global_customer_channel",
    "level1": "local_customer_channel",
    "local_group": "group"

}

customer_renamed_columns_de = {
    "cust_id": "customer_id",
    "cust_name": "customer_name",
    "gl_channel": "global_customer_channel",
    "level2": "local_customer_channel",
    "local_group": "group"

}


customer_renamed_columns = {
    "cust_id": "customer_id",
    "cust_name": "customer_name",
    "gl_channel": "global_customer_channel",
    "lc_channel": "local_customer_channel",
    "local_group": "group"

}


scoped_banner_name_frde = [
"AUCHAN",
"AUCHAN SM INCL SIMPLY MARKET",
"CARREFOUR MARKET (INCL. DRIVE)",
"CARREFOUR (INCL. DRIVE)",
"MONOPRIX",
"HYPER U + SUPER U",
## Batch 1 Germany ##
"DM DROGERIEMARKT",
"EDEKA RR",
"EDEKA MI",
"BUDNIKOWSKY",
"EDEKA HR",
"EDEKA NO",
"EDEKA NB",
"EDEKA SW",
"EDEKA SB",
"FRESSNAPF",
"FUTTERHAUS",
"PENNY",
"REWE VS FILIALEN+PARTNER",
## Batch 2 France ##
'INTERMARCHE (CAUSALES)',
'LECLERC (CAUSALES)',
# Batch 2 Germany ##
"NETTO MARKETDISCOUNT",
"EDEKA",
"MARKANT",
"REWE",
"MARKANT GROCERY",
"DISCOUNTER GESAMT",
"LEH+DM+PET STORES",
"DROGERIEMAERKTE"]

scoped_customer_banner_name_fr = [
    "All Banner",
    "AUCHAN",
    "AUCHAN SM INCL SIMPLY MARKET",
    "CARREFOUR MARKET (INCL. DRIVE)",
    "CARREFOUR (INCL. DRIVE)",
    "MONOPRIX",
    "HYPER U + SUPER U",
    "LECLERC",
    "INTERMARCHE"
]

scoped_customer_banner_name_de = [
    "All Banner",
    "DM DROGERIEMARKT",
    "EDEKA RR",
    "EDEKA MI",
    "BUDNIKOWSKY",
    "EDEKA HR",
    "EDEKA NO",
    "EDEKA NB",
    "EDEKA SW",
    "EDEKA SB",
    "FRESSNAPF",
    "FUTTERHAUS",
    "PENNY",
    "REWE VS FILIALEN+PARTNER",
    "NETTO MARKETDISCOUNT",
    "ALDI NORD + ALDI SUED",
    "ROSSMANN",
    "NORMA",
    "KAUFLAND",
    "MUELLER",
    "LIDL",
    "GLOBUS",
    "REWE AO",
    "RTG AO"
]

scoped_customer_name_frde = [
    "Auchan",
    "Carrefour",
    "Casino",
    "Systeme U",
    "DM",
    "Edeka LEH",
    "Fressnapf Store",
    "LOGIPET",
    "Penny",
    "Rewe konz.",
    "Intermarche (including ITM PROXI)",
    "Galec",
    "Netto MD",
    "Aldi Nord (Including Aldi Sued)",
    "Globus",
    "Norma",
    "Kaufland",
    "Rossmann",
    "Mueller",
    "Lidl",
    "RTG AO"
]

scoped_customer_name_de = [
    "DM",
    "Edeka LEH",
    "Fressnapf Store",
    "LOGIPET",
    "Penny",
    "Rewe konz.",
    "Netto MD",
    "Aldi Nord (Including Aldi Sued)",
    "Globus",
    "Norma",
    "Kaufland",
    "Rossmann",
    "Mueller",
    "Lidl",
    "RTG AO"
]


scoped_customer_name_fr = [
    "Auchan",
    "Carrefour",
    "Casino",
    "Systeme U",
    "Intermarche (including ITM PROXI)",
    "Galec",
    
]

scoped_customers_fr = [
    8803337956217751072
    ,7369483286955266670
    ,4318838180228345633
    ,4746007711566829785
    ,7683003731326553541
    ,1283377414669133666 # Batch 2
    ,6804784499082600031 # Batch 2
    ,3851746918922658116  # Batch 2
]

scoped_customers_de = [
	7976080725946253139,
	4856711721556593039,  # Rewe konz. - REWE AO (Batch 1 and Batch 2)
	8506687857012969215,
	6442525938366062393,
	3132983753102299280,
	1774185107769370503,
    7284635939694755480,  # Lidl
    4121734853915410008,  # Mueller
    4765246478797336824,  # Rossmann
    5389421415248400701,  # Netto MD
    9178525201954003545,  # Aldi Nord
    9121233252007434933,  # Kaufland
    5326272082361458752,  # Norma
    7072981426843925601,  # Globus
    5993129985259737599,  # Aldi Sued
    5040874041801399842,  # (former)PHD - RTG AO
    4664301582670331377,  # BUENTING - RTG AO
    2732135793486789211,  # Netto Stavenhagen - RTG AO
    5094517145894602473  # Tegut - RTG AO
]

scoped_banner_name_pl = ["All Banner",
"BIEDRONKA","NETTO","ROSSMANN",
"DISCOUNTERS","GROCERIES LARGE + CHEM.CHAINS", "SUPERMARKETS INDEX","KAUFLAND","HYPERMARKETS INDEX",
]

scoped_customer_banner_name_pl = ["All Banner",
"BIEDRONKA","NETTO","ROSSMANN","GROCERIES LARGE + CHEM.CHAINS","DISCOUNTERS","KAUFLAND","HYPERMARKETS INDEX","SUPERMARKETS INDEX"]
 
scoped_customer_name_pl = ["Netto",
"Biedronka",
"Rossmann","Kaufland","GROCERIES LARGE + CHEM.CHAINS","DISCOUNTERS","HYPERMARKETS INDEX","SUPERMARKETS INDEX"]
 
customers_select_columns_pl = ["cust_id","cust_name","local_group",'cust_cd','level1','level2']

customer_sales_unit_select_pl_columns = ["cust_sales_unit_id","cust_sales_unit_name","cust_id","gl_channel","lc_channel","cust_sales_unit_desc"]

drop_columns_customer_sales_unit_pl   = ["cust_sales_unit_id","cust_sales_unit_name","gl_channel","lc_channel","cust_sales_unit_desc",'original_customer_id']

customer_renamed_columns_pl = {
    "cust_id": "customer_id",
    "cust_name": "customer_name",
    "gl_channel": "global_customer_channel",
    "level1": "local_customer_channel",
    "local_group": "group"
 
}

scoped_customers_pl = [
   
	4867790069084423839, #NETTO        
	610054343986635966, #ROSSMANN    
	4506863128438763892, #BIEDRONKA    
    2044424018348282078, # FAUFLAND
    # 7192770163225360270,	#Dino: DISCOUNTERS
    # 6567111290289050546,	#Lidl: DISCOUNTERS
    # 8958816326585990587,	#Aldi: DISCOUNTERS
    # 5925218500146935892,	#Polomarket
    # 75733471193405815,	    #Spar
    # 8337182344853698617,	#Zabka
    # 610054343986635966,	    #Rossmann
    # 1576642625648275613,	#Bdsklep*  HM + SM INDEX
    # 711689220665671711, 	#Tesco*    HM + SM INDEX
    # 7359253859719531305,	#Auchan   HM + SM INDEX
    # 845215752547341552, 	#Leclerc  HM + SM INDEX
    # 4430934125466742490, 	#Delikatesy Maja* HM + SM INDEX
    # 6695914321599116236,	#EKO*       HM + SM INDEX
    # 7643002044135507924,	#Carrefour HM + SM INDEX
    # 5332941510190740969   # ITM (Intermarche) HM + SM INDEX
   ]

customer_sales_unit_select_canada_columns = ["cust_sales_unit_id","cust_sales_unit_name","cust_id","gl_channel","lc_channel","cust_sales_unit_desc"]

customer_renamed_columns_india = {
    "cust_sales_unit_id": "customer_id",
    "cust_sales_unit_name": "customer_name",
    "gl_channel": "global_customer_channel",
    "lc_channel": "local_customer_channel",
    "cust_nat_desc": "customer_sub_channel"
}
country_cd = "IN"

customers_select_columns = ["cust_id", "cust_name", "local_group"]
customers_select_columns_frde = ["cust_id","cust_name","local_group",'cust_cd','level1','level2']
customer_sales_unit_select_columns = ["cust_id", "gl_channel", "lc_channel"]
customer_sales_unit_select_frde_columns = ["cust_sales_unit_id","cust_sales_unit_name","cust_id","gl_channel","lc_channel","cust_sales_unit_desc"]
drop_columns_customer_sales_unit_frde   = ["cust_sales_unit_id","cust_sales_unit_name","gl_channel","lc_channel","cust_sales_unit_desc",'original_customer_id']
customer_sales_unit_select_columns_india = ["cust_sales_unit_id", "cust_sales_unit_name", "distrb_id", "cust_type",
                                            "cust_nat_cd", "cust_nat_desc"]
##############################################
# DIM PRD
DF_ZREP = "df_zrep"
DF_EAN = "df_ean"
DF_PPG = "df_ppg"
DF_PRODUCTS_JOINED_DIM_PRODUCT = "df_products_joined_dim_product" 
DF_PRODUCTS_JOINED_DIM_PRODUCT_NON_ZREP = "df_products_joined_dim_product_non_zrep" 
DF_PRODUCTS_JOINED_DIM_PRODUCT_ZREP = "df_products_joined_dim_product_zrep" 

DF_CALCULATE_KGS_PER_UNIT_PPG = "df_calculate_kgs_per_unit_ppg"
DF_CALCULATE_KGS_PER_UNIT_EAN = "df_calculate_kgs_per_unit_ean"
DF_LOCAL_PRODUCTS = "df_local_products"
DF_MAPPING_AU = "df_mapping_au"
DF_PRODUCTS = "df_products"
DF_GLOBAL_PRODUCTS = "df_global_products"
DF_DIM_PRODUCT_WRITE = "df_dim_product_write"

product_select_columns = ["prd_id"]
global_product_select_columns = ["prd_id", "gl_prd_cd", "gl_prd_desc", "gl_mfg", "gl_brand", "gl_brand_tech",
                                 "gl_sub_brand", "gl_segment", "gl_animal_type", "gl_portfolio", "gl_type",
                                 "gl_price_segment", "gl_pack_size", "gl_pack_type", "gl_pack_format", "gl_flavour",
                                 "gl_ppg_cd", "gl_weight", "gl_uom", "gl_size", "gl_is_competitor", "gl_parent_prd_cd"]
local_product_select_columns = ["prd_id", "lc_prd_cd", "lc_prd_desc", "lc_ean_upc_cd", "lc_price_segment",
                                "lc_battle_field", "lc_pack_type_desc", "lc_no_in_pack", "lc_pack_format_desc",
                                "lc_brand", "lc_brand_tech", "lc_sub_brand", "lc_mfg", "lc_flavour", "lc_category",
                                "lc_promo", "lc_animal_type", "lc_prd_type", "lc_ger_price_tier", "lc_life_stage",
                                "lc_prescription", "lc_special_needs", "lc_organic", "lc_grain_free", "lc_pet_size",
                                "lc_form", "lc_function", "lc_natural", "lc_scent", "country_code"]

# lc_promo replaced by lc_prd_short_desc for now once ddf is done then revert to lc_promo
local_product_select_columns_mx = ["prd_id", "lc_prd_cd", "lc_prd_desc", "lc_ean_upc_cd", "lc_price_segment",
                                   "lc_battle_field", "lc_pack_type_desc", "lc_no_in_pack", "lc_pack_format_desc",
                                   "lc_brand", "lc_brand_tech", "lc_sub_brand", "lc_mfg", "lc_flavour", "lc_category",
                                   "lc_prd_short_desc", "lc_animal_type", "lc_prd_type", "lc_ger_price_tier",
                                   "lc_life_stage", "lc_prescription", "lc_special_needs", "lc_organic",
                                   "lc_grain_free", "lc_pet_size", "lc_form", "lc_function", "lc_natural", "lc_scent",
                                   "lc_weight_pz", "country_code"]
local_product_select_columns_in = ["prd_id", "lc_prd_cd", "lc_prd_desc", "lc_ean_upc_cd", "lc_price_segment",
                                   "lc_battle_field", "lc_pack_type_desc", "lc_no_in_pack", "lc_pack_format_desc",
                                   "lc_brand", "lc_brand_tech", "lc_sub_brand", "lc_mfg", "lc_flavour", "lc_category",
                                   "lc_promo", "lc_animal_type", "lc_prd_type", "lc_ger_price_tier", "lc_life_stage",
                                   "lc_prescription", "lc_special_needs", "lc_organic", "lc_grain_free", "lc_pet_size",
                                   "lc_form", "lc_function", "lc_natural", "lc_scent", "lc_weight_pz", "country_code"]
product_renamed_columns = {
    "prd_id": "product_id",
    "lc_prd_cd": "local_product_code",
    "lc_prd_desc": "local_product_description",
    "lc_ean_upc_cd": "local_ean_upc_code",
    "lc_price_segment": "local_price_segment",
    "lc_battle_field": "local_battlefield",
    "lc_pack_type_desc": "local_pack_type_desc",
    "lc_no_in_pack": "local_number_in_pack",
    "lc_pack_format_desc": "local_pack_format_desc",
    "lc_brand": "local_brand",
    "lc_brand_tech": "local_brand_tech",
    "lc_sub_brand": "local_sub_brand",
    "lc_mfg": "local_manufacturer",
    "lc_flavour": "local_flavour",
    "lc_category": "local_category",
    "lc_promo": "local_ppg",
    "lc_animal_type": "local_animal_type",
    "lc_prd_type": "local_product_type",
    "lc_ger_price_tier": "local_ger_price_tier",
    "lc_life_stage": "local_life_stage",
    "lc_prescription": "local_prescription",
    "lc_special_needs": "local_special_needs",
    "lc_organic": "local_organic",
    "lc_grain_free": "local_grain_free",
    "lc_pet_size": "local_pet_size",
    "lc_form": "local_form",
    "lc_function": "local_function",
    "lc_natural": "local_natural",
    "lc_scent": "local_scent",
    "gl_prd_cd": "global_product_code",
    "gl_prd_desc": "global_product_description",
    "gl_mfg": "global_manufacturer",
    "gl_brand": "global_brand",
    "gl_brand_tech": "global_brand_tech",
    "gl_sub_brand": "global_sub_brand",
    "gl_segment": "global_segment",
    "gl_animal_type": "global_animal_type",
    "gl_portfolio": "global_portfolio",
    "gl_type": "global_type",
    "gl_price_segment": "global_price_segment",
    "gl_pack_size": "global_pack_size",
    "gl_pack_type": "global_pack_type",
    "gl_pack_format": "global_pack_format",
    "gl_flavour": "global_flavour",
    "gl_ppg_cd": "global_ppg_code",
    "gl_weight": "global_weight",
    "gl_uom": "global_uom",
    "gl_size": "global_size",
    "gl_is_competitor": "global_is_competitor",
    "gl_parent_prd_cd": "global_parent_product_code",
    "country_id": "geo_id"
}

mars_manufacturer_filter = ['MARS', 'MARS PETCARE', 'MARS OTHERS', 'MARS TROJAN', 'MARSFIELD FARMS']

#####################################################
##FACT OWN SELLOUT
DF_SALES_FILTER_CUSTOMER = "df_sales_filter_customer"
DF_PROCESS_SELL_OUT = "df_process_sell_out"
DF_PROCESS_POS_SELL_OUT = "df_process_pos_sell_out"
DF_PROMOTIONS_MAP_CUST_ID = "df_promotions_map_cust_id"
DF_SALES_MAP_PRODUCT_IDS = "df_sales_map_product_ids"
DF_SALES_MAP_PRODUCT_IDS_DEDUP = "df_sales_map_product_ids_dedup"
DF_COMBINE_SALES_SELL_OUT = "df_combine_sales_sell_out"
DF_SALES_DETERMINE_FREQUENCY = "df_sales_determine_frequency"
DF_CALCULATE_SSP = "df_calculate_ssp"
DF_FINAL_SELL_OUT_WRITE = "df_final_sellout_write"
DF_SELL_OUT = "df_sell_out"
DF_SALES = "df_sales"
DF_DIM_CUSTOMER = "df_dim_customer"
DF_CUSTOMERS_SALES_UNIT = "df_customer_sales_unit"
DF_LOCAL_PRODUCTS = "df_local_products"
DF_DIM_PRODUCT_BUSINESS_LAYER = "df_dim_product_business"
DF_MAP_CFIN_CUSTOMERS = "df_map_cfin_customers"
DF_PROMOTIONS = "df_promotions"
DF_PROMO_CUSTOMER = "df_promo_customer"
DF_MAPPED_CUST_ID = "df_mapped_cust_id"
DF_POS_SELLOUT = "df_pos_sellout"
DF_PRODUCTS = "df_products"
DF_CUSTOMER_POS = "df_customer_pos"
DF_COMBINE_SALES_SELL_OUT_BATCH1_BATCH2 = "df_combine_sales_sell_out_batch1_batch2"
DF_COMBINE_SALES_POS_SELL_OUT = "df_combine_sales_pos_sell_out"
DF_DIM_DATE = "df_dim_date"
DF_SALES_DETERMINE_POS_FREQUENCY = "df_sales_determine_pos_frequency"
DF_COMBINE_POS_SELL_OUT = "df_combine_pos_sell_out"
DF_COMBINE_POS_SELL_OUT_AGG = "df_combine_pos_sell_out_agg"
pos_sell_out_select_columns = ["pos_sold_prd_qty", "pos_sold_prd_amt", "pos_sold_vol", "sales_id", "start_dt", "end_dt"]
pos_sell_out_select_columns_uk = ["cust_pos_id", "pos_sold_prd_qty", "pos_sold_prd_amt", "pos_sold_vol", "sales_id",
                                  "start_dt", "end_dt"]
sales_select_columns = ["sales_id", "cust_id", "prd_id", "geo_id"]
product_select_columns = ["prd_id"]
sell_out_select_columns = [
    "sales_id", "vol_sell_out", "retail_sales_val", "avg_price", "unit_sell_out",
    "promoted_vol", "promoted_unit_vol", "promo_sold_prd_val",
    "numeric_distr", "weighted_distr", "cust_sales_unit_id", "total_distr_points", "start_dt", "end_dt",
    "promo_sold_prd_qty", "non_promoted_unit_vol"
]
sell_out_select_columns_uk = [
    "sales_id", "vol_sell_out", "retail_sales_val", "avg_price", "unit_sell_out",
    "promoted_vol", "promoted_unit_vol", "promo_sold_prd_val",
    "numeric_distr", "weighted_distr", "cust_sales_unit_id", "total_distr_points", "start_dt", "end_dt",
    "promo_sold_prd_qty", "non_promoted_unit_vol"
]
sell_out_select_columns_mx = [
    "sales_id", "vol_sell_out", "retail_sales_val", "avg_price", "unit_sell_out",
    "promoted_vol", "promoted_unit_vol", "promo_sold_prd_val",
    "numeric_distr", "weighted_distr", "cust_sales_unit_id", "total_distr_points", "start_dt", "end_dt",
    "promo_sold_prd_qty", "non_promoted_unit_vol"
]
pos_sell_out_customers_list_uk = [
    "Co-Op", "Pets At Home", "Booker", "Amazon", "Batleys", "Iceland"
]
# sell_out_select_columns_uk = [
#     "sales_id", "avg_price",
#     "promoted_vol", "promoted_unit_vol", "promo_sold_prd_val",
#     "numeric_distr", "weighted_distr","cust_sales_unit_id","total_distr_points", "unit_sell_out","start_dt","end_dt"
# ]


promotions_select_columns = ["promo_id", "promo_cust_id", "src_promo_id", "instore_start_dt", "instore_end_dt"]

# Define join keys and types
sales_product_join_key = "prd_id"
sales_sell_out_join_key = "sales_id"
group_cols_sellout = ["cust_id", "geo_id", "product_id", "start_dt"]
group_cols_sellout_frde = ["cust_id", "geo_id", "product_id", "start_dt","cust_sales_unit_id","cust_sales_unit_desc"]
sum_columns_sellout = ["vol_sell_out", "retail_sales_val", "unit_sell_out", "avg_price",
                       "promo_sold_prd_qty", "promoted_unit_vol", "promo_sold_prd_val",
                       "numeric_distr", "weighted_distr", "total_distr_points"]
pos_banner_name_frde = ['LECLERC', 'INTERMARCHE',
                         'GLOBUS','MUELLER','ROSSMANN']  ##For Germany

##POS Changes
pos_sell_out_select_columns_frde = ["pos_sold_prd_qty", "pos_sold_prd_amt", "pos_sold_vol", "start_dt", "end_dt","cust_pos_id",'ean_upc_cd']

group_cols_pos_weekly_frde = [ "geo_id","cust_sales_unit_desc",'local_ean_upc_code',"start_dt"]

customer_pos_frde = ['cust_pos_id','retailer_cd','cust_id','geo_cd']
# Define column renaming
sellout_renamed_columns = {
    "cust_id": "customer_id",
    "start_dt": "date_start",
    "vol_sell_out": "volume",
    "retail_sales_val": "value",
    "unit_sell_out": "volume_units",
    "avg_price": "average_price",
    "promo_sold_prd_qty": "promo_volume",
    "promoted_unit_vol": "promo_volume_units",
    "promo_sold_prd_val": "promo_value",
    "numeric_distr": "numerical_distribution",
    "weighted_distr": "pc_weighted_distribution",
    "total_distr_points": "total_distribution_points"
}

final_sellout_select_cols = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "frequency",
    "volume",
    "value",
    "volume_units",
    "average_price",
    "standard_shelf_price",
    "promo_volume",
    "promo_volume_units",
    "promo_value",
    "numerical_distribution",
    "pc_weighted_distribution",
    "total_distribution_points",
]

####################
##FACT_OWN_PROMOTIONS

DF_TACTICS = "df_tactics"
DF_PROMOTIONS_FILTERED = "df_promotions_filtered"
DF_PROMO_EVENTS_WITH_PRODUCT_IDS = "df_promo_events_with_product_ids"
DF_CREATE_COMBINED_DATA = "df_create_combined_data"
DF_AGG_PPG_LVL = "df_agg_ppg_lvl"
DF_FINAL_PROMOTIONS_WRITE = "df_final_promotions_write"
DF_PROMO_EVENTS_TRANSACTION = "df_promo_events_transaction"
DF_PROMO_MECH = "df_promo_mech"
DF_PROMO_EVENTS = "df_promo_events"
promotions_select_columns_own_promotions = [
    "promo_id",
    "src_promo_id",
    "instore_start_dt",
    "instore_end_dt",
    "promo_type",
    "promo_name",
    "promo_stat",
    "promo_mech_desc"
]

#####DIM INTERMEDIARY CUSTOMER

DF_DIM_INTERMEDIARY_CUSTOMER_WRITE = "df_dim_intermediary_customer_write"
DF_CUSTOMER_SALES_UNIT = "df_customer_sales_unit"
DF_CUSTOMERS_IN = "df_customers_in"
DF_DISTRIBUTORS = "df_distributors"
DF_CHANNEL_MAPPING = "df_customer_channel_mapping"

df_dim_customer_india_select_columns = ['customer_id', 'geo_id', 'group', 'customer_name', 'customer_channel_type',
                                        'local_customer_channel', 'global_customer_channel', 'customer_sub_channel',
                                        'customer_level', 'classification', 'country_code']
int_customer_renamed_columns = {

    "distrb_id": "intermediary_customer_id",

    "distrb_name": "intermediary_customer_name",

    "gl_channel": "global_intermediary_customer_channel",

    "lc_channel": "local_intermediary_customer_channel",

}

distributors_select_columns = ["distrb_id", "distrb_name", "channel", "region", "sales_branch"]
customer_sales_unit_select_columns_in = ["distrb_id", "gl_channel", "lc_channel"]

################################

DF_FINANCIAL_REPORTING_LINE = "df_financial_reporting_line"
DF_FINANCIAL_TRANSACTIONS = "df_financial_transactions"
DF_JOINED_FINANCIAL_DATA = "df_joined_financial_data"
DF_FACT_FINANCE_WRITE = "df_fact_finance_write"
# constants for dim finance tables

financial_reporting_line_select_columns = ["rep_line_desc", "fin_rep_line_id", "category"]

join_key_finance = ["fin_rep_line_id"]
join_type_finance = "inner"

financial_renamed_columns = {
    "fin_rep_line_id": "reporting_line_id",
    "cust_id": "customer_id",
    "prd_id": "product_id",
    "trans_amount": "value",
    "rep_line_desc": "reporting_line_description"
}

local_products_select_columns = ['prd_id', 'lc_prd_cd', 'lc_promo', 'lc_ean_upc_cd']

drop_columns_1 = ['prd_id', 'product_id']

dim_product_select_columns = ['product_id', 'local_ppg', 'local_product_code', 'local_ean_upc_code']

drop_columns_2 = ['lc_promo', 'lc_ean_upc_cd', 'lc_prd_cd', 'local_ppg', 'local_product_code', 'local_ean_upc_code']

################################
## costs

DF_FACT_FINANCE_JOINED = "df_fact_finance_joined"
DF_FINANCE_PIVOTED = "df_finance_pivoted"
DF_UNPIVOTED_COSTS = "df_unpivoted_costs"
DF_FINAL_FACT_COSTS_WRITE = "df_final_fact_costs_write"
financial_transactions_select_columns_fact_costs = [
    "geo_id", "prd_id", "fin_rep_line_id", "rep_line_id", "trans_amount", "rep_line_desc", "tax_id",
    "fin_trans_pd_id"]

financial_reporting_line_select_columns_fact_costs = [
    "fin_rep_line_id", "rep_line_desc"
]

renamed_columns_fact_costs = {
    "geo_id": "geo_id",
    "prd_id": "product_id",

}

local_products_select_columns_fact_costs = ['prd_id', 'lc_promo',"lc_ean_upc_cd"]
local_products_select_columns_fact_costs_mx = ['prd_id', 'lc_promo', 'lc_prd_short_desc']
dim_product_select_columns_fact_costs = ['product_id', 'product_level', "local_ppg","local_ean_upc_code"]

cost_columns = ["list_price_per_kg", "cogs_per_kg", "vat_rate", "other_tax_rate", "other_costs_per_kg"]

DF_FACT_FINANCE_MX = "df_fact_finance_mx"

DF_FACT_FINANCE_CA = "df_fact_finance_ca"
DF_FACT_FINANCE_FR = "df_fact_finance_fr"
DF_FACT_FINANCE_DE = "df_fact_finance_de"

fact_costs_final_select_columns = [
    "geo_id",
    "date_start",
    "cost_name",
    "cost_value",
    "product_id",
    "country_code"
]

# ====================
# FACT_TRADE_ACTIVITY
DF_PROMO_EVENTS = "df_promo_events"
DF_PROMO_EVENTS_TRANSACTION = "df_promo_events_transaction"
DF_PROMOTIONS = "df_promotions"
DF_FACT_OWN_PROMOTIONS = "df_fact_own_promotions"
DF_DIM_PRODUCT = "df_dim_product"
promo_events_columns = ["promo_event_id", "promo_id", "promo_cust_id", "prd_id", "geo_id", "mars_yrpd",
                        "cust_sales_unit_id", "distrb_id", "fin_yr", "inv_src_dt","tactic_start_date",
"tactic_end_date","promo_scheme_event_type"]

promo_events_transaction_columns = [
    "promo_event_id",
    "promo_pln_retro_edlp1", "promo_actl_retro_edlp1",
    "promo_pln_oi_edlp1",
    "promo_pln_retro_edlp2", "promo_actl_retro_edlp2", "promo_actl_oi_edlp2", "promo_actl_oi_tpr_scan",
    "promo_actl_oi_multi_buy_scan",
    "promo_pln_retro_tpr_scan", "promo_actl_retro_tpr_scan",
    "promo_pln_retro_multi_buy_scan", "promo_actl_retro_multi_buy_scan",
    "promo_pln_retro_coupon_redem", "promo_actl_retro_coupon_redem",
    "promo_pln_retro_cust_log_disc", "promo_actl_retro_cust_log_disc",
    "promo_pln_retro_event_sponsor", "promo_actl_retro_event_sponsor",
    "promo_pln_retro_non_working2", "promo_actl_retro_non_working2", "promo_pln_oi_tpr_scan",
    "promo_pln_oi_multi_buy_scan", "unit_deal", "scheme_val","credit_note_amt","display_amt_loaded","tax_on_damage"
]
fact_own_promotions_columns = ["customer_id", "product_id", "event_id", "promo_start_date", "promo_end_date"]
promotions_columns = ["promo_id", "instore_start_dt", "instore_end_dt", "promo_mech_id", "promo_name", "promo_stat"]
dim_product_columns = ["product_id", "local_product_code", "product_level", "local_ppg"]
DF_BASE = "df_base"
DF_BASE_UK = "df_base_uk"
DF_BASE_MX = "df_base_mx"
# Define join keys and types
promo_events_transaction_join_key = "promo_event_id"
promotions_join_key = "promo_id"
join_type = "left"
DF_TACTICS = "df_tactics"
DF_MAP_CFIN_CUSTOMERS = "df_map_cfin_customers"
DF_PROMO_CUSTOMER = "df_promo_customer"
DF_JOINED = "df_joined"
DF_LOCAL_PRODUCTS = "df_local_products"
DF_PRODUCT_MASTER = "df_product_master"
DF_WITH_EVENT = "df_with_event"
DF_OVERLAPPING = "df_overlapping"
DF_FILTERED = "df_filtered"
DF_FINAL_TRADE_ACTIVITY_WRITE = "df_final_trade_activity_write"
DF_FINAL_OWN_PROMOTIONS_WRITE = "df_final_own_promotions_write"
DF_FILTER_1 = "df_filter_1"
DF_FINAL_PROMO_DATA = "df_final_promo_data"
AGG_AT_EVENT = "agg_at_event"
MERGE_SUCCESSIVE = "merge_successive"
DF_AGGREGATED = "df_aggregated"
DF_PRODUCT_MAPPED = "df_product_mapped"
DF_GLOBAL_PRODUCTS = "df_global_products"
DF_JOINED_DIM_PRD = "df_joined_dim_prd"

# FACT SELL_IN INDIA
DF_SELL_THROUGH = "df_sell_through"
DF_SALES_SECONDARY_SELLIN = "df_sales"
DF_DISTRIBUTOR = "df_distributor"
DF_PRODUCTS_SECONDARY_SELLIN = "df_products"
DF_JOINED_SECONDARY_SELLIN = "df_joined_sellin"
DF_JOINED_SECONDARY_SELLIN_FINAL = "fact_secondary_sellin"
DF_SECONDARY_SELL_THROUGH = "df_sell_through"
DF_LOCAL_PRODUCTS_SECONDARY_SELLIN = "df_local_products"
DF_DIM_PRODUCTS_SECONDARY_SELLIN = "df_dim_product"
secondary_sellin_cols = ['country_code', 'sales_id', 'distrb_id', 'cust_sales_unit_id', 'invoice_dt', 'end_dt',
                         'invoice_qty', 'gross_amount', 'invoice_qty', 'purchase_price', 'mrp']
sales_cols_seondary_sellin = ['sales_id', 'prd_id']
distributor_cols = ['distrb_id', 'channel']
products_secondary_sellin_cols = ['prd_id', 'parent_sku_cd']
sales_join_key = "prd_id"
mars_mnf_lst = ['MARS', 'MARS PETCARE', 'MARS OTHERS', 'MARS TROJAN', 'MARSFIELD FARMS']
# Parameters

# own sellout mx
cols_to_drop_mx = [
    "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts",
    "source_id", "job_id", "created_by", "updated_by",
    "country_code", "key_hash", "data_hash", "row_latest_ind"
]

cols_to_drop_sales_mx = [
    "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts",
    "source_id", "job_id", "created_by", "updated_by",
    "country_code", "key_hash", "data_hash", "row_latest_ind", "ccy_cd"
]

cols_to_drop_mx_pos_customer = ["created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts",
                                "source_id", "job_id", "created_by", "updated_by",
                                "country_code", "key_hash", "data_hash", "row_latest_ind", "start_dt", 'end_dt',
                                'cust_id']

col_renaming_dict_mx = {
    "geo_id": "geo_id",
    "retailer_cd": "customer_id",
    "ean_upc_cd": "product_id",
    "start_dt": "date_start",
    "pos_sold_vol": "volume",
    "pos_sold_prd_amt": "value",
    "pos_sold_prd_qty": "volume_units",
}

missing_cols = [
    "frequency", "promo_volume", "promo_value", "promo_volume_units",
    "numerical_distribution", "pc_weighted_distribution", "display_distribution",
    "feature_distribution", "feature_display_distribution", "total_distribution_points"
]

grouping_keys_mx = [
    "geo_id", "customer_id", "product_id", "date_start",
    "frequency"
]
agg_rules_mx = {
    "volume": 'sum', "value": 'sum', "volume_units": 'sum', "promo_volume": 'sum',
    "promo_value": 'sum', "numerical_distribution": 'sum', "promo_volume": 'sum',
    "promo_value": 'sum', "promo_volume_units": 'sum', "numerical_distribution": 'sum',
    "pc_weighted_distribution": 'sum', "display_distribution": 'sum', "feature_distribution": 'sum',
    "feature_display_distribution": 'sum', "total_distribution_points": 'sum',
}
DF_POS_CUSTOMER = "df_pos_customer"
DF_POS_SELLOUT = "df_pos_sellout"
DF_SALES = "df_sales"
DF_MERGED_SALES = "df_merged_sales"
DF_MERGED_AGGREGATED_SALES = "df_merged_aggregated_sales"
years_lst = [2020, 2021, 2022, 2023, 2024, 2025]  # years to create date_start
DF_RAW_SOURCE_SELECTOR = "df_raw_source_selector"
DF_SOURCE_SELECTOR = "df_source_selector"
DF_SELLOUT_SOURCED = "df_sellout_sourced"
final_sellout_select_cols_mx = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "frequency",
    "volume",
    "value",
    "volume_units",
    "average_price",
    "standard_shelf_price",
    "promo_volume",
    "promo_volume_units",
    "promo_value",
    "numerical_distribution",
    "pc_weighted_distribution",
    "total_distribution_points",
]
sellout_renamed_columns_mx = {
    "cust_id": "customer_id",
    "start_dt": "date_start",
    "vol_sell_out": "volume",
    "retail_sales_val": "value",
    "unit_sell_out": "volume_units",
    "avg_price": "average_price",
    "promo_sold_prd_qty": "promo_volume",
    "promoted_unit_vol": "promo_volume_units",
    "promo_sold_prd_val": "promo_value",
    "numeric_distr": "numerical_distribution",
    "weighted_distr": "pc_weighted_distribution",
    "total_distr_points": "total_distribution_points"
}
DF_SELLOUT_ENHANCED = "df_sellout_enhanced"
DF_DIM_PRODUCT_MX = "df_dim_product"
DF_LOCAL_PRODUCTS_MX = "df_local_products"
DF_DIM_CUSTOMER_MX = "df_dim_customer"
country_cd_mx = 'MX'
DF_FINAL_MX = 'df_final_sellout_write'

# dim geo sql
DIM_GEO_SQL = "dim_geo_sql"
DIM_GEO_AU = "dim_geo_au"
DIM_GEO_AU_FINAL = "dim_geo_au_final"
DIM_GEO_UK_FINAL = "dim_geo_uk_final"
DIM_GEO_UK = "dim_geo_uk"
DIM_GEO_MX_FINAL = "dim_geo_mx_final"
DIM_GEO_MX = "dim_geo_mx"

DIM_GEO_IN_FINAL = "dim_geo_in_final"
DIM_GEO_IN = "dim_geo_in"

DIM_GEO_CA = "dim_geo_ca"
DIM_GEO_CA_FINAL = "dim_geo_ca_final"

# dim product sql
DIM_PRODUCT_AU_FINAL = "dim_product_au_final"
DIM_PRODUCT_AU_SQL = "dim_product_au_sql"
DIM_PRODUCT_AU = "dim_product_au"

DIM_PRODUCT_UK_FINAL = "dim_product_uk_final"
DIM_PRODUCT_UK_SQL = "dim_product_uk_sql"
DIM_PRODUCT_UK = "dim_product_uk"

DIM_PRODUCT_MX_FINAL = "dim_product_mx_final"
DIM_PRODUCT_MX_SQL = "dim_product_mx_sql"
DIM_PRODUCT_MX = "dim_product_mx"

DIM_PRODUCT_IN_FINAL = "dim_product_in_final"
DIM_PRODUCT_IN_SQL = "dim_product_in_sql"
DIM_PRODUCT_IN = "dim_product_in"

DIM_PRODUCT_CA_FINAL = "dim_product_ca_final"
DIM_PRODUCT_CA_SQL = "dim_product_ca_sql"
DIM_PRODUCT_CA = "dim_product_ca"

# dim dates
DIM_DATES_FINAL = "dim_dates_final"

# dim customer sql
DIM_CUSTOMER_AU_FINAL = "dim_customer_au_final"
DIM_CUSTOMER_SQL = "dim_customer_sql"
DIM_CUSTOMER_AU = "dim_customer_au"
dim_customer_col = "customer_id"

DIM_CUSTOMER_CA_FINAL = "dim_customer_ca_final"
DIM_CUSTOMER_SQL = "dim_customer_sql"
DIM_CUSTOMER_CA = "dim_customer_ca"

DIM_CUSTOMER_UK_FINAL = "dim_customer_uk_final"
DIM_CUSTOMER_UK = "dim_customer_uk"

DIM_CUSTOMER_MX_FINAL = "dim_customer_mx_final"
DIM_CUSTOMER_MX = "dim_customer_mx"

DIM_CUSTOMER_IN_FINAL = "dim_customer_in_final"
DIM_CUSTOMER_IN = "dim_customer_in"

# intermediary customer
DIM_INTERMEDIARY_CUSTOMER_AU_FINAL = "dim_intermediary_customer_au_final"
DIM_INTERMEDIARY_CUSTOMER_SQL = "dim_intermediary_customer_sql"
DIM_INTERMEDIARY_CUSTOMER_AU = "dim_intermediary_customer_au"

DIM_INTERMEDIARY_CUSTOMER_UK_FINAL = "dim_intermediary_customer_uk_final"
DIM_INTERMEDIARY_CUSTOMER_UK = "dim_intermediary_customer_uk"

DIM_INTERMEDIARY_CUSTOMER_IN_FINAL = "dim_intermediary_customer_in_final"
DIM_INTERMEDIARY_CUSTOMER_IN = "dim_intermediary_customer_in"

# fact own promotions enriched
FACT_OWN_PROMOTIONS_ENRICHED_AU_FINAL = "fact_own_promotions_enriched_au_final"
FACT_OWN_PROMOTIONS_ENRICHED_SQL = "fact_own_promotions_enriched_sql"
FACT_OWN_PROMOTIONS_ENRICHED_AU = "fact_own_promotions_enriched_au"

FACT_OWN_PROMOTIONS_ENRICHED_UK_FINAL = "fact_own_promotions_enriched_uk_final"
FACT_OWN_PROMOTIONS_ENRICHED_UK = "fact_own_promotions_enriched_uk"

FACT_OWN_PROMOTIONS_ENRICHED_MX_FINAL = "fact_own_promotions_enriched_mx_final"
FACT_OWN_PROMOTIONS_ENRICHED_MX = "fact_own_promotions_enriched_mx"

FACT_OWN_PROMOTIONS_ENRICHED_IN_FINAL = "fact_own_promotions_enriched_in_final"
FACT_OWN_PROMOTIONS_ENRICHED_IN = "fact_own_promotions_enriched_in"

FACT_OWN_PROMOTIONS_ENRICHED_CA_FINAL = "fact_own_promotions_enriched_ca_final"
FACT_OWN_PROMOTIONS_ENRICHED_CA = "fact_own_promotions_enriched_ca"

# fact event analytics
FACT_EVENT_ANALYTICS_AU_FINAL = "fact_event_analytics_au_final"
FACT_EVENT_ANALYTICS_SQL = "fact_event_analytics_sql"
FACT_EVENT_ANALYTICS_AU = "fact_event_analytics_au"

FACT_EVENT_ANALYTICS_UK_FINAL = "fact_event_analytics_uk_final"
FACT_EVENT_ANALYTICS_UK = "fact_event_analytics_uk"

FACT_EVENT_ANALYTICS_MX_FINAL = "fact_event_analytics_mx_final"
FACT_EVENT_ANALYTICS_MX = "fact_event_analytics_mx"

FACT_EVENT_ANALYTICS_IN_FINAL = "fact_event_analytics_in_final"
FACT_EVENT_ANALYTICS_IN = "fact_event_analytics_in"

FACT_EVENT_ANALYTICS_CA_FINAL = "fact_event_analytics_ca_final"
FACT_EVENT_ANALYTICS_CA = "fact_event_analytics_ca"
# fact weekly analytics
FACT_WEEKLY_ANALYTICS_AU_FINAL = "fact_weekly_analytics_au_final"
FACT_WEEKLY_ANALYTICS_SQL = "fact_weekly_analytics_sql"
FACT_WEEKLY_ANALYTICS_AU = "fact_weekly_analytics_au"

FACT_WEEKLY_ANALYTICS_UK_FINAL = "fact_weekly_analytics_uk_final"
FACT_WEEKLY_ANALYTICS_UK = "fact_weekly_analytics_uk"

FACT_WEEKLY_ANALYTICS_MX_FINAL = "fact_weekly_analytics_mx_final"
FACT_WEEKLY_ANALYTICS_MX = "fact_weekly_analytics_mx"

FACT_WEEKLY_ANALYTICS_IN_FINAL = "fact_weekly_analytics_in_final"
FACT_WEEKLY_ANALYTICS_IN = "fact_weekly_analytics_in"

FACT_WEEKLY_ANALYTICS_CA_FINAL = "fact_weekly_analytics_ca_final"
FACT_WEEKLY_ANALYTICS_CA = "fact_weekly_analytics_ca"

# own sales enriched
DF_SSP_CALENDAR_AU = "df_ssp_calendar_au"
FACT_OWN_SALES_ENRICHED_AU = "fact_own_sales_enriched_au"
FACT_OWN_SALES_ENRICHED_SQL = "fact_own_sales_enriched_sql"
FACT_OWN_SALES_ENRICHED_AU_FINAL = "fact_own_sales_enriched_au_final"
DF_JOINED_OWN_SALES_SSP = "df_joined_own_sales_ssp"

DF_SSP_CALENDAR_UK = "df_ssp_calendar_uk"
FACT_OWN_SALES_ENRICHED_UK = "fact_own_sales_enriched_uk"
FACT_OWN_SALES_ENRICHED_UK_FINAL = "fact_own_sales_enriched_uk_final"

DF_SSP_CALENDAR_MX = "df_ssp_calendar_mx"
FACT_OWN_SALES_ENRICHED_MX = "fact_own_sales_enriched_mx"
FACT_OWN_SALES_ENRICHED_MX_FINAL = "fact_own_sales_enriched_mx_final"

DF_SSP_CALENDAR_IN = "df_ssp_calendar_in"
FACT_OWN_SALES_ENRICHED_IN = "fact_own_sales_enriched_in"
FACT_OWN_SALES_ENRICHED_IN_FINAL = "fact_own_sales_enriched_in_final"


DF_SSP_CALENDAR_CA = "df_ssp_calendar_ca"
FACT_OWN_SALES_ENRICHED_CA = "fact_own_sales_enriched_ca"
FACT_OWN_SALES_ENRICHED_CA_FINAL = "fact_own_sales_enriched_ca_final"

# comp sales enriched
FACT_COMP_SALES_ENRICHED_AU = "fact_comp_sales_enriched_au"
FACT_COMP_SALES_ENRICHED_SQL = "fact_comp_sales_enriched_sql"
FACT_COMP_SALES_ENRICHED_AU_FINAL = "fact_comp_sales_enriched_au_final"
DF_JOINED_COMP_SALES_SSP = "df_joined_comp_sales_ssp"

FACT_COMP_SALES_ENRICHED_UK = "fact_comp_sales_enriched_uk"
FACT_COMP_SALES_ENRICHED_UK_FINAL = "fact_comp_sales_enriched_uk_final"

FACT_COMP_SALES_ENRICHED_MX = "fact_comp_sales_enriched_mx"
FACT_COMP_SALES_ENRICHED_MX_FINAL = "fact_comp_sales_enriched_mx_final"

FACT_COMP_SALES_ENRICHED_IN = "fact_comp_sales_enriched_in"
FACT_COMP_SALES_ENRICHED_IN_FINAL = "fact_comp_sales_enriched_in_final"

FACT_COMP_SALES_ENRICHED_CA = "fact_comp_sales_enriched_ca"
FACT_COMP_SALES_ENRICHED_CA_FINAL = "fact_comp_sales_enriched_ca_final"

# fact own promotions enriched
FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_SQL = "fact_own_promotions_enriched_weekly_sql"
FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_AU_FINAL = "fact_own_promotions_enriched_weekly_au_final"
FACT_PROMOTIONS_DF_EXPLODED = "fact_promotions_df_exploded"
FACT_PROMOTIONS_DF_CLIPPED = "fact_promotions_df_clipped"
gicp_cols = ["customer_id", "intermediary_customer_id", "geo_id", "product_id", "Weekly_event_date"]

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_UK_FINAL = "fact_own_promotions_enriched_weekly_uk_final"

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_MX_FINAL = "fact_own_promotions_enriched_weekly_mx_final"

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_IN_FINAL = "fact_own_promotions_enriched_weekly_in_final"

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_CA_FINAL = "fact_own_promotions_enriched_weekly_ca_final"

# fact finance pivoted
FACT_COSTS_AND_TAXES_AU = "fact_costs_and_taxes_au"
FACT_COSTS_AND_TAXES_CA = "fact_costs_and_taxes_ca"
FACT_COSTS_AND_TAXES_IN = "fact_costs_and_taxes_in"

SCHEMA_TABLE = "schema_table"
FACT_FINANCE_AU = "fact_finance_au"
FACT_FINANCE_IN = "fact_finance_in"

join_cols_finance_sales = ["product_id", "customer_id"]
join_cols_finance_sales_in = ["product_id", "customer_id", "intermediary_customer_id"]

group_by_cols_finance_pivot = ["geo_id", "customer_id", "intermediary_customer_id", "product_id", "date_start",
                               "date_end"]
pivot_col = "reporting_line_description"
agg_col_finance_pivoted = "value"

finance_pivoted_weekly_sum_kpis = [
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "Promotion Discounts Total",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "kgs_per_unit",
    "Units"
]
gicp_cols_finance_pivoted = ["geo_id", "customer_id", "intermediary_customer_id", "product_id"]
kpi_list_finance_pivoted = ["VOLUME (TONNES)", "GSV 3RD PTY", "NSV 3RD PTY", "TRADE EXPENDITURE", "COGS", "MAC",
                            "Units"]
kpi_list_fill_na = ["VOLUME (TONNES)", "GSV 3RD PTY", "NSV 3RD PTY", "TRADE EXPENDITURE", "COGS", "MAC"]
FINANCE_PIVOT = "finance_pivot"
CALCULATE_KGS_PER_UNIT_FINANCE_DF = "calculate_kgs_per_unit_finance_df"
DF_PREPARE_FINANCE_DAILY_LEVEL_DATA = "df_prepare_finance_daily_level_data"
DF_FINANCE_WEEKLY_DATA = "df_finance_weekly_data"
DF_MERGE_FINANCE_SALES_WEEKLY_DATA = "df_merge_finance_sales_weekly_data"
DF_FINAL_SEMANTIC_FINANCE = "df_final_semantic_finance"
FACT_FINANCE_PIVOTED_AU_FINAL = "fact_finance_pivoted_au_final"
FACT_FINANCE_PIVOTED_CA_FINAL = "fact_finance_pivoted_ca_final"
FACT_FINANCE_UK = "fact_finance_uk"

FACT_FINANCE_CA = "fact_finance_ca"
FACT_COSTS_AND_TAXES_UK = "fact_costs_and_taxes_uk"
FACT_FINANCE_PIVOTED_UK_FINAL = "fact_finance_pivoted_uk_final"
FACT_FINANCE_PIVOTED_IN_FINAL = "fact_finance_pivoted_in_final"


FACT_FINANCE_PIVOTED_MX_FINAL = "fact_finance_pivoted_mx_final"
FACT_FINANCE_MX = "fact_finance_mx"
FACT_COSTS_AND_TAXES_MX = "fact_costs_and_taxes_mx"
FACT_FINANCE_PIVOTED_SQL = "fact_finance_pivoted_sql"

# WEBAPP SEMANTIC LOAD
# DIM GEO
DIM_GEO_WEBAPP_AU = "dim_geo_webapp_au"
DIM_GEO_WEBAPP_AU_FINAL = "dim_geo_webapp_au_final"
DIM_GEO_WEBAPP_SQL = "dim_geo_webapp_sql"

DIM_GEO_WEBAPP_UK = "dim_geo_webapp_uk"
DIM_GEO_WEBAPP_UK_FINAL = "dim_geo_webapp_uk_final"

DIM_GEO_WEBAPP_CA = "dim_geo_webapp_ca"
DIM_GEO_WEBAPP_CA_FINAL = "dim_geo_webapp_ca_final"

# DIM DATES
DIM_DATES_WEBAPP_AU = "dim_dates_webapp_au"
DIM_DATES_WEBAPP_AU_FINAL = "dim_dates_webapp_au_final"
DIM_DATES_WEBAPP_SQL = "dim_dates_webapp_sql"

# DIM PRODUCT
DIM_PRODUCT_WEBAPP_AU = "dim_product_webapp_au"
DIM_PRODUCT_WEBAPP_AU_FINAL = "dim_product_webapp_au_final"
DIM_PRODUCT_WEBAPP_SQL = "dim_product_webapp_sql"

DIM_PRODUCT_WEBAPP_UK = "dim_product_webapp_uk"
DIM_PRODUCT_WEBAPP_UK_FINAL = "dim_product_webapp_uk_final"

# DIM CUSTOMER
DIM_CUSTOMER_WEBAPP_AU = "dim_customer_webapp_au"
DIM_CUSTOMER_WEBAPP_AU_FINAL = "dim_customer_webapp_au_final"
DIM_CUSTOMER_WEBAPP_SQL = "dim_customer_webapp_sql"

DIM_CUSTOMER_WEBAPP_UK = "dim_customer_webapp_uk"
DIM_CUSTOMER_WEBAPP_UK_FINAL = "dim_customer_webapp_uk_final"

# DIM INTERMEDIARY CUSTOMER
DIM_INTERMEDIARY_CUSTOMER_WEBAPP_AU = "dim_intermediary_customer_webapp_au"
DIM_INTERMEDIARY_CUSTOMER_WEBAPP_AU_FINAL = "dim_intermediary_customer_webapp_au_final"
DIM_INTERMEDIARY_CUSTOMER_WEBAPP_SQL = "dim_intermediary_customer_webapp_sql"

DIM_INTERMEDIARY_CUSTOMER_WEBAPP_UK = "dim_intermediary_customer_webapp_uk"
DIM_INTERMEDIARY_CUSTOMER_WEBAPP_UK_FINAL = "dim_intermediary_customer_webapp_uk_final"

# SCENARIO TRADE TERMS
PROMO_VARIANTS_WEBAPP_AU = "promo_variants_webapp_au"
PROMO_VARIANTS_WEBAPP_AU_FINAL = "promo_variants_webapp_au_final"
PROMO_VARIANTS_WEBAPP_SQL = "promo_variants_webapp_sql"

PROMO_VARIANTS_WEBAPP_UK = "promo_variants_webapp_uk"
PROMO_VARIANTS_WEBAPP_UK_FINAL = "promo_variants_webapp_uk_final"

# FINANCE IN
DF_FIN_AGGREGATED_IN = "df_fin_aggregated_in"
RESULT_DF_IN = "result_df_in"
join_key_finance_in = ["fin_rep_line_id"]
DF_MASTER_DATA = "master_data"
DF_LOCAL_PRODUCTS_IN = "df_local_products"
DF_FINANCIAL_TRANSACTIONS_IN = "df_financial_transactions"
DF_FIN_TRANSACTIONS_MAPPED = "df_fin_transactions_mapped"
DF_FIN_REPORTING_LINE = "df_financial_reporting_line"
DF_FINANCIAL_JOINED = "df_financial_joined"
financial_renamed_columns_in = {
    "fin_rep_line_id": "reporting_line_id",
    "cust_id": "customer_id",
    "product_ID": "product_id",
    "trans_amount": "value",
    "rep_line_desc": "reporting_line_description"
}
DF_FINANCIAL_JOINED_MAPPED = "df_financial_joined_mapped"
DF_DIM_PRODUCT_BUSINESS_LAYER_IN = "df_dim_product_business"
DF_DIM_INTERMEDIARY_CUSTOMER = "df_dim_intermediary_customer"

# FINANCE IN
DF_FINANCE_IN = "df_finance_in"
modelling_col_dim_cust_in = "global_customer_channel_x_classification"
customer_id_in = "customer_id"
customer_level_in = "customer_level"
modelling_col_dim_interm_cust_in = "region_x_sales_rep_region"
intermediary_customer_id_in = "intermediary_customer_id"
intermediary_customer_level_in = "intermediary_customer_level"

local_products_select_columns_in = ['prd_id', 'lc_promo', 'lc_ean_upc_cd']
DF_DIM_CUSTOMER_IN = "df_dim_customer"
DIM_INTERMEDIARY_CUSTOMER = "df_dim_intermediary_customer"

# FACT_TRADE_ACTIVITY_FR
DF_JOINED_CUSTOMER = "df_joined_customer"
DF_DIM_CUSTOMER = "df_dim_customer"
BANNER_MAP = "banner_map"
DF_JOINED_PRODUCTS = "df_joined_products"
promo_events_columns_fr = ["promo_event_id", "promo_id", "promo_cust_id", "prd_id", "geo_id", "new_dt","mars_yrpd","promo_mech_id","promo_tactic_id", "event_start_dt","cust_sales_unit_id", "event_end_dt","distrb_id", "fin_yr", "inv_src_dt","activity","prd_lc_key"]

promo_events_transaction_columns_fr = [
 "promo_event_id",
    "promo_pln_retro_edlp1", "promo_actl_retro_edlp1",
    "promo_pln_oi_edlp1",
    "promo_pln_retro_edlp2", "promo_actl_retro_edlp2", "promo_actl_oi_edlp2", "promo_actl_oi_tpr_scan",
    "promo_actl_oi_multi_buy_scan",
    "promo_pln_retro_tpr_scan", "promo_actl_retro_tpr_scan",
    "promo_pln_retro_multi_buy_scan", "promo_actl_retro_multi_buy_scan",
    "promo_pln_retro_coupon_redem", "promo_actl_retro_coupon_redem",
    "promo_pln_retro_cust_log_disc", "promo_actl_retro_cust_log_disc",
    "promo_pln_retro_event_sponsor", "promo_actl_retro_event_sponsor",
    "promo_pln_retro_non_working2", "promo_actl_retro_non_working2", "promo_pln_oi_tpr_scan",
    "promo_pln_oi_multi_buy_scan", "unit_deal", "scheme_val","free_goods"
]
fact_own_promotions_columns_fr = ["customer_id", "product_id", "event_id","promo_start_date", "promo_end_date"]
promotions_columns_fr = ["promo_id", "instore_start_dt", "instore_end_dt", "promo_mech_id", "promo_name","promo_banner", "promo_stat","src_promo_id","sales_org","promo_type_group"]
dim_product_columns_fr = ["product_id", "local_product_code", "product_level", "local_ppg"]
dim_customer_columns_fr = ["customer_id","customer_name","banner_name","customer_level"]
promo_customer_columns_fr = ["promo_cust_id","cfin_id","promo_cust_desc"]

# SEMANTIC 

# DIM GEO FR
DIM_GEO_FR_FINAL = "dim_geo_fr_final"
DIM_GEO_FR = "dim_geo_fr"
# DIM CUSTOMER

DIM_CUSTOMER = "dim_customer"
## comp $ own sales enriched for fr
DF_SSP_CALENDAR_FR = "df_ssp_calendar_fr"
FACT_OWN_SALES_ENRICHED_FR = "fact_own_sales_enriched_fr"
FACT_OWN_SALES_ENRICHED_FR_FINAL = "fact_own_sales_enriched_fr_final"
FACT_COMP_SALES_ENRICHED_FR_FINAL = "fact_comp_sales_enriched_fr_final"
FACT_COMP_SALES_ENRICHED_FR = "fact_comp_sales_enriched_fr"
FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_FR_FINAL = "fact_own_promotions_enriched_weekly_fr_final"
FACT_OWN_PROMOTIONS_ENRICHED_FR = "fact_own_promotions_enriched_fr"
FACT_FINANCE_PIVOTED_FR_FINAL = "fact_finance_pivoted_fr_final"
FACT_COSTS_AND_TAXES_FR = "fact_costs_and_taxes_fr"
FACT_FINANCE_FR = "fact_finance_fr"

#comp $ own sales enriched for de
DF_SSP_CALENDAR_DE = "df_ssp_calendar_de"
FACT_OWN_SALES_ENRICHED_DE = "fact_own_sales_enriched_de"
FACT_OWN_SALES_ENRICHED_DE_FINAL = "fact_own_sales_enriched_de_final"
FACT_COMP_SALES_ENRICHED_DE_FINAL = "fact_comp_sales_enriched_de_final"
FACT_COMP_SALES_ENRICHED_DE = "fact_comp_sales_enriched_de"
FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_DE_FINAL = "fact_own_promotions_enriched_weekly_de_final"
FACT_OWN_PROMOTIONS_ENRICHED_DE = "fact_own_promotions_enriched_de"
FACT_FINANCE_PIVOTED_DE_FINAL = "fact_finance_pivoted_de_final"
FACT_COSTS_AND_TAXES_DE = "fact_costs_and_taxes_de"
FACT_FINANCE_DE = "fact_finance_de"
DIM_PRODUCT_DE = "dim_product_de"


# pivot finance
join_cols_sales_cust_frde = ["customer_name",'customer_id']
group_by_col_finance_pivot_frde = ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "date_start", "date_end", "customer_id"]
group_by_cols_sales_pivot_frde = ['geo_id',"customer_name", "product_id", "date_start"]
sum_columns_sellout_agg_frde = ['volume', 'value', 'volume_units']
gicp_col_finance_pivoted_weekly_frde = ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "customer_id"]
gicp_cols_finance_pivoted_frde = ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "weekly_fin_date"]
finance_pivoted_selected_columns_frde= [
    "geo_id",
    "product_id",
    "intermediary_customer_id",
    "weekly_fin_date",
    "customer_id",
    "date_start",
    "date_end",
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "Units",
    "vat_rate"
]
finance_pivoted_weekly_sum_kpis_fr = [
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "Promotion Discounts Total",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "kgs_per_unit",
    "Units"
]
finance_pivoted_weekly_sum_kpis_de = [
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "kgs_per_unit",
    "Units"
]
join_cols_finance_sales_frde = ["product_id", "customer_id"]
group_by_cols_finance_pivot_frde = ["geo_id", "customer_id", "intermediary_customer_id", "product_id", "date_start",
                               "date_end"]
pivot_col_frde = "reporting_line_description"
agg_col_finance_pivoted_frde = "value"

kpi_list_finance_pivoted_frde = ["VOLUME (TONNES)", "GSV 3RD PTY", "NSV 3RD PTY", "TRADE EXPENDITURE", "COGS", "MAC",
                            "Units"]
kpi_list_fill_na_frde = ["VOLUME (TONNES)", "GSV 3RD PTY", "NSV 3RD PTY", "TRADE EXPENDITURE", "COGS", "MAC"]

DIM_PRODUCT_FR = "dim_product_fr"
DIM_PRODUCT_FR_FINAL = "dim_product_fr_final"
DIM_PRODUCT_FR_SQL = "dim_product_fr_sql"

DIM_GEO_FR = "dim_geo_fr"
DIM_GEO_FR_FINAL = "dim_geo_fr_final"

DIM_GEO_DE = "dim_geo_de"
DIM_GEO_DE_FINAL = "dim_geo_de_final"

DIM_CUSTOMER_FR_FINAL = "dim_customer_fr_final"
DIM_CUSTOMER_FR = "dim_customer_fr"

FACT_OWN_PROMOTIONS_ENRICHED_FR_FINAL = "fact_own_promotions_enriched_fr_final"
FACT_OWN_PROMOTIONS_ENRICHED_FR = "fact_own_promotions_enriched_fr"

FACT_EVENT_ANALYTICS_FR_FINAL = "fact_event_analytics_fr_final"
FACT_EVENT_ANALYTICS_FR = "fact_event_analytics_fr"


FACT_WEEKLY_ANALYTICS_FR_FINAL = "fact_weekly_analytics_fr_final"
FACT_WEEKLY_ANALYTICS_FR = "fact_weekly_analytics_fr"

DIM_CUSTOMER= "dim_customer"

DIM_PRODUCT_DE_FINAL = "dim_product_de_final"
DIM_PRODUCT_DE_SQL = "dim_product_de_sql"
DIM_PRODUCT_DE = "dim_product_de"

DIM_CUSTOMER_DE_FINAL = "dim_customer_de_final"
DIM_CUSTOMER_DE = "dim_customer_de"

FACT_WEEKLY_ANALYTICS_FR_FINAL = "fact_weekly_analytics_fr_final"
FACT_WEEKLY_ANALYTICS_FR = "fact_weekly_analytics_fr"

FACT_WEEKLY_ANALYTICS_DE_FINAL = "fact_weekly_analytics_de_final"
FACT_WEEKLY_ANALYTICS_DE = "fact_weekly_analytics_de"

FACT_OWN_PROMOTIONS_ENRICHED_FR_FINAL = "fact_own_promotions_enriched_fr_final"
FACT_OWN_PROMOTIONS_ENRICHED_FR = "fact_own_promotions_enriched_fr"

FACT_OWN_PROMOTIONS_ENRICHED_DE_FINAL = "fact_own_promotions_enriched_de_final"
FACT_OWN_PROMOTIONS_ENRICHED_DE = "fact_own_promotions_enriched_de"

FACT_EVENT_ANALYTICS_FR_FINAL = "fact_event_analytics_fr_final"
FACT_EVENT_ANALYTICS_FR = "fact_event_analytics_fr"

FACT_EVENT_ANALYTICS_DE_FINAL = "fact_event_analytics_de_final"
FACT_EVENT_ANALYTICS_DE = "fact_event_analytics_de"
COMP_SELLOUT_FILLNA_KPI_COL_LIST_MX = [
    "vol_sell_out", "sold_prd_qty", "retail_sales_val", "promo_sold_prd_val", "promoted_unit_vol",
    "non_promoted_unit_vol", "promo_sold_prd_qty"
]
COMP_SELLOUT_DROP_COL_LIST_MX = [
    "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts","job_id", "created_by", "updated_by",
    "country_code", "key_hash", "data_hash", "row_latest_ind"
]
SALES_DROP_COL_LIST_MX = [
    "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts","source_id", "job_id", "created_by",
    "updated_by","country_code", "key_hash", "data_hash", "row_latest_ind", "ccy_cd"
]
CUSTOMER_SALES_UNIT_DROP_COL_LIST_MX = [
        "created_ts", "updated_ts", "row_valid_to_ts", "row_valid_from_ts","source_id", "job_id", "created_by", "updated_by","country_code", "key_hash", "data_hash", "row_latest_ind", "start_dt", 'end_dt', 'cust_id'
]
MERGED_SALES_COL_RENAMING_DICT_MX = {
    "geo_id": "geo_id",
    "cust_sales_unit_desc": "customer_name",
    "start_dt": "date_start",
    "vol_sell_out": "volume",
    "retail_sales_val": "value",
}
MISSING_COL_LIST_MX = [
    "frequency", "promo_volume", "promo_value", "promo_volume_units","numerical_distribution",
    "pc_weighted_distribution", "display_distribution","feature_distribution", "feature_display_distribution",
    "total_distribution_points"
]
GROUP_BY_COL_LIST_MX = [
    "geo_id", "customer_name", "lc_ean_upc_cd", "date_start", "frequency", "lc_channel", "gl_channel"
]
AGG_RULES_DICT_MX = {
    "volume": 'sum', 
    "value": 'sum', 
    "volume_units": 'sum', 
    "promo_volume": 'sum',
    "promo_value": 'sum',     
    "numerical_distribution": 'sum',
    "promo_volume_units": 'sum',
    "pc_weighted_distribution": 'sum',
    "display_distribution": 'sum', 
    "feature_distribution": 'sum',
    "feature_display_distribution": 'sum',
    "total_distribution_points": 'sum'
}
COMP_SELLOUT_RENAMED_COLUMNS_MX = {
    "cust_id": "customer_id",
    "start_dt": "date_start",
    "vol_sell_out": "volume",
    "retail_sales_val": "value",
    "unit_sell_out": "volume_units",
    "avg_price": "average_price",
    "promo_sold_prd_qty": "promo_volume",
    "promoted_unit_vol": "promo_volume_units",
    "promo_sold_prd_val": "promo_value",
    "numeric_distr": "numerical_distribution",
    "weighted_distr": "pc_weighted_distribution",
    "total_distr_points": "total_distribution_points"
}
FINAL_COMP_SELLOUT_SELECT_COLS_MX = [
    "geo_id", "customer_id", "product_id", "date_start", "frequency", "volume", "value", "volume_units", 
    "average_price", "standard_shelf_price", "promo_volume", "promo_volume_units", "promo_value", 
    "numerical_distribution", "pc_weighted_distribution", "total_distribution_points"
]
DF_COMP_SELL_OUT = "df_comp_sell_out"

#BSS MARKET

DF_DIM_PRODUCT_BE_WRITE = "df_dim_product_write"

# Finance Gold
DF_PROMO_CAL_DATES_BSS = "df_promo_cal_dates"

# dim product be semantic

DIM_PRODUCT_BE_FINAL = "dim_product_be_final"
DIM_PRODUCT_BE = "dim_product_be"

# geo be semantic
DIM_GEO_BE_FINAL = "dim_geo_be_final"
DIM_GEO_BE = "dim_geo_be"

# customer be semantic
CUSTOMER_SELECTED_COLUMNS_BSS = [
    "customer_id",
    "customer_name",
    "global_customer_channel",
    "group",
    "geo_id",
    "local_customer_channel",
    "customer_sub_channel",
    "customer_channel_type",
    "country_code",
    "classification",
    "customer_level",
    "banner_name"
]

DIM_CUSTOMER_BE_FINAL = "dim_customer_be_final"
DIM_CUSTOMER_BE = "dim_customer_be"

# own sales be semantic
FACT_OWN_SALES_ENRICHED_BE_FINAL = "fact_own_sales_enriched_be_final"
DF_SSP_CALENDAR_BE = "ssp_calendar_be"
FACT_OWN_SALES_ENRICHED_BE = "fact_own_sales_enriched_be"

# fact comp sales be semantic
FACT_COMP_SALES_ENRICHED_BE_FINAL = "fact_comp_sales_enriched_be_final"
DF_SSP_CALENDAR_BE = "ssp_calendar_be"
FACT_COMP_SALES_ENRICHED_BE = "fact_comp_sales_enriched_be"


# own promotions enriched be

FACT_OWN_PROMOTIONS_ENRICHED_BE = "fact_own_promotions_enriched_be"
FACT_OWN_PROMOTIONS_ENRICHED_BE_FINAL = "fact_own_promotions_enriched_be_final"

#fact weekly analytics be
FACT_WEEKLY_ANALYTICS_BE_FINAL = "fact_weekly_analytics_be_final"
FACT_WEEKLY_ANALYTICS_BE = "fact_weekly_analytics_be"

# pivot finance FOR BE
FACT_FINANCE_BE_ENRICHED = "fact_finance_be_enriched"
DIM_CUSTOMER_BE_ENRICHED = "dim_customer_be_enriched"
DIM_PRODUCT_BE_ENRICHED = "dim_product_be_enriched"
FACT_COSTS_AND_TAXES_BE = "fact_costs_and_taxes_be"
FACT_FINANCE_PIVOTED_BE_FINAL = "fact_finance_pivoted_be_final"
JOIN_COLS_SALES_CUST_BSS = ["customer_name", "customer_id"]
GROUP_BY_COL_FINANCE_PIVOT_BSS = [
    "geo_id",
    "customer_name",
    "intermediary_customer_id",
    "product_id",
    "date_start",
    "date_end",
    "customer_id"
]
GROUP_BY_COLS_SALES_PIVOT_BSS = ["geo_id", "customer_name", "product_id", "date_start"]
SUM_COLUMNS_SELLOUT_AGG_BSS = ["volume", "value", "volume_units"]
GICP_COLS_FINANCE_PIVOTED_WEEKLY_BSS = [
    "geo_id",
    "customer_name",
    "intermediary_customer_id",
    "product_id",
    "customer_id"
]
GICP_COLS_FINANCE_PIVOTED_BSS = [
    "geo_id",
    "customer_name",
    "intermediary_customer_id",
    "product_id",
    "weekly_fin_date"
]
FINANCE_PIVOTED_SELECTED_COLUMNS_BSS = [
    "geo_id",
    "product_id",
    "intermediary_customer_id",
    "weekly_fin_date",
    "customer_id",
    "date_start",
    "date_end",
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "Units",
    "vat_rate"
]
FINANCE_PIVOTED_WEEKLY_SUM_KPIS_BSS = [
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "Promotion Discounts Total",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "kgs_per_unit",
    "Units"
]
JOIN_COLS_FINANCE_SALES_FRDE = ["product_id", "customer_id"]
GROUP_BY_COLS_FINANCE_PIVOT_BSS = [
    "geo_id",
    "customer_id",
    "intermediary_customer_id",
    "product_id",
    "date_start",
    "date_end"
]
PIVOT_COL_BSS = "reporting_line_description"
AGG_COL_FINANCE_PIVOTED_BSS = "value"

KPI_LIST_FINANCE_PIVOTED_BSS = [
    "VOLUME (TONNES)",
    "GSV 3RD PTY",
    "NSV 3RD PTY",
    "TRADE EXPENDITURE",
    "COGS",
    "MAC",
    "Units"
]
KPI_LIST_FILL_NA_BSS = [
    "VOLUME (TONNES)",
    "GSV 3RD PTY",
    "NSV 3RD PTY",
    "TRADE EXPENDITURE",
    "COGS",
    "MAC"
]

# fact_event_analytics be
FACT_EVENT_ANALYTICS_BE = "fact_event_analytics_be"
FACT_EVENT_ANALYTICS_BE_FINAL = "fact_event_analytics_be_final"

# Gold customer
DF_DIM_CUSTOMER_WRITE_BE = "dim_customer_write"
DF_CUSTOMER_BE = "df_customer"

# FACT_FINANCE_BE

country_code_mapping_be = "BEL"
country_code_be = "BE"
geo_id_be = 113
country_name_be = "BELGIUM"
select_agg_columns_finance_be = [
    "Customer_name",
    "Product_ID",
    "Period",
    "Year",
    "unit_id",
    "country_code",
    "Reporting_Line_ID",
    "Description"
]
country_filter_condition_be = "country_code=='BEL'"
select_customer_list_be = ["I.T.M.", "Delhaize", "Colruyt", "Carrefour", "Mestdagh"]
DF_CREATE_FINANCIAL_DATES = "df_create_financial_dates"
DF_FACT_FINANCE_MAPPING = "df_fact_finance_mapping"
DF_FACT_FINANCE_WRITE_BE = "fact_finance_write"
DF_PROMO_CAL_DATES = "df_promo_cal_dates"
MAPPING_FACT_FINANCE_COLS = [
    "reporting_line_id",
    "geo_id",
    "customer_id",
    "intermediary_customer_id",
    "product_id",
    "date_start",
    "date_end",
    "value",
    "category",
    "reporting_line_description",
    "country_code"
]

# dim date be
DF_DIM_DATE_WRITE_BE = "df_dim_date_write_be"

# dim_product BE
DF_COMPETITOR_MAPPING = "competitor_mapper"
DF_OWN_MAPPING = "own_mapper"
MAPPING_SELECT_COLS = [
    "product_id",
    "global_product_code",
    "global_product_description",
    "global_manufacturer",
    "global_brand",
    "global_brand_tech",
    "global_sub_brand",
    "global_segment",
    "global_animal_type",
    "global_portfolio",
    "global_type",
    "global_price_segment",
    "global_pack_size",
    "global_pack_type",
    "global_pack_format",
    "global_flavour",
    "global_ppg_code",
    "global_weight",
    "global_uom",
    "global_size",
    "global_is_competitor",
    "global_parent_product_code",
    "local_product_code",
    "local_product_description",
    "local_ean_upc_code",
    "local_price_segment",
    "local_battlefield",
    "local_pack_type_desc",
    "local_number_in_pack",
    "local_pack_format_desc",
    "local_brand",
    "local_brand_tech",
    "local_sub_brand",
    "local_manufacturer",
    "local_flavour",
    "local_category",
    "local_ppg",
    "local_animal_type",
    "local_product_type",
    "local_ger_price_tier",
    "local_life_stage",
    "local_prescription",
    "local_special_needs",
    "local_organic",
    "local_grain_free",
    "local_pet_size",
    "local_form",
    "local_function",
    "local_natural",
    "local_scent",
    "product_level",
    "kgs_per_unit",
    "geo_id",
    "country_code"
]

RECORDS_TO_BE_FILTERED = [
    "CANAILLOU MIJOT.SCE LAPIN_FOIE_LEGUMES 1 X 800GR WET CAT NA BM",
    "CARESSE TER.GOURM AGNEAU_VEAU 1 X 800GR WET CAT NA BM",
    "CARREFOUR PATE ASSORT. 3 X 1230GR WET DOG NA BM",
    "CARREFOUR PATE BOEUF 1 X 1230GR WET DOG NA BM",
    "VITAKRAFT VITAKRAFT MUNCHY_STICKS_ROGUE 1 X 130GR SNACKS DOG NA CELLO",
]


# BE
MAPPING_CUST_COLS = [
    "customer_id",
    "customer_name",
    "customer_channel_type",
    "customer_sub_channel",
    "customer_level",
    "classification",
    "local_customer_channel",
    "global_customer_channel",
    "group",
    "geo_id",
    "banner_name",
    "country_code"
]
BE_GEO_ID = 113
COUNTRY_BE = "BELGIUM"
BE_FILTER_COLS = [
    "CANAILLOU MIJOT.SCE LAPIN_FOIE_LEGUMES 1 X 800GR WET CAT NA BM",
    "CARESSE TER.GOURM AGNEAU_VEAU 1 X 800GR WET CAT NA BM",
    "CARREFOUR PATE ASSORT. 3 X 1230GR WET DOG NA BM",
    "CARREFOUR PATE BOEUF 1 X 1230GR WET DOG NA BM",
    "VITAKRAFT VITAKRAFT MUNCHY_STICKS_ROGUE 1 X 130GR SNACKS DOG NA CELLO"
]
COMP_SELLOUT_SELECT_COLS = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "frequency",
    "volume",
    "value",
    "volume_units",
    "average_price",
    "standard_shelf_price",
    "promo_volume",
    "promo_volume_units",
    "promo_value",
    "numerical_distribution",
    "pc_weighted_distribution",
    "total_distribution_points",
    "country_code"
]
COMP_SELLOUT_SELECT_COLS_GROUP = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "country_code"
]
DF_COMP_SELL_OUT = "df_comp_sell_out"

DF_FACT_FINANCE_BE = "df_fact_finance"
DF_CUSTOMER_BE = "df_customer"
DF_PRODUCT_BE = "df_product"


DF_FACT_FINANCE = "df_fact_finance"
DF_PROMO_DISCOUNT = "df_promo_discount"
SELECT_FACT_FINANCE_COLS = [
    "reporting_line_id",
    "geo_id",
    "customer_id",
    "intermediary_customer_id",
    "product_id",
    "date_start",
    "date_end",
    "value",
    "category",
    "reporting_line_description",
    "country_code"
]
carrefour_id = 165
eci_id = 166
eroski_id = 170
reporting_line_id = 7323

# Gold sellout
DF_SELLOUT = "df_sell_out"
DF_SELL_OUT_WRITE_BE = "df_final_sellout_write"
SELLOUT_SELECT_COLS = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "frequency",
    "volume",
    "value",
    "volume_units",
    "average_price",
    "standard_shelf_price",
    "promo_volume",
    "promo_volume_units",
    "promo_value",
    "numerical_distribution",
    "pc_weighted_distribution",
    "total_distribution_points",
    "country_code"
]
SELLOUT_SELECT_COLS_GROUP = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "country_code"
]

# Competitor gold
DF_COMP_SELL_OUT_WRITE_BE = "df_final_competitor_write"
DIM_PRODUCT_DF = "df_dim_product"
product_join_bss = "left"
customer_join_bss = "right"
customer_key_col = "customer_name"
product_key = "product_id"
comp_join_type = "inner"
sellout_join_type = "inner"
finance_join_type = "inner"
select_product_id = "product_id"
 # customer BE
CUSTOMER_CONFIG = {
    "global_customer_channel (optional)": "global_customer_channel",
    "group (optional)": "group",
    "channel_type (optional)": "customer_channel_type"
}
CUSTOMER_SELECT_COLS = [
    "customer_id",
    "customer_name",
    "customer_channel_type",
    "customer_sub_channel",
    "customer_level",
    "classification",
    "local_customer_channel",
    "global_customer_channel",
    "group",
    "geo_id",
    "banner_name",
    "country_code"]
# fact own promotions enriched be
FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_BE_FINAL = (
    "fact_own_promotions_enriched_weekly_be_final"
)
#customer SE
SE_GEO_ID=114
DF_CUSTOMER_SE = "df_customer"
DF_DIM_CUSTOMER_WRITE_SE = "dim_customer_write"
CUSTOMER_NAME_LEVEL_DATA_SE=[
        (1237, "Coop", None, None, "customer_name", None, "Grocery", None, None, 114,None, "SE"),
        (1238, "Axfood Dagab", None, None, "customer_name", None, "Grocery", None, None, 114, None, "SE"),
        (1233, "ICA", None, None, "customer_name", None, "Grocery", None, None, 114, None, "SE")
    ]

#Product SE
DF_DIM_PRODUCT_SE_WRITE = "df_dim_product_write"
DF_COMPETITOR_MAPPING_SE = "competitor_mapper_se"
DF_OWN_MAPPING_SE = "own_mapper_se"
country_code_se = "SE"
geo_id_se = 114
country_se = "SWEDEN"

#finance SE
country_code_mapping_se = "SWE"
customer_se_list = ["Axfood Dagab", "Coop", "ICA"]
select_agg_columns_finance_se = [
    "Customer_name",
    "Product_ID",
    "Period",
    "Year",
    "unit_id",
    "country_code",
    "Reporting_Line_ID",
    "Description",
]
country_filter_condition_se = "country_code=='SWE'"
DF_FACT_FINANCE_WRITE_SE="fact_finance_write"

# fact_own_sellout_se
country_name_se = "SWEDEN"
DF_SELLOUT = "df_sell_out"
DF_SELL_OUT_WRITE_SE = "df_final_sellout_write"
DF_CUSTOMER_SE = "df_customer"
DF_PRODUCT_SE = "df_product"
COUNTRY_SE = "SWEDEN"

# FACT_COMP_SALES_SE
DIM_PRODUCT_SE = "dim_product_se"
DF_COMP_SELL_OUT_WRITE_SE = "df_final_competitor_write"
COMP_SELLOUT_MAPPING_SE = "competitor_sellout_se"
MAPPING_SELLOUT_GROUP_SE = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "country_code",
]
FINAL_COMP_SELLOUT_SELECT_COLS_SE = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "frequency",
    "volume",
    "value",
    "volume_units",
    "average_price",
    "standard_shelf_price",
    "promo_volume",
    "promo_volume_units",
    "promo_value",
    "numerical_distribution",
    "pc_weighted_distribution",
    "total_distribution_points",
    "country_code",
]
COUNTRY_SE = "SWEDEN"

# dim product se semantic

DIM_PRODUCT_SE_FINAL = "dim_product_se_final"
DIM_PRODUCT_SE = "dim_product_se"

# geo se semantic
DIM_GEO_SE_FINAL = "dim_geo_se_final"
DIM_GEO_SE = "dim_geo_se"

# customer se semantic

DIM_CUSTOMER_SE_FINAL = "dim_customer_se_final"
DIM_CUSTOMER_SE = "dim_customer_se"

# own sales se semantic
FACT_OWN_SALES_ENRICHED_SE_FINAL = "fact_own_sales_enriched_se_final"
DF_SSP_CALENDAR_SE = "ssp_calendar_se"
FACT_OWN_SALES_ENRICHED_SE = "fact_own_sales_enriched_se"

# fact comp sales se semantic
FACT_COMP_SALES_ENRICHED_SE_FINAL = "fact_comp_sales_enriched_se_final"
FACT_COMP_SALES_ENRICHED_SE = "fact_comp_sales_enriched_se"


# own promotions enriched se

FACT_OWN_PROMOTIONS_ENRICHED_SE = "fact_own_promotions_enriched_se"
FACT_OWN_PROMOTIONS_ENRICHED_SE_FINAL = "fact_own_promotions_enriched_se_final"

#fact weekly analytics se
FACT_WEEKLY_ANALYTICS_SE_FINAL = "fact_weekly_analytics_se_final"
FACT_WEEKLY_ANALYTICS_SE = "fact_weekly_analytics_se"

# pivot finance FOR SE
FACT_FINANCE_SE_ENRICHED = "fact_finance_se_enriched"
DIM_CUSTOMER_SE_ENRICHED = "dim_customer_se_enriched"
DIM_PRODUCT_SE_ENRICHED = "dim_product_se_enriched"
FACT_COSTS_AND_TAXES_SE = "fact_costs_and_taxes_se"
FACT_FINANCE_PIVOTED_SE_FINAL = "fact_finance_pivoted_se_final"

# fact_event_analytics se
FACT_EVENT_ANALYTICS_SE = "fact_event_analytics_se"
FACT_EVENT_ANALYTICS_SE_FINAL = "fact_event_analytics_se_final"

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_SE_FINAL = (
    "fact_own_promotions_enriched_weekly_se_final"
)
#############
DF_DIM_PRODUCT_ES_WRITE = "df_dim_product_write"
COUNTRY_ES = "SPAIN"
country_code_mapping_es= "SPA"
geo_id_es = 112
country_code_es = "ES"
country_name_es = "SPAIN"
DF_DIM_CUSTOMER_WRITE_ES = "dim_customer_write"
DF_CUSTOMER_ES = "df_customer"
DF_FACT_FINANCE_ES = "df_fact_finance"
select_agg_columns_finance_es = [
    "Customer_name",
    "Product_ID",
    "Period",
    "Year",
    "unit_id",
    "country_code",
    "Reporting_Line_ID",
    "Description",
]
total_spain_customer_id = 5544421189130046692
ros_customer_id = 7777
include_customers = ["ECI", "Eroski", "Carrefour"]
include_ros_customers = [
    "Logistadis Grocery",
    "Alcampo",
    "Agrucan",
    "Alimerka",
    "Mayoristas Grocery",
    "Fornes",
    "Hiperdino",
    "Ahorramas",
    "Hnos Martin",
    "Uvesco",
    "Semark",
    "Consum",
    "Hiperber",
    "Cencosu",
    "DIA%",
    "Hiper Usera",
    "Condis",
    "Hijos de Luis Rodriguez",
    "Gadisa",
    "Jesuman",
    "Cash Diplo",
    "Fragadis",
    "Mercadona",
    "Resto GRO Canarias",
    "Bon Preu",
    "Dealz",
    "Froiz",
    "Sorli",
    "Clarel",
    "Unide",
    "Lidl",
    "Logistadis Old",
]
carrefour_id = 165
eci_id = 166
eroski_id = 170
reporting_line_id = 7323
product_id_lst_es = [
'8315661262993201619',
'3391182979355321742',
'5164287407266451756',
'2656673664365987404',
'8107846328618510755',
'7733860513559426500']
DF_FACT_FINANCE_ES = "df_fact_finance"
DF_PROMO_DISCOUNT_ES = "df_promo_discount"
DF_FACT_FINANCE_WRITE_ES = "fact_finance_write"
DF_DATE_WITH_EAN_ES="df_date_with_ean"
DF_DATE_WITH_EAN_ES_1="df_date_with_ean_1"
DF_COMP_SELL_OUT_WRITE_ES = "df_final_competitor_write"
DIM_CUSTOMER_ES = "df_customer"
static_cols_es = [
"L3_Description",
"Customer Name",
"Product_ID",
"Description",
"customer_id_promo"]
DIM_PRODUCT_ES="df_product"
WEEKKDATE_ES = "weekdate_es"
MAPPING_SELLOUT_COLS_GROUP_2 = [
    "geo_id",
    "product_id",
    "date_start",
    "local_ean_upc_code",
]
MAPPING_SELLOUT_GROUP_ES = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
]
FINAL_SELLOUT_SELECT_COLS_ES = [
    "geo_id",
    "customer_id",
    "product_id",
    "date_start",
    "frequency",
    "volume",
    "value",
    "volume_units",
    "average_price",
    "standard_shelf_price",
    "promo_volume",
    "promo_volume_units",
    "promo_value",
    "numerical_distribution",
    "pc_weighted_distribution",
    "total_distribution_points",
    "country_code",
]
ROS_SELLOUT_ES = "df_total_sellout"
KEY_COLS_ES_SELLOUT = ["local_ean_upc_code", "date_start"]
TOTAl_SPAIN_SELLOUT_ES = "df_total_sellout_spain"
DF_SELL_OUT_WRITE_ES = "df_final_sellout_write"
sellout_select_group_es =["banner_name", "local_ean_upc_code", "date_start", "country name"]
bss_customer_select_cols =["customer_id", "banner_name", "customer_name"]
select_records_spain = [
(7777, "ROS", "Hypermarket", None, "customer_name", None, "Grocery", "Modern Grocery", "Hypermarket", 112,"ROS", "ES"),
(None,"HIPER+SUPER","Hypermarket",None,"customer_name",None,"Grocery","Modern Grocery","Hypermarket",112,"HIPER+SUPER","ES")]

# dim product es semantic

DIM_PRODUCT_ES_FINAL = "dim_product_es_final"
DIM_PRODUCT_SEMANTIC_ES = "dim_product_es"

# geo es semantic
DIM_GEO_ES_FINAL = "dim_geo_es_final"
DIM_GEO_ES = "dim_geo_es"

# customer es semantic

DIM_CUSTOMER_ES_FINAL = "dim_customer_es_final"
DIM_CUSTOMER_SEMANTIC_ES = "dim_customer_es"

# own sales es semantic
FACT_OWN_SALES_ENRICHED_ES_FINAL = "fact_own_sales_enriched_es_final"
DF_SSP_CALENDAR_ES = "ssp_calendar_es"
FACT_OWN_SALES_ENRICHED_ES = "fact_own_sales_enriched_es"

# fact comp sales es semantic
FACT_COMP_SALES_ENRICHED_ES_FINAL = "fact_comp_sales_enriched_es_final"
FACT_COMP_SALES_ENRICHED_ES = "fact_comp_sales_enriched_es"


# own promotions enriched es

FACT_OWN_PROMOTIONS_ENRICHED_ES = "fact_own_promotions_enriched_es"
FACT_OWN_PROMOTIONS_ENRICHED_ES_FINAL = "fact_own_promotions_enriched_es_final"

#fact weekly analytics es
FACT_WEEKLY_ANALYTICS_ES_FINAL = "fact_weekly_analytics_es_final"
FACT_WEEKLY_ANALYTICS_ES = "fact_weekly_analytics_es"

# pivot finance FOR es
FACT_FINANCE_ES_ENRICHED = "fact_finance_es_enriched"
DIM_CUSTOMER_ES_ENRICHED = "dim_customer_es_enriched"
DIM_PRODUCT_ES_ENRICHED = "dim_product_es_enriched"
FACT_COSTS_AND_TAXES_ES = "fact_costs_and_taxes_es"
FACT_FINANCE_PIVOTED_ES_FINAL = "fact_finance_pivoted_es_final"

# fact_event_analytics es
FACT_EVENT_ANALYTICS_ES = "fact_event_analytics_es"
FACT_EVENT_ANALYTICS_ES_FINAL = "fact_event_analytics_es_final"

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_ES_FINAL = (
    "fact_own_promotions_enriched_weekly_es_final"
)

# COUNTRY DE

DF_PROMO_TACTIC_DE = "df_promo_tactic"
mechanism_mapping_de = {
    "LOGO": "Brand Logo included",
    "DNP": "EDLP",
    "TS": "Front Page",
    "RS": "Back page",
    "PAS": "Participation to win a prize",
    "MB": "Multibuy",
    "ZG": "Bonus",
    "K": "Joint Promotion",
    "CV": "Coupon",
    "AO": "Also online",
    "NO": "Only online available",
    "BZ": "Specific newspaper",
    "WF": "Leaflet size",
    "WOP": "Advertising without price",
    "Werbemittel": "Medium (Leaflet/Newspaper)"
}

promo_events_columns_de = ["promo_event_id", "promo_id", "promo_cust_id", "prd_id", "geo_id", "new_dt","mars_yrpd","promo_mech_id","promo_tactic_id", "event_start_dt","cust_sales_unit_id", "event_end_dt","distrb_id", "fin_yr", "inv_src_dt","activity","prd_lc_key","complex_item_flag"]

promo_events_transaction_columns_de = [
    "promo_event_id",
    "promo_pln_retro_edlp1", "promo_actl_retro_edlp1",
    "promo_pln_oi_edlp1",
    "promo_pln_retro_edlp2", "promo_actl_retro_edlp2", "promo_actl_oi_edlp2", "promo_actl_oi_tpr_scan",
    "promo_actl_oi_multi_buy_scan",
    "promo_pln_retro_tpr_scan", "promo_actl_retro_tpr_scan",
    "promo_pln_retro_multi_buy_scan", "promo_actl_retro_multi_buy_scan",
    "promo_pln_retro_coupon_redem", "promo_actl_retro_coupon_redem",
    "promo_pln_retro_cust_log_disc", "promo_actl_retro_cust_log_disc",
    "promo_pln_retro_event_sponsor", "promo_actl_retro_event_sponsor",
    "promo_pln_retro_non_working2", "promo_actl_retro_non_working2", "promo_pln_oi_tpr_scan",
    "promo_pln_oi_multi_buy_scan", "unit_deal", "scheme_val","scheme_free_qty","promo_actl_oi_edlp1"
]
fact_own_promotions_columns_de = ["customer_id", "product_id", "event_id", "promo_start_date", "promo_end_date"]
promotions_columns_de = ["promo_id", "instore_start_dt", "instore_end_dt", "promo_mech_id", "promo_name","nat_campaign", "promo_stat","src_promo_id","sales_org","promo_type_group","template_type"]
dim_product_columns_de = ["product_id", "local_product_code", "product_level", "local_ppg"]
dim_customer_columns_de = ["customer_id","customer_name","banner_name","customer_level"]
promo_customer_columns_de = ["promo_cust_id","cfin_id","promo_cust_desc"]
promo_mech_column = "promo_mech_desc"



############################## PNL ####################
DF_INDIRECT_DIRECT_KPI = "df_indirect_direct_kpi"
DF_DIM_PRODUCT_PNL = "dim_product"
DF_DIM_CUSTOMER_PNL="dim_customer"
DF_PIVOT_FINANCE_KPIS = "df_pivot_finance_kpis"
DF_LEVERS = "df_levers"
DF_DIRECT_KPIS = "df_direct_kpis"
DF_EFFECTS = "DF_EFFECTS"
DF_FINAL_PNL_DIRECT_INDIRECT_WRITE = "df_final_pnl_direct_indirect_write"

id_vars_pnl = [
    "geo_id",
    "intermediary_customer_id",
    "customer_id",
    "product_id",
    "mapped_to_sellout",
    "time_comparison",
    "last_year",
    "last_quarter",
    "current_year",
    "current_quarter"
]

# All metric columns that need to be melted
value_vars_pnl = [
    "mac_direct_pricing", "mac_indirect_pricing", "mac_crlvr_pricing",
    "nsv_direct_pricing", "nsv_indirect_pricing", "nsv_crlvr_pricing",
    "mac_direct_trade",   "mac_indirect_trade",   "mac_crlvr_trade",
    "nsv_direct_trade",   "nsv_indirect_trade",   "nsv_crlvr_trade",
    "mac_direct_promo",   "mac_indirect_promo",   "mac_crlvr_promo",
    "nsv_direct_promo",   "nsv_indirect_promo",   "nsv_crlvr_promo",
    "mac_direct_mix",     "mac_indirect_mix",     "mac_crlvr_mix",
    "nsv_direct_mix",     "nsv_indirect_mix",     "nsv_crlvr_mix",
    "mac_direct_ppa",     "mac_indirect_ppa",     "mac_crlvr_ppa",
    "nsv_direct_ppa",     "nsv_indirect_ppa",     "nsv_crlvr_ppa",
    "mac_others", "nsv_others","mac_reference_value","mac_current_value","nsv_reference_value","nsv_current_value","mac_cogs"
]
levers_to_keep = [
    "mac_direct_pricing", "mac_indirect_pricing", "mac_crlvr_pricing",
    "nsv_direct_pricing", "nsv_indirect_pricing", "nsv_crlvr_pricing",
    "mac_direct_trade",   "mac_indirect_trade",   "mac_crlvr_trade",
    "nsv_direct_trade",   "nsv_indirect_trade",   "nsv_crlvr_trade",
    "mac_direct_promo",   "mac_indirect_promo",   "mac_crlvr_promo",
    "nsv_direct_promo",   "nsv_indirect_promo",   "nsv_crlvr_promo",
    "mac_direct_mix",     "mac_indirect_mix",     "mac_crlvr_mix",
    "nsv_direct_mix",     "nsv_indirect_mix",     "nsv_crlvr_mix",
    "mac_direct_ppa",     "mac_indirect_ppa",     "mac_crlvr_ppa",
    "nsv_direct_ppa",     "nsv_indirect_ppa",     "nsv_crlvr_ppa"
]


schema_dict_dim_date_frde = {
    "cal_id": "bigint",
    "cal_date": "string",
    "cal_day": "string",
    "cal_yrmth": "int",
    "cal_yr": "int",
    "cal_qtr": "int",
    "cal_mth": "int",
    "cal_wkyr": "int",
    "cal_dayyr": "int",
    "cal_daymth": "int",
    "cal_daywk": "int",
    "mars_yrpd": "int",
    "mars_qtr": "int",
    "mars_pd": "int",
    "mars_wkyr": "int",
    "mars_wkpd": "int",
    "mars_daypd": "int",
    "mars_daywk": "int",
    "mars_busdaypd": "int",
    "mars_busdaywk": "int",
    "mars_yrpdwk_desc": "string",
    "mars_wk_seq": "int",
    "mars_yrpd_desc": "string",
    "first_daypd": "int",
    "first_daywk": "int",
    "sap_mars_yrpd": "int",
    "cal_wk": "int",
    "fiscal_yr_variant": "int",
    "fiscal_yrpd": "int",
    "posting_pd": "int",
    "fiscal_yr": "int"
}

DIM_PRODUCT_PL = "dim_product_pl"
DIM_PRODUCT_PL_FINAL = "dim_product_pl_final"

DIM_GEO_PL = "dim_geo_pl"
DIM_GEO_PL_FINAL = "dim_geo_pl_final"

DIM_CUSTOMER_PL = "dim_customer_pl"
DIM_CUSTOMER_PL_FINAL = "dim_customer_pl_final"

FACT_OWN_PROMOTIONS_ENRICHED_PL = "fact_own_promotions_enriched_pl"
FACT_OWN_PROMOTIONS_ENRICHED_PL_FINAL = "fact_own_promotions_enriched_pl_final"

FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL = "fact_own_promotions_enriched_weekly_pl"
FACT_OWN_PROMOTIONS_ENRICHED_WEEKLY_PL_FINAL = "fact_own_promotions_enriched_weekly_pl_final"

FACT_PROMOTIONS_DF_EXPLODED = "fact_promotions_df_exploded"
FACT_PROMOTIONS_DF_CLIPPED = "fact_promotions_df_clipped"

FACT_EVENT_ANALYTICS_PL = "fact_event_analytics_pl"
FACT_EVENT_ANALYTICS_PL_FINAL = "fact_event_analytics_pl_final"

FACT_WEEKLY_ANALYTICS_PL = "fact_weekly_analytics_pl"
FACT_WEEKLY_ANALYTICS_PL_FINAL = "fact_weekly_analytics_pl_final"

FACT_OWN_SALES_ENRICHED_PL = "fact_own_sales_enriched_pl"
FACT_OWN_SALES_ENRICHED_PL_FINAL = "fact_own_sales_enriched_pl_final"

DF_SSP_CALENDAR_PL = "df_ssp_calendar_pl"
DF_JOINED_OWN_SALES_SSP = "df_joined_own_sales_ssp"

FACT_COMP_SALES_ENRICHED_PL = "fact_comp_sales_enriched_pl"
FACT_COMP_SALES_ENRICHED_PL_FINAL = "fact_comp_sales_enriched_pl_final"

# POLAND 

# Finance pivoted
# pivot finance
join_cols_sales_cust_pl = ["customer_name",'customer_id']
group_by_col_finance_pivot_pl = ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "date_start", "date_end", "customer_id"]
group_by_cols_sales_pivot_pl = ['geo_id',"customer_name", "product_id", "date_start"]
sum_columns_sellout_agg_pl = ['volume', 'value', 'volume_units']
gicp_col_finance_pivoted_weekly_pl = ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "customer_id"]
gicp_cols_finance_pivoted_pl = ["geo_id", "customer_name", "intermediary_customer_id", "product_id", "weekly_fin_date"]
finance_pivoted_selected_columns_pl= [
    "geo_id",
    "product_id",
    "intermediary_customer_id",
    "weekly_fin_date",
    "customer_id",
    "date_start",
    "date_end",
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "Units",
    "vat_rate"
]
finance_pivoted_weekly_sum_kpis_pl = [
    "COGS",
    "GSV 3RD PTY",
    "MAC",
    "NSV 3RD PTY",
    "Promotion Discounts Total",
    "TRADE EXPENDITURE",
    "VOLUME (TONNES)",
    "kgs_per_unit",
    "Units"
]
join_cols_finance_sales_pl = ["product_id", "customer_id"]
group_by_cols_finance_pivot_pl = ["geo_id", "customer_id", "intermediary_customer_id", "product_id", "date_start",
                               "date_end"]
pivot_col_pl = "reporting_line_description"
agg_col_finance_pivoted_pl = "value"

kpi_list_finance_pivoted_pl = ["VOLUME (TONNES)", "GSV 3RD PTY", "NSV 3RD PTY", "TRADE EXPENDITURE", "COGS", "MAC",
                            "Units"]
kpi_list_fill_na_pl = ["VOLUME (TONNES)", "GSV 3RD PTY", "NSV 3RD PTY", "TRADE EXPENDITURE", "COGS", "MAC"]

DIM_PRODUCT_PL = "dim_product_pl"
DIM_PRODUCT_PL_FINAL = "dim_product_pl_final"
DIM_PRODUCT_PL_SQL = "dim_product_pl_sql"

DIM_GEO_PL = "dim_geo_pl"
DIM_GEO_PL_FINAL = "dim_geo_pl_final"

DIM_CUSTOMER_PL_FINAL = "dim_customer_pl_final"
DIM_CUSTOMER_PL = "dim_customer_pl"

FACT_OWN_PROMOTIONS_ENRICHED_PL_FINAL = "fact_own_promotions_enriched_pl_final"
FACT_OWN_PROMOTIONS_ENRICHED_PL = "fact_own_promotions_enriched_pl"

FACT_EVENT_ANALYTICS_PL_FINAL = "fact_event_analytics_pl_final"
FACT_EVENT_ANALYTICS_PL = "fact_event_analytics_pl"

FACT_WEEKLY_ANALYTICS_PL_FINAL = "fact_weekly_analytics_pl_final"
FACT_WEEKLY_ANALYTICS_PL = "fact_weekly_analytics_pl"

FACT_FINANCE_PIVOTED_PL_FINAL = "fact_finance_pivoted_pl_final"
FACT_COSTS_AND_TAXES_PL = "fact_costs_and_taxes_pl"
FACT_FINANCE_PL = "fact_finance_pl"
FACT_OWN_SALES_ENRICHED_PL = "fact_own_sales_enriched_pl"

DF_FACT_FINANCE_PL = "df_fact_finance_pl"