from pyspark.sql.functions import col, when, lit
from simpel.decorator.log import logger
from pyspark.sql import DataFrame


@logger
def union_dataframes(df1: DataFrame, df2: DataFrame) -> DataFrame:
    """
    Function to union 2 dataframes

    df1: DataFrame
    df2: DataFrame

    Returns:

    """
    df = df1.unionByName(df2, allowMissingColumns=True)

    return df


@logger
def union_dataframes_dim_cust(df1: DataFrame, df2: DataFrame) -> DataFrame:
    """
    Function to union 2 dataframes

    df1: DataFrame
    df2: DataFrame

    Returns:

    """
    df = df1.unionByName(df2.select(*df1.columns), allowMissingColumns=False)

    return df


@logger
def change_nan_to_null(df: DataFrame) -> DataFrame:
    """
    Function to change NaN values to null values
    Args:
        df: DataFrame

    Returns: DataFrame

    """

    for col_ in df.columns:
        df = df.withColumn(col_, when(col(col_) == "NaN", lit(None)).otherwise(col(col_)))

    return df