# Databricks notebook source

# %load_ext autoreload
# %autoreload 2

# COMMAND ----------

import sys

from pathlib import Path
from simpel.logger.logging import LoggingManager as lm
from simpel.core.execution_manager import ExecutionManager
from simpel.utils.config import Config
from SRM.data_engineering.data_processing.dags.dags_config import PROCESS


if __name__ == "__main__":

      # sys.argv = ["scratch_me.py",'--process_name', 'TEST_PROCESS2', '--environment', 'DEV']
      sys.argv = ["scratch_me.py",'--process_name', 'MOCK_DATA', '--environment', 'LOCAL', '--region', '', '--EVENT_MANAGER','FALSE']
      # sys.argv = ["scratch_me.py",'--process_name', 'TEST_PROCESS1', '--environment', 'DEV', '--region', '', '--MONITORING_EVENTS', 'TRUE', '--EVENT_MANAGER','TRUE']
      # sys.argv = ["scratch_me.py",'--process_name', 'TEST_PROCESS1', '--environment', 'DEV','--process_date','20230901']
      # sys.argv = ["scratch_me.py",'--process_name', 'TEST_PROCESS1', '--environment', 'DEV','--process_date','20230901', '--event_manager','true']



      current_path = str(Path().absolute())
      default_config_dir = Config.get_config_location('SRM', current_path, '\SRM\data_engineering\config')
      plugin_core_dir = Config.get_config_location('SRM', current_path, '\SRM\data_engineering\core')

      (
            ExecutionManager('SRM')
            .set_log_level(lm.INFO)
            .set_conf_paths(project_conf=default_config_dir + '\project_config.json'
                            , env_conf=default_config_dir + '\env.json'
                            )
            .set_logging_conf(default_config_dir + '\logging.conf')
            .set_process_definition(PROCESS)
            .register(plugin_core_dir)
            .run()
      )




# COMMAND ----------

# MAGIC %sql
# MAGIC select *, (metric_val/1000000) as mem_GB  from delta.`/FileStore/simpel_demo_data/output/cluster_metrics` where host_ip='10.139.64.10' and metric_name like "mem%"

# COMMAND ----------

# MAGIC %sql
# MAGIC select *  from delta.`/FileStore/simpel_demo_data/output/spark_metrics`

# COMMAND ----------

#dbutils.fs.rm("dbfs:/FileStore/simpel_demo_data/output/cluster_metrics", recurse = True)

# COMMAND ----------

#dbutils.fs.rm("dbfs:/FileStore/simpel_demo_data/output/spark_metrics", recurse = True)
