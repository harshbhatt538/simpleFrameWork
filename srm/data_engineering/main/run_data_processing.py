from pathlib import Path
import sys

# Add project root to Python path
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root.parent))

from simpel.logger.logging import LoggingManager as lm
from simpel.core.execution_manager import ExecutionManager
from srm.data_engineering.data_processing.dags.dags_config import PROCESS




"""
      Pet Supply Chain ETL Execution Script

      This script demonstrates how to use the Simpel framework to orchestrate and execute
      an ETL (Extract, Transform, Load) process for the pet supply chain data. It uses various
      components such as readers, writers, and configuration files to manage the ETL flow.

      Usage:
          python etl_execution_script.py

      Prerequisites:
          - Simpel framework is installed.
          - Configuration files (project_config.json and env.json) are located in the 'config' directory.
          - The process definition is defined in the PROCESS dictionary in dags_config.py.

      Steps:
      1. Import required modules and classes from the Simpel framework and other custom modules.
      2. Define the main execution logic inside the __main__ block.
      3. Set up the project's configuration paths, logging level, and process definition using the
         ExecutionManager class.
      4. Register the required reader (HiveReader) using the register method.
      5. Optionally, set the process date list using the set_process_date_list method.
      6. Run the ETL process using the run method of the ExecutionManager.

      Note:
      - The CustomArgParser and logging configuration lines are commented out but can be enabled
        as needed.
      - The script assumes that the configuration files and other required resources are in place.

      Author: Simpel Governance Team
      Date: 25-08-2023
"""
if __name__ == "__main__":
      data_engineering_root = Path(__file__).resolve().parents[1]
      config_dir = data_engineering_root / "config"
      plugin_core_dir = data_engineering_root / "core"
      (
            ExecutionManager('SRM')
            .set_log_level(lm.INFO)
            .set_conf_paths(project_conf=str(config_dir / "project_config.json")
                            , env_conf=str(config_dir / "env.json"))
            .set_logging_conf(str(config_dir / "logging.conf"))
            .set_process_definition(PROCESS)
            .register(str(plugin_core_dir))
            .run()
      )
