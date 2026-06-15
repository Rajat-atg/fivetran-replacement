import os
import sys
sys.path.append(os.path.dirname(os.path.realpath(__file__))+'/../../../')
from datetime import date
import getpass
from datetime import datetime
from batch.utilities.utils import Util
from loggingFramework.logger import LogFramework
from loggingFramework.errorhandlingscript import Errors
from batch.utilities.aes_cipher import AESCipher
from multiprocessing import Pool
import pandas as pd



logging = LogFramework("trigger_extraction_process").get_logger()


def trigger_extraction(enc, job_name):
    today = date.today()
    today_yyyymmdd = today.strftime("%Y%m%d")
    timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
    utils = Util()
    json = utils.get_json_config_details()
    try:
        logging.info('Calling get_connection_obj() to get connection object')
        connection = utils.get_connection_obj(enc=enc)
        logging.info("Calling get_select_query() to generate select query for trigger_process table")
        trigger_query = utils.get_select_query(json["tables"]["trigger_process"]["columns"],
                                               json["tables"]["trigger_process"]["table_name"],
                                               f"JOB_NAME= '{job_name}' AND "
                                               f"TO_CHAR(EXECUTION_DATE,'yyyymmdd') = '{today_yyyymmdd}'")

        logging.info("trigger_process query = " + trigger_query)
        trigger_process_df = pd.read_sql(trigger_query, con=connection)

        if not trigger_process_df.empty:
            extraction_id_list = (trigger_process_df.iloc[0]['EXTRACTION_ID']).split(',')
            logging.info(f'Calling extraction process for extraction_id = {extraction_id_list}')
            pool = Pool(processes=len(extraction_id_list))
            pool.map(run_extraction, extraction_id_list)

            utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                       json["tables"]["audit"]["table_name"],
                                       f"0,'control_file', "
                                       f"'', "
                                       f"'', "
                                       f"'', "
                                       f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                       f"'','N',"
                                       f"0, 'False', 'False', "
                                       f"'','', date'{today}',"
                                       f" '{getpass.getuser()}',"
                                       f" '', ''")

        else:
            logging.info(f'Record not present in {json["tables"]["trigger_process"]["table_name"]} for '
                         f'job_name = {job_name} and EXECUTION_DATE = {today_yyyymmdd}')
    except Exception as ex:
        err_info = Errors(ex, logger=logging).errorrun()
        if connection:
            utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                       json["tables"]["audit"]["table_name"],
                                       f"0,'control_file', "
                                       f"'', "
                                       f"'', "
                                       f"'', "
                                       f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                       f"'','N',"
                                       f"0, 'False', 'False', "
                                       f"'{err_info}','',date'{today}',"
                                       f" '{getpass.getuser()}',"
                                       f" '', ''")
    finally:
        if 'connection' in locals():
            connection.close()


def run_extraction(extraction_id):
    os.system(f"python3 ../extraction/main.py {extraction_id}")


if __name__ == '__main__':
    job_name = sys.argv[1]
    logging.info(f'Job name is {job_name}')
    utils = Util()
    json = utils.get_json_config_details()
    input_key_file = json["encryption"]["key"]
    with open(input_key_file, 'r') as file:
        input_key = file.read()
    enc = AESCipher(input_key)
    trigger_extraction(enc, job_name)


