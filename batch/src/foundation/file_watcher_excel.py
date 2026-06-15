import os
import sys
sys.path.append('../../../')
from shutil import copyfile,move
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import time
from datetime import date
import getpass
from datetime import datetime
from batch.utilities.utils import Util
from loggingFramework.logger import LogFramework
from batch.src.foundation.validate_excel import ValidateExcel
from loggingFramework.errorhandlingscript import Errors
from batch.utilities.aes_cipher import AESCipher
import pandas as pd


logging = LogFramework("file_watcher_excel").get_logger()


class FileHandler(FileSystemEventHandler):
    def on_created(self, event):
        ut = Util()
        today = date.today().strftime("%Y-%m-%d")
        timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
        json = ut.get_json_config_details()
        file_name = ''
        connection = None
        log_msg = ''
        try:
            val_excel = ValidateExcel()
            input_key_file = json["encryption"]["key"]
            with open(input_key_file, 'r') as file:
                input_key = file.read()
            enc = AESCipher(input_key)
            logging.info(event.src_path)
            excel_name = os.path.basename(event.src_path).split('.')[0].split('/')[-1]

            connection = ut.get_connection_obj(enc=enc)
            excel_query = ut.get_select_query(json["tables"]["excel"]["columns"], json["tables"]["excel"]["table_name"],
                                              f"EXCEL_NAME = '{excel_name}'")
            excel_df = pd.read_sql(excel_query, con=connection)

            if excel_df.empty:
                log_msg = f"Data not present for {excel_name}"
                logging.error(log_msg)
            elif excel_df.iloc[0]['ACTIVE'] == 'N':
                log_msg = f"{excel_name} is set as inactive in excel_validation table"
                logging.error(log_msg)
            else:
                ext = os.path.basename(event.src_path).split('.')[-1]
                file_name = os.path.basename(event.src_path).split('/')[-1]

                logging.info("Check file extension is xlsx")
                # xlsx extension if for 2007 and later excels
                if ext == "xlsx":
                    logging.info("Checking if excel is valid ")
                    message, is_valid = val_excel.validate_excel(event.src_path, excel_df)

                    if is_valid:
                        log_msg = "Excel validation successful"
                        logging.info(log_msg)
                        output_path = excel_df.iloc[0]['OUTPUT_PATH']
                        if output_path is None:
                            output_path = json["directory"]["outbound"]
                        if os.path.exists(output_path):
                            if os.access(output_path, os.W_OK):
                                log_msg = f'Moving file to {output_path} directory'
                                logging.info(log_msg)
                                move(event.src_path, f'{output_path}{excel_name}_{timestamp}.xlsx')
                                log_msg=''
                            else:
                                log_msg = f'{output_path} does not have write permissions'
                                logging.error(log_msg)

                        else:
                            log_msg = f"{output_path} does not exists setting it to default {json['directory']['inbound']} path"
                            logging.info(log_msg)
                            if os.access(output_path, os.W_OK):
                                log_msg = f"Moving file to {json['directory']['inbound']} directory"
                                logging.info(log_msg)
                                output_path = json['directory']['inbound']
                                move(event.src_path, f'{output_path}{excel_name}_{timestamp}.xlsx')
                                log_msg=''
                            else:
                                log_msg = f"{json['directory']['inbound']} does not have write permissions"
                                logging.error(log_msg)

                    else:
                        log_msg = message
                        logging.error(log_msg)
                        output_path = json_config['directory']['error']
                        move(event.src_path, f'{output_path}{excel_name}_{timestamp}.xlsx')
                elif ext != 'filepart':
                    log_msg = "File Extension is not xlsx, moving file to error directory"
                    logging.error(log_msg)
                    output_path = json_config['directory']['error']
                    move(event.src_path, f'{output_path}{excel_name}_{timestamp}.xlsx')
            ut.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                    json["tables"]["audit"]["table_name"],
                                    f"0,'excel', "
                                    f"'', "
                                    f"'', "
                                    f"'{file_name}', "
                                    f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                    f"'','N',"
                                    f"0, 'False', 'False', "
                                    f"'{log_msg}','', date'{today}',"
                                    f" '{getpass.getuser()}',"
                                    f" '', ''")
        except Exception as ex:
            err_info = Errors(ex, logger=logging).errorrun()
            if connection:
                ut.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                        json["tables"]["audit"]["table_name"],
                                        f"0,'excel', "
                                        f"'', "
                                        f"'', "
                                        f"'{file_name}', "
                                        f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                        f"'','N',"
                                        f"0, 'False', 'False', "
                                        f"'Error occured check log file for more details','',date'{today}',"
                                        f" '{getpass.getuser()}',"
                                        f" '', ''")
        finally:
            if 'connection' in locals():
                connection.close()


if __name__ == "__main__":
    logging.info('File Watcher started')
    utils = Util()
    json_config = utils.get_json_config_details()
    path = json_config['directory']['excel']
    logging.info(f'Watching directory {path}')
    event_handler = FileHandler()
    observer = Observer()
    observer.schedule(event_handler, path, recursive=True)
    observer.start()
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
