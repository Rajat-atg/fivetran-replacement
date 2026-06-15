import os
import sys
sys.path.append(os.path.dirname(os.path.realpath(__file__))+'/../../../')
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import time
from datetime import date
import getpass
from datetime import datetime
from batch.utilities.utils import Util
from loggingFramework.logger import LogFramework
from loggingFramework.errorhandlingscript import Errors
from batch.utilities.aes_cipher import AESCipher
from multiprocessing import Pool
from os import path


logging_setting_dict = {
    "logger_level": "DEBUG",
    "log_backup_count": 5,
    "log_when": "D",
    "console_msg_format": "%%(asctime)s | %%(hostname)s | %%(name)s | %%(funcName)s:%%(lineno)d | %%(levelname)s | %%(message)s",
    "file_msg_format": "%%(asctime)s | %%(hostname)s | %%(name)s | %%(funcName)s:%%(lineno)d | %%(levelname)s | %%(message)s",
    "date_format": "%%Y-%%m-%%d %%H:%%M:%%S %%Z%%z",
    "console_handler_level": "DEBUG",
    "file_handler_level": "DEBUG",
    "email_handler_level": "ERROR",
    "mail_server": '',      # Please add your email server
    "mail_port": '',            # Please add the server port
    "mail_from_email": "datafoundation_support@ameritas.com",   # Please change to your email sender
    "mail_to_email": "gdhawas@ameritas.com",                  # Please change to your email recipient
    "subject": "Error Notification from Data Ingestion",
    "dev_server": '',          # Please change to Dev server hostname
    "prod_server": ''          # Please change to Prod server hostname
}

logging = LogFramework("file_watcher_excel").get_logger()


class FileHandler(FileSystemEventHandler):
    def on_created(self, event):
        ut = Util()
        today = date.today().strftime("%Y-%m-%d")
        timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
        json = ut.get_json_config_details()
        file_name = ''
        connection = None
        try:
            input_key_file = json["encryption"]["key"]
            with open(input_key_file, 'r') as file:
                input_key = file.read()
            enc = AESCipher(input_key)
            logging.info(event.src_path)
            file_name = path.basename(event.src_path)

            logging.info(f'{file_name} created')

            with open(event.src_path, 'r') as file:
                file_contents = file.read()

            job_name = (file_contents.split(',')[0]).lower()

            extraction_id_list = (json['control_files']['job_name'][job_name]['extraction_id']).split(',')

            logging.info(f'Calling extraction process for extraction_id = {extraction_id_list}')
            pool = Pool(processes=len(extraction_id_list))
            pool.map(run_extraction, extraction_id_list)
            connection = ut.get_connection_obj(enc=enc)

            # for extraction_id in extraction_id_list:
                 # os.system(f"../extraction/main.py {extraction_id}")

            ut.insert_audit_details(connection,json["source_system"]["oracle"]["table_space"],
                                    json["tables"]["audit"]["table_name"],
                                    f"0,'control_file', "
                                    f"'', "
                                    f"'', "
                                    f"'{file_name}', "
                                    f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                    f"'','N',"
                                    f"0, 'False', 'False', "
                                    f"'','', date'{today}',"
                                    f" '{getpass.getuser()}',"
                                    f" '', ''")

        except Exception as ex:
            err_info = Errors(ex, logger=logging).errorrun()
            if connection:
                ut.insert_audit_details(connection,json["source_system"]["oracle"]["table_space"],
                                        json["tables"]["audit"]["table_name"],
                                        f"0,'control_file', "
                                        f"'', "
                                        f"'', "
                                        f"'{file_name}', "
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


if __name__ == "__main__":
    logging.info('File watcher started')
    utils = Util()
    json_config = utils.get_json_config_details()
    file_path = json_config['directory']['control_files_precision']
    logging.info(f'Watching directory : {path}')
    event_handler = FileHandler()
    observer = Observer()
    observer.schedule(event_handler, file_path, recursive=True)
    observer.start()
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
