# #################################################################################################################### #
#              FILE NAME  - utils.py                                                                                   #
#              PURPOSE    - REUSABLE FUNCTIONS                                                                         #
#              CREATED BY - SIRIUS SOLUTIONS PVT LTD                                                                   #
#              CREATED ON - 15 JUNE 2019                                                                               #
# #################################################################################################################### #
import cx_Oracle
import pyodbc
import itertools
from os import path
import json
import pandas as pd
from datetime import date
from datetime import datetime
import getpass
import csv
import os
from shutil import move
import hashlib
from loggingFramework.logger import LogFramework

logging_setting_dict = {
    "logger_level": "INFO",
    "log_backup_count": 5,
    "log_when": "D",
    "console_msg_format": "%%(asctime)s | %%(hostname)s | %%(name)s | %%(funcName)s:%%(lineno)d | %%(levelname)s | %%(message)s",
    "file_msg_format": "%%(asctime)s | %%(hostname)s | %%(name)s | %%(funcName)s:%%(lineno)d | %%(levelname)s | %%(message)s",
    "date_format": "%%Y-%%m-%%d %%H:%%M:%%S %%Z%%z",
    "console_handler_level": "DEBUG",
    "file_handler_level": "DEBUG",
    "email_handler_level": "ERROR",
    "mail_server": 'smtp.ameritas.com',             # Please add your email server
    "mail_port": 25,                                # Please add the server port
    "mail_from_email": "alm_support@ameritas.com",  # Please change to your email sender
    "mail_to_email": "gunjan.dhawas@ameritas.com",  # Please change to your email recipient
    "subject": "Error Notification from ALM Data Extraction",
    "dev_server": 'ohcirhdl1d.ameritas.com',        # Please change to Dev server hostname
    "prod_server": 'NELIRHDL1P.ameritas.com'        # Please change to Prod server hostname
}

basepath = path.dirname(__file__)
logging = LogFramework("utils").get_logger()


class Util:

    def get_json_config_details(self):
        """
        This method parse application_properties.json file
        :return: dictionary object corresponding to Json
        """
        filepath = path.abspath(path.join(basepath, '../configs/application_properties.json'))
        with open(filepath, 'r') as f:
            data = json.load(f)
        return data

    def get_connection_obj(self, username=None, password=None, connection_str=None, enc=None, source='oracle'):
        """
        Create database connection object,
        if arguments are none then read corresponding arguments from properties file
        :param username: database username
        :param password: password
        :param connection_str: complete connection string
                              eg: localhoast:1521/servicename
        :param enc: encryption object
        :param source: source system default is oracle
        :return: connection object
        """
        json_data = self.get_json_config_details()
        if source.lower() == 'oracle':

            if username is not None and password is not None and connection_str is not None:
                url = username + "/" + password + "@" + connection_str
            else:
                url = json_data["source_system"][source]["username"] + "/" + enc.decrypt_file(
                    json_data["source_system"][source]["password"]).strip() + "@" \
                      + json_data["source_system"][source]["hostname"] \
                      + "/" + json_data["source_system"][source]["service"]
            connection = cx_Oracle.Connection(url)
            return connection
        elif source.lower() == 'sqlserver':

            port = (connection_str.split('/')[0]).split(':')[-1]
            server = f"{connection_str.split(':')[0]},{port}"
            database = connection_str.split('/')[-1]
            password = password.strip()

            connection = pyodbc.connect(
                'DRIVER={ODBC Driver 13 for SQL Server};SERVER='
                + server + ';DATABASE=' + database + ';UID=' + username + ';PWD=' + password)
            return connection

    def check_file(self, filename, delimiter, table_header):
        """
        Function to check the consistency of extracted file.
        :param filename: Extracted file path
        :param delimiter: file delimiter
        :param table_header: source header
        :return: True if file is consistent else False
        """
        in_file = open(filename, 'r')
        timestamp = datetime.now().strftime('%Y%m%d%H%M%S.%f')
        temp_file_name = 'temp_'+ timestamp + '.csv'
        out_file = open(temp_file_name, 'w', newline='')
        reader = csv.reader(in_file, delimiter=delimiter)
        writer = csv.writer(out_file, delimiter=delimiter)
        for row in reader:
            writer.writerow([col.replace(delimiter, '').replace('\n', '') for col in row])
        in_file.close()
        out_file.close()
        os.remove(filename)
        move(temp_file_name, filename)

        logging.info("Checking number of columns is same or not across file")
        with open(filename, 'r+') as csvfile:
            header = csvfile.readline().strip()
            table_header = table_header.replace(',',delimiter)
            if not header == table_header:
                logging.error("File header did not match with header details specified in extraction_details table")
                return False
            logging.info("File header matched with header details specified in extraction_details table")
            header_count = len(list(filter(None, header.split(delimiter))))
            reader = csv.reader(csvfile, delimiter=delimiter)
            for row in reader:
                if len(row) != header_count:
                    return False
        return True

    def calculate_sha256(self, filepath):
        """
        Find SHA256 hash string of a file
        :param filepath: input file path
        :return: sha256_hash
        """
        sha256_hash = hashlib.sha256()
        with open(filepath, "rb") as f:
            # Read and update hash string value in blocks of 4K
            for byte_block in iter(lambda: f.read(4096), b""):
                sha256_hash.update(byte_block)
        return sha256_hash.hexdigest()

    def check_file_count(self, source_df, extraction_df):
        """
        Checks the record count from source and extraction dataframe
        :param source_df: Source dataframe
        :param extraction_df: extraction dataframe
        :return: True if count matched else False
        """
        source_count = source_df.iloc[0]['CNT']
        extraction_count = extraction_df.shape[0]
        if int(source_count) == int(extraction_count):
            return True
        else:
            return False

    def update_extraction_details(self, connection, tablename, extraction_id, max_value):
        """
        Update extraction_details oracle table's below columns:
            1. incremental_value
            2. modified_by
            3.modified_date
        :param connection: connection object
        :param tablename: table name
        :param extraction_id: id for which details has to be updated
        :param max_value: incremental columns value
        """
        today = date.today().strftime("%Y-%m-%d")
        update_query = f"UPDATE {tablename} SET INCREMENTAL_VALUE ={max_value.__str__()}, " \
            f"MODIFIED_DATE=date'{today}', MODIFIED_BY='{getpass.getuser()}' " \
            f"WHERE EXTRACTION_ID={extraction_id.__str__()}"

        logging.info("Extraction_details update query = " + update_query)
        cursor = connection.cursor()
        cursor.execute(update_query)
        connection.commit()
        cursor.close()
        return

    def insert_audit_details(self, connection, database_name, tablename, column_list):
        """
        update audit_details table columns with corresponding values from column_list
        :param connection: Oracle connection object
        :param database_name: database name
        :param tablename: table name
        :param column_list: column list to be inserted into table
        """
        insert_query = f"INSERT INTO {database_name}.{tablename} VALUES({column_list})"
        logging.info("File_details insert query = " + insert_query)
        cursor = connection.cursor()
        cursor.execute(insert_query)
        connection.commit()
        cursor.close()
        logging.info(f"file details added to {database_name}.{tablename}")
        return

    def get_select_query(self, column_list, table_name, where_condition=None, partition=None, hint=None):
        """
        Dynamically generates select query
        :param column_list: column names that needs to be fetched
        :param table_name: table name
        :param where_condition: where condition
        :param partition: partition column default is None
        :param hint: query optimization hint if any default is None
        """
        if partition is None and hint is None and where_condition is None:
            query = f"SELECT {column_list} FROM {table_name}"
        elif partition is None and hint is None:
            query = f"SELECT {column_list} FROM {table_name} WHERE {where_condition}"
        elif hint is None:
            query = f"SELECT {column_list} FROM {table_name} PARTITION({partition}) WHERE {where_condition}"
        elif partition is None:
            query = f"SELECT /*+ {hint} */ {column_list} FROM {table_name} WHERE {where_condition}"
        else:
            query = f"SELECT /*+ {hint} */ {column_list} FROM {table_name} PARTITION({partition}) " \
                f"WHERE {where_condition}"
        return query

    def ddl_extraction(self, table_name, connection, source):
        """
        Get schema for given table
        :param table_name: table name
        :param connection: connection object
        :param source: source system
        :return: table schema
        """
        if source.lower() == 'oracle':
            query = f"SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS WHERE TABLE_NAME = '{table_name}'"
        elif source.lower() == 'sqlserver':
            query = f"SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = '{table_name}'"
        return pd.read_sql(query, con=connection)

    def check_extraction_row(self, extraction_details_df):
        """
        This function checks if entry in extraction_details table is correct or not in case of incremental load
        :param extraction_details_df: Extraction_df corresponding to extraction_id
        :return: True in case of success and false in case of failure
        """
        tablename_list = extraction_details_df.iloc[0]['TABLE_NAME'].split('|')
        incremental_column_list = extraction_details_df.iloc[0]['INCREMENTAL_COLUMN'].split('|')
        incremental_value_list = extraction_details_df.iloc[0]['INCREMENTAL_VALUE'].split('|')

        lists = [tablename_list, incremental_column_list, incremental_value_list]
        it = iter(lists)
        the_len = len(next(it))
        if not all(len(l) == the_len for l in it):
            return False
        else:
            return True

    def get_max(self, connection_extraction, extraction_details_df):
        """
        Get the maximum value of incremental column from source table
        :param connection_extraction: Connection object
        :param extraction_details_df: extraction dataframe
        :return: dictionary of incremental column name as key and it's corresponding max value
                    eg:- {TABLE_NAME.COLUMN_NAME.VALUE : MAX_VALUE}
        """
        table_name_list = extraction_details_df.iloc[0]['TABLE_NAME'].split('|')
        incremental_column_list = extraction_details_df.iloc[0]['INCREMENTAL_COLUMN'].split('|')
        casting_to_list = extraction_details_df.iloc[0]['CASTING_TO'].split('|')
        max_value_dict = {}
        for (table_name, incr_column, casting_to) in itertools.zip_longest(table_name_list, incremental_column_list, casting_to_list):
            max_query = "SELECT max(" + incr_column + ") as MAX_VALUE FROM " + table_name
            maximum_value = pd.read_sql(max_query, con=connection_extraction).iloc[0]['MAX_VALUE']
            if casting_to is not None:
                maximum_value = maximum_value.strftime(casting_to)
            max_value_dict[f'{table_name.upper()}.{incr_column.upper()}.CURR_MAX_VALUE'] = maximum_value
        return max_value_dict
