# #################################################################################################################### #
#              FILE NAME  - rdbms_extraction.py                                                                        #
#              PURPOSE    - EXTRACTS DATA FROM SOURCE SYSTEM AND CREATE CSV FILE WITH SPECIFIED DELIMITER              #
#              CREATED BY - SIRIUS SOLUTIONS PVT LTD                                                                   #
#              CREATED ON - 15 JUNE 2019                                                                               #
#              UPDATED ON - 23 DEC 2019    //ADDED UPDATES TO HANDLE MULTIPLE INCREMENTAL COLUMNS AND                  #
#                                          // PASS THROUGH QUERY                                                       #
# #################################################################################################################### #
from batch.utilities.utils import Util
import pandas as pd
import sys
import os
from datetime import date
import getpass
from datetime import datetime
from shutil import copyfile, move, copy
import re
from loggingFramework.logger import LogFramework
from loggingFramework.errorhandlingscript import Errors

logging = LogFramework("RDBMSExtraction").get_logger()


class ExtractSource:

    def extract_source_data(self, extraction_id, min_inc_value, max_inc_value, enc):
        """
        Extracts source and source database connection details from
        extraction_details and connection_details tables respectively
        and extracts source data and stores it in provided delimited file.
        All the audit logs are captured in audit_details table.
        :param extraction_id: source extraction_id
        :param enc : AESCipher object
        :param min_inc_value : minimum incremental columns value passed from command line
        :param max_inc_value : maximum incremental columns value passed from command line
        """
        logging.info("############################### RDBMSEXTRACTION.PY #######################################")
        today = date.today().strftime("%Y-%m-%d")
        timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
        utils = Util()

        try:
            logging.info("Calling utils.get_connection_obj()")
            connection = utils.get_connection_obj(enc=enc)
            logging.info("Calling utils.get_config_parser()")
            json = utils.get_json_config_details()
            logging.info("Calling get_select_query() to generate select query for extraction_details table")
            extraction_query = utils.get_select_query(json["tables"]["extraction"]["columns"],
                                                      json["tables"]["extraction"]["table_name"],
                                                      "EXTRACTION_ID=" + extraction_id.__str__())
            logging.info("Extraction_details query = " + extraction_query)
            extraction_details_df = pd.read_sql(extraction_query, con=connection)

            if not extraction_details_df.empty:

                if extraction_details_df.iloc[0]['ACTIVE'] != 'N':

                    if extraction_details_df.iloc[0]['LOAD_TYPE'].lower() == 'incremental':

                        success = utils.check_extraction_row(extraction_details_df)

                        if not success:
                            logging.error(f'Entries in extraction_details are not valid for extraction id = {extraction_id}'
                                          f' Please check (TABLE_NAME, INCREMENTAL_COLUMN, INCREMENTAL_VALUE AND '
                                          f'CASTING_TO) columns')
                            logging.info(f'In-case of multiple incremental columns all the above columns must consists of'
                                         f'same number of | separated values')
                            logging.info('Terminating the process')
                            sys.exit(1)

                    # Get connection details for given connection_id corresponding to extraction id
                    connection_id = extraction_details_df.iloc[0]['CONNECTION_ID']
                    logging.info("Calling get_select_query() to generate select query for connection_details table")
                    connection_query = utils.get_select_query(json["tables"]["connection"]["columns"],
                                                              json["tables"]["connection"]["table_name"],
                                                              "CONNECTION_ID=" + connection_id.__str__())

                    logging.info("Connection_details query = " + connection_query)
                    connection_details_df = pd.read_sql(connection_query, con=connection)

                    if not connection_details_df.empty:

                        # create connection object for extraction table db
                        password_file = connection_details_df.iloc[0]['PASSWORD_FILE']

                        if os.path.exists(password_file):
                            logging.info("Calling decrypt_file() to get password")
                            try:
                                password = (enc.decrypt_file(password_file)).strip()
                            except Exception as e:
                                logging.error("Failed to decrypt file")
                                logging.info("Adding error details to audit_details table")
                                utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                                           json["tables"]["audit"]["table_name"],
                                                           f"0,'', "
                                                           f"'', "
                                                           f"'', "
                                                           f"'', "
                                                           f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                           f"'','N',"
                                                           f"0, 'False', 'False', "
                                                           f"'Failed to decrypt file','', date'{today}',"
                                                           f" '{getpass.getuser()}',"
                                                           f" '', ''")
                                logging.info("Terminating program")
                                sys.exit(1)

                        # password file not present
                        else:
                            logging.error(f"Password file is not present at location {password_file}")
                            logging.info("Adding error details to audit_details table")
                            utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                                       json["tables"]["audit"]["table_name"],
                                                       f"0,'', "
                                                       f"'', "
                                                       f"'', "
                                                       f"'', "
                                                       f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                       f"'','N',"
                                                       f"0, 'False', 'False', "
                                                       f"'Password file is not present at location {password_file}','', date'{today}',"
                                                       f" '{getpass.getuser()}',"
                                                       f" '', ''")
                            logging.info("Terminating program")
                            sys.exit(1)

                        logging.info(
                            "Calling utils.get_connection_obj() to get source system's connection object")
                        connection_src_extraction = utils.get_connection_obj(
                            username=connection_details_df.iloc[0]['USERNAME'],
                            password=password,
                            connection_str=connection_details_df.iloc[0]['CONNECTION_STRING'],
                            source=connection_details_df.iloc[0]['SYSTEM'])
                        source_extraction_query = ""
                        curr_max_value_dict = {}
                        prev_max_value_dict = {}

                        if extraction_details_df.iloc[0]['LOAD_TYPE'].lower() == 'incremental':

                            tablename_list = extraction_details_df.iloc[0]['TABLE_NAME'].split('|')
                            incremental_column_list = extraction_details_df.iloc[0]['INCREMENTAL_COLUMN'].split('|')
                            incremental_value_list = extraction_details_df.iloc[0]['INCREMENTAL_VALUE'].split('|')

                            if min_inc_value is not None:
                                incremental_value_list = min_inc_value.split('|')
                            for (table_name, incr_column, incr_value) in zip(tablename_list, incremental_column_list,
                                                                             incremental_value_list):
                                prev_max_value_dict[f'{table_name.upper()}.{incr_column.upper()}.PREV_MAX_VALUE'] = \
                                    incr_value

                            # Get current incremental column's max value from source data
                            if max_inc_value is not None:
                                max_inc_value_list = max_inc_value.split('|')
                                for (table_name, incr_column, max_value) in zip(tablename_list, incremental_column_list,
                                                                                max_inc_value_list):
                                    table_name = extraction_details_df.iloc[0]['TABLE_NAME'].upper()
                                    incr_column = extraction_details_df.iloc[0]['INCREMENTAL_COLUMN'].upper()
                                    curr_max_value_dict[f'{table_name}.{incr_column}.CURR_MAX_VALUE'] = max_value

                            # Max_inc_value is not passed from command line
                            else:
                                logging.info("Calling get_max() to get maximum value of incremental column")
                                curr_max_value_dict = utils.get_max(connection_src_extraction, extraction_details_df)

                            if extraction_details_df.iloc[0]['PASS_THROUGH_QUERY'] is None:

                                where_condition = ''
                                for(table_name, incr_column, incr_value) in zip(tablename_list, incremental_column_list,
                                                                                incremental_value_list):
                                    if where_condition != '':
                                        where_condition = where_condition + ' AND '
                                    where_condition = f"{where_condition} {incr_column} > '{incr_value.__str__()}' AND " \
                                        f" {incr_column} <= '{table_name.upper()}.{incr_column.upper()}.CURR_MAX_VALUE'"

                                logging.info("Calling get_select_query() to get select query for source table")
                                query = utils.get_select_query(
                                    extraction_details_df.iloc[0]['COLUMN_LIST'],
                                    extraction_details_df.iloc[0]['TABLE_NAME'],
                                    where_condition)

                            # Pass through query present
                            else:
                                query = extraction_details_df.iloc[0]['PASS_THROUGH_QUERY']

                            # Replace the placeholder values with corresponding incremental values
                            for(key, value) in curr_max_value_dict.items():
                                query = query.replace(key, value)

                            for(key,value) in prev_max_value_dict.items():
                                query = query.replace(key, value)

                            source_extraction_query = query

                        # load type = 'full'
                        else:
                            if extraction_details_df.iloc[0]['PASS_THROUGH_QUERY'] is None:

                                logging.info("Calling get_select_query() to get select query for source table")
                                source_extraction_query = utils.get_select_query(
                                    extraction_details_df.iloc[0]['COLUMN_LIST'],
                                    extraction_details_df.iloc[0]['TABLE_NAME'])

                            # Pass through query present and load type = 'full'
                            else:
                                source_extraction_query = extraction_details_df.iloc[0]['PASS_THROUGH_QUERY']

                        logging.info(f"Source extraction query = {source_extraction_query}")
                        source_extraction_df = pd.read_sql(source_extraction_query, con=connection_src_extraction)

                        # Generate count query from source query by replacing columns with count(*)
                        source_count_query = re.sub('SELECT.*?FROM', 'SELECT COUNT(*) AS CNT FROM',
                                                    source_extraction_query, 1, re.DOTALL | re.I)
                        logging.info(f"Source count query = {source_count_query}")

                        if not source_extraction_df.empty:

                            delimiter = extraction_details_df.iloc[0]['FILE_DELIMITER']

                            # if delimiter is not specified set delimiter specified in properties file
                            if not delimiter:
                                logging.info("Delimiter is not specified setting '|' as default delimiter")
                                # delimiter = config.get('Files', 'default_delimiter')
                                delimiter = json["files"]["default_delimiter"]

                            logging.info("copying file to temp directory")
                            file_name = f"{(extraction_details_df.iloc[0]['FILENAME']).split('.')[0]}_{timestamp}.csv"
                            source_extraction_df.to_csv(json["directory"]["temp"] +
                                                        file_name,
                                                        index=False,
                                                        sep=delimiter)
                            logging.info("Calling utils.check_file() to check file")
                            file_check = utils.check_file(json["directory"]["temp"] + file_name,
                                                          delimiter, extraction_details_df.iloc[0]['HEADER'])

                            if file_check:

                                source_count_df = pd.read_sql(source_count_query, con=connection_src_extraction)
                                # Create dataframe from output csv file
                                extraction_output_path = json["directory"]["temp"] + file_name
                                extraction_output_df = pd.read_csv(extraction_output_path, delimiter=delimiter)
                                # check if source and extraction count is matching
                                records_matched = utils.check_file_count(source_count_df, extraction_output_df)
                                extraction_file_name = file_name

                                ddl_file_name = None

                                if records_matched:

                                    logging.info("Source and Extracted records matched")

                                    logging.info("Setting permissions for csv file")
                                    temp_dir = json["directory"]["temp"]
                                    os.chmod(f"{temp_dir}{file_name}", 0o777)

                                    if extraction_details_df.iloc[0]['OUTPUT_PATH'] is None:
                                        output_path = ""
                                    else:
                                        output_path = extraction_details_df.iloc[0]['OUTPUT_PATH']

                                    if os.path.exists(output_path):
                                        # Check if output path has write access
                                        if os.access(output_path, os.W_OK):
                                            logging.info("copying " + file_name + " file to "
                                                         + output_path + " path")
                                            copy(json["directory"]["temp"] + file_name,
                                                 output_path + file_name)

                                        # Output path does not have write permissions
                                        else:
                                            logging.error(f"{output_path} path does not have write permissions")
                                            utils.insert_audit_details(connection,
                                                                       json["source_system"]["oracle"]["table_space"],
                                                                       json["tables"]["audit"]["table_name"],
                                                                       f"0,'{connection_details_df.iloc[0]['SYSTEM']}', "
                                                                       f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                                                       f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                                                       f"'{extraction_details_df.iloc[0]['FILENAME']}', "
                                                                       f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                                       f"q'[{source_extraction_query}]','N',"
                                                                       f"{source_extraction_df.shape[0]}, 'False',"
                                                                       f" 'True', "
                                                                       f"'{output_path} path does not have write "
                                                                       f"permissions','', date'{today}',"
                                                                       f" '{getpass.getuser()}',"
                                                                       f" '', ''")
                                            logging.info("Moving file to error directory")
                                            move(json["directory"]["temp"] + file_name,
                                                 json["directory"]["error"] + file_name)
                                            logging.info("Terminating the process")
                                            sys.exit(1)

                                    # Output path does not exist
                                    else:
                                        logging.info(f"Output path '{output_path}' does not exists ")
                                        output_path = json["directory"]["outbound"]
                                        logging.info(f"Setting output path to default value{output_path}")
                                        logging.info("copying " + extraction_file_name + " file to "
                                                     + output_path + " path")
                                        copy(json["directory"]["temp"] + extraction_file_name,
                                             output_path + extraction_file_name)

                                    if extraction_details_df.iloc[0]['PASS_THROUGH_QUERY'] is None:
                                        ddl_file_name = f"{(extraction_details_df.iloc[0]['FILENAME']).split('.')[0]}_{timestamp}.ddl"
                                        logging.info("Calling ddl_extraction() to get source schema")
                                        extraction_ddl_table = utils.ddl_extraction(
                                            extraction_details_df.iloc[0]['TABLE_NAME'],
                                            connection_src_extraction,
                                            source=connection_details_df.iloc[0]['SYSTEM'])
                                        logging.info("Copying ddl file")
                                        extraction_ddl_table.to_csv(json["directory"]["temp"] + ddl_file_name,
                                                                    header=False,
                                                                    index=False)
                                        logging.info("Setting permissions for ddl file")
                                        os.chmod(f"{temp_dir}{ddl_file_name}", 0o777)
                                        copy(json["directory"]["temp"] + ddl_file_name,
                                             output_path + ddl_file_name)

                                    logging.info("Successfully extracted data for " + extraction_details_df.iloc[0][
                                        'TABLE_NAME'] + " table.")
                                    logging.info("Updating audit_details oracle table")

                                    sha256 = utils.calculate_sha256(extraction_output_path)
                                    utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                                               json["tables"]["audit"]["table_name"],
                                                               f"0,'{connection_details_df.iloc[0]['SYSTEM']}', "
                                                               f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                                               f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                                               f"'{extraction_file_name}', "
                                                               f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                               f"q'[{source_extraction_query}]','N',"
                                                               f"{source_extraction_df.shape[0]}, 'False', 'False', 'None','{sha256}',"
                                                               f" date'{today}',"
                                                               f" '{getpass.getuser()}',"
                                                               f" '', ''")

                                    if extraction_details_df.iloc[0]['LOAD_TYPE'].lower() == 'incremental':
                                        incremental_column_value = ''
                                        for key, value in curr_max_value_dict.items():
                                            if incremental_column_value != '':
                                                incremental_column_value = incremental_column_value + '|'
                                            incremental_column_value = f'{incremental_column_value}{value}'
                                        logging.info("Updating incremental column's value in extraction_details")
                                        utils.update_extraction_details(connection,
                                                                        json["tables"]["extraction"]["table_name"],
                                                                        extraction_id,
                                                                        f"'{incremental_column_value}'")

                                    # delete file from temp directory
                                    logging.info("Deleting file from temp directory")
                                    temp_file = json["directory"]["temp"] + extraction_file_name
                                    if ddl_file_name is not None:
                                        os.remove(json["directory"]["temp"] + ddl_file_name)
                                    os.remove(temp_file)

                                    logging.info(
                                        "####################### JOB COMPLETED SUCCESSFULLY ######################")

                                # Extracted record count did not match with source records
                                else:
                                    logging.error("Source and Extracted records did not match")
                                    logging.info("Moving file to error directory")
                                    error_dir = json["directory"]["error"]
                                    move(extraction_output_path, error_dir + file_name)
                                    # delete file from temp directory
                                    logging.info("Deleting file from temp directory")
                                    temp_file = json["directory"]["temp"] + file_name
                                    os.remove(temp_file)
                                    utils.insert_audit_details(connection,
                                                               json["source_system"]["oracle"]["table_space"],
                                                               json["tables"]["audit"]["table_name"],
                                                               f"0,'{connection_details_df.iloc[0]['SYSTEM']}', "
                                                               f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                                               f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                                               f"'{file_name}', "
                                                               f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                               f"q'[{source_extraction_query}]','N',"
                                                               f"{source_extraction_df.shape[0]}, 'True', 'True', "
                                                               f"'Source and Extracted records did not match','', date'{today}',"
                                                               f" '{getpass.getuser()}',"
                                                               f" '', ''")
                                    logging.info("Terminating process")
                                    sys.exit(1)

                            # File_check failed as file is not consistent
                            else:
                                logging.error("File is not consistent")
                                logging.info("Adding error details to audit_details table")
                                utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                                           json["tables"]["audit"]["table_name"],
                                                           f"0,'{connection_details_df.iloc[0]['SYSTEM']}', "
                                                           f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                                           f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                                           f"'{file_name}', "
                                                           f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                           f"'','N',"
                                                           f"0, 'False', 'True', "
                                                           f"'File is not consistent','', date'{today}',"
                                                           f" '{getpass.getuser()}',"
                                                           f" '', ''")
                                logging.info("Moving file to error directory")
                                move(json["directory"]["temp"] + file_name, json["directory"]["error"] + file_name)
                                logging.info("Terminating program")
                                sys.exit(1)

                        # Source dataframe is empty
                        else:

                            logging.error(
                                f"Failed to extract data from {extraction_details_df.iloc[0]['DATABASE_NAME']}."
                                f"{extraction_details_df.iloc[0]['TABLE_NAME']} table "
                                f"{source_extraction_query} returned 0 records")
                            logging.info("Adding error details to audit_details table")
                            utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                                       json["tables"]["audit"]["table_name"],
                                                       f"0,'{connection_details_df.iloc[0]['SYSTEM']}', "
                                                       f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                                       f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                                       f"'{extraction_details_df.iloc[0]['FILENAME']}', "
                                                       f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                       f"'','N',"
                                                       f"0, 'False', 'False', "
                                                       f"q'['Failed to extract data from "
                                                       f"{extraction_details_df.iloc[0]['DATABASE_NAME']}."
                                                       f"{extraction_details_df.iloc[0]['TABLE_NAME']} table "
                                                       f"{source_extraction_query}"
                                                       f" returned 0 records']','', date'{today}',"
                                                       f" '{getpass.getuser()}',"
                                                       f" '', ''")
                            logging.info("Terminating program")
                            sys.exit(1)

                    # connection_df is empty
                    else:
                        logging.error(
                            f"Connection_id is not present in connection_details corresponding to extraction_id = "
                            f"{extraction_id}")
                        logging.info("Adding error details to audit_details table")
                        utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                                   json["tables"]["audit"]["table_name"],
                                                   f"0,'', "
                                                   f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                                   f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                                   f"'', "
                                                   f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                                   f"q'[{connection_query}]','N',"
                                                   f"0, 'False', 'False', "
                                                   f"'Connection_id is not present in connection_details corresponding "
                                                   f"to extraction_id ="
                                                   f" {extraction_id}','', date'{today}',"
                                                   f" '{getpass.getuser()}',"
                                                   f" '', ''")
                        logging.info("Terminating program")
                        sys.exit(1)

                # Extraction row is set to inactive
                else:
                    logging.error(f"extraction_id = {extraction_id} is set as inactive")
                    logging.info("Adding error details to audit_details table")
                    utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                               json["tables"]["audit"]["table_name"],
                                               f"0,'', "
                                               f"'', "
                                               f"'', "
                                               f"'', "
                                               f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                               f"q'[{extraction_query}]','N',"
                                               f"0, 'False', 'False', 'extraction_id = {extraction_id} is set as inactive',"
                                               "'',"
                                               f" date'{today}',"
                                               f" '{getpass.getuser()}',"
                                               f"'', ''")
                    logging.info("Terminating program")
                    sys.exit(1)

            # Extraction id is not present in extraction details
            else:
                logging.error(f"Data not present for extraction_id = {extraction_id}")
                logging.info("Adding error details to audit_details table")
                utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                           json["tables"]["audit"]["table_name"],
                                           f"0,'', "
                                           f"'', "
                                           f"'', "
                                           f"'', "
                                           f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                           f"q'[{extraction_query}]','N',"
                                           f"0, 'False', 'False', 'Data not present for extraction_id = {extraction_id}',"
                                           "'',"
                                           f" date'{today}',"
                                           f" '{getpass.getuser()}',"
                                           f"'', ''")
                logging.info("Terminating program")
                sys.exit(1)

        except Exception as ex:
            err_info = Errors(ex, logger=logging).errorrun()
            err_info = (f"Error code    = {type(ex).__name__}" + f", Check log file for more details").replace("'", "")
            if ('connection' in locals() and 'json' in locals() and 'connection_details_df' in locals() and
                    'extraction_details_df' in locals()):
                utils.insert_audit_details(connection, json["source_system"]["oracle"]["table_space"],
                                           json["tables"]["audit"]["table_name"],
                                           f"0,'{connection_details_df.iloc[0]['SYSTEM']}', "
                                           f"'{extraction_details_df.iloc[0]['DATABASE_NAME']}', "
                                           f"'{extraction_details_df.iloc[0]['TABLE_NAME']}', "
                                           f"'{extraction_details_df.iloc[0]['FILENAME']}', "
                                           f"TO_DATE('{timestamp}','yyyymmddhh24miss'),"
                                           f"'','N',"
                                           f"0, 'False', 'False', "
                                           f"'{err_info}','',date'{today}',"
                                           f" '{getpass.getuser()}',"
                                           f" '', ''")
            sys.exit(1)
        finally:
            if 'connection_src_extraction' in locals():
                connection_src_extraction.close()
            if 'connection' in locals():
                connection.close()


