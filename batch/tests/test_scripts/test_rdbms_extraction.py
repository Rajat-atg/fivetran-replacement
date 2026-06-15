import sys
sys.path.append('../../')
from utilities import utils
import logging
import pytest
from cx_Oracle import Connection
import pandas as pd
from datetime import date
import getpass
import csv
from jobs.extraction.AESCipher import AESCipher
import configparser
from jobs.extraction.RDBMSExtraction import get_max_query, get_select_query,insert_file_details,update_extraction_details,ddl_extraction

config = utils.get_config_parser()

log_filename = utils.get_log_filename()
logging.basicConfig(filename=log_filename,format='%(asctime)s,%(msecs)d %(name)s %(levelname)s %(message)s',datefmt='%H:%M:%S',level=logging.INFO)




def test_encrypt_decrypt_file():
    """
    Testing encryption and decryption
    :param : NA
    :return: Testing encryption and decryption of the file.
    """
    logging.info(f"starting the pytest for encrypting and decrypting function")
    config = utils.get_config_parser()
    enc = AESCipher(config.get('AES', 'key'))
    f = open("../data/authentication/password.txt", "w+")
    f.write("Password")
    f.close()
    enc.encrypt_file("../data/authentication/password.txt", out_filename="../data/authentication/password.enc")
    password = enc.decrypt_file("../data/authentication/password.enc")
    assert password == "Password", "Failed to decrypt file"
    logging.info(f"starting the pytest for encrypting and decrypting function")

@pytest.mark.rdbmsextraction
def test_oracle_table(oracle_cur):
    """
    Testing for sussessful connetion to config DB
    :param oracle_cur: Fixture
    :return: NA
    """
    logging.info(f"starting the pytest for database connection and table access function")
    config = utils.get_config_parser()
    tbl_list = (config.get('Database', 'extraction_tablename'), config.get('Database', 'connection_tablename'))
    dbcur = oracle_cur
    try:
        for tbl in tbl_list:
            dbcur.execute(f"SELECT * FROM {tbl}")
    except Exception as ex:
        err, = ex.args
        pytest.fail(err.message)
    logging.info(f"ending the pytest for database connection and table access function")

@pytest.mark.rdbmsextraction
def test_source_tables(oracle_cur):
    """
    Verifying presence of actual tables
    :param oracle_cur: Fixture
    :return: NA
    """
    logging.info(f"starting the pytest for database connection  for source database function")
    connection = utils.get_oracle_connection_obj()
    config = utils.get_config_parser()
    key = config.get("AES", "key")
    enc = AESCipher(key)
    query = f"SELECT CONNECTION_STRING,USERNAME,PASSWORD_FILE,DATABASE_NAME,TABLE_NAME FROM " \
            f"{config.get('Database', 'extraction_tablename')} E JOIN " \
            f"{config.get('Database', 'connection_tablename')} C ON E.CONNECTION_ID=C.CONNECTION_ID"
    join_df = pd.read_sql(query, con=connection)
    for index, row in join_df.iterrows():
        password = enc.decrypt_file(row['PASSWORD_FILE'])
        connection = utils.get_oracle_connection_obj(row['USERNAME'], password, row['CONNECTION_STRING'])
        dbcur = oracle_cur
        try:
            dbcur.execute(f"SELECT * FROM {row['DATABASE_NAME']}.{row['TABLE_NAME']}")
        except Exception as ex:
            err, = ex.args
            pytest.fail(err.message)
    logging.info(f"ending the pytest for database connection  for source database function")

@pytest.mark.rdbmsextraction
def test_select_query(oracle_cur):
    """
    Testing is select query is formed correctly.
    :param oracle_cur: Fixture
    :return: NA
    """
    logging.info(f"starting the pytest for select query creation function")
    config = utils.get_config_parser()
    people_table_name = config.get("Database", "people_table_name")
    people_column_list = config.get("Database","people_column_list")
    where_condition = config.get("Database","where_people")
    partition = None
    hint = None
    src_query = get_select_query(people_column_list, people_table_name, where_condition, partition=None, hint=None)
    logging.info(f"select query result = {src_query}")
    assert src_query == f"select {people_column_list} from {people_table_name} {where_condition}"
    logging.info(f"ending the pytest for select query creation function")

@pytest.mark.rdbmsextraction
def test_max_query(oracle_cur):
    """
    Testing maximum value present in source table
    :param connection_extraction: NA
    :return: NA
    """
    logging.info(f"starting the pytest for getting max query function")
    config = utils.get_config_parser()
    connection: Connection = utils.get_oracle_connection_obj()
    people_table_name = config.get("Database", "people_table_name")
    database_name = config.get("Database", "tablespace")
    max_column = config.get("Database","people_max_column")
    source_max = get_max_query(people_table_name,database_name,max_column)
    max_query = f"SELECT max({max_column}) as MAX_VALUE FROM {database_name}.{people_table_name}"
    logging.info(f"max_query is ={max_query}")
    max_value = pd.read_sql(max_query, con=connection).iloc[0]['MAX_VALUE']
    print(f"max_value is + {max_value}")
    logging.info(f"max value is  = {max_value}")
    assert max_value == source_max
    logging.info(f"ending the pytest for getting max query function")


@pytest.mark.rdbmsextraction
def test_update_extraction_details(oracle_cur):
    """
    Test Update extraction_details oracle table's below columns:
        1. incremental_value
        2. modified_by
        3. modified_date
    :param connection_extraction: NA
    :return: NA
    """
    logging.info(f"starting the pytest for updating the extraction details table function")
    connection: Connection = utils.get_oracle_connection_obj()
    config = utils.get_config_parser()
    database_name = config.get("Database", "tablespace")
    update_tablename = config.get("Database", "extraction_tablename")
    tablename = config.get("Database", "people_table_name")
    extraction_id = config.get("Database", "extraction_id")
    max_column = config.get("Database", "people_max_column")
    max_value = get_max_query(tablename, database_name, max_column)
    update_query = update_extraction_details(connection,database_name,update_tablename,extraction_id,max_value)
    today = date.today().strftime("%Y-%m-%d")

    test_update_query = f"UPDATE {database_name}.{update_tablename} SET INCREMENTAL_VALUE ={max_value.__str__()}, " \
        f"MODIFIED_DATE=date'{today}', MODIFIED_BY='{getpass.getuser()}' " \
        f"WHERE EXTRACTION_ID={extraction_id.__str__()}"

    logging.info("Extraction_details update query = " + update_query)
    assert update_query == test_update_query
    logging.info(f"ending the pytest for updating the extraction details table function")


@pytest.mark.rdbmsextraction
def test_insert_file_details(oracle_cur):
    """
     Test Insert file details  oracle table's:
     :param insert file details : NA
     :return: NA
     """
    logging.info(f"starting the pytest for inserting the file details details table function")
    connection: Connection = utils.get_oracle_connection_obj()
    config = utils.get_config_parser()
    database_name = config.get("Database", "tablespace")
    tablename = config.get("Database","file_details_tablename")
    column_list = "1671636758219,'Oracle', 'hd', 'PEOPLE_HD', 'op.csv', TO_DATE('20190627172918','yyyymmddhh24miss'),4, 'False', 'False', 'None', date'2019-06-27', 'Vsquare', date'2019-06-27', 'Vsquare', 'SELECT person_id,given_name,family_name,title FROM hd.PEOPLE_HD WHERE person_id > 0 AND person_id <= 4'"
    insert_query = insert_file_details(connection,database_name,tablename,column_list)
    logging.info(f"HD is {insert_query}")
    test_insert_query = f"INSERT INTO {database_name}.{tablename} VALUES({column_list})"
    logging.info("File_details insert query = " + test_insert_query)
    assert insert_query == test_insert_query
    logging.info(f"ending the pytest for inserting the file details details table function")

def test_get_key():

    """
     Test get key:
     :param get_key : NA
     :return: NA
     """
    logging.info(f"starting the pytest for getting the AES key function")
    actual_key = utils.get_key()
    conf = configparser.RawConfigParser()
    key_file = config.get("Files", "key_file")
    conf.read(key_file)
    assert conf == actual_key
    logging.info(f"ending the pytest for getting the AES key function")


@pytest.mark.rdbmsextraction
def test_ddl_extraction(oracle_cur):
    """
     Test ddl extraction:
     :param ddl_extraction : NA
     :return: NA
     """
    logging.info(f"starting the pytest for ddl extraction function")
    connection: Connection = utils.get_oracle_connection_obj()
    tablename = config.get("Database", "people_table_name")
    actual_ddl = ddl_extraction(tablename, connection)
    test_query = f"select column_name, data_type from all_tab_columns where table_name = '{tablename}'"
    test_ddl = pd.read_sql(test_query, con=connection)
    pd.testing.assert_frame_equal(actual_ddl, test_ddl)
    logging.info(f"ending the pytest for ddl extraction function")
def test_check_file():
    """
     Test file is having correct number of delimiter:
     :param check_file : NA
     :return: NA
     """
    logging.info(f"starting the pytest for validating the extracted file function")
    file = config.get("Files", "file_name")
    inbound = config.get("Directory", "inbound")
    filename = inbound + file
    delimiter = config.get("Files", "delimiter")
    actual_file_check = utils.check_file(filename, delimiter)
    csvfile = open(filename, 'r')
    header = csvfile.readline().strip()
    header_count = len(list(filter(None, header.split(delimiter))))
    reader = csv.reader(csvfile, delimiter=delimiter)
    for row in reader:
        if len(row) != header_count:
            return False
    return True
    assert actual_file_check == True
    logging.info(f"ending the pytest for validating the extracted file function")