from utilities import utils
import logging
import pytest
from cx_Oracle import Connection

config = utils.get_config_parser()
logging.getLogger().setLevel(logging.INFO)
@pytest.fixture(scope='module')
def oracle_cur():
    """
    Establishing connection to oracle DB and doing setup
    :param : NA
    :return: Connection details and Cursor
    """
    connection: Connection = utils.get_oracle_connection_obj()
    cur = connection.cursor()

    extraction_table_name = config.get("Database", "extraction_tablename")
    extraction_column_types = config.get("Database", "extraction_column_types")
    create_extraction_query = get_create_query(extraction_table_name, extraction_column_types)

    connection_table_name = config.get("Database", "connection_tablename")
    connection_column_types = config.get("Database", "connection_column_types")
    create_connection_query = get_create_query(connection_table_name, connection_column_types)

    people_table_name = config.get("Database", "people_table_name")
    people_column_types = config.get("Database", "connection_column_types")
    create_people_query = get_create_query(people_table_name, people_column_types)

    logging.info("Create_details query = " + create_extraction_query)
    logging.info("Create_details query = " + create_connection_query)
    logging.info("Create_details query = " + create_people_query)

    cur.execute(create_extraction_query)
    cur.execute(create_connection_query)

    test_data_dir = config.get("Directory", "test_data")

    connection_data = config.get("Files", "connection_details")
    extraction_data = config.get("Files", "extraction_details")

    logging.info(f"file names are = {connection_data} , {extraction_data}")
    extraction_table_name = config.get("Database", "extraction_tablename")
    extraction_column_list = config.get("Database", "extraction_column_list_all")

    connection_table_name = config.get("Database", "connection_tablename")
    connection_column_list = config.get("Database", "connection_column_list_all")

    extraction_file = test_data_dir + extraction_data
    connection_file = test_data_dir + connection_data

    extraction_values_list = read_line(extraction_file)
    connection_value_list = read_line(connection_file)
    logging.info(f"printing_sql as = {extraction_values_list}")

    for current_value in extraction_values_list:
        current_value_list = current_value
        logging.info(f"INSERT INTO {extraction_table_name} ({extraction_column_list}) values {current_value_list}")
        insert_statement: str = f"INSERT INTO {extraction_table_name} ({extraction_column_list}) values {current_value_list}"
        logging.info(f"after insert_statement = {insert_statement}")
        cur.execute(insert_statement)

    for current_value in connection_value_list:
        current_value_list = current_value
        logging.info(f"INSERT INTO {connection_table_name} ({connection_column_list}) values {current_value_list}")
        insert_statement: str = f"INSERT INTO {connection_table_name} ({connection_column_list}) values {current_value_list}"
        logging.info(f"after insert_statement = {insert_statement}")
        cur.execute(insert_statement)

    yield cur

    delete_extraction_query = get_delete_query(extraction_table_name)
    delete_connection_query = get_delete_query(connection_table_name)
    delete_people_query = get_delete_query(people_table_name)
    cur.execute(delete_extraction_query)
    cur.execute(delete_connection_query)

    cur.close()
    connection.close()

def get_create_query(table_name, column_list):
    """
    Forming Create Table Query
    :param table_name: Table to be created
    :param column_list: Columns in table
    :return: create table query
    """
    query = f"CREATE TABLE {table_name} ( {column_list} )"
    return query

def get_delete_query(table_name):
    """
    Forming drop table query
    :param table_name: name of table to be dropped
    :return: drop table query
    """
    query = f"DROP TABLE {table_name}"
    return query

def read_line(file_name):
    """
    For reading a file
    :param file_name: File to be read
    :return: list of values to be inserted in the table
    """
    insert_values = []
    with open(file_name) as f:
        for line in f:
            logging.info(f"current_line is ={line}")
            insert_values.append(line)
    return insert_values