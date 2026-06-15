from batch.utilities import utils
import pandas as pd
import logging
import pytest
import operator
from batch.tests.test_scripts.Confest import connection

config = utils.get_config_parser()
logging.getLogger().setLevel(logging.INFO)



def create_table(table_name,schema,connection):
    try:
        fully_qualified_table_name = table_name
        full_schema_data_types = schema
        create_query = get_create_query(fully_qualified_table_name, full_schema_data_types)
        logging.info("Create_details query = " + create_query)
        pd.read_sql(create_query,con=connection)
        #oracle_cur.execute(create_query)
    except Exception as ex:
        print(ex)
        pytest("fail")

# TODO dinesh to understand why this function is created
def get_row(row_types: [str], row_string: str):
    row_values = row_string.split(",")
    i = 0
    logging.info(f"length of the list is + {len(row_types)}")
    #row: [] = [None] * row_types.len
    row: [] = [None] * len(row_types)
    # TODO add support for all types
    # TODO use something like switch
    logging.info(f"starting row_types = {row_types}")
    for row_type in row_types:
        #if (row_type == 'INTEGER'):
        if ('INTEGER' in row_type):
            row[i] = int(row_values[i])
            logging.info(f"full row = {row[i]}")
        else:
            row[i] = row_values[i]
            logging.info(f"second row = {row[i]}")
        i = i+1
    logging.info(f"complete row = {row}")
    return row



def with_table(table_name,row,schema_string,num_rows,max_column,connection):
    try:
        i =0
        row_types = []
        for f in schema_string.split(","):
            f_type = f.split(" ")[1]
            logging.info(f"f_type is {f_type}")
            row_types.append(f_type)
        res: [] = get_row(row_types, row)
        max_value = get_max(table_name,max_column,connection)
        #i = int(max_value)
        logging.info(f"max column = {(max_value)}")
        # create_table(db_table_name,schema_string)
        column_list = config.get('Database', 'test_abc_column_list')
        insert_query_list = []

        while i <= num_rows:
            logging.info(f"check the least value {i <= num_rows}")
            i = i + 1
            logging.info(f"check the tuple {tuple(res)}")
            pre_rows = operator.itemgetter(1,2,3)
            allrows = pre_rows(res)
            logging.info(f"allrows = {tuple(res)}")
            actual_row_set = (tuple(str(i)) + tuple(allrows))

            #full_query = (tuple(id,) +(tuple(res)) + tuple(date_column))
            #logging.info(f"full query = {full_query}")
            #actual_row_set = (tuple(res))
            print(f"actual_row_set = {actual_row_set}")
            insert_query_list.append(actual_row_set)
        print(f"insert_query_list = {insert_query_list}")
        print(f"prepare statement = INSERT INTO {table_name} ({column_list}) values  (:1,:2,:3,:4)")
        #TODO Parameterised statement below
        insert_statement: str = f"INSERT INTO {table_name} ({column_list})  values  (:1,:2,:3,:4)"
        cur = connection.cursor()
        cur.executemany(insert_statement, insert_query_list)
        connection.commit()
    except Exception as ex:
        print(ex)

def get_create_query(table_name, column_list):
    query = f"CREATE TABLE {table_name} ( {column_list} )"
    return query


def get_insert_query(table_name_insert, test_abc_column_list, actual_values):
    query = f"INSERT INTO {table_name_insert} ({test_abc_column_list}) values  ({actual_values})"
    return query

def check_table_content(fqtn, record):
    "this table checks if given fqtn contains given row"
    "this should also have provision to ignore some columns which might have random values and cannot be mentioned before function call"
    "for example record could like 'col1,col2,?,col4'"

# def verify_ingested_file("row,hd,a,date'1989-12-15'", 15, file_path):

def get_max(table_name,max_column,connection):
    """
    Get the maximum value of incremental column from source table
    :param connection_extraction: Connection object
    :param extraction_details_df: extraction dataframe
    :return: max value of incremental column
    """
    max_query = f"SELECT max({max_column}) as MAX_VALUE FROM {table_name}"
    logging.info("Maximum of incremental column = "+max_query)
    return pd.read_sql(max_query, con=connection).iloc[0]['MAX_VALUE']


def test_table_ingestion():
    with_table("PEOPLE_HD","12,ro,hda,aq","PERSON_ID INTEGER,GIVEN_NAME VARCHAR2(100),FAMILY_NAME VARCHAR2(100),TITLE VARCHAR2(100)",20,"PERSON_ID",connection)
    # with_table("connection_details",........)
    # with_table("ingestion_details",........)
    # call rdbms_extraction.py to extract people table created above
    # check if file_details contains desired row values
    # file extracted shoudl be compared with the values which we inserted this will be done with a function. this tells us that ingestion happened  correctly
    # assert(b1)
    # assert(b2)
    # things to be closed: cursor, connection, file, created test tables - all these can beome fixtures


#    with_table("HD.abc", "Dinesh", "id INTEGER,name VARCHAR2(100)", 15)


def test_insert_metadata():
    try:
        test_data_dir = config.get("Directory","test_data")

        connection_data = config.get("Files","connection_details")
        extraction_data = config.get("Files","extraction_details")

        logging.info(f"file names are = {connection_data} , {extraction_data}")
        extraction_table_name = config.get("Database","extraction_tablename")
        extraction_column_list = config.get("Database","extraction_column_list_all")

        extraction_file = test_data_dir + extraction_data
        connection_file = test_data_dir + connection_data

        extraction_values_list = read_line(extraction_file)
        logging.info(f"printing_sql as = {extraction_values_list}")

        #current_value_list = []
        for current_value in extraction_values_list:
            current_value_list = current_value
        logging.info(f"INSERT INTO {extraction_table_name} ({extraction_column_list}) values {current_value_list}")
        print(f"prepare statement = INSERT INTO {extraction_table_name} ({extraction_column_list}) values  (:1,:2,:3,:4:5,:6,:7,:8,:9,:10,:11,:12,:13,:14,:15)")
        insert_statement: str = f"INSERT INTO {extraction_table_name} ({extraction_column_list}) values {current_value_list}"
        logging.info(f"after insert_statement = {insert_statement}")
        cur1 = connection.cursor()
        cur1.execute(insert_statement)
        connection.commit()
    except Exception as ex:
        print(ex)


def read_line(file_name):
    insert_values = []
    with open(file_name) as f:
        for line in f:
            logging.info(f"current_line is ={line}")
            insert_values.append(line)
    return insert_values