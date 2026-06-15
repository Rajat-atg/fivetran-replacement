#dag_util.py

import google.auth
import google.auth.impersonated_credentials
from google.cloud import bigquery
import json
from datetime import datetime,timedelta
from airflow.models import DagRun, TaskInstance
from airflow.api.common.experimental import get_task_instance
#
#
#
def get_max_dt_tm_func(bq_prj_name,bq_table,svc_acct,aggr_clause):
    print("in get_max_dt_tm_func")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=target_scopes
    )

    
    # Construct a BigQuery client object.
    client = bigquery.Client(credentials=tcreds)
    bq_query = " select "+aggr_clause+" as max_dt_tm from "+bq_prj_name+"."+bq_table +" "      
    print("get_max_dt_tm_func::bq_query::"+bq_query)
    query_job = client.query(bq_query)     
    for row in query_job.result():
        print(row.max_dt_tm)
        max_dt_tm = row.max_dt_tm

    if max_dt_tm is None or max_dt_tm == ''  or max_dt_tm == 'null' :
        max_dt_tm = (datetime.utcnow() - timedelta(hours=24)).strftime("%Y%m%d%H%M")

    print("max_dt_tm for table "+bq_prj_name+"."+bq_table +"::",max_dt_tm)  
    return max_dt_tm

#
#
#
def get_max_dt_tm_func_default(bq_prj_name,bq_table,svc_acct,aggr_clause,default_val):
    print("in get_max_dt_tm_func")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=target_scopes
    )
    # Construct a BigQuery client object.
    client = bigquery.Client(credentials=tcreds)
    bq_query = " select "+aggr_clause+" as max_dt_tm from "+bq_prj_name+"."+bq_table +" "      
    print("get_max_dt_tm_func::bq_query::"+bq_query)
    query_job = client.query(bq_query)     
    for row in query_job.result():
        print(row.max_dt_tm)
        max_dt_tm = row.max_dt_tm

    if max_dt_tm is None or max_dt_tm == ''  or max_dt_tm == 'null' :
        max_dt_tm = default_val
        if('cerner_' in bq_table):
            max_dt_tm = default_val.replace('-','')

    print("max_dt_tm for table "+bq_prj_name+"."+bq_table +"::",max_dt_tm)  
    return max_dt_tm

#
#
#
def get_min_dt_tm_func_default(bq_prj_name,bq_table,svc_acct,aggr_clause,default_val):
    print("in get_min_dt_tm_func")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=target_scopes
    )
    # Construct a BigQuery client object.
    client = bigquery.Client(credentials=tcreds)
    bq_query = " select "+aggr_clause+" as min_dt_tm from "+bq_prj_name+"."+bq_table +" "      
    print("get_min_dt_tm_func::bq_query::"+bq_query)
    query_job = client.query(bq_query)     
    for row in query_job.result():
        print(row.min_dt_tm)
        min_dt_tm = row.min_dt_tm

    if min_dt_tm is None or min_dt_tm == ''  or min_dt_tm == 'null' :
        min_dt_tm = default_val
        if('cerner_' in bq_table):
            min_dt_tm = default_val.replace('-','')

    print("min_dt_tm for table "+bq_prj_name+"."+bq_table +"::",min_dt_tm)  
    return min_dt_tm

#
# function to get merge query for incrementals -- version 1
#
def get_merge_query_v1(bq_prj_name,table_nm,staging_table_nm,merge_key,table_schema):
    merge_key_list = merge_key.upper().split(",")
    src_table = bq_prj_name+"."+staging_table_nm+""
    tgt_table = bq_prj_name+"."+table_nm+""
    json_object = json.loads(table_schema)
    #start building sql query
    query = "MERGE "+tgt_table+" T USING "+src_table+" S ON "
    for pk in merge_key_list:
        query = query + "T."+pk+" = S."+pk+" AND " 
    #remove last AND
    query = query[:-(len("AND "))]

    #add match
    query = query +" WHEN MATCHED THEN UPDATE SET "
    for col in json_object:
        col_name = str(col["name"]).upper()
        if(col_name not in merge_key_list) :
            query = query + "`"+col_name+"`" +" = S."+col_name+", "
    #remove last comma
    query = query[:-(len(", "))]  

    #add not match
    query = query +" WHEN NOT MATCHED BY TARGET THEN INSERT ( "    
    for col in json_object:
        col_name = "`"+str(col["name"]).upper()+"`"
        query = query + col_name +", "
    query = query[:-(len(", "))]  
    query = query +" ) VALUES ( " 
    for col in json_object:
        col_name = str(col["name"]).upper()
        query = query + "S." + col_name +", "
    query = query[:-(len(", "))]  
    query = query +" ) "
    print("query in get_merge_query ",query)
    return query   

#
#
def big_query_merge_function_v1(bq_prj_name,svc_acct,table_nm,staging_table_nm,merge_key,table_schema):
    print("i am in big_query_merge_function_v1")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=target_scopes
    )
    # Construct a BigQuery client object.
    client = bigquery.Client(credentials=tcreds)
    # Construct a BigQuery client object.
    bq_query = get_merge_query_v1(bq_prj_name,table_nm,staging_table_nm,merge_key,table_schema)
    print(bq_query)                                   
    query_job = client.query(bq_query) 
    query_job.result() 
    print("data merged with bq table")
#
# function to get merge query for incrementals
#
def get_merge_query(bq_prj_name,table_nm,staging_table_nm,merge_key,table_schema):
    merge_key_list = merge_key.upper().split(",")
    src_table = bq_prj_name+"."+staging_table_nm+""
    tgt_table = bq_prj_name+"."+table_nm+""
    json_object = json.loads(table_schema)
    #start building sql query
    query = "MERGE "+tgt_table+" T USING "+src_table+" S ON "
    for pk in merge_key_list:
        query = query + "T."+pk+" = S."+pk+" AND " 
    #remove last AND
    query = query[:-(len("AND "))]

    #add match
    query = query +" WHEN MATCHED THEN UPDATE SET "
    for col in json_object:
        col_name = str(col["name"]).upper()
        if(col_name not in merge_key_list and col_name != '_UPDATEDTTM' and col_name != '_LOADDTTM') :
            query = query + "`"+col_name+"`" +" = S."+col_name+", "
    #remove last comma
    #query = query[:-(len(", "))]  
    # add update datetime column
    query = query + "_UpdateDTTM = CURRENT_DATETIME() "

    #add not match
    query = query +" WHEN NOT MATCHED BY TARGET THEN INSERT ( "    
    for col in json_object:
        col_name = "`"+str(col["name"]).upper()+"`"
        if(col_name != '`_UPDATEDTTM`' and col_name != '`_LOADDTTM`')  :
            query = query + col_name +", "
    query = query[:-(len(", "))]  
    query = query +" ) VALUES ( " 
    for col in json_object:
        col_name = str(col["name"]).upper()
        if(col_name != '_UPDATEDTTM' and col_name != '_LOADDTTM') :
            query = query + "S." + col_name +", "
    query = query[:-(len(", "))]  
    query = query +" ) "
    print("query in get_merge_query ",query)
    return query   

def big_query_update_function(svc_acct,query_string):
    print("i am in big_query_update_function")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=target_scopes
    )
    # Construct a BigQuery client object.
    client = bigquery.Client(credentials=tcreds)
    # Construct a BigQuery client object.
    bq_query = query_string
    print(bq_query)                                   
    query_job = client.query(bq_query) 
    query_job.result() 
    print("data updated in bq table")

#
#
def big_query_merge_function(bq_prj_name,svc_acct,table_nm,staging_table_nm,merge_key,table_schema):
    print("i am in big_query_merge_function")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=target_scopes
    )
    # Construct a BigQuery client object.
    client = bigquery.Client(credentials=tcreds)
    # Construct a BigQuery client object.
    bq_query = get_merge_query(bq_prj_name,table_nm,staging_table_nm,merge_key,table_schema)
    print(bq_query)                                   
    query_job = client.query(bq_query) 
    query_job.result() 
    print("data merged with bq table")


def log_load_status(bq_prj_name, bq_dataset, task_id, svc_acct, **kwargs):
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    print(f"svc_accont is  {svc_acct}")
    target_scopes = [
        "https://www.googleapis.com/auth/bigquery"
    ]
    tcreds = google.auth.impersonated_credentials.Credentials(
    	source_credentials=creds,
    	target_principal=svc_acct,
    	target_scopes=target_scopes
    )
    
    project_id = bq_prj_name
    print(f"Project id is {project_id}")
    dataset_id = bq_dataset
    print(f"dataset_id is {dataset_id}")	
    end_time = datetime.utcnow()
    
    dag_run = DagRun.find(dag_id=kwargs['dag'].dag_id, state='running')
	
    print(f"current running dag is {dag_run}")
	
    print(f"Task id is {kwargs['dag'].get_task(task_id)}")
    
    # Find the TaskInstance for the specified task in the current DagRun
    task_instance = TaskInstance(task=kwargs['dag'].get_task(task_id), execution_date=kwargs['execution_date'])
    execution_date = kwargs['execution_date'] - timedelta(0)
    ti = get_task_instance.get_task_instance(kwargs['dag'].dag_id,task_id,execution_date)
    start_date = ti.start_date
    end_date = ti.end_date
    print(f"Task Instance {task_instance}")
    # Get start time from the TaskInstance
    start_time = task_instance.start_date
    #task_instance_for_task_id = task_instance.get_task_instance(dag_id, task_id)
    # If start time is not available, set it to the current time (task not executed yet)
    #start_time = start_time or datetime.utcnow()
    # Get end time
    end_time = datetime.utcnow()
    # Get task status
    task_status = task_instance.current_state()
    duration = int(int((end_date - start_date).total_seconds())//60)
	
	# Log status into BigQuery
    log_sql = f"""
        INSERT INTO `{project_id}.{dataset_id}.log_load_status` (table_name,start_time, end_time, status, duration)
        VALUES ('{task_id}', '{start_date}', '{end_date}', '{task_status}', {duration})
    """
    print(f"Logging sql for insert is {log_sql}")
    client = bigquery.Client(credentials=tcreds)
    query_job = client.query(log_sql)
    query_job.result()
	
def truncate_bigquery_table(bq_prj_name,bq_dataset,bq_table,svc_acct):
    creds, pid = google.auth.default()
    print(f"Obtained default credentials for the project {pid}")
    tcreds = google.auth.impersonated_credentials.Credentials(
    	source_credentials=creds,
    	target_principal=svc_acct,
    	target_scopes=target_scopes
    )
	
    client = bigquery.Client(credentials=tcreds)
    
	# Construct the DELETE FROM statement
    sql_statement = "DELETE FROM "+bq_prj_name+"."+bq_dataset+"."+bq_table +" WHERE 1=1"

    # Execute the SQL statement
    query_job = client.query(sql_statement)
    query_job.result()  # Wait for the query to complete

    print(f'Table {bq_prj_name}.{bq_dataset}.{bq_table} truncated successfully.')