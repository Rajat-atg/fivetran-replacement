import React from "react";
import {
 PlayCircleOutlined,
 PauseCircleOutlined,
 CloseCircleOutlined,
 CheckCircleOutlined,
 CloudUploadOutlined,
 DownOutlined,
 RightOutlined
} from "@ant-design/icons";
import { Button, Tag, Tooltip } from "antd";


const BatchJobGroup = ({
 job,
 isExpanded,
 onToggleExpand,
 selectedTable,
 onSelectTable,
 filter,
 onRedeploy,
 onTriggerTable,
 redeploying,
 triggeringTable,
}) => {
 const tables = job.tables || [];


 // Filter tables based on status
 const filteredTables = filter === "All"
   ? tables
   : tables.filter(table => table.status === filter);


 // Don't render the job if no tables match the filter
 if (filteredTables.length === 0) {
   return null;
 }


 // Get job-level status (aggregate from tables)
 const getJobStatus = () => {
   if (tables.some(t => t.status === "Running")) return "Running";
   if (tables.some(t => t.status === "Failed")) return "Failed";
   if (tables.some(t => t.status === "Paused")) return "Paused";
   if (tables.every(t => t.status === "Succeeded")) return "Succeeded";
   return "Pending";
 };


 const jobStatus = getJobStatus();


 return (
   <div className="batch-job-accordion-item">
     {/* Job Header - Clickable to expand/collapse */}
     <div className="batch-job-accordion-header" onClick={onToggleExpand}>
       <div className="batch-job-accordion-header-left">
         <button className="batch-job-accordion-toggle">
           {isExpanded ? <DownOutlined style={{ fontSize: 12 }} /> : <RightOutlined style={{ fontSize: 12 }} />}
         </button>
        
         <div className="batch-job-accordion-info">
           <div className="batch-job-accordion-title">
             <Tag
               color={job.loadType === "Incremental" ? "purple" : "blue"}
               style={{ fontSize: 11, fontWeight: 600, marginRight: 8 }}
             >
               {job.loadType}
             </Tag>
             <span className="batch-job-accordion-schedule">{job.schedule}</span>
             <span className="batch-job-accordion-separator">·</span>
             <span className="batch-job-accordion-connector">{job.connector}</span>
             <span className="batch-job-accordion-separator">·</span>
             <span className="batch-job-accordion-count">{filteredTables.length} {filteredTables.length === 1 ? 'table' : 'tables'}</span>
           </div>
           <div className="batch-job-accordion-dag">{job.dagId}</div>
         </div>
       </div>


       <div className="batch-job-accordion-header-right">
         <Tooltip title="Regenerate and deploy DAGs">
           <Button
             size="small"
             type="text"
             icon={<CloudUploadOutlined />}
             loading={redeploying}
             disabled={!job.dagId}
             className="batch-job-redeploy-button"
             onClick={(event) => {
               event.stopPropagation();
               onRedeploy?.(job);
             }}
           >
             Redeploy
           </Button>
         </Tooltip>
         <Tag
           color={
             jobStatus === "Running" ? "success" :
             jobStatus === "Failed" ? "error" :
             jobStatus === "Succeeded" ? "success" :
             jobStatus === "Pending" ? "warning" : "default"
           }
           icon={
             jobStatus === "Running" ? <PlayCircleOutlined /> :
             jobStatus === "Failed" ? <CloseCircleOutlined /> :
             jobStatus === "Succeeded" ? <CheckCircleOutlined /> :
             jobStatus === "Pending" ? <PauseCircleOutlined /> :
             <PauseCircleOutlined />
           }
         >
           {jobStatus}
         </Tag>
       </div>
     </div>


     {/* Expanded Table List */}
     {isExpanded && (
       <div className="batch-job-accordion-body">
         {/* Table Header */}
         <div className="batch-job-table-header">
           <div className="batch-job-table-col batch-job-table-col--table">TABLE / DESTINATION</div>
           <div className="batch-job-table-col">CONNECTION ID</div>
           <div className="batch-job-table-col batch-job-table-col--load">LOAD TYPE</div>
           <div className="batch-job-table-col batch-job-table-col--status">STATUS</div>
           <div className="batch-job-table-col batch-job-table-col--schedule">SCHEDULE</div>
           <div className="batch-job-table-col">DAG</div>
           <div className="batch-job-table-col batch-job-table-col--rows">LAST ROWS</div>
           <div className="batch-job-table-col">ACTIONS</div>
         </div>


         {/* Table Rows */}
         <div className="batch-job-table-body">
           {filteredTables.map((table) => (
             <div
               key={table.key}
               className={`batch-job-table-row ${selectedTable?.key === table.key ? "batch-job-table-row--selected" : ""}`}
               onClick={() => onSelectTable({ ...table, jobId: job.jobId, dagId: job.dagId, schedule: job.schedule, loadType: job.loadType, connectionId: job.connectionId, connectionName: job.connector })}
             >
               {/* Table / Destination */}
               <div className="batch-job-table-cell batch-job-table-cell--table">
                 <div className="batch-job-table-name">{table.name}</div>
                 <div className="batch-job-table-dest">{table.destination}</div>
               </div>

               <div className="batch-job-table-cell">
                 <span className="batch-job-table-connection" title={job.connectionId}>{job.connectionId || "—"}</span>
               </div>

               {/* Load Type */}
               <div className="batch-job-table-cell batch-job-table-cell--load">
                 <Tag
                   color={job.loadType === "Incremental" ? "purple" : "blue"}
                   style={{ fontSize: 11, fontWeight: 600 }}
                 >
                   {job.loadType}
                 </Tag>
               </div>


               {/* Status */}
               <div className="batch-job-table-cell batch-job-table-cell--status">
                 <Tag
                   color={
                     table.status === "Running" ? "success" :
                     table.status === "Failed" ? "error" :
                     table.status === "Succeeded" ? "success" :
                     table.status === "Pending" ? "warning" : "default"
                   }
                   icon={
                     table.status === "Running" ? <PlayCircleOutlined /> :
                     table.status === "Failed" ? <CloseCircleOutlined /> :
                     table.status === "Succeeded" ? <CheckCircleOutlined /> :
                     table.status === "Pending" ? <PauseCircleOutlined /> :
                     <PauseCircleOutlined />
                   }
                   style={{ fontSize: 11 }}
                 >
                   {table.status}
                 </Tag>
               </div>


               {/* Schedule */}
               <div className="batch-job-table-cell batch-job-table-cell--schedule">
                 <span className="batch-job-table-schedule">{job.schedule}</span>
               </div>


               <div className="batch-job-table-cell">
                 <span className="batch-job-table-dag-cell" title={job.dagId}>{job.dagId}</span>
               </div>


               {/* Last Rows */}
               <div className="batch-job-table-cell batch-job-table-cell--rows">
                 <span className="batch-job-table-last-rows">{table.lastRows?.toLocaleString()}</span>
               </div>

               <div className="batch-job-table-cell batch-job-table-cell--actions" onClick={(event) => event.stopPropagation()}>
                 <Tooltip title="Trigger full load">
                   <Button
                     size="small"
                     loading={triggeringTable === `${table.tableConfigId || table.table_config_id}:full`}
                     onClick={() => onTriggerTable?.({ ...table, jobId: job.jobId, dagId: job.dagId }, "full")}
                   >
                     Full
                   </Button>
                 </Tooltip>
                 <Tooltip title="Trigger incremental load">
                   <Button
                     size="small"
                     loading={triggeringTable === `${table.tableConfigId || table.table_config_id}:incremental`}
                     onClick={() => onTriggerTable?.({ ...table, jobId: job.jobId, dagId: job.dagId }, "incremental")}
                   >
                     Incremental
                   </Button>
                 </Tooltip>
               </div>
             </div>
           ))}
         </div>
       </div>
     )}
   </div>
 );
};


export default BatchJobGroup;


