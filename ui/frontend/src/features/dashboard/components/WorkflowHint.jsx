import React from "react";

const WorkflowHint = ({ activeTab }) => {
  const steps =
    activeTab === "batch"
      ? ["Connection", "Metadata tables", "Airflow DAG", "Destination target"]
      : ["Source events", "Runtime pipeline", "Validation + DQ", "Sinks"];
  const note =
    activeTab === "batch"
      ? "Batch actions use saved metadata from batch_job, batch_table_config, and batch_column_config. Configure tables before triggering loads."
      : "Streaming pipelines run continuously from source events through validation, DQ checks, and configured delivery sinks.";

  return (
    <div className="dashboard-flow-hint">
      <div className="dashboard-flow-hint__title">How it works</div>
      <div className="dashboard-flow-hint__body">
        {steps.map((step, index) => (
          <React.Fragment key={step}>
            <span className="dashboard-flow-hint__node">{step}</span>
            {index < steps.length - 1 && <span className="dashboard-flow-hint__arrow">→</span>}
          </React.Fragment>
        ))}
      </div>
      <div className="dashboard-flow-hint__note">{note}</div>
    </div>
  );
};

export default WorkflowHint;
