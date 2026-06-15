import { DatabaseOutlined } from "@ant-design/icons";
import { Tag, Space } from "antd";
import { AppButton } from "@/components/ui";

const ConnectorCard = ({ 
  connector, 
  selected, 
  onClick,
  onUpdateTables,
  onConfigureColumns,
  onTriggerLoad,
  actionLoading 
}) => {
  const handleActionClick = (e, action) => {
    e.stopPropagation();
    action();
  };

  return (
    <div 
      className={`connector-card ${selected ? 'connector-card--selected' : ''}`}
      onClick={onClick}
    >
      <div className="connector-card__header">
        <DatabaseOutlined className="connector-card__icon" />
        {connector.is_validated && (
          <Tag color="success" className="connector-card__status-badge">
            Connected
          </Tag>
        )}
      </div>
      
      <div className="connector-card__body">
        <div className="connector-card__type">{connector.db_type || connector.type}</div>
        <div className="connector-card__name">{connector.name}</div>
        <div className="connector-card__host">
          {connector.jdbc_url || connector.host}
        </div>
      </div>

      {selected && (
        <div className="connector-card__actions">
          <AppButton
            variant="ghost"
            size="small"
            onClick={(e) => handleActionClick(e, onUpdateTables)}
          >
            Update tables
          </AppButton>
          <AppButton
            variant="ghost"
            size="small"
            onClick={(e) => handleActionClick(e, onConfigureColumns)}
          >
            Columns / DQ
          </AppButton>
          <AppButton
            variant="primary"
            size="small"
            onClick={(e) => handleActionClick(e, () => onTriggerLoad?.('FULL_LOAD'))}
            loading={actionLoading?.includes('FULL_LOAD')}
          >
            Full
          </AppButton>
          <AppButton
            variant="ghost"
            size="small"
            onClick={(e) => handleActionClick(e, () => onTriggerLoad?.('INCREMENTAL'))}
            loading={actionLoading?.includes('INCREMENTAL')}
          >
            Incremental
          </AppButton>
        </div>
      )}

      <div className="connector-card__footer">
        <span className="connector-card__meta">
          {connector.table_count || connector.tables || 0} tables · {connector.active_jobs || connector.activeJobs || 0} active jobs
        </span>
        {selected && (
          <span className="connector-card__selected-indicator">Selected</span>
        )}
      </div>
    </div>
  );
};

export default ConnectorCard;
