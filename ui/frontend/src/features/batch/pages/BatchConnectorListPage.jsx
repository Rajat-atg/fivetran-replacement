import { useState, useEffect } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { Input, Tag } from "antd";
import { 
  SearchOutlined, 
  DatabaseOutlined, 
  CloudOutlined, 
  CloudServerOutlined,
  FileTextOutlined,
  FolderOutlined
} from "@ant-design/icons";
import { setStep, setConnectionSource, selectConnectionSource, updateConnection } from "../batchPipelineSlice";
import { ROUTES } from "@/utils/constants";
import { AppButton } from "@/components/ui";
import BatchStepBar from "../components/BatchStepBar";
import { getBatchConnectorTypes } from "@/services/batchApi";
import "./BatchConnectorListPage.css";

const CONNECTOR_UI = {
  rdbms: { icon: <DatabaseOutlined />, tags: ["Database"], dbType: "POSTGRES" },
  google_sheets: { icon: <FileTextOutlined />, tags: ["Cloud", "Spreadsheet"], dbType: "GOOGLE_SHEETS" },
  google_drive: { icon: <FolderOutlined />, tags: ["Cloud", "Files"], dbType: "GOOGLE_DRIVE" },
  aws_s3: { icon: <CloudOutlined />, tags: ["Cloud", "Files"] },
  webhook_landing: { icon: <CloudServerOutlined />, tags: ["HTTP"] },
};

const BatchConnectorListPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();
  const [searchTerm, setSearchTerm] = useState("");
  const [connectors, setConnectors] = useState([]);
  const connectionSource = useSelector(selectConnectionSource);

  // Set connection source to "wizard" if not already set
  useEffect(() => {
    if (!connectionSource) {
      dispatch(setConnectionSource("wizard"));
    }
  }, [connectionSource, dispatch]);

  useEffect(() => {
    let active = true;
    getBatchConnectorTypes()
      .then((result) => {
        if (!active) return;
        setConnectors((result.connector_types || []).map((connector) => ({
          id: connector.batch_connector_type,
          name: connector.name,
          enabled: connector.enabled,
          ...CONNECTOR_UI[connector.batch_connector_type],
        })));
      })
      .catch(() => {
        if (active) setConnectors([]);
      });
    return () => { active = false; };
  }, []);

  const filteredConnectors = connectors.filter((c) =>
    c.name.toLowerCase().includes(searchTerm.toLowerCase())
  );

  const handleSelect = (connector) => {
    if (connector.enabled) {
      // Set the db_type based on connector selection
      if (connector.dbType) {
        dispatch(updateConnection({ dbType: connector.dbType }));
      }
      dispatch(setStep("source"));
      navigate(ROUTES.BATCH_SOURCE);
    }
  };

  return (
    <div className="batch-connector-list-page">
      <BatchStepBar currentStep="connectors" />
      
      <div className="batch-connector-header">
        <h2 className="batch-connector-title">🔌 Select a Source Connector</h2>
        <p className="batch-connector-subtitle">
          Choose a data source to begin your batch pipeline configuration.
        </p>
      </div>

      <div className="batch-connector-search-container">
        <Input
          size="large"
          placeholder="Search all connectors..."
          prefix={<SearchOutlined className="batch-connector-search-icon" />}
          value={searchTerm}
          onChange={(e) => setSearchTerm(e.target.value)}
          className="batch-connector-search-input"
        />
      </div>

      <div className="batch-connector-stats">
        <span>{filteredConnectors.length} connectors</span>
        <span>sort by: <strong className="batch-connector-sort-label">Popularity</strong></span>
      </div>

      <div className="batch-connector-list">
        {filteredConnectors.map((conn) => (
          <div
            key={conn.id}
            onClick={() => handleSelect(conn)}
            className={`batch-connector-card ${conn.enabled ? 'enabled' : 'disabled'}`}
          >
            <div className="batch-connector-card-content">
              <span className={`batch-connector-icon ${conn.enabled ? 'enabled' : 'disabled'}`}>
                {conn.icon}
              </span>
              <span className="batch-connector-name">
                {conn.name}
              </span>
              {conn.tags.map((tag, idx) => (
                <Tag key={idx} className="batch-connector-tag">
                  {tag}
                </Tag>
              ))}
            </div>
            
            {conn.enabled && (
               <div className="batch-connector-actions">
                 <AppButton
                   variant="primary"
                   size="small"
                   className="batch-connector-select-btn"
                 >
                   Select
                 </AppButton>
               </div>
            )}
          </div>
        ))}

        {filteredConnectors.length === 0 && (
          <div className="batch-connector-empty">
            No connectors found matching "{searchTerm}"
          </div>
        )}
      </div>
      
      <div className="batch-connector-footer">
         <AppButton
          variant="ghost"
          onClick={() => navigate(ROUTES.PIPELINE_SELECT)}
        >
          ← Back
        </AppButton>
      </div>
    </div>
  );
};

export default BatchConnectorListPage;
