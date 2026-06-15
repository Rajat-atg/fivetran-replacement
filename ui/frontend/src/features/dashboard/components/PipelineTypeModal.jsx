import { Modal, Card, Row, Col } from "antd";
import { ThunderboltOutlined, DatabaseOutlined } from "@ant-design/icons";
import "./PipelineTypeModal.css";

export const PipelineTypeModal = ({ visible, onClose, onSelectType }) => {
  const handleSelect = (type) => {
    onSelectType(type);
    onClose();
  };

  
  return (
    <Modal
      title="Select Pipeline Type"
      open={visible}
      onCancel={onClose}
      footer={null}
      width={900}
      centered
      className="pipeline-type-modal"
    >
      <div className="pipeline-type-modal__content">
        <p className="pipeline-type-modal__description">
          Choose the type of data pipeline you want to configure and deploy.
        </p>
        
        <Row gutter={24}>
          <Col span={12}>
            <Card
              hoverable
              className="pipeline-type-card"
              onClick={() => handleSelect("batch")}
            >
              <div className="pipeline-type-card__icon pipeline-type-card__icon--batch">
                <DatabaseOutlined />
              </div>
              <h3 className="pipeline-type-card__title">Batch Pipeline</h3>
              <p className="pipeline-type-card__description">
                Schedule and process historical data in batches. Perfect for reporting and large-scale transformations.
              </p>
              <ul className="pipeline-type-card__features">
                <li>Historical data processing</li>
                <li>Scheduled execution</li>
                <li>Large-scale transformations</li>
              </ul>
            </Card>
          </Col>
          
          <Col span={12}>
            <Card
              hoverable
              className="pipeline-type-card"
              onClick={() => handleSelect("stream")}
            >
              <div className="pipeline-type-card__icon pipeline-type-card__icon--stream">
                <ThunderboltOutlined />
              </div>
              <h3 className="pipeline-type-card__title">Stream Pipeline</h3>
              <p className="pipeline-type-card__description">
                Process data in real-time as it arrives. Ideal for immediate insights, alerting, and continuous updates.
              </p>
              <ul className="pipeline-type-card__features">
                <li>Real-time processing</li>
                <li>Low latency</li>
                <li>Continuous updates</li>
              </ul>
            </Card>
          </Col>
        </Row>
      </div>
    </Modal>
  );
};

export default PipelineTypeModal;
