import { useNavigate } from "react-router-dom";
import { Typography, Card } from "antd";
import { AppstoreOutlined, ThunderboltOutlined } from "@ant-design/icons";
import { ROUTES } from "@/utils/constants";
import "./PipelineSelectionPage.css";

const { Title, Text } = Typography;

const PIPELINE_TYPES = [
  {
    id: "batch",
    title: "Batch Pipeline",
    icon: AppstoreOutlined,
    iconClass: "batch-icon",
    description: "Schedule and process historical data in batches. Perfect for reporting and large-scale transformations.",
    features: [
      "Historical data processing",
      "Scheduled execution",
      "Large-scale transformations",
    ],
    route: `${ROUTES.OVERVIEW}?tab=batch`,
    selected: true,
  },
  {
    id: "stream",
    title: "Stream Pipeline",
    icon: ThunderboltOutlined,
    iconClass: "stream-icon",
    description: "Process data in real-time as it arrives. Ideal for immediate insights, alerting, and continuous updates.",
    features: [
      "Real-time processing",
      "Low latency",
      "Continuous updates",
    ],
    route: `${ROUTES.OVERVIEW}?tab=stream`,
    selected: false,
  },
];

const PipelineSelectionPage = () => {
  const navigate = useNavigate();

  return (
    <div className="pipeline-selection-page">
      <div className="pipeline-selection-header">
        <Title level={2} className="pipeline-selection-title">
          Select Pipeline Type
        </Title>
        <Text className="pipeline-selection-subtitle">
          Choose the type of data pipeline you want to configure and deploy.
        </Text>
      </div>

      <div className="pipeline-selection-cards">
        {PIPELINE_TYPES.map((pipelineType) => {
          const IconComponent = pipelineType.icon;
          return (
            <Card
              key={pipelineType.id}
              className={`pipeline-selection-card ${pipelineType.selected ? 'selected' : ''}`}
              hoverable
              onClick={() => navigate(pipelineType.route)}
            >
              <div className={`pipeline-selection-card-icon ${pipelineType.iconClass}`}>
                <IconComponent />
              </div>
              <Title level={4} className="pipeline-selection-card-title">
                {pipelineType.title}
              </Title>
              <Text className="pipeline-selection-card-desc">
                {pipelineType.description}
              </Text>
              <ul className="pipeline-selection-card-features">
                {pipelineType.features.map((feature) => (
                  <li key={feature}>{feature}</li>
                ))}
              </ul>
            </Card>
          );
        })}
      </div>
    </div>
  );
};

export default PipelineSelectionPage;
