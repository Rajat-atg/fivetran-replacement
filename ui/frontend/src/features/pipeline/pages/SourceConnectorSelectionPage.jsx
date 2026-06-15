import { useState } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import { useDispatch } from "react-redux";
import { Card, Input } from "antd";
import { SearchOutlined } from "@ant-design/icons";
import { setSourceType, updateSourceConfig, setCurrentStep } from "../pipelineSlice";
import { ROUTES } from "@/utils/constants";
import { AppButton } from "@/components/ui";
import PipelineStepBar from "../components/PipelineStepBar";
import "./SourceConnectorSelectionPage.css";
import ConnectorFilters from "../components/ConnectorFilters";
import PipelineHeader from "../components/PipelineHeader";
import ConnectorGrid from "../components/ConnectorGrid";

const SOURCE_CONNECTORS = [
  {
    id: "aws_sqs",
    name: "Amazon SQS",
    description: "Stream events from AWS Simple Queue Service",
    icon: "📬",
    type: "sqs",
    category: "Message Queue",
    tags: ["AWS", "Queue", "Messaging", "Real-time"],
    popular: true,
  },
  {
    id: "aws_sns",
    name: "Amazon SNS",
    description: "Stream notifications from AWS Simple Notification Service",
    icon: "📢",
    type: "sns",
    category: "Pub/Sub",
    tags: ["AWS", "Notifications", "Pub/Sub", "Real-time"],
    popular: true,
    comingSoon: true,
  },
];

const SourceConnectorSelectionPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();
  const location = useLocation();
  const [searchQuery, setSearchQuery] = useState("");
  const [selectedCategory, setSelectedCategory] = useState("All");

  // Check if we're in standalone mode (creating source without pipeline wizard)
  const searchParams = new URLSearchParams(location.search);
  const isStandalone = searchParams.get("mode") === "standalone";

  const categories = ["All", ...Array.from(new Set(SOURCE_CONNECTORS.map((c) => c.category)))];

  const filteredConnectors = SOURCE_CONNECTORS.filter((connector) => {
    const matchesSearch =
      searchQuery === "" ||
      connector.name.toLowerCase().includes(searchQuery.toLowerCase()) ||
      connector.description.toLowerCase().includes(searchQuery.toLowerCase()) ||
      connector.tags.some((tag) => tag.toLowerCase().includes(searchQuery.toLowerCase()));

    const matchesCategory = selectedCategory === "All" || connector.category === selectedCategory;

    return matchesSearch && matchesCategory;
  });

  const handleSelectConnector = (connector) => {
    if (connector.comingSoon) {
      return;
    }

    dispatch(setSourceType(connector.type));
    dispatch(updateSourceConfig({
      connector_type: connector.id,
      name: "",
      auth_method: "oidc",
    }));
    dispatch(setCurrentStep("source"));

    // Pass standalone mode to source page
    if (isStandalone) {
      navigate(`${ROUTES.SOURCE}?mode=standalone`);
    } else {
      navigate(ROUTES.SOURCE);
    }
  };

  return (
    <div className="pipeline-page">
      {/* Only show pipeline stepper in wizard mode */}
      {!isStandalone && <PipelineStepBar currentStep="source" />}

      <div className="connector-selection-page">
        <PipelineHeader
          title={isStandalone ? "Select a Source Connector" : "Select a Source Connector"}
          subtitle={
            isStandalone
              ? "Choose a destination to create a new streaming sink."
              : "Choose a destination for your streaming pipeline data."
          }
        />

        <ConnectorFilters
          searchQuery={searchQuery}
          onSearchChange={setSearchQuery}
          categories={categories}
          selectedCategory={selectedCategory}
          onCategoryChange={setSelectedCategory}
          searchPlaceholder="Search connectors..."
        />

        <ConnectorGrid
          connectors={filteredConnectors}
          totalCount={filteredConnectors.length}
          onSelect={handleSelectConnector}
          onClearSearch={() => setSearchQuery('')}
        />

        {/* Back button for standalone mode */}
        {isStandalone && (
          <div className="source-connector-back-container">
            <AppButton
              variant="secondary"
              onClick={() => navigate(ROUTES.STREAMING_SOURCES)}
            >
              ← Back to Sources
            </AppButton>
          </div>
        )}
      </div>
    </div>
  );
};

export default SourceConnectorSelectionPage;
