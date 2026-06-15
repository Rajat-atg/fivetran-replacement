// import { useState } from "react";
// import { useNavigate, useLocation } from "react-router-dom";
// import { useDispatch } from "react-redux";
// import { SearchOutlined } from "@ant-design/icons";
// import { updateSinkConfig, setSinkTestStatus, setCurrentStep } from "../pipelineSlice";
// import { ROUTES } from "@/utils/constants";
// import { AppButton } from "@/components/ui";
// import PipelineStepBar from "../components/PipelineStepBar";
// import "@/styles/connectorSelection.css";
// import "./SinkConnectorSelectionPage.css";

// const SINK_CONNECTORS = [
//   {
//     id: "gcp_pubsub_sink",
//     name: "Google Pub/Sub",
//     description: "Stream events to Google Cloud Pub/Sub topics",
//     icon: "📨",
//     type: "pubsub",
//     category: "Pub/Sub",
//     tags: ["GCP", "Pub/Sub", "Messaging", "Real-time"],
//     popular: true,
//   },
//   {
//     id: "gcp_bigquery_sink",
//     name: "Google BigQuery",
//     description: "Stream events directly to BigQuery tables",
//     icon: "📊",
//     type: "bigquery",
//     category: "Data Warehouse",
//     tags: ["GCP", "BigQuery", "Analytics", "Storage"],
//     popular: true,
//   },
//   {
//     id: "gcp_gcs_sink",
//     name: "Google Cloud Storage",
//     description: "Stream events to GCS buckets",
//     icon: "🪣",
//     type: "gcs",
//     category: "Object Storage",
//     tags: ["GCP", "Storage", "Files", "Archive"],
//     popular: false,
//     comingSoon: true,
//   },
// ];

// const SinkConnectorSelectionPage = () => {
//   const navigate = useNavigate();
//   const dispatch = useDispatch();
//   const location = useLocation();
//   const [searchQuery, setSearchQuery] = useState("");
//   const [selectedCategory, setSelectedCategory] = useState("All");

//   // Check if we're in standalone mode (creating sink without pipeline wizard)
//   const searchParams = new URLSearchParams(location.search);
//   const isStandalone = searchParams.get("mode") === "standalone";

//   const categories = ["All", ...Array.from(new Set(SINK_CONNECTORS.map((c) => c.category)))];

//   const filteredConnectors = SINK_CONNECTORS.filter((connector) => {
//     const matchesSearch =
//       searchQuery === "" ||
//       connector.name.toLowerCase().includes(searchQuery.toLowerCase()) ||
//       connector.description.toLowerCase().includes(searchQuery.toLowerCase()) ||
//       connector.tags.some((tag) => tag.toLowerCase().includes(searchQuery.toLowerCase()));

//     const matchesCategory = selectedCategory === "All" || connector.category === selectedCategory;

//     return matchesSearch && matchesCategory;
//   });

//   const handleSelectConnector = (connector) => {
//     if (connector.comingSoon) {
//       return;
//     }

//     // Clear any previous sink config for the selected type
//     const sinkType = connector.type === "bigquery" ? "bq" : connector.type;

//     dispatch(updateSinkConfig({
//       sinkType,
//       config: {
//         connector_id: null,
//         name: "",
//         ...(sinkType === "pubsub" ? {
//           gcp_project_id: "",
//           topic_id: "",
//         } : {
//           bq_project_id: "",
//           dataset_id: "",
//           table_id: "",
//           transformations: { apply_flattening: false },
//         }),
//       },
//     }));

//     dispatch(setSinkTestStatus({ sinkType, status: "idle", message: "" }));
//     dispatch(setCurrentStep("sink"));

//     // Pass standalone mode and selected sink type to sink page
//     if (isStandalone) {
//       navigate(`${ROUTES.SINK}?mode=standalone&type=${sinkType}`);
//     } else {
//       navigate(ROUTES.SINK);
//     }
//   };

//   return (
//     <div className="pipeline-page">
//       {/* Only show pipeline stepper in wizard mode */}
//       {!isStandalone && <PipelineStepBar currentStep="sink" />}

//       <div className="connector-selection-page">
//         <div className="connector-selection-header">
//           <div>
//             <h1 className="connector-selection-title">
//               {isStandalone ? "Select a Sink Connector" : "Select a Sink Connector"}
//             </h1>
//             <p className="connector-selection-subtitle">
//               {isStandalone
//                 ? "Choose a destination to create a new streaming sink."
//                 : "Choose a destination for your streaming pipeline data."}
//             </p>
//           </div>
//         </div>

//         <div className="connector-selection-filters">
//           <div className="connector-search-wrapper">
//             <SearchOutlined className="connector-search-icon" />
//             <input
//               type="text"
//               placeholder="Search connectors..."
//               value={searchQuery}
//               onChange={(e) => setSearchQuery(e.target.value)}
//               className="connector-search-input"
//             />
//           </div>

//           <div className="connector-category-filters">
//             {categories.map((category) => (
//               <button
//                 key={category}
//                 className={`connector-category-btn ${selectedCategory === category ? "active" : ""}`}
//                 onClick={() => setSelectedCategory(category)}
//               >
//                 {category}
//               </button>
//             ))}
//           </div>
//         </div>

//         <div className="connector-selection-meta">
//           <span className="connector-count">
//             {filteredConnectors.length} {filteredConnectors.length === 1 ? "connector" : "connectors"}
//           </span>
//           <div className="connector-sort">
//             <span className="connector-sort-label">sort by:</span>
//             <button className="connector-sort-btn active">Popularity</button>
//           </div>
//         </div>

//         <div className="connector-grid">
//           {filteredConnectors.map((connector) => (
//             <div
//               key={connector.id}
//               className={`connector-card ${connector.comingSoon ? "connector-card--disabled" : ""}`}
//               onClick={() => handleSelectConnector(connector)}
//             >
//               {connector.popular && !connector.comingSoon && (
//                 <div className="connector-badge connector-badge--popular">POPULAR</div>
//               )}
//               {connector.comingSoon && (
//                 <div className="connector-badge connector-badge--coming-soon">COMING SOON</div>
//               )}

//               <div className="connector-card-content">
//                 <div className="connector-card-icon">{connector.icon}</div>
//                 <h3 className="connector-card-title">{connector.name}</h3>
//                 <p className="connector-card-description">{connector.description}</p>

//                 <div className="connector-card-tags">
//                   {connector.tags.map((tag) => (
//                     <span key={tag} className="connector-tag">
//                       {tag}
//                     </span>
//                   ))}
//                 </div>

//                 {!connector.comingSoon && (
//                   <button className="connector-card-select-btn">Select</button>
//                 )}
//               </div>
//             </div>
//           ))}
//         </div>

//         {filteredConnectors.length === 0 && (
//           <div className="connector-empty-state">
//             <span className="connector-empty-icon">🔍</span>
//             <p className="connector-empty-text">No connectors found matching your search.</p>
//             <button className="connector-empty-btn" onClick={() => setSearchQuery("")}>
//               Clear search
//             </button>
//           </div>
//         )}

//         {/* Back button for standalone mode */}
//         {isStandalone && (
//           <div className="sink-connector-back-container">
//             <AppButton
//               variant="secondary"
//               onClick={() => navigate(ROUTES.STREAMING_SINKS)}
//             >
//               ← Back to Sinks
//             </AppButton>
//           </div>
//         )}
//       </div>
//     </div>
//   );
// };

// export default SinkConnectorSelectionPage;


import { useState } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import { useDispatch } from "react-redux";
import { Input, Button, Tag, Empty, Typography } from "antd";
import { SearchOutlined } from "@ant-design/icons";
import { updateSinkConfig, setSinkTestStatus, setCurrentStep } from "../pipelineSlice";
import { ROUTES } from "@/utils/constants";
import { AppButton } from "@/components/ui";
import PipelineStepBar from "../components/PipelineStepBar";
import PipelineHeader from "../components/PipelineHeader";
import "@/styles/connectorSelection.css";
import "./SinkConnectorSelectionPage.css";
import ConnectorFilters from "../components/ConnectorFilters";
import ConnectorGrid from "../components/ConnectorGrid";

const { Text } = Typography;

const SINK_CONNECTORS = [
  {
    id: "gcp_pubsub_sink",
    name: "Google Pub/Sub",
    description: "Stream events to Google Cloud Pub/Sub topics",
    icon: "📨",
    type: "pubsub",
    category: "Pub/Sub",
    tags: ["GCP", "Pub/Sub", "Messaging", "Real-time"],
    popular: true,
  },
  {
    id: "gcp_bigquery_sink",
    name: "Google BigQuery",
    description: "Stream events directly to BigQuery tables",
    icon: "📊",
    type: "bigquery",
    category: "Data Warehouse",
    tags: ["GCP", "BigQuery", "Analytics", "Storage"],
    popular: true,
  },
  {
    id: "gcp_gcs_sink",
    name: "Google Cloud Storage",
    description: "Stream events to GCS buckets",
    icon: "📦",
    type: "gcs",
    category: "Object Storage",
    tags: ["GCP", "Storage", "Files", "Archive"],
    popular: false,
    comingSoon: true,
  },
];

const SinkConnectorSelectionPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();
  const location = useLocation();
  const [searchQuery, setSearchQuery] = useState("");
  const [selectedCategory, setSelectedCategory] = useState("All");

  const searchParams = new URLSearchParams(location.search);
  const isStandalone = searchParams.get("mode") === "standalone";

  const categories = ["All", ...Array.from(new Set(SINK_CONNECTORS.map((c) => c.category)))];

  const filteredConnectors = SINK_CONNECTORS.filter((connector) => {
    const matchesSearch =
      searchQuery === "" ||
      connector.name.toLowerCase().includes(searchQuery.toLowerCase()) ||
      connector.description.toLowerCase().includes(searchQuery.toLowerCase()) ||
      connector.tags.some((tag) => tag.toLowerCase().includes(searchQuery.toLowerCase()));

    const matchesCategory = selectedCategory === "All" || connector.category === selectedCategory;

    return matchesSearch && matchesCategory;
  });

  const handleSelectConnector = (connector) => {
    if (connector.comingSoon) return;

    const sinkType = connector.type === "bigquery" ? "bq" : connector.type;

    dispatch(
      updateSinkConfig({
        sinkType,
        config: {
          connector_id: null,
          name: "",
          ...(sinkType === "pubsub"
            ? { gcp_project_id: "", topic_id: "" }
            : {
              bq_project_id: "",
              dataset_id: "",
              table_id: "",
              transformations: { apply_flattening: false },
            }),
        },
      })
    );

    dispatch(setSinkTestStatus({ sinkType, status: "idle", message: "" }));
    dispatch(setCurrentStep("sink"));

    if (isStandalone) {
      navigate(`${ROUTES.SINK}?mode=standalone&type=${sinkType}`);
    } else {
      navigate(ROUTES.SINK);
    }
  };

  return (
    <div className="pipeline-page">
      {!isStandalone && <PipelineStepBar currentStep="sink" />}

      <div className="connector-selection-page">
        {/* Header */}
        <PipelineHeader
          title={isStandalone ? "Select a Sink Connector" : "Select a Sink Connector"}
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
          <div className="sink-connector-back-container">
            <AppButton variant="secondary" onClick={() => navigate(ROUTES.STREAMING_SINKS)}>
              ← Back to Sinks
            </AppButton>
          </div>
        )}
      </div>
    </div>
  );
};

export default SinkConnectorSelectionPage;
