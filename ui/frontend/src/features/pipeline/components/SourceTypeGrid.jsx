import { Tooltip } from "antd";
import "./SourceTypeGrid.css";

const AwsIcon = () => (
  <svg viewBox="0 0 24 14" width="28" height="16">
    <path d="M6.5 4c0 .28.03.5.08.67.06.17.15.35.27.55a.34.34 0 01.05.17c0 .07-.05.15-.15.23l-.5.33a.38.38 0 01-.2.07c-.08 0-.16-.04-.23-.11a2.5 2.5 0 01-.28-.37 6.2 6.2 0 01-.24-.46c-.61.72-1.37 1.08-2.28 1.08-.65 0-1.17-.19-1.56-.56-.38-.38-.58-.88-.58-1.5 0-.66.23-1.2.7-1.61.47-.41 1.1-.61 1.88-.61.26 0 .53.02.81.06s.57.1.88.18v-.56c0-.59-.12-1-.36-1.23-.25-.24-.66-.35-1.25-.35-.27 0-.54.03-.82.1a6.07 6.07 0 00-.83.27 2.2 2.2 0 01-.27.1.47.47 0 01-.12.02c-.1 0-.16-.08-.16-.24v-.37c0-.12.02-.22.05-.27a.57.57 0 01.22-.16c.27-.14.59-.25.97-.35.37-.1.77-.15 1.19-.15.91 0 1.57.2 2 .62.42.41.63 1.04.63 1.88v2.48zm-3.18.78c.25 0 .51-.05.79-.14.27-.09.52-.26.72-.49.12-.14.21-.3.26-.49.04-.18.07-.4.07-.66v-.32a6.59 6.59 0 00-.71-.13 5.8 5.8 0 00-.72-.05c-.51 0-.89.1-1.14.31-.25.2-.37.5-.37.87 0 .36.09.63.28.81.18.19.44.29.82.29zm6.16.83c-.14 0-.23-.02-.29-.07-.06-.05-.11-.16-.16-.3l-2.1-6.9a1.37 1.37 0 01-.07-.32c0-.12.06-.19.18-.19h.75c.14 0 .24.02.3.07.06.05.11.16.15.3l1.5 5.91 1.4-5.91a.74.74 0 01.14-.3.5.5 0 01.3-.07h.61c.15 0 .25.02.31.07.06.05.11.16.14.3l1.42 5.99L13.6 1.1c.05-.16.1-.26.15-.3a.5.5 0 01.3-.07h.7c.12 0 .19.06.19.19 0 .04-.01.08-.02.12a1.1 1.1 0 01-.05.2l-1.73 5.37c-.04.16-.1.26-.16.3a.5.5 0 01-.3.08h-.65a.5.5 0 01-.31-.08c-.06-.05-.11-.16-.14-.31l-1.1-4.59-1.1 4.58c-.04.16-.08.26-.14.31a.5.5 0 01-.3.08h-.65zm9.2.18a4.84 4.84 0 01-1.18-.14 3.88 3.88 0 01-.9-.3c-.12-.07-.2-.15-.24-.22a.54.54 0 01-.04-.21v-.39c0-.16.06-.24.18-.24.04 0 .09.01.14.02.04.02.11.05.18.08.27.12.54.2.85.27.3.06.6.09.91.09.48 0 .86-.08 1.12-.25.26-.17.4-.42.4-.73 0-.21-.07-.39-.2-.54-.14-.14-.4-.27-.77-.39l-1.11-.34c-.56-.18-.97-.44-1.23-.78a1.87 1.87 0 01-.39-1.14c0-.33.07-.62.21-.87.14-.25.33-.47.56-.65.24-.18.5-.32.81-.41.31-.1.63-.14.98-.14.17 0 .34.01.51.03.18.02.34.05.49.08.15.04.3.08.43.13.14.05.25.1.32.14a.66.66 0 01.23.19.44.44 0 01.07.24v.36c0 .16-.06.24-.17.24a.8.8 0 01-.29-.09 3.5 3.5 0 00-1.45-.3c-.44 0-.79.07-1.02.21-.24.15-.36.36-.36.66 0 .21.08.39.23.54.15.15.44.29.84.42l1.09.34c.55.18.95.42 1.19.74.23.31.35.67.35 1.07 0 .34-.07.65-.2.9a2.13 2.13 0 01-.57.69c-.24.19-.54.33-.87.44-.35.1-.72.16-1.13.16z" fill="#FF9900"/>
  </svg>
);

const sources = [
  {
    id: "sqs",
    icon: <AwsIcon />,
    name: "Amazon SQS",
    desc: "Simple Queue Service",
    status: "active",
    badge: { label: "Active" },
  },
  {
    id: "kafka",
    icon: "🟫",
    name: "Apache Kafka",
    desc: "Event streaming platform",
    status: "coming_soon",
    badge: { label: "Coming Soon" },
  },
  {
    id: "pubsub_src",
    icon: "📨",
    name: "Google Pub/Sub",
    desc: "Source from Pub/Sub topic",
    status: "coming_soon",
    badge: { label: "Coming Soon" },
  },
  {
    id: "kinesis",
    icon: "🟠",
    name: "AWS Kinesis",
    desc: "Real-time data streaming",
    status: "coming_soon",
    badge: { label: "Coming Soon" },
  },
  {
    id: "rabbitmq",
    icon: "🐰",
    name: "RabbitMQ",
    desc: "Open-source message broker",
    status: "coming_soon",
    badge: { label: "Coming Soon" },
  },
  {
    id: "eventbridge",
    icon: "⚡",
    name: "EventBridge",
    desc: "AWS event bus",
    status: "coming_soon",
    badge: { label: "Coming Soon" },
  },
];

const SourceTypeGrid = ({ selected, onSelect }) => {
  return (
    <div className="source-type-grid-container">
      <div className="source-type-grid-header">
        Data Source
      </div>
      <div className="source-type-grid">
        {sources.map((src) => {
          const active = selected === src.id;
          const isAvailable = src.status === "active";

          const card = (
            <div
              key={src.id}
              onClick={() => isAvailable && onSelect(src.id)}
              className={`source-type-card ${active ? "active" : ""} ${!isAvailable ? "disabled" : ""}`}
            >
              <div className={`source-type-badge ${src.status === "active" ? "badge-active" : "badge-coming-soon"} ${active ? "badge-selected" : ""}`}>
                {src.badge.label}
              </div>

              <div className="source-type-card-content">
                <div className={`source-type-icon ${active ? "icon-active" : ""}`}>
                  {src.icon}
                </div>
                <div className="source-type-info">
                  <div className={`source-type-name ${active ? "name-active" : ""}`}>
                    {src.name}
                  </div>
                  <div className="source-type-desc">{src.desc}</div>
                </div>
              </div>

              {active && (
                <div className="source-type-checkmark">
                  <div className="source-type-checkmark-circle">
                    <svg width="9" height="9" viewBox="0 0 9 9" fill="none">
                      <path d="M1.5 4.5l2 2 4-4" stroke="white" strokeWidth="1.4" strokeLinecap="round"/>
                    </svg>
                  </div>
                </div>
              )}
            </div>
          );

          return isAvailable ? card : (
            <Tooltip key={src.id} title="Coming in a future release" placement="top">
              {card}
            </Tooltip>
          );
        })}
      </div>
    </div>
  );
};

export default SourceTypeGrid;