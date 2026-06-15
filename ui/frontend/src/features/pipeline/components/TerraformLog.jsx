import { useEffect, useRef } from "react";
import "./TerraformLog.css";

const getLineClass = (line) => {
  if (line.startsWith("✓"))  return "log-line-success";
  if (line.startsWith("✗"))  return "log-line-error";
  if (line.startsWith("→"))  return "log-line-info";
  if (line.startsWith("⚠"))  return "log-line-warning";
  if (line.startsWith("─"))  return "log-line-separator";
  return "log-line-default";
};

const TerraformLog = ({ lines = [] }) => {
  const bottomRef = useRef(null);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth" });
  }, [lines]);

  return (
    <div className="terraform-log">
      {lines.length === 0 ? (
        <div className="terraform-log-empty">Waiting for deployment to start…</div>
      ) : (
        lines.map((line, i) => (
          <div
            key={i}
            className={`terraform-log-line ${getLineClass(line)}`}
          >
            {line}
          </div>
        ))
      )}
      <div ref={bottomRef} />
    </div>
  );
};

export default TerraformLog;