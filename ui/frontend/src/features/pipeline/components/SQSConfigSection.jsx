import { AppInput } from "@/components/ui";
import "./SQSConfigSection.css";

/**
 * SQSConfigSection — reusable SQS polling / batching settings
 *
 * Props:
 *   config   : { sqs_batch_size, sqs_wait_time_seconds, sqs_visibility_timeout }
 *   onChange : (key: string, value: number) => void
 */
const SQSConfigSection = ({ config = {}, onChange }) => {
  return (
    <div className="sqs-config-section">
      <div className="sqs-config-header">
        <svg
          width="16" height="16" viewBox="0 0 24 24"
          fill="none" stroke="currentColor"
          strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"
        >
          <circle cx="12" cy="12" r="3" />
          <path d="M19.07 4.93a10 10 0 0 1 0 14.14M4.93 4.93a10 10 0 0 0 0 14.14" />
        </svg>
        <span className="sqs-config-title">
          SQS Configuration
        </span>
      </div>

      <div className="sqs-config-inputs">
        <AppInput
          label="Batch Size"
          type="number"
          placeholder="10"
          value={config.sqs_batch_size}
          onChange={(v) => onChange("sqs_batch_size", Number(v))}
          tooltip="Number of messages to fetch per SQS receive call (1–10)"
        />
        <AppInput
          label="Wait Time (seconds)"
          type="number"
          placeholder="5"
          value={config.sqs_wait_time_seconds}
          onChange={(v) => onChange("sqs_wait_time_seconds", Number(v))}
          tooltip="Long-polling wait time in seconds (0–20). Higher values reduce empty responses."
        />
        <AppInput
          label="Visibility Timeout (seconds)"
          type="number"
          placeholder="120"
          value={config.sqs_visibility_timeout}
          onChange={(v) => onChange("sqs_visibility_timeout", Number(v))}
          tooltip="How long a received message is hidden from other consumers while being processed."
        />
      </div>
    </div>
  );
};

export default SQSConfigSection;
