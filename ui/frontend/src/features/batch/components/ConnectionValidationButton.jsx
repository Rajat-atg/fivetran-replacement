import { CheckCircleOutlined, CloseCircleOutlined, SyncOutlined } from "@ant-design/icons";
import { AppButton } from "@/components/ui";
import "./ConnectionValidationButton.css";

const ConnectionValidationButton = ({ 
  isValidated, 
  isValidating, 
  onValidate 
}) => {
  if (isValidated) {
    return (
      <span className="batch-connection-validated">
        <CheckCircleOutlined />
        Validated
      </span>
    );
  }

  return (
    <AppButton
      variant="secondary"
      size="small"
      icon={isValidating ? <SyncOutlined spin /> : <CloseCircleOutlined />}
      onClick={onValidate}
      disabled={isValidating}
      className="batch-connection-validate-btn"
    >
      {isValidating ? "Validating..." : "Validate"}
    </AppButton>
  );
};

export default ConnectionValidationButton;
