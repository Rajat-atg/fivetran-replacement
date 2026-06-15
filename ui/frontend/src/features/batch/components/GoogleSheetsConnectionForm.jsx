import { Input, Alert, Space, Typography, Button, Select, Radio } from "antd";
import { InfoCircleOutlined, SearchOutlined } from "@ant-design/icons";
import { useState } from "react";
import { AppInput } from "@/components/ui";
import "./GoogleSheetsConnectionForm.css";

const { Text } = Typography;

const GoogleSheetsConnectionForm = ({ conn, onFieldChange, isPreFilled }) => {
  const [rangeType, setRangeType] = useState("namedRange"); // "namedRange" or "cellRange"
  const [availableSheets, setAvailableSheets] = useState([]);
  const [namedRanges, setNamedRanges] = useState([]);

  const handleFindSheets = () => {
    // Placeholder for finding sheets functionality
    // This will make API call to fetch sheets from the spreadsheet
    console.log("Finding sheets for spreadsheet:", conn.spreadsheet_url);
    // Mock data for demo
    setAvailableSheets([
      { value: "Sheet1", label: "Sheet1" },
      { value: "Sheet2", label: "Sheet2" },
      { value: "Data", label: "Data" }
    ]);
    setNamedRanges([
      { value: "SalesData", label: "SalesData" },
      { value: "Customers", label: "Customers" }
    ]);
  };

  return (
    <div className="google-sheets-form">
      <Space direction="vertical" size="large" className="google-sheets-form-fields">
        <div className="google-sheets-form-group">
          <Text className="google-sheets-form-label">
            CONNECTION NAME <Text type="secondary">(optional)</Text>
          </Text>
          <Input
            value={conn.name || ""}
            onChange={(e) => onFieldChange("name", e.target.value)}
            placeholder="e.g., Sales Data Sheet"
            size="large"
            className="google-sheets-form-input"
          />
          {isPreFilled && (
            <Text type="secondary" className="google-sheets-form-hint">
              Auto-updates as details change using &lt;Env&gt; &lt;Cloud&gt; &lt;Spreadsheet URL&gt;. You can edit it anytime.
            </Text>
          )}
        </div>

        <div className="google-sheets-form-group">
          <Text className="google-sheets-form-label">SPREADSHEET URL</Text>
          <Input
            value={conn.spreadsheet_url || ""}
            onChange={(e) => onFieldChange("spreadsheet_url", e.target.value)}
            placeholder="https://docs.google.com/spreadsheets/d/{SPREADSHEET_ID}/edit"
            size="large"
            className="google-sheets-form-input google-sheets-form-input-mono"
          />
          <Text type="secondary" className="google-sheets-form-hint">
            Paste the full Google Sheets URL from your browser
          </Text>
        </div>

        <Alert
          message={
            <div className="google-sheets-access-info">
              <Text strong>Please grant view access to the service account:</Text>
              <Text code className="google-sheets-service-account">
                Configured Workspace extractor service account
              </Text>
            </div>
          }
          type="info"
          icon={<InfoCircleOutlined />}
          showIcon
          className="google-sheets-access-alert"
        />

        <div className="google-sheets-form-group">
          <Button
            type="primary"
            icon={<SearchOutlined />}
            onClick={handleFindSheets}
            size="large"
            className="google-sheets-find-button"
          >
            Find Sheets
          </Button>
        </div>

        <div className="google-sheets-form-group">
          <Text className="google-sheets-form-label">SELECT RANGE TYPE</Text>
          <Radio.Group
            value={rangeType}
            onChange={(e) => setRangeType(e.target.value)}
            className="google-sheets-range-type-group"
          >
            <Radio value="namedRange">Named Range</Radio>
            <Radio value="cellRange">Sheet and Cell Range</Radio>
          </Radio.Group>
        </div>

        {rangeType === "namedRange" ? (
          <div className="google-sheets-form-group">
            <Text className="google-sheets-form-label">NAMED RANGE</Text>
            <Select
              value={conn.named_range || undefined}
              onChange={(value) => onFieldChange("named_range", value)}
              placeholder="Select a named range"
              size="large"
              className="google-sheets-form-select"
              options={namedRanges}
              disabled={namedRanges.length === 0}
            />
            <Text type="secondary" className="google-sheets-form-hint">
              {namedRanges.length === 0
                ? "Click 'Find Sheets' to load available named ranges"
                : "Select a pre-defined named range from your spreadsheet"}
            </Text>
          </div>
        ) : (
          <>
            <div className="google-sheets-form-group">
              <Text className="google-sheets-form-label">SHEET NAME</Text>
              <Select
                value={conn.sheet_name || undefined}
                onChange={(value) => onFieldChange("sheet_name", value)}
                placeholder="Select a sheet"
                size="large"
                className="google-sheets-form-select"
                options={availableSheets}
                disabled={availableSheets.length === 0}
              />
              <Text type="secondary" className="google-sheets-form-hint">
                {availableSheets.length === 0
                  ? "Click 'Find Sheets' to load available sheets"
                  : "Select the sheet containing your data"}
              </Text>
            </div>

            <div className="google-sheets-form-group">
              <Text className="google-sheets-form-label">
                CELL RANGE <Text type="secondary">(optional)</Text>
              </Text>
              <Input
                value={conn.cell_range || ""}
                onChange={(e) => onFieldChange("cell_range", e.target.value)}
                placeholder="e.g., A1:Z100"
                size="large"
                className="google-sheets-form-input"
              />
              <Text type="secondary" className="google-sheets-form-hint">
                Specify cell range in A1 notation (e.g., A1:Z100). Leave empty to use entire sheet.
              </Text>
            </div>
          </>
        )}
      </Space>
    </div>
  );
};

export default GoogleSheetsConnectionForm;
