import axiosInstance from "./axiosInstance";

/**
 * Discover all sheets (tabs) in a Google Spreadsheet
 * @param {string} spreadsheetId - The Google Sheets spreadsheet ID
 * @param {string} secretRef - GCP Secret Manager reference for service account credentials
 * @returns {Promise<Array>} Array of sheet objects with name, row_count, column_count
 */
export const discoverGoogleSheets = async (batchConnectorId) => {
  try {
    const response = await axiosInstance.get(
      `/batch/sources/google-sheets/connectors/${batchConnectorId}/sheets`
    );
    return response.data.sheets || [];
  } catch (error) {
    console.error("Failed to discover Google Sheets:", error);
    throw new Error(
      error.response?.data?.message || 
      error.message || 
      "Failed to discover sheets from Google Spreadsheet"
    );
  }
};

/**
 * Discover columns in a specific sheet
 * @param {string} spreadsheetId - The Google Sheets spreadsheet ID
 * @param {string} sheetName - The name of the sheet/tab
 * @param {string} cellRange - Optional cell range (e.g., "A1:Z100")
 * @param {string} secretRef - GCP Secret Manager reference
 * @returns {Promise<Array>} Array of column objects with name, suggested_bq_type
 */
export const discoverGoogleSheetColumns = async (batchConnectorId, sheetName, _secretRef, cellRange = null) => {
  try {
    const response = await axiosInstance.get(
      `/batch/sources/google-sheets/connectors/${batchConnectorId}/sheets/${encodeURIComponent(sheetName)}/columns`,
      { params: { cell_range: cellRange || undefined } }
    );

    return response.data.columns || [];
  } catch (error) {
    console.error("Failed to discover Google Sheet columns:", error);
    throw new Error(
      error.response?.data?.message || 
      error.message || 
      "Failed to discover columns from Google Sheet"
    );
  }
};

/**
 * Extract data from Google Sheet and load to BigQuery
 * @param {string} tableConfigId - The table configuration ID
 * @param {string} loadType - "FULL_LOAD" or "INCREMENTAL"
 * @returns {Promise<Object>} Extraction result
 */
export const extractGoogleSheetData = async (tableConfigId, loadType = "FULL_LOAD") => {
  try {
    const response = await axiosInstance.post(
      `/batch/table-configs/${tableConfigId}/trigger`,
      { load_type: loadType }
    );

    return response.data;
  } catch (error) {
    console.error("Failed to extract Google Sheet data:", error);
    throw new Error(
      error.response?.data?.message || 
      error.message || 
      "Failed to extract data from Google Sheet"
    );
  }
};

/**
 * Validate Google Sheets connection
 * @param {string} spreadsheetId - The Google Sheets spreadsheet ID
 * @param {string} secretRef - GCP Secret Manager reference
 * @returns {Promise<Object>} Validation result with valid flag and message
 */
export const validateGoogleSheetsConnection = async (spreadsheetId, secretRef) => {
  try {
    const response = await axiosInstance.post("/batch/sources/google-sheets/validate", {
      name: "validation",
      spreadsheet_id: spreadsheetId,
      credential_ref: secretRef || null,
    });
    return response.data;
  } catch (error) {
    return {
      valid: false,
      message: error.message || "Failed to validate Google Sheets connection",
    };
  }
};
