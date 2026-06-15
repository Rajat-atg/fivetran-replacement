// ── Centralized Selector Exports ───────────────────────────────

export * from "./dashboardSelectors";
export * from "./environmentSelectors";
export * from "./authSelectors";

// Pipeline selectors (streaming)
export * from "./pipelineSelectors";

// Batch selectors - export with specific names to avoid conflicts
export {
  // Navigation
  selectBatchStep,
  selectIsConnectionOnlyMode,
  selectConnectionSource,
  
  // Source type (renamed to avoid conflict with streaming)
  selectSourceType as selectBatchSourceType,
  
  // Connection configuration
  selectBatchConnection,
  selectSaveConnIsValidated,
  selectSqsCredentials,
  
  // Validation status
  selectValidateStatus,
  selectValidateMessage,
  selectValidatePhase,
  selectValidateJumpHostSummary,
  selectValidateSqsStatus,
  selectValidateSqsMsg,
  selectValidateSqsArn,
  selectSaveConnStatus,
  
  // Destination configuration
  selectDestinations,
  selectDestinationsStatus,
  selectSelectedDestination,
  selectPatchDestinationStatus,
  selectPatchDestinationMessage,
  
  // Table selection
  selectTables,
  selectTablesStatus,
  selectSelectedTables,
  selectConflicts,
  selectConflictStatus,
  
  // Job settings
  selectJobSettings,
  selectSchemaLoadTypes,
  selectTableLoadTypes,
  selectSchemaScdTypes,
  selectTableScdTypes,
  selectSchemaCronSchedules,
  selectTableCronSchedules,
  selectSchemaTargetDatasets,
  selectSchemaUseSourceDatasets,
  selectTableFilters,
  selectTableExpectedDataSizes,
  
  // Column configuration
  selectColumns,
  selectColumnsStatus,
  selectColumnMeta,
  selectValidateConfigStatus,
  selectValidateConfigMsg,
  selectEnsureBqStatus,
  
  // Data quality rules
  selectDqCatalog,
  selectDqCatalogStatus,
  selectTableDqRules,
  selectRowDqRuleConfigs,
  selectTableDqRuleConfigs,
  
  // Job creation and finalization
  selectJobId,
  selectDagIdPrefix,
  selectConfirmStep,
  selectConfirmStatus,
  selectConfirmMessage,
  selectColumnsSaveStatus,
  selectColumnsSaveMessage,
  selectFinalizeStatus,
  selectFinalizeMessage,
  selectDagGenStatus,
  selectDagGenMessage,
  selectDagIds,
  selectSavedPipelineId,
  selectDagUrls,
} from "./batchSelectors";
