// ── Batch Pipeline Selectors ───────────────────────────────────

// Navigation
export const selectBatchStep            = (s) => s.batchPipeline.currentStep;
export const selectIsConnectionOnlyMode = (s) => s.batchPipeline.isConnectionOnlyMode;
export const selectConnectionSource     = (s) => s.batchPipeline.connectionSource;

// Source type
export const selectSourceType = (s) => s.batchPipeline.sourceType;

// Connection configuration
export const selectBatchConnection     = (s) => s.batchPipeline.connection;
export const selectSaveConnIsValidated = (s) => s.batchPipeline.saveConnIsValidated;
export const selectSqsCredentials      = (s) => s.batchPipeline.sqsCredentials;

// Validation status
export const selectValidateStatus          = (s) => s.batchPipeline.validateStatus;
export const selectValidateMessage         = (s) => s.batchPipeline.validateMessage;
export const selectValidatePhase           = (s) => s.batchPipeline.validatePhase;
export const selectValidateJumpHostSummary = (s) => s.batchPipeline.validateJumpHostSummary;
export const selectValidateSqsStatus       = (s) => s.batchPipeline.validateSqsStatus;
export const selectValidateSqsMsg          = (s) => s.batchPipeline.validateSqsMessage;
export const selectValidateSqsArn          = (s) => s.batchPipeline.validateSqsQueueArn;
export const selectSaveConnStatus          = (s) => s.batchPipeline.saveConnStatus;

// Destination configuration
export const selectDestinations            = (s) => s.batchPipeline.destinations;
export const selectDestinationsStatus      = (s) => s.batchPipeline.destinationsStatus;
export const selectSelectedDestination     = (s) => s.batchPipeline.selectedDestination;
export const selectPatchDestinationStatus  = (s) => s.batchPipeline.patchDestinationStatus;
export const selectPatchDestinationMessage = (s) => s.batchPipeline.patchDestinationMessage;

// Table selection
export const selectTables         = (s) => s.batchPipeline.tables;
export const selectTablesStatus   = (s) => s.batchPipeline.tablesStatus;
export const selectSelectedTables = (s) => s.batchPipeline.selectedTables;
export const selectConflicts      = (s) => s.batchPipeline.conflicts;
export const selectConflictStatus = (s) => s.batchPipeline.conflictStatus;

// Job settings
export const selectJobSettings             = (s) => s.batchPipeline.jobSettings;
export const selectSchemaLoadTypes         = (s) => s.batchPipeline.schemaLoadTypes;
export const selectTableLoadTypes          = (s) => s.batchPipeline.tableLoadTypes;
export const selectSchemaScdTypes          = (s) => s.batchPipeline.schemaScdTypes;
export const selectTableScdTypes           = (s) => s.batchPipeline.tableScdTypes;
export const selectSchemaCronSchedules     = (s) => s.batchPipeline.schemaCronSchedules;
export const selectTableCronSchedules      = (s) => s.batchPipeline.tableCronSchedules;
export const selectSchemaTargetDatasets    = (s) => s.batchPipeline.schemaTargetDatasets;
export const selectSchemaUseSourceDatasets = (s) => s.batchPipeline.schemaUseSourceDatasets;
export const selectTableFilters            = (s) => s.batchPipeline.tableFilters;
export const selectTableExpectedDataSizes  = (s) => s.batchPipeline.tableExpectedDataSizes;

// Column configuration
export const selectColumns              = (s) => s.batchPipeline.columns;
export const selectColumnsStatus        = (s) => s.batchPipeline.columnsStatus;
export const selectColumnMeta           = (s) => s.batchPipeline.columnMeta;
export const selectValidateConfigStatus = (s) => s.batchPipeline.validateConfigStatus;
export const selectValidateConfigMsg    = (s) => s.batchPipeline.validateConfigMessage;
export const selectEnsureBqStatus       = (s) => s.batchPipeline.ensureBqStatus;

// Data quality rules
export const selectDqCatalog          = (s) => s.batchPipeline.dqCatalog;
export const selectDqCatalogStatus    = (s) => s.batchPipeline.dqCatalogStatus;
export const selectTableDqRules       = (s) => s.batchPipeline.tableDqRules;
export const selectRowDqRuleConfigs   = (s) => s.batchPipeline.rowDqRuleConfigs;
export const selectTableDqRuleConfigs = (s) => s.batchPipeline.tableDqRuleConfigs;

// Job creation and finalization
export const selectJobId              = (s) => s.batchPipeline.jobId;
export const selectDagIdPrefix        = (s) => s.batchPipeline.dagIdPrefix;
export const selectConfirmStep        = (s) => s.batchPipeline.confirmStep;
export const selectConfirmStatus      = (s) => s.batchPipeline.confirmStatus;
export const selectConfirmMessage     = (s) => s.batchPipeline.confirmMessage;
export const selectColumnsSaveStatus  = (s) => s.batchPipeline.columnsSaveStatus;
export const selectColumnsSaveMessage = (s) => s.batchPipeline.columnsSaveMessage;
export const selectFinalizeStatus     = (s) => s.batchPipeline.finalizeStatus;
export const selectFinalizeMessage    = (s) => s.batchPipeline.finalizeMessage;
export const selectDagGenStatus       = (s) => s.batchPipeline.dagGenStatus;
export const selectDagGenMessage      = (s) => s.batchPipeline.dagGenMessage;
export const selectDagIds             = (s) => s.batchPipeline.dagIds;
export const selectSavedPipelineId    = (s) => s.batchPipeline.savedPipelineId;
export const selectDagUrls            = (s) => s.batchPipeline.dagUrls;
