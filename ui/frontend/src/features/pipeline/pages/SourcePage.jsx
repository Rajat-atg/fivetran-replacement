// import { useRef, useState, useEffect, useMemo } from "react";
// import { useNavigate, useLocation } from "react-router-dom";
// import { useDispatch, useSelector } from "react-redux";
// import { Switch, message } from "antd";
// import {
//   updateSourceConfig, setSourceTestStatus, setCurrentStep,
//   selectSourceType, selectSourceConfig, selectSourceTestStatus, selectSourceTestMsg,
//   selectEditMode, selectEditDeploymentId, selectEditBucketName,
// } from "../pipelineSlice";
// import { ROUTES, AWS_REGIONS, STORAGE_KEYS } from "@/utils/constants";
// import { listPlatformConfig } from "@/services/platformConfigApi";
// import { createStreamingSource, getStreamingSources, validateStreamingConnector, validateStreamingSource } from "@/services/streamingApi";
// import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
// import { selectCurrentEnvironment } from "@/store/selectors";
// import { streamingSourceName } from "@/utils/logicalNames";
// import { AppButton, AppInput } from "@/components/ui";
// import PipelineStepBar from "../components/PipelineStepBar";
// import ConnectionStatus from "../components/ConnectionStatus";
// import "./SourcePage.css";

// /* ── AWS Logo ──────────────────────────────────────────────── */
// const AwsLogo = () => (
//   <svg viewBox="0 0 60 36" width="40" height="24" fill="none">
//     <path d="M17.2 13.8c0 .7.07 1.3.22 1.73.16.44.37.9.7 1.4a.86.86 0 01.13.44c0 .2-.12.4-.38.6l-1.25.84a.97.97 0 01-.52.17c-.2 0-.4-.1-.6-.28a6.2 6.2 0 01-.71-.93 15.4 15.4 0 01-.61-1.17c-1.54 1.82-3.47 2.73-5.8 2.73-1.66 0-2.98-.47-3.95-1.42-.97-.95-1.46-2.21-1.46-3.78 0-1.67.59-3.02 1.78-4.06C6.16 9.1 7.77 8.57 9.83 8.57c.66 0 1.34.06 2.05.16.72.1 1.45.27 2.22.46V7.74c0-1.47-.31-2.5-.92-3.1-.62-.6-1.67-.89-3.15-.89-.67 0-1.37.08-2.08.25-.72.17-1.41.4-2.09.67a5.6 5.6 0 01-.68.25.87.87 0 01-.31.05c-.27 0-.4-.2-.4-.6v-.95c0-.31.04-.54.14-.68a1.44 1.44 0 01.54-.39c.68-.35 1.5-.64 2.44-.87.94-.25 1.95-.37 3.01-.37 2.3 0 3.97.52 5.04 1.57 1.06 1.04 1.59 2.62 1.59 4.75v6.27zm-8.01 3c.64 0 1.29-.11 1.98-.35.69-.23 1.31-.65 1.82-1.23.31-.37.54-.77.65-1.23.12-.46.18-1.02.18-1.67V11.5a16.6 16.6 0 00-1.78-.33 14.6 14.6 0 00-1.82-.11c-1.3 0-2.24.25-2.88.77-.63.52-.94 1.25-.94 2.2 0 .9.23 1.57.7 2.04.46.48 1.12.71 2.09.71zm15.55 2.1c-.35 0-.58-.06-.74-.19-.15-.12-.29-.39-.41-.76L20.07 5.13a3.45 3.45 0 01-.18-.8c0-.31.16-.47.47-.47h1.88c.37 0 .62.06.75.2.16.11.27.39.38.76l3.02 11.9 2.8-11.9c.1-.38.21-.65.37-.76a1.4 1.4 0 01.78-.2h1.53c.37 0 .62.06.78.2.15.12.29.38.37.76l2.84 12.05 3.12-12.05c.11-.38.25-.65.38-.76a1.4 1.4 0 01.75-.2h1.78c.31 0 .48.15.48.47 0 .1-.02.2-.04.31a2.76 2.76 0 01-.14.5L36.1 18.95c-.11.39-.25.65-.4.77-.16.13-.4.19-.76.19h-1.65c-.37 0-.62-.06-.77-.19-.16-.14-.3-.4-.37-.78l-2.78-11.6-2.77 11.58c-.1.39-.21.65-.37.78-.15.13-.42.19-.77.19h-1.65zm23.27.44c-1 0-2-.11-2.98-.35-.98-.23-1.75-.49-2.27-.76-.31-.18-.53-.37-.6-.55a1.37 1.37 0 01-.1-.53V17.2c0-.4.15-.6.44-.6.12 0 .23.02.35.06.11.04.28.11.47.19.65.29 1.37.52 2.13.68.77.16 1.53.23 2.3.23 1.22 0 2.17-.21 2.82-.64.65-.42 1-.1 1-.83 0-.54-.18-1-.54-1.34-.35-.36-1-.68-1.94-.98l-2.8-.87c-1.41-.44-2.46-1.1-3.11-1.97a4.72 4.72 0 01-.98-2.88c0-.83.18-1.57.53-2.2.36-.64.83-1.2 1.42-1.65.6-.46 1.28-.8 2.05-1.04.78-.23 1.6-.35 2.46-.35.43 0 .87.02 1.3.08.44.06.84.14 1.23.21.39.1.75.2 1.1.31.35.12.62.23.81.35.27.16.47.33.57.51.11.17.17.38.17.61v.9c0 .41-.16.62-.45.62-.15 0-.38-.06-.72-.23a8.82 8.82 0 00-3.66-.75c-1.1 0-1.97.17-2.57.54-.6.36-.91.9-.91 1.66 0 .54.19 1 .57 1.36.38.37 1.1.74 2.13 1.06l2.74.87c1.4.44 2.4 1.06 3 1.85.59.8.88 1.7.88 2.7 0 .85-.17 1.62-.52 2.29a5.38 5.38 0 01-1.44 1.74c-.62.49-1.36.85-2.2 1.1-.88.27-1.83.4-2.84.4z" fill="#FF9900"/>
//   </svg>
// );

// const buildSqsQueueUrl = ({ region, account_id, queue_name }) => {
//   const trimmedRegion = (region || "").trim();
//   const trimmedAccountId = (account_id || "").trim();
//   const trimmedQueueName = (queue_name || "").trim();

//   if (!trimmedRegion || !trimmedAccountId || !trimmedQueueName) {
//     return "";
//   }

//   return `https://sqs.${trimmedRegion}.amazonaws.com/${trimmedAccountId}/${trimmedQueueName}`;
// };

// const getResolvedQueueUrl = (config) => {
//   if (config.use_queue_url) {
//     return (config.queue_url || "").trim();
//   }

//   return buildSqsQueueUrl(config);
// };

// const getStreamingOidcRoleArnFromPlatformConfig = (items = []) => {
//   const configByKey = new Map(
//     items.map((item) => [item.config_key, (item.config_value || "").trim()])
//   );

//   return (
//     configByKey.get("streaming-sqs-aws-oidc-role-arn") ||
//     configByKey.get("streaming_sqs_aws_oidc_role_arn") ||
//     configByKey.get("aws_oidc_role_arn") ||
//     ""
//   );
// };

// const LOGICAL_NAME_HINT = "Auto-updates as details change using <Env> <Cloud> <Source type> <Source name>. You can edit it anytime.";

// /* ── Source Page ───────────────────────────────────────────── */
// const SourcePage = () => {
//   const dispatch = useDispatch();
//   const navigate = useNavigate();
//   const location = useLocation();

//   const sourceType    = useSelector(selectSourceType);
//   const sourceConfig  = useSelector(selectSourceConfig);
//   const testStatus    = useSelector(selectSourceTestStatus);
//   const testMessage   = useSelector(selectSourceTestMsg);

//   // Edit mode selectors
//   const editMode        = useSelector(selectEditMode);
//   const editDeploymentId = useSelector(selectEditDeploymentId);
//   const editBucketName   = useSelector(selectEditBucketName);
//   const currentEnvironment = useSelector(selectCurrentEnvironment);
  
//   // Check if we're in standalone mode (creating source without pipeline wizard)
//   const searchParams = new URLSearchParams(location.search);
//   const isStandalone = searchParams.get("mode") === "standalone";
  
//   const oidcRoleArnPrefillAttempted = useRef(false);
//   const awsOidcRoleArnRef = useRef(sourceConfig.aws_oidc_role_arn || "");
//   const previousAutoSourceName = useRef("");
//   const [savedSources, setSavedSources] = useState([]);
//   const [sourcesLoading, setSourcesLoading] = useState(false);

//   const update = (key, value) => dispatch(updateSourceConfig({ [key]: value }));
//   const authMethod = sourceConfig.auth_method || "oidc";

//   const autoSourceName = useMemo(() => {
//     const resolvedQueueUrl = getResolvedQueueUrl(sourceConfig);
//     return streamingSourceName({
//       environment: currentEnvironment,
//       queueUrl: resolvedQueueUrl,
//       queueName: sourceConfig.queue_name,
//     });
//   }, [currentEnvironment, sourceConfig]);

//   useEffect(() => {
//     if (sourceConfig.connector_id || !autoSourceName) {
//       return;
//     }

//     const currentName = (sourceConfig.name || "").trim();
//     const previousName = previousAutoSourceName.current;
//     if ((!currentName || currentName === previousName) && currentName !== autoSourceName) {
//       previousAutoSourceName.current = autoSourceName;
//       dispatch(updateSourceConfig({ name: autoSourceName }));
//     }
//   }, [autoSourceName, dispatch, sourceConfig.connector_id, sourceConfig.name]);

//   useEffect(() => {
//     awsOidcRoleArnRef.current = sourceConfig.aws_oidc_role_arn || "";
//   }, [sourceConfig.aws_oidc_role_arn]);

//   useEffect(() => {
//     if (oidcRoleArnPrefillAttempted.current) {
//       return;
//     }

//     oidcRoleArnPrefillAttempted.current = true;

//     if (awsOidcRoleArnRef.current.trim()) {
//       return;
//     }

//     let cancelled = false;

//     const prefillStreamingOidcRoleArn = async () => {
//       try {
//         const data = await listPlatformConfig();
//         if (cancelled) {
//           return;
//         }

//         const roleArn = getStreamingOidcRoleArnFromPlatformConfig(data.items || []);
//         if (roleArn && !awsOidcRoleArnRef.current.trim()) {
//           dispatch(updateSourceConfig({ aws_oidc_role_arn: roleArn }));
//         }
//       } catch {
//         // Silently fail - not critical
//       }
//     };

//     prefillStreamingOidcRoleArn();

//     return () => {
//       cancelled = true;
//     };
//   }, [dispatch]);

//   useEffect(() => {
//     const envId = getCurrentEnvironmentId();
//     if (!envId) {
//       return;
//     }

//     let cancelled = false;
//     setSourcesLoading(true);
//     getStreamingSources(envId)
//       .then((data) => {
//         if (!cancelled) {
//           setSavedSources(data.sources || []);
//         }
//       })
//       .catch(() => {
//         if (!cancelled) {
//           setSavedSources([]);
//         }
//       })
//       .finally(() => {
//         if (!cancelled) {
//           setSourcesLoading(false);
//         }
//       });

//     return () => {
//       cancelled = true;
//     };
//   }, []);

//   const applySavedSource = (connectorId) => {
//     const source = savedSources.find((item) => item.connector_id === connectorId);
//     if (!source) {
//       return;
//     }

//     dispatch(updateSourceConfig({
//       connector_id: source.connector_id,
//       name: source.name || "",
//       auth_method: source.auth_method || "oidc",
//       aws_oidc_role_arn: source.aws_oidc_role_arn || "",
//       region: source.aws_region || "",
//       queue_url: source.queue_url || "",
//       use_queue_url: true,
//     }));
//     dispatch(setSourceTestStatus({
//       status: source.is_validated ? "success" : "created",
//       message: source.is_validated
//         ? "Selected saved source."
//         : "Selected saved source. Connection will be validated during deployment.",
//     }));
//   };

//   const handleTestConnection = async () => {
//     const {
//       auth_method,
//       aws_oidc_role_arn,
//       aws_access_key_id,
//       aws_secret_access_key,
//       region,
//       queue_url,
//       queue_name,
//       account_id,
//       use_queue_url,
//     } = sourceConfig;
//     const resolvedQueueUrl = getResolvedQueueUrl({
//       region,
//       queue_url,
//       queue_name,
//       account_id,
//       use_queue_url,
//     });
//     const hasQueue = !!resolvedQueueUrl;

//     const missingAuth =
//       (auth_method || "oidc") === "oidc"
//         ? false
//         : (!aws_access_key_id || !aws_secret_access_key);

//     if (missingAuth || !region || !hasQueue) {
//       dispatch(setSourceTestStatus({ status: "error", message: "Missing required fields." }));
//       return;
//     }

//     dispatch(setSourceTestStatus({ status: "testing" }));

//     try {
//       if (sourceConfig.connector_id) {
//         const res = await validateStreamingConnector(sourceConfig.connector_id);
//         setSavedSources((prev) => prev.map((source) => (
//           source.connector_id === sourceConfig.connector_id
//             ? { ...source, is_validated: true }
//             : source
//         )));
//         dispatch(setSourceTestStatus({
//           status: "success",
//           message: `SQS GetQueueAttributes → 200 OK • ${res.queue_arn || resolvedQueueUrl}`,
//         }));
//         return;
//       }

//       const payload = {
//         connector_type: "aws_sqs_source",
//         auth_method: auth_method || "oidc",
//         aws_region: region,
//         ...((auth_method || "oidc") === "oidc"
//           ? ((aws_oidc_role_arn || "").trim()
//             ? { aws_oidc_role_arn: aws_oidc_role_arn.trim() }
//             : {})
//           : {
//             access_key_id: aws_access_key_id,      // ← was aws_access_key_id
//             secret_access_key: aws_secret_access_key, // ← was aws_secret_access_key
//           }),
//         queue_url: resolvedQueueUrl,
//       };

//       const res = await validateStreamingSource(payload);

//       if (!use_queue_url) {
//         dispatch(updateSourceConfig({ queue_url: resolvedQueueUrl }));
//       }

//       dispatch(setSourceTestStatus({
//         status: "success",
//         message: `SQS GetQueueAttributes → 200 OK • ${res.queue_arn || resolvedQueueUrl}`,
//       }));
//     } catch (err) {
//       dispatch(setSourceTestStatus({ status: "error", message: err.message }));
//     }
//   };

//   const handleContinue = async () => {
//     try {
//       const {
//         auth_method,
//         aws_oidc_role_arn,
//         aws_access_key_id,
//         aws_secret_access_key,
//         region,
//         queue_url,
//         queue_name,
//         account_id,
//         use_queue_url,
//       } = sourceConfig;

//       // Detailed validation with specific error messages (trim whitespace)
//       const missingFields = [];
      
//       if (!(region || "").trim()) {
//         missingFields.push("AWS Region");
//       }
//       if (use_queue_url) {
//         if (!(queue_url || "").trim()) {
//           missingFields.push("Queue URL");
//         }
//       } else {
//         if (!(queue_name || "").trim()) {
//           missingFields.push("Queue Name");
//         }
//         if (!(account_id || "").trim()) {
//           missingFields.push("Account ID");
//         }
//       }

//       if ((auth_method || "oidc") !== "oidc") {
//         if (!(aws_access_key_id || "").trim()) {
//           missingFields.push("Access Key ID");
//         }
//         if (!(aws_secret_access_key || "").trim()) {
//           missingFields.push("Secret Access Key");
//         }
//       }

//       if (missingFields.length > 0) {
//         const fieldsList = missingFields.join(", ");
//         dispatch(setSourceTestStatus({ 
//           status: "error", 
//           message: `Please provide: ${fieldsList}` 
//         }));
//         return;
//       }

//       const envId = getCurrentEnvironmentId();
//       if (!envId) {
//         dispatch(setSourceTestStatus({ 
//           status: "error", 
//           message: "No environment selected. Please select an environment from the header." 
//         }));
//         return;
//       }

//       const finalQueueUrl = getResolvedQueueUrl({
//         region,
//         queue_url,
//         queue_name,
//         account_id,
//         use_queue_url,
//       });

//       const sourceName = (sourceConfig.name || "").trim() || streamingSourceName({
//         environment: currentEnvironment,
//         queueUrl: finalQueueUrl,
//         queueName: sourceConfig.queue_name,
//       });
//       const payload = {
//         env_id: envId,
//         name: sourceName,
//         source_type: "aws_sqs",
//         queue_url: finalQueueUrl,
//         aws_region: region.trim(),
//         auth_method: auth_method || "oidc",
//         ...((auth_method || "oidc") === "oidc"
//           ? ((aws_oidc_role_arn || "").trim()
//             ? { aws_oidc_role_arn: aws_oidc_role_arn.trim() }
//             : {})
//           : {
//             aws_access_key_secret_id: aws_access_key_id.trim(),
//             aws_secret_key_secret_id: aws_secret_access_key.trim(),
//           }),
//         created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
//         is_validated: testStatus === "success",
//       };

//       const savedSource = await createStreamingSource(payload);

//       dispatch(updateSourceConfig({
//         connector_id: savedSource.connector_id,
//         name: savedSource.name || sourceName,
//         queue_url: finalQueueUrl,
//         aws_oidc_role_arn: savedSource.aws_oidc_role_arn || aws_oidc_role_arn || "",
//       }));
      
//       dispatch(setSourceTestStatus({
//         status: testStatus === "success" ? "success" : "created",
//         message: testStatus === "success"
//           ? "Source saved and validated."
//           : "Source saved. Connection will be validated during deployment.",
//       }));
      
//       // Navigate based on mode
//       if (isStandalone) {
//         // In standalone mode, show success message and return to sources page
//         message.success("Source created successfully!");
//         navigate(ROUTES.STREAMING_SOURCES);
//       } else {
//         // In pipeline wizard mode, continue to sink page
//         dispatch(setCurrentStep("sink"));
//         navigate(ROUTES.SINK);
//       }
//     } catch (err) {
//       const errorDetail = err.response?.data?.detail;
//       let errorMessage = "Failed to create source";
      
//       if (typeof errorDetail === "string") {
//         errorMessage = errorDetail;
//       } else if (errorDetail && typeof errorDetail === "object") {
//         // Handle validation errors from FastAPI
//         if (Array.isArray(errorDetail)) {
//           const fieldErrors = errorDetail.map(e => `${e.loc?.join('.')}: ${e.msg}`).join("; ");
//           errorMessage = fieldErrors || errorMessage;
//         } else {
//           errorMessage = errorDetail.message || JSON.stringify(errorDetail);
//         }
//       } else if (err.message) {
//         errorMessage = err.message;
//       }
      
//       dispatch(setSourceTestStatus({ 
//         status: "error", 
//         message: errorMessage
//       }));
//     }
//   };

//   return (
//     <div className="pipeline-page">
//       {/* Only show pipeline stepper in wizard mode */}
//       {!isStandalone && <PipelineStepBar currentStep="source" />}

//       {/* ── Edit Mode Banner ──────────────────────────────── */}
//       {editMode && (
//         <div className="pipeline-edit-banner">
//           <span className="pipeline-edit-banner-icon">✏️</span>
//           <div>
//             <span className="pipeline-edit-banner-label">Edit Mode</span>
//             <span className="pipeline-edit-banner-text">
//               {" "}— Modifying deployment{" "}
//               <span className="pipeline-edit-banner-code">{editDeploymentId}</span>
//             </span>
//           </div>
//           {editBucketName && (
//             <div className="source-page-edit-bucket-lock">
//               <span className="source-page-edit-bucket-lock-label">🪣 Bucket locked:</span>
//               <span className="source-page-edit-bucket-lock-value">{editBucketName}</span>
//             </div>
//           )}
//         </div>
//       )}

//       <div className="pipeline-header">
//         <h2 className="pipeline-title">
//           {editMode ? "Edit Source Configuration" : isStandalone ? "Create New Source" : "Source Configuration"}
//         </h2>
//         <p className="pipeline-subtitle">
//           {editMode
//             ? "Update your source credentials. For security, the Secret Access Key must be re-entered."
//             : isStandalone
//             ? "Configure your data source credentials. This source will be saved and can be used in multiple pipelines."
//             : "Select your data source type and provide the required credentials."}
//         </p>
//       </div>

//       {/* SQS Config */}
//       {sourceType === "sqs" && (
//         <div className="pipeline-config-card">
//           <div className="pipeline-card-header">
//             <div className="pipeline-card-logo">
//               <AwsLogo />
//             </div>
//             <div>
//               <div className="pipeline-card-title">Amazon SQS Credentials</div>
//               <div className="pipeline-card-description">
//                 {(authMethod === "oidc")
//                   ? "Use AWS role assumption through OIDC federation"
//                   : "IAM user must have SQS:GetQueueAttributes permission"}
//               </div>
//             </div>
//           </div>

//           {/* Only show "Choose Existing Source" in pipeline wizard mode, not in standalone mode */}
//           {!isStandalone && savedSources.length > 0 && (
//             <AppInput
//               label="Choose Existing Source"
//               type="select"
//               placeholder={sourcesLoading ? "Loading saved sources..." : "Select a saved SQS source"}
//               value={sourceConfig.connector_id || undefined}
//               onChange={applySavedSource}
//               options={savedSources.map((source) => ({
//                 value: source.connector_id,
//                 label: `${source.name} (${source.aws_region || "region unknown"})`,
//               }))}
//               tooltip="Optional. Select an existing streaming source, then continue or edit the fields below."
//             />
//           )}

//           <AppInput
//             label="Logical Source Name"
//             placeholder="Auto: Dev AWS SQS Orders Queue"
//             value={sourceConfig.name}
//             onChange={(v) => update("name", v)}
//             hint={LOGICAL_NAME_HINT}
//             tooltip="Human-readable name shown in saved sources, review, and deployment history"
//           />

//           <div className="pipeline-auth-section">
//             <div className="pipeline-auth-label">
//               Authentication Method
//             </div>
//             <div className="pipeline-auth-options">
//               {[
//                 { value: "oidc", label: "OIDC Auth" },
//                 { value: "access_key", label: "Access Key / Secret Key" },
//               ].map((option) => {
//                 const active = authMethod === option.value;
//                 return (
//                   <button
//                     key={option.value}
//                     type="button"
//                     onClick={() => update("auth_method", option.value)}
//                     className={`pipeline-auth-option ${active ? "active" : ""}`}
//                   >
//                     {option.label}
//                   </button>
//                 );
//               })}
//             </div>
//           </div>

//           {authMethod === "oidc" ? (
//             <AppInput
//               label="AWS OIDC Role ARN Override"
//               placeholder="arn:aws:iam::123456789012:role/your-oidc-role"
//               value={sourceConfig.aws_oidc_role_arn}
//               onChange={(v) => update("aws_oidc_role_arn", v)}
//               monospace
//               tooltip="Optional. Leave blank to use streaming-sqs-aws-oidc-role-arn from platform_config."
//             />
//           ) : (
//             <>
//               <div className="source-page-grid-2col">
//                 <AppInput
//                   label="Access Key ID"
//                   required
//                   placeholder="AKIAIOSFODNN7EXAMPLE"
//                   value={sourceConfig.aws_access_key_id}
//                   onChange={(v) => update("aws_access_key_id", v)}
//                   monospace
//                   tooltip="IAM user access key with SQS:GetQueueAttributes permission"
//                 />
//                 <AppInput
//                   label={
//                     editMode
//                       ? "Secret Access Key (required to re-test)"
//                       : "Secret Access Key"
//                   }
//                   required
//                   type="password"
//                   placeholder={editMode ? "Enter secret key to verify changes" : "Your secret access key"}
//                   value={sourceConfig.aws_secret_access_key}
//                   onChange={(v) => update("aws_secret_access_key", v)}
//                   monospace
//                   tooltip={editMode ? "For security, the secret key is never stored in the UI. Please re-enter it." : undefined}
//                 />
//               </div>

//               {editMode && (
//                 <div className="pipeline-warning-notice">
//                   <span className="pipeline-warning-notice-icon">⚠</span>
//                   Secret Access Key is never pre-filled for security. Please re-enter it to test the connection.
//                 </div>
//               )}
//             </>
//           )}

//           <AppInput
//             label="AWS Region"
//             required
//             type="select"
//             placeholder="Select region"
//             options={AWS_REGIONS.map((r) => ({ value: r, label: r }))}
//             value={sourceConfig.region || undefined}
//             onChange={(v) => update("region", v)}
//             tooltip="AWS region where the SQS queue is hosted"
//           />

//           {/* Queue URL toggle */}
//           <div className="pipeline-divider">
//             <div className="source-page-auth-toggle">
//               <span className="source-page-auth-toggle-label">Use Queue URL directly</span>
//               <Switch
//                 checked={sourceConfig.use_queue_url}
//                 onChange={(v) => update("use_queue_url", v)}
//                 size="small"
//               />
//               {!sourceConfig.use_queue_url && (
//                 <span className="source-page-auth-toggle-hint">
//                   URL will be derived: https://sqs.{"{region}"}.amazonaws.com/{"{account_id}"}/{"{queue_name}"}
//                 </span>
//               )}
//             </div>

//             {sourceConfig.use_queue_url && (
//               <AppInput
//                 label="Queue URL"
//                 required
//                 placeholder="https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
//                 value={sourceConfig.queue_url}
//                 onChange={(v) => update("queue_url", v)}
//                 monospace
//                 tooltip="Full SQS queue URL (recommended)"
//               />
//             )}

//             {!sourceConfig.use_queue_url && (
//               <>
//                 <div className="source-page-grid-2col">
//                   <AppInput
//                     label="AWS Account ID"
//                     required
//                     placeholder="123456789012"
//                     value={sourceConfig.account_id}
//                     onChange={(v) => update("account_id", v)}
//                     monospace
//                     tooltip="12-digit AWS account ID that owns the SQS queue"
//                   />
//                   <AppInput
//                     label="Queue Name"
//                     required
//                     placeholder="my-queue"
//                     value={sourceConfig.queue_name}
//                     onChange={(v) => update("queue_name", v)}
//                     monospace
//                     tooltip="SQS queue name, without the account or region portion"
//                   />
//                 </div>
//                 <div className="pipeline-url-preview">
//                   {buildSqsQueueUrl(sourceConfig) ||
//                     `https://sqs.${sourceConfig.region || "{region}"}.amazonaws.com/${sourceConfig.account_id || "{account_id}"}/${sourceConfig.queue_name || "{queue_name}"}`}
//                 </div>
//               </>
//             )}
//           </div>

//           {/* Test Connection */}
//           <div className="pipeline-test-section">
//             <AppButton
//               variant="secondary"
//               onClick={handleTestConnection}
//               loading={testStatus === "testing"}
//               size="small"
//             >
//               Test Connection
//             </AppButton>
//             <span className="pipeline-test-hint">via SQS GetQueueAttributes API</span>
//           </div>

//           <ConnectionStatus status={testStatus} message={testMessage} />
//         </div>
//       )}

//       {/* Navigation */}
//       <div className="pipeline-actions">
//         <AppButton
//           variant="secondary"
//           onClick={() => {
//             if (isStandalone) {
//               navigate(ROUTES.STREAMING_SOURCES);
//             } else {
//               navigate(ROUTES.CONNECTOR_SELECT);
//             }
//           }}
//         >
//           ← Back
//         </AppButton>
//         <AppButton
//           variant="primary"
//           onClick={handleContinue}
//           fullWidth
//         >
//           {editMode 
//             ? "Continue to Edit Sink →" 
//             : isStandalone 
//             ? "Save Source" 
//             : "Continue to Sink →"}
//         </AppButton>
//       </div>

//       {testStatus !== "success" && !isStandalone && (
//         <p className="pipeline-action-hint">
//           You can continue without testing. The connection will be validated during deployment.
//         </p>
//       )}
//     </div>
//   );
// };

// export default SourcePage;

import { useRef, useState, useEffect, useMemo } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import {
  Form, Input, Select, Switch, Button, Tooltip, message as antMessage, Row, Col,
} from "antd";
import { InfoCircleOutlined, ThunderboltOutlined } from "@ant-design/icons";
import {
  updateSourceConfig, setSourceTestStatus, setCurrentStep,
  selectSourceType, selectSourceConfig, selectSourceTestStatus, selectSourceTestMsg,
  selectEditMode, selectEditDeploymentId, selectEditBucketName,
} from "../pipelineSlice";
import { ROUTES, AWS_REGIONS, STORAGE_KEYS } from "@/utils/constants";
import { listPlatformConfig } from "@/services/platformConfigApi";
import {
  createStreamingSource, getStreamingSources,
  validateStreamingConnector, validateStreamingSource,
} from "@/services/streamingApi";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { selectCurrentEnvironment } from "@/store/selectors";
import { streamingSourceName } from "@/utils/logicalNames";
import { AppButton } from "@/components/ui";
import PipelineStepBar from "../components/PipelineStepBar";
import ConnectionStatus from "../components/ConnectionStatus";
import PipelineHeader from "../components/PipelineHeader";
import "./SourcePage.css";

/* ── AWS Logo ──────────────────────────────────────────────── */
const AwsLogo = () => (
  <svg viewBox="0 0 60 36" width="40" height="24" fill="none">
    <path d="M17.2 13.8c0 .7.07 1.3.22 1.73.16.44.37.9.7 1.4a.86.86 0 01.13.44c0 .2-.12.4-.38.6l-1.25.84a.97.97 0 01-.52.17c-.2 0-.4-.1-.6-.28a6.2 6.2 0 01-.71-.93 15.4 15.4 0 01-.61-1.17c-1.54 1.82-3.47 2.73-5.8 2.73-1.66 0-2.98-.47-3.95-1.42-.97-.95-1.46-2.21-1.46-3.78 0-1.67.59-3.02 1.78-4.06C6.16 9.1 7.77 8.57 9.83 8.57c.66 0 1.34.06 2.05.16.72.1 1.45.27 2.22.46V7.74c0-1.47-.31-2.5-.92-3.1-.62-.6-1.67-.89-3.15-.89-.67 0-1.37.08-2.08.25-.72.17-1.41.4-2.09.67a5.6 5.6 0 01-.68.25.87.87 0 01-.31.05c-.27 0-.4-.2-.4-.6v-.95c0-.31.04-.54.14-.68a1.44 1.44 0 01.54-.39c.68-.35 1.5-.64 2.44-.87.94-.25 1.95-.37 3.01-.37 2.3 0 3.97.52 5.04 1.57 1.06 1.04 1.59 2.62 1.59 4.75v6.27zm-8.01 3c.64 0 1.29-.11 1.98-.35.69-.23 1.31-.65 1.82-1.23.31-.37.54-.77.65-1.23.12-.46.18-1.02.18-1.67V11.5a16.6 16.6 0 00-1.78-.33 14.6 14.6 0 00-1.82-.11c-1.3 0-2.24.25-2.88.77-.63.52-.94 1.25-.94 2.2 0 .9.23 1.57.7 2.04.46.48 1.12.71 2.09.71zm15.55 2.1c-.35 0-.58-.06-.74-.19-.15-.12-.29-.39-.41-.76L20.07 5.13a3.45 3.45 0 01-.18-.8c0-.31.16-.47.47-.47h1.88c.37 0 .62.06.75.2.16.11.27.39.38.76l3.02 11.9 2.8-11.9c.1-.38.21-.65.37-.76a1.4 1.4 0 01.78-.2h1.53c.37 0 .62.06.78.2.15.12.29.38.37.76l2.84 12.05 3.12-12.05c.11-.38.25-.65.38-.76a1.4 1.4 0 01.75-.2h1.78c.31 0 .48.15.48.47 0 .1-.02.2-.04.31a2.76 2.76 0 01-.14.5L36.1 18.95c-.11.39-.25.65-.4.77-.16.13-.4.19-.76.19h-1.65c-.37 0-.62-.06-.77-.19-.16-.14-.3-.4-.37-.78l-2.78-11.6-2.77 11.58c-.1.39-.21.65-.37.78-.15.13-.42.19-.77.19h-1.65zm23.27.44c-1 0-2-.11-2.98-.35-.98-.23-1.75-.49-2.27-.76-.31-.18-.53-.37-.6-.55a1.37 1.37 0 01-.1-.53V17.2c0-.4.15-.6.44-.6.12 0 .23.02.35.06.11.04.28.11.47.19.65.29 1.37.52 2.13.68.77.16 1.53.23 2.3.23 1.22 0 2.17-.21 2.82-.64.65-.42 1-.1 1-.83 0-.54-.18-1-.54-1.34-.35-.36-1-.68-1.94-.98l-2.8-.87c-1.41-.44-2.46-1.1-3.11-1.97a4.72 4.72 0 01-.98-2.88c0-.83.18-1.57.53-2.2.36-.64.83-1.2 1.42-1.65.6-.46 1.28-.8 2.05-1.04.78-.23 1.6-.35 2.46-.35.43 0 .87.02 1.3.08.44.06.84.14 1.23.21.39.1.75.2 1.1.31.35.12.62.23.81.35.27.16.47.33.57.51.11.17.17.38.17.61v.9c0 .41-.16.62-.45.62-.15 0-.38-.06-.72-.23a8.82 8.82 0 00-3.66-.75c-1.1 0-1.97.17-2.57.54-.6.36-.91.9-.91 1.66 0 .54.19 1 .57 1.36.38.37 1.1.74 2.13 1.06l2.74.87c1.4.44 2.4 1.06 3 1.85.59.8.88 1.7.88 2.7 0 .85-.17 1.62-.52 2.29a5.38 5.38 0 01-1.44 1.74c-.62.49-1.36.85-2.2 1.1-.88.27-1.83.4-2.84.4z" fill="#FF9900"/>
  </svg>
);

const buildSqsQueueUrl = ({ region, account_id, queue_name }) => {
  const trimmedRegion = (region || "").trim();
  const trimmedAccountId = (account_id || "").trim();
  const trimmedQueueName = (queue_name || "").trim();
  if (!trimmedRegion || !trimmedAccountId || !trimmedQueueName) return "";
  return `https://sqs.${trimmedRegion}.amazonaws.com/${trimmedAccountId}/${trimmedQueueName}`;
};

const getResolvedQueueUrl = (config) => {
  if (config.use_queue_url) return (config.queue_url || "").trim();
  return buildSqsQueueUrl(config);
};

const getStreamingOidcRoleArnFromPlatformConfig = (items = []) => {
  const configByKey = new Map(
    items.map((item) => [item.config_key, (item.config_value || "").trim()])
  );
  return (
    configByKey.get("streaming-sqs-aws-oidc-role-arn") ||
    configByKey.get("streaming_sqs_aws_oidc_role_arn") ||
    configByKey.get("aws_oidc_role_arn") ||
    ""
  );
};

const LOGICAL_NAME_HINT =
  "Auto-updates as details change using <Env> <Cloud> <Source type> <Source name>. You can edit it anytime.";

/* ── helper: label + optional tooltip ─────────────────────── */
const FieldLabel = ({ text, required, tip }) => (
  <span className="pipeline-field-label">
    {required && <span className="pipeline-field-required">*</span>}
    {text}
    {tip && (
      <Tooltip title={tip}>
        <InfoCircleOutlined className="pipeline-field-tooltip-icon" />
      </Tooltip>
    )}
  </span>
);

/* ── Source Page ───────────────────────────────────────────── */
const SourcePage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const location = useLocation();

  const sourceType   = useSelector(selectSourceType);
  const sourceConfig = useSelector(selectSourceConfig);
  const testStatus   = useSelector(selectSourceTestStatus);
  const testMessage  = useSelector(selectSourceTestMsg);

  const editMode         = useSelector(selectEditMode);
  const editDeploymentId = useSelector(selectEditDeploymentId);
  const editBucketName   = useSelector(selectEditBucketName);
  const currentEnvironment = useSelector(selectCurrentEnvironment);

  const searchParams = new URLSearchParams(location.search);
  const isStandalone = searchParams.get("mode") === "standalone";

  const oidcRoleArnPrefillAttempted = useRef(false);
  const awsOidcRoleArnRef = useRef(sourceConfig.aws_oidc_role_arn || "");
  const previousAutoSourceName = useRef("");
  const [savedSources, setSavedSources] = useState([]);
  const [sourcesLoading, setSourcesLoading] = useState(false);

  const update = (key, value) => dispatch(updateSourceConfig({ [key]: value }));
  const authMethod = sourceConfig.auth_method || "oidc";

  const autoSourceName = useMemo(() => {
    const resolvedQueueUrl = getResolvedQueueUrl(sourceConfig);
    return streamingSourceName({
      environment: currentEnvironment,
      queueUrl: resolvedQueueUrl,
      queueName: sourceConfig.queue_name,
    });
  }, [currentEnvironment, sourceConfig]);

  useEffect(() => {
    if (sourceConfig.connector_id || !autoSourceName) return;
    const currentName = (sourceConfig.name || "").trim();
    const previousName = previousAutoSourceName.current;
    if ((!currentName || currentName === previousName) && currentName !== autoSourceName) {
      previousAutoSourceName.current = autoSourceName;
      dispatch(updateSourceConfig({ name: autoSourceName }));
    }
  }, [autoSourceName, dispatch, sourceConfig.connector_id, sourceConfig.name]);

  useEffect(() => {
    awsOidcRoleArnRef.current = sourceConfig.aws_oidc_role_arn || "";
  }, [sourceConfig.aws_oidc_role_arn]);

  useEffect(() => {
    if (oidcRoleArnPrefillAttempted.current) return;
    oidcRoleArnPrefillAttempted.current = true;
    if (awsOidcRoleArnRef.current.trim()) return;
    let cancelled = false;
    const prefill = async () => {
      try {
        const data = await listPlatformConfig();
        if (cancelled) return;
        const roleArn = getStreamingOidcRoleArnFromPlatformConfig(data.items || []);
        if (roleArn && !awsOidcRoleArnRef.current.trim()) {
          dispatch(updateSourceConfig({ aws_oidc_role_arn: roleArn }));
        }
      } catch { /* silently fail */ }
    };
    prefill();
    return () => { cancelled = true; };
  }, [dispatch]);

  useEffect(() => {
    const envId = getCurrentEnvironmentId();
    if (!envId) return;
    let cancelled = false;
    setSourcesLoading(true);
    getStreamingSources(envId)
      .then((data) => { if (!cancelled) setSavedSources(data.sources || []); })
      .catch(() => { if (!cancelled) setSavedSources([]); })
      .finally(() => { if (!cancelled) setSourcesLoading(false); });
    return () => { cancelled = true; };
  }, []);

  const applySavedSource = (connectorId) => {
    const source = savedSources.find((item) => item.connector_id === connectorId);
    if (!source) return;
    dispatch(updateSourceConfig({
      connector_id: source.connector_id,
      name: source.name || "",
      auth_method: source.auth_method || "oidc",
      aws_oidc_role_arn: source.aws_oidc_role_arn || "",
      region: source.aws_region || "",
      queue_url: source.queue_url || "",
      use_queue_url: true,
    }));
    dispatch(setSourceTestStatus({
      status: source.is_validated ? "success" : "created",
      message: source.is_validated
        ? "Selected saved source."
        : "Selected saved source. Connection will be validated during deployment.",
    }));
  };

  const handleTestConnection = async () => {
    const { auth_method, aws_oidc_role_arn, aws_access_key_id, aws_secret_access_key,
            region, queue_url, queue_name, account_id, use_queue_url } = sourceConfig;
    const resolvedQueueUrl = getResolvedQueueUrl({ region, queue_url, queue_name, account_id, use_queue_url });
    const hasQueue = !!resolvedQueueUrl;
    const missingAuth = (auth_method || "oidc") === "oidc"
      ? false : (!aws_access_key_id || !aws_secret_access_key);
    if (missingAuth || !region || !hasQueue) {
      dispatch(setSourceTestStatus({ status: "error", message: "Missing required fields." }));
      return;
    }
    dispatch(setSourceTestStatus({ status: "testing" }));
    try {
      if (sourceConfig.connector_id) {
        const res = await validateStreamingConnector(sourceConfig.connector_id);
        setSavedSources((prev) => prev.map((s) =>
          s.connector_id === sourceConfig.connector_id ? { ...s, is_validated: true } : s
        ));
        dispatch(setSourceTestStatus({
          status: "success",
          message: `SQS GetQueueAttributes → 200 OK • ${res.queue_arn || resolvedQueueUrl}`,
        }));
        return;
      }
      const payload = {
        connector_type: "aws_sqs_source",
        auth_method: auth_method || "oidc",
        aws_region: region,
        ...((auth_method || "oidc") === "oidc"
          ? ((aws_oidc_role_arn || "").trim() ? { aws_oidc_role_arn: aws_oidc_role_arn.trim() } : {})
          : { access_key_id: aws_access_key_id, secret_access_key: aws_secret_access_key }),
        queue_url: resolvedQueueUrl,
      };
      const res = await validateStreamingSource(payload);
      if (!use_queue_url) dispatch(updateSourceConfig({ queue_url: resolvedQueueUrl }));
      dispatch(setSourceTestStatus({
        status: "success",
        message: `SQS GetQueueAttributes → 200 OK • ${res.queue_arn || resolvedQueueUrl}`,
      }));
    } catch (err) {
      dispatch(setSourceTestStatus({ status: "error", message: err.message }));
    }
  };

  const handleContinue = async () => {
    try {
      const { auth_method, aws_oidc_role_arn, aws_access_key_id, aws_secret_access_key,
              region, queue_url, queue_name, account_id, use_queue_url } = sourceConfig;

      const missingFields = [];
      if (!(region || "").trim()) missingFields.push("AWS Region");
      if (use_queue_url) {
        if (!(queue_url || "").trim()) missingFields.push("Queue URL");
      } else {
        if (!(queue_name || "").trim()) missingFields.push("Queue Name");
        if (!(account_id || "").trim()) missingFields.push("Account ID");
      }
      if ((auth_method || "oidc") !== "oidc") {
        if (!(aws_access_key_id || "").trim()) missingFields.push("Access Key ID");
        if (!(aws_secret_access_key || "").trim()) missingFields.push("Secret Access Key");
      }
      if (missingFields.length > 0) {
        dispatch(setSourceTestStatus({ status: "error", message: `Please provide: ${missingFields.join(", ")}` }));
        return;
      }

      const envId = getCurrentEnvironmentId();
      if (!envId) {
        dispatch(setSourceTestStatus({ status: "error", message: "No environment selected." }));
        return;
      }

      const finalQueueUrl = getResolvedQueueUrl({ region, queue_url, queue_name, account_id, use_queue_url });
      const sourceName = (sourceConfig.name || "").trim() || streamingSourceName({
        environment: currentEnvironment,
        queueUrl: finalQueueUrl,
        queueName: sourceConfig.queue_name,
      });
      const payload = {
        env_id: envId,
        name: sourceName,
        source_type: "aws_sqs",
        queue_url: finalQueueUrl,
        aws_region: region.trim(),
        auth_method: auth_method || "oidc",
        ...((auth_method || "oidc") === "oidc"
          ? ((aws_oidc_role_arn || "").trim() ? { aws_oidc_role_arn: aws_oidc_role_arn.trim() } : {})
          : {
            aws_access_key_secret_id: aws_access_key_id.trim(),
            aws_secret_key_secret_id: aws_secret_access_key.trim(),
          }),
        created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
        is_validated: testStatus === "success",
      };

      const savedSource = await createStreamingSource(payload);
      dispatch(updateSourceConfig({
        connector_id: savedSource.connector_id,
        name: savedSource.name || sourceName,
        queue_url: finalQueueUrl,
        aws_oidc_role_arn: savedSource.aws_oidc_role_arn || aws_oidc_role_arn || "",
      }));
      dispatch(setSourceTestStatus({
        status: testStatus === "success" ? "success" : "created",
        message: testStatus === "success"
          ? "Source saved and validated."
          : "Source saved. Connection will be validated during deployment.",
      }));

      if (isStandalone) {
        antMessage.success("Source created successfully!");
        navigate(ROUTES.STREAMING_SOURCES);
      } else {
        dispatch(setCurrentStep("sink"));
        navigate(ROUTES.SINK);
      }
    } catch (err) {
      const errorDetail = err.response?.data?.detail;
      let errorMessage = "Failed to create source";
      if (typeof errorDetail === "string") {
        errorMessage = errorDetail;
      } else if (errorDetail && typeof errorDetail === "object") {
        if (Array.isArray(errorDetail)) {
          errorMessage = errorDetail.map((e) => `${e.loc?.join(".")}: ${e.msg}`).join("; ") || errorMessage;
        } else {
          errorMessage = errorDetail.message || JSON.stringify(errorDetail);
        }
      } else if (err.message) {
        errorMessage = err.message;
      }
      dispatch(setSourceTestStatus({ status: "error", message: errorMessage }));
    }
  };

  /* shared Form.Item style — gives every field a label + consistent bottom gap */
  const itemStyle = { marginBottom: 12 };

  return (
    <div className="pipeline-page">
      {!isStandalone && <PipelineStepBar currentStep="source" />}
      

      {/* Edit Mode Banner */}
      {editMode && (
        <div className="pipeline-edit-banner">
          <span className="pipeline-edit-banner-icon">✏️</span>
          <div>
            <span className="pipeline-edit-banner-label">Edit Mode</span>
            <span className="pipeline-edit-banner-text">
              {" "}— Modifying deployment{" "}
              <span className="pipeline-edit-banner-code">{editDeploymentId}</span>
            </span>
          </div>
          {editBucketName && (
            <div className="source-page-edit-bucket-lock">
              <span className="source-page-edit-bucket-lock-label">🪣 Bucket locked:</span>
              <span className="source-page-edit-bucket-lock-value">{editBucketName}</span>
            </div>
          )}
        </div>
      )}
      <PipelineHeader
        title={
          editMode 
            ? "Edit Source Configuration" 
            : isStandalone 
            ? "Create New Source" 
            : "Source Configuration"
        }
        subtitle={
          editMode
            ? "Update your source credentials. For security, the Secret Access Key must be re-entered."
            : isStandalone
            ? "Configure your data source credentials. This source will be saved and can be used in multiple pipelines."
            : "Select your data source type and provide the required credentials."
        }
      />

      {/* SQS Config */}
      {sourceType === "sqs" && (
        <div className="pipeline-config-card">

          {/* Card header */}
          <div className="pipeline-card-header">
            <div className="pipeline-card-logo"><AwsLogo /></div>
            <div>
              <div className="pipeline-card-title">Amazon SQS Credentials</div>
              <div className="pipeline-card-description">
                {authMethod === "oidc"
                  ? "Use AWS role assumption through OIDC federation"
                  : "IAM user must have SQS:GetQueueAttributes permission"}
              </div>
            </div>
          </div>
{/* Todo: dynamic form field */}
          {/* Choose Existing Source — wizard mode only */}
          {!isStandalone && savedSources.length > 0 && (
            <Form.Item
              label={
                <FieldLabel
                  text="Choose Existing Source"
                  tip="Optional. Select an existing streaming source, then continue or edit the fields below."
                />
              }
              style={itemStyle}
            >
              <Select
                placeholder={sourcesLoading ? "Loading saved sources…" : "Select a saved SQS source"}
                value={sourceConfig.connector_id || undefined}
                onChange={applySavedSource}
                loading={sourcesLoading}
                allowClear
                options={savedSources.map((s) => ({
                  value: s.connector_id,
                  label: `${s.name} (${s.aws_region || "region unknown"})`,
                }))}
              />
            </Form.Item>
          )}

          {/* Logical Source Name */}
          <Form.Item
            label={
              <FieldLabel
                text="Logical Source Name"
                tip="Human-readable name shown in saved sources, review, and deployment history"
              />
            }
            style={itemStyle}
            extra={<span className="pipeline-form-hint">{LOGICAL_NAME_HINT}</span>}
          >
            <Input
              placeholder="Auto: Dev AWS SQS Orders Queue"
              value={sourceConfig.name}
              onChange={(e) => update("name", e.target.value)}
            />
          </Form.Item>

          {/* Authentication Method */}
          <div className="pipeline-auth-section">
            <div className="pipeline-auth-label">Authentication Method</div>
            <div className="pipeline-auth-options">
              {[
                { value: "oidc", label: "OIDC Auth" },
                { value: "access_key", label: "Access Key / Secret Key" },
              ].map((opt) => (
                <button
                  key={opt.value}
                  type="button"
                  onClick={() => update("auth_method", opt.value)}
                  className={`pipeline-auth-option${authMethod === opt.value ? " active" : ""}`}
                >
                  {opt.label}
                </button>
              ))}
            </div>
          </div>

          {/* OIDC Role ARN */}
          {authMethod === "oidc" ? (
            <Form.Item
              label={
                <FieldLabel
                  text="AWS OIDC Role ARN Override"
                  tip="Optional. Leave blank to use streaming-sqs-aws-oidc-role-arn from platform_config."
                />
              }
              style={itemStyle}
            >
              <Input
                placeholder="arn:aws:iam::123456789012:role/your-oidc-role"
                value={sourceConfig.aws_oidc_role_arn}
                onChange={(e) => update("aws_oidc_role_arn", e.target.value)}
                className="pipeline-monospace-input"
              />
            </Form.Item>
          ) : (
            <>
              <Row gutter={16}>
                <Col span={12}>
                  <Form.Item
                    label={
                      <FieldLabel
                        required
                        text="Access Key ID"
                        tip="IAM user access key with SQS:GetQueueAttributes permission"
                      />
                    }
                    style={itemStyle}
                  >
                    <Input
                      placeholder="AKIAIOSFODNN7EXAMPLE"
                      value={sourceConfig.aws_access_key_id}
                      onChange={(e) => update("aws_access_key_id", e.target.value)}
                      className="pipeline-monospace-input"
                    />
                  </Form.Item>
                </Col>
                <Col span={12}>
                  <Form.Item
                    label={
                      <FieldLabel
                        required
                        text={editMode ? "Secret Access Key (required to re-test)" : "Secret Access Key"}
                        tip={editMode ? "For security, the secret key is never stored in the UI. Please re-enter it." : undefined}
                      />
                    }
                    style={itemStyle}
                  >
                    <Input.Password
                      placeholder={editMode ? "Enter secret key to verify changes" : "Your secret access key"}
                      value={sourceConfig.aws_secret_access_key}
                      onChange={(e) => update("aws_secret_access_key", e.target.value)}
                      className="pipeline-monospace-input"
                    />
                  </Form.Item>
                </Col>
              </Row>

              {editMode && (
                <div className="pipeline-warning-notice">
                  <span className="pipeline-warning-notice-icon">⚠</span>
                  Secret Access Key is never pre-filled for security. Please re-enter it to test the connection.
                </div>
              )}
            </>
          )}

          {/* AWS Region */}
          <Form.Item
            label={<FieldLabel required text="AWS Region" tip="AWS region where the SQS queue is hosted" />}
            style={itemStyle}
          >
            <Select
              placeholder="Select region"
              options={AWS_REGIONS.map((r) => ({ value: r, label: r }))}
              value={sourceConfig.region || undefined}
              onChange={(v) => update("region", v)}
              showSearch
              filterOption={(input, option) =>
                option.label.toLowerCase().includes(input.toLowerCase())
              }
            />
          </Form.Item>

          {/* Queue URL toggle section */}
          <div className="pipeline-divider">
            <div className="source-page-auth-toggle">
              <span className="source-page-auth-toggle-label">Use Queue URL directly</span>
              <Switch
                checked={sourceConfig.use_queue_url}
                onChange={(v) => update("use_queue_url", v)}
                size="small"
              />
              {!sourceConfig.use_queue_url && (
                <span className="source-page-auth-toggle-hint">
                  URL will be derived: https://sqs.&#123;region&#125;.amazonaws.com/&#123;account_id&#125;/&#123;queue_name&#125;
                </span>
              )}
            </div>

            {sourceConfig.use_queue_url && (
              <Form.Item
                label={<FieldLabel required text="Queue URL" tip="Full SQS queue URL (recommended)" />}
                style={itemStyle}
              >
                <Input
                  placeholder="https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
                  value={sourceConfig.queue_url}
                  onChange={(e) => update("queue_url", e.target.value)}
                  className="pipeline-monospace-input"
                />
              </Form.Item>
            )}

            {!sourceConfig.use_queue_url && (
              <>
                <Row gutter={16}>
                  <Col span={12}>
                    <Form.Item
                      label={
                        <FieldLabel
                          required
                          text="AWS Account ID"
                          tip="12-digit AWS account ID that owns the SQS queue"
                        />
                      }
                      style={itemStyle}
                    >
                      <Input
                        placeholder="123456789012"
                        value={sourceConfig.account_id}
                        onChange={(e) => update("account_id", e.target.value)}
                        className="pipeline-monospace-input"
                      />
                    </Form.Item>
                  </Col>
                  <Col span={12}>
                    <Form.Item
                      label={
                        <FieldLabel
                          required
                          text="Queue Name"
                          tip="SQS queue name, without the account or region portion"
                        />
                      }
                      style={itemStyle}
                    >
                      <Input
                        placeholder="my-queue"
                        value={sourceConfig.queue_name}
                        onChange={(e) => update("queue_name", e.target.value)}
                        className="pipeline-monospace-input"
                      />
                    </Form.Item>
                  </Col>
                </Row>
                <div className="pipeline-url-preview">
                  {buildSqsQueueUrl(sourceConfig) ||
                    `https://sqs.${sourceConfig.region || "{region}"}.amazonaws.com/${sourceConfig.account_id || "{account_id}"}/${sourceConfig.queue_name || "{queue_name}"}`}
                </div>
              </>
            )}
          </div>

          {/* Test Connection */}
          <div className="pipeline-test-section">
            <Button
              onClick={handleTestConnection}
              loading={testStatus === "testing"}
              icon={<ThunderboltOutlined />}
              size="small"
            >
              Test Connection
            </Button>
            <span className="pipeline-test-hint">via SQS GetQueueAttributes API</span>
          </div>

          <ConnectionStatus status={testStatus} message={testMessage} />
        </div>
      )}

      {/* Navigation */}
      <div className="pipeline-actions">
        <AppButton
          variant="secondary"
          onClick={() => navigate(isStandalone ? ROUTES.STREAMING_SOURCES : ROUTES.CONNECTOR_SELECT)}
        >
          ← Back
        </AppButton>
        <AppButton variant="primary" onClick={handleContinue} fullWidth>
          {editMode ? "Continue to Edit Sink →" : isStandalone ? "Save Source" : "Continue to Sink →"}
        </AppButton>
      </div>

      {testStatus !== "success" && !isStandalone && (
        <p className="pipeline-action-hint">
          You can continue without testing. The connection will be validated during deployment.
        </p>
      )}
    </div>
  );
};

export default SourcePage;