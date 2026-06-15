import React from "react";
import { Routes, Route, Navigate } from "react-router-dom";

import AppLayout from "../components/layout/AppLayout";
import { ROUTES } from "../utils/constants";
import { LoginCallback } from "@okta/okta-react";

// Stream Pipeline pages
import SourceConnectorSelectionPage from "../features/pipeline/pages/SourceConnectorSelectionPage";
import SinkConnectorSelectionPage from "../features/pipeline/pages/SinkConnectorSelectionPage";
import SourceSelectPage from "../features/pipeline/pages/SourceSelectPage";
import SinkSelectPage from "../features/pipeline/pages/SinkSelectPage";
import SourcePage from "../features/pipeline/pages/SourcePage";
import SinkPage from "../features/pipeline/pages/SinkPage";
import ContractDedupePage from "../features/pipeline/pages/ContractDedupePage";
import UnifiedReviewPage from "../features/pipeline/pages/UnifiedReviewPage";
import DeployPage from "../features/pipeline/pages/DeployPage";
import StreamingSourcesPage from "../features/pipeline/pages/StreamingSourcesPage";
import StreamingSinksPage from "../features/pipeline/pages/StreamingSinksPage";

// Dashboard & Auth
import DashboardPage from "../features/dashboard/pages/DashboardPage";
import OverviewPage from "../features/dashboard/pages/OverviewPage";
import LoginPage from "../features/auth/pages/LoginPage";
import SignupPage from "../features/auth/pages/SignupPage";

// Pipeline selection
import PipelineSelectionPage from "../features/pipeline/pages/PipelineSelectionPage";
import PrivateRoute from "./PrivateRoute";
import PermissionRoute from "./PermissionRoute";

// Batch Pipeline wizard pages
import BatchSourcePage      from "../features/batch/pages/BatchSourcePage";
import BatchTablesPage      from "../features/batch/pages/BatchTablesPage";
import BatchColumnsPage     from "../features/batch/pages/BatchColumnsPage";
import BatchConfirmPage     from "../features/batch/pages/BatchConfirmPage";

// Batch overview sub-pages
import BatchConnectionsPage  from "../features/batch/pages/BatchConnectionsPage";
import BatchConnectionSelectPage from "../features/batch/pages/BatchConnectionSelectPage";
import BatchConnectorListPage from "../features/batch/pages/BatchConnectorListPage";
import BatchDestinationPage  from "../features/batch/pages/BatchDestinationPage";
import BatchDestinationSelectPage  from "../features/batch/pages/BatchDestinationSelectPage";
import BatchOverviewPage from "../features/batch/pages/BatchOverviewPage";
import SystemAdminPage from "../features/system/pages/SystemAdminPage";
import AuditLogPage from "../features/system/pages/AuditLogPage";

// Batch Jobs Management
import BatchJobsListPage from "../features/batch/pages/BatchJobsListPage";
import BatchJobDetailPage from "../features/batch/pages/BatchJobDetailPage";
import AlertsPage from "../features/alerts/pages/AlertsPage";


const AppRoutes = () => {
  return (
    <Routes>
      {/* Public: Login */}
      <Route path={ROUTES.LOGIN} element={<LoginPage />} />

      {/* Public: Signup */}
      <Route path={ROUTES.SIGNUP} element={<SignupPage />} />
      <Route path="/callback" element={<LoginCallback />} />

      {/* Root redirect */}
      <Route path="/" element={<Navigate to={ROUTES.LOGIN} replace />} />

      {/* Protected: Wrapped in AppLayout (Header + Sidebar) */}
      <Route
        path="/*"
        element={
          <PrivateRoute>
            <AppLayout />
          </PrivateRoute>
        }
      >
        <Route path="dashboard" element={<DashboardPage />} />
        <Route path="overview" element={<OverviewPage />} />
        {/* <Route path="dashboard" element={<DashboardPage />} /> */}
        
        {/* Batch Dashboard with new UI - direct route */}
        {/* <Route path="batch/dashboard" element={<BatchOverviewPage />} /> */}

        {/* Pipeline selection */}
        <Route path="pipeline/select" element={<PipelineSelectionPage />} />

        {/* Stream Pipeline */}
        <Route path="pipeline/connector-select" element={< SourceConnectorSelectionPage/>} />
        <Route path="pipeline/sink-connector-select" element={<SinkConnectorSelectionPage />} />
        <Route path="pipeline/source-select" element={<SourceSelectPage />} />
        <Route path="pipeline/sink-select" element={<SinkSelectPage />} />
        <Route path="pipeline/source" element={<SourcePage />} />
        <Route path="pipeline/sink"   element={<SinkPage />} />
        <Route path="pipeline/contract-dedupe" element={<ContractDedupePage />} />
        <Route path="pipeline/review" element={<UnifiedReviewPage />} />
        <Route path="pipeline/deploy" element={<DeployPage />} />
        <Route path="streaming/sources" element={<StreamingSourcesPage />} />
        <Route path="streaming/sinks" element={<StreamingSinksPage />} />

        {/* Batch Pipeline wizard */}
        <Route path="pipeline/batch/connection-select" element={<BatchConnectionSelectPage />} />
        <Route path="pipeline/batch/connectors" element={<BatchConnectorListPage />} />
        <Route path="pipeline/batch/source"   element={<BatchSourcePage />} />
        <Route path="pipeline/batch/tables"   element={<BatchTablesPage />} />
        <Route path="pipeline/batch/columns"  element={<BatchColumnsPage />} />
        <Route path="pipeline/batch/confirm"  element={<BatchConfirmPage />} />

        {/* Batch overview sub-pages */}
        <Route path="batch/overview"     element={<BatchOverviewPage />} />
        <Route path="batch/connections"  element={<BatchConnectionsPage />} />
        <Route path="batch/destination"  element={<BatchDestinationPage />} />
        
        {/* NEW Destination Select step */}
        <Route path="pipeline/batch/destination-select" element={<BatchDestinationSelectPage />} />

        {/* Batch Jobs Management */}
        <Route path="batch/jobs" element={<BatchJobsListPage />} />
        <Route path="batch/jobs/:jobId" element={<BatchJobDetailPage />} />
        <Route path="batch/jobs/:jobId/edit" element={<BatchJobDetailPage />} />

        {/* Alerts */}
        <Route path="alerts" element={<AlertsPage />} />

        {/* System */}
        <Route
          path="system/admin"
          element={
            <PermissionRoute permission="storage.write">
              <SystemAdminPage />
            </PermissionRoute>
          }
        />
        <Route
          path="audit"
          element={
            <PermissionRoute permission="audit.read">
              <AuditLogPage />
            </PermissionRoute>
          }
        />

        {/* Fallback */}
        {/* <Route path="*" element={<Navigate to={ROUTES.PIPELINE_SELECT} replace />} /> */}
        <Route path="*" element={<Navigate to={ROUTES.DASHBOARD} replace />} />
      </Route>
    </Routes>
  );
};

export default AppRoutes;
