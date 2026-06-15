// import { useState, useCallback, useEffect } from "react";
// import { useNavigate, useLocation } from "react-router-dom";
// import { Layout, Tooltip, Button } from "antd";
// import { LeftOutlined, RightOutlined } from "@ant-design/icons";
// import { useDispatch } from "react-redux";
// import { ROUTES } from "../../../utils/constants";
// import { useSidebarData } from "../../../hooks";
// import usePermission from "../../../hooks/usePermission";
// import * as Icons from "../../../utils/icons";
// import { resetPipeline } from "../../../features/pipeline/pipelineSlice";
// import { setConnectionSource } from "../../../features/batch/batchPipelineSlice";
// import SidebarLogo from "./components/SidebarLogo";
// import SectionHeader from "./components/SectionHeader";
// import NavItem from "./components/NavItem";
// import BatchPipelinesSection from "./components/BatchPipelinesSection";
// import StreamingPipelinesSection from "./components/StreamingPipelinesSection";
// import RecentPipelinesSection from "./components/RecentPipelinesSection";
// import styles from "./Sidebar.module.css";
// import PipelineTypeModal from "../../../features/dashboard/components/PipelineTypeModal";

// const { Sider } = Layout;

// const Sidebar = ({ collapsed, onToggle }) => {
//   const navigate = useNavigate();
//   const location = useLocation();
//   const dispatch = useDispatch();

//   const [openSections, setOpenSections] = useState({
//     pipelines: true,
//     alerts: true,
//     system: true,
//     recent: true,
//   });

//   const [showPipelineTypeModal, setShowPipelineTypeModal] = useState(false);

//   const { pipelineCounts, recentPipelines, fetchSidebarData } = useSidebarData();
//   const canAccessAdmin = usePermission("storage.write");

//   useEffect(() => {
//     fetchSidebarData();
//   }, [fetchSidebarData, location.pathname]);

//   const toggleSection = useCallback((key) => {
//     setOpenSections((prev) => ({ ...prev, [key]: !prev[key] }));
//   }, []);

//   const isActive = useCallback(
//     (route) => route && (location.pathname === route || location.pathname.startsWith(route)),
//     [location.pathname]
//   );

//   // Check if we're on the main dashboard or overview page with tabs
//   const isOnDashboard = location.pathname === ROUTES.DASHBOARD;
//   const isOnOverviewWithTab = location.pathname === ROUTES.OVERVIEW && location.search.includes("tab=");
//   const currentTab = new URLSearchParams(location.search).get("tab");
  
//   // Dashboard nav item should be active when on the main dashboard page
//   const isDashboardActive = isOnDashboard;

//   const goDashTab = useCallback(
//     (tab) => navigate(`${ROUTES.OVERVIEW}?tab=${tab}`),
//     [navigate]
//   );

//   const handleNewPipelineClick = useCallback(() => {
//     setShowPipelineTypeModal(true);
//   }, []);

//   const handlePipelineTypeSelect = useCallback((type) => {
//     if (type === "batch") {
//       localStorage.removeItem("batch_connection_id");
//       localStorage.removeItem("batch_rds_connection_draft");
//       dispatch(setConnectionSource("wizard"));
//       navigate(ROUTES.BATCH_CONNECTION_SELECT);
//     } else {
//       localStorage.removeItem("pipelineState");
//       dispatch(resetPipeline());
//       navigate(ROUTES.SOURCE_SELECT);
//     }
//   }, [dispatch, navigate]);

//   return (
//     <Sider
//       className={styles.sider}
//       collapsed={collapsed}
//       collapsedWidth={64}
//       width={250}
//       trigger={null}
//     >
//       <SidebarLogo collapsed={collapsed} />

//       <div className={styles.nav}>
//         {/* OVERVIEW */}
//         <SectionHeader label="OVERVIEW" collapsed={collapsed} open chevron={false} />
//         <NavItem
//           icon={<Icons.DashIcon />}
//           label="Dashboard"
//           active={isDashboardActive}
//           onClick={() => navigate(ROUTES.DASHBOARD)}
//           collapsed={collapsed}
//         />

//         {/* PIPELINES */}
//         <div className={styles.divider} />
//         <SectionHeader
//           label="PIPELINES"
//           collapsed={collapsed}
//           open={openSections.pipelines}
//           onToggle={() => toggleSection("pipelines")}
//         />

//         {openSections.pipelines && (
//           <>
//             <StreamingPipelinesSection
//               collapsed={collapsed}
//               isOnDashboardWithTab={isOnOverviewWithTab}
//               currentTab={currentTab}
//               pipelineCount={pipelineCounts.stream}
//               goDashTab={goDashTab}
//               navigate={navigate}
//               location={location}
//             />

//             <BatchPipelinesSection
//               collapsed={collapsed}
//               isOnDashboardWithTab={isOnOverviewWithTab}
//               currentTab={currentTab}
//               pipelineCount={pipelineCounts.batch}
//               goDashTab={goDashTab}
//               navigate={navigate}
//               location={location}
//             />

//             <NavItem
//               icon={<Icons.PlusIcon />}
//               label="New Pipeline"
//               active={false}
//               onClick={handleNewPipelineClick}
//               collapsed={collapsed}
//             />
//           </>
//         )}

//         {/* ALERTS */}
//         <div className={styles.divider} />
//         <SectionHeader
//           label="ALERTS"
//           collapsed={collapsed}
//           open={openSections.alerts}
//           onToggle={() => toggleSection("alerts")}
//         />

//         {openSections.alerts && (
//           <>
//             <NavItem
//               icon={<Icons.BellIcon />}
//               label="Active Alerts"
//               active={location.pathname === ROUTES.ALERTS && (new URLSearchParams(location.search).get("tab") || "active") === "active"}
//               onClick={() => navigate(`${ROUTES.ALERTS}?tab=active`)}
//               collapsed={collapsed}
//             />
//             <NavItem
//               icon={<Icons.AlertTriIcon />}
//               label="Critical"
//               active={location.pathname === ROUTES.ALERTS && new URLSearchParams(location.search).get("tab") === "critical"}
//               onClick={() => navigate(`${ROUTES.ALERTS}?tab=critical`)}
//               collapsed={collapsed}
//             />
//             <NavItem
//               icon={<Icons.RulesIcon />}
//               label="Alert Rules"
//               active={location.pathname === ROUTES.ALERTS && new URLSearchParams(location.search).get("tab") === "rules"}
//               onClick={() => navigate(`${ROUTES.ALERTS}?tab=rules`)}
//               collapsed={collapsed}
//             />
//           </>
//         )}

//         {/* SYSTEM */}
//         <div className={styles.divider} />
//         <SectionHeader
//           label="SYSTEM"
//           collapsed={collapsed}
//           open={openSections.system}
//           onToggle={() => toggleSection("system")}
//         />

//         {openSections.system && (
//           <>
//             <NavItem
//               icon={<Icons.DeployIcon />}
//               label="Deployments"
//               active={isActive(ROUTES.DEPLOY)}
//               onClick={() => navigate(ROUTES.DEPLOY)}
//               collapsed={collapsed}
//             />
//             <NavItem
//               icon={<Icons.AuditIcon />}
//               label="Audit Log"
//               active={isActive(ROUTES.AUDIT)}
//               onClick={() => navigate(ROUTES.AUDIT)}
//               collapsed={collapsed}
//             />
//             {canAccessAdmin && (
//               <NavItem
//                 icon={<Icons.SettingsIcon />}
//                 label="Admin"
//                 active={isActive(ROUTES.SYSTEM_ADMIN)}
//                 onClick={() => navigate(ROUTES.SYSTEM_ADMIN)}
//                 collapsed={collapsed}
//               />
//             )}
//           </>
//         )}

//         {/* RECENT */}
//         {!collapsed && (
//           <RecentPipelinesSection
//             open={openSections.recent}
//             onToggle={() => toggleSection("recent")}
//             recentPipelines={recentPipelines}
//             navigate={navigate}
//           />
//         )}
//       </div>

//       <div className={styles.footer}>
//         <Tooltip title={collapsed ? "Expand sidebar" : "Collapse sidebar"} placement="right">
//           <Button
//             className={styles.collapseBtn}
//             onClick={onToggle}
//             icon={collapsed ? <RightOutlined /> : <LeftOutlined />}
//           />
//         </Tooltip>
//       </div>

//       <PipelineTypeModal
//         visible={showPipelineTypeModal}
//         onClose={() => setShowPipelineTypeModal(false)}
//         onSelectType={handlePipelineTypeSelect}
//       />
//     </Sider>
//   );
// };

// export default Sidebar;

// Sidebar/index.jsx
// Ant Design: Layout.Sider, Tooltip, Button
// All nav item styling via component modules composing from mixins
import { useState, useCallback, useEffect } from 'react';
import { useNavigate, useLocation } from 'react-router-dom';
import { Layout, Tooltip, Button } from 'antd';
import { LeftOutlined, RightOutlined } from '@ant-design/icons';
import { useDispatch } from 'react-redux';
import { ROUTES } from '@/utils/constants';
import { useSidebarData } from '@/hooks';
import usePermission from '@/hooks/usePermission';
import * as Icons from '@/utils/icons';
import { resetPipeline } from '@/features/pipeline/pipelineSlice';
import { setConnectionSource } from '@/features/batch/batchPipelineSlice';
import SidebarLogo from './components/SidebarLogo';
import SectionHeader from './components/SectionHeader';
import NavItem from './components/NavItem';
import BatchPipelinesSection from './components/BatchPipelinesSection';
import StreamingPipelinesSection from './components/StreamingPipelinesSection';
import RecentPipelinesSection from './components/RecentPipelinesSection';
import PipelineTypeModal from '@/features/dashboard/components/PipelineTypeModal';
import styles from './Sidebar.module.css';

const { Sider } = Layout;

const Sidebar = ({ collapsed, onToggle }) => {
  const navigate  = useNavigate();
  const location  = useLocation();
  const dispatch  = useDispatch();

  const [openSections, setOpenSections] = useState({
    pipelines: true, alerts: true, system: true, recent: true,
  });
  const [showPipelineTypeModal, setShowPipelineTypeModal] = useState(false);

  const { pipelineCounts, recentPipelines, fetchSidebarData } = useSidebarData();
  const canAccessAdmin = usePermission('storage.write');

  useEffect(() => {
    fetchSidebarData();
  }, [fetchSidebarData, location.pathname]);

  const toggleSection = useCallback(
    (key) => setOpenSections((prev) => ({ ...prev, [key]: !prev[key] })),
    []
  );

  const isActive = useCallback(
    (route) => route && (location.pathname === route || location.pathname.startsWith(route)),
    [location.pathname]
  );

  const isOnDashboard       = location.pathname === ROUTES.DASHBOARD;
  const isOnOverviewWithTab = location.pathname === ROUTES.OVERVIEW && location.search.includes('tab=');
  const currentTab          = new URLSearchParams(location.search).get('tab');

  const goDashTab = useCallback(
    (tab) => navigate(`${ROUTES.OVERVIEW}?tab=${tab}`),
    [navigate]
  );

  const handlePipelineTypeSelect = useCallback((type) => {
    if (type === 'batch') {
      localStorage.removeItem('batch_connection_id');
      localStorage.removeItem('batch_rds_connection_draft');
      dispatch(setConnectionSource('wizard'));
      navigate(ROUTES.BATCH_CONNECTION_SELECT);
    } else {
      localStorage.removeItem('pipelineState');
      dispatch(resetPipeline());
      navigate(ROUTES.SOURCE_SELECT);
    }
    setShowPipelineTypeModal(false);
  }, [dispatch, navigate]);

  // Alert nav items config — scalable, adding new alert = one object
  const alertItems = [
    {
      icon: <Icons.BellIcon />,
      label: 'Active Alerts',
      active: location.pathname === ROUTES.ALERTS
        && (new URLSearchParams(location.search).get('tab') || 'active') === 'active',
      route: `${ROUTES.ALERTS}?tab=active`,
    },
    {
      icon: <Icons.AlertTriIcon />,
      label: 'Critical',
      active: location.pathname === ROUTES.ALERTS
        && new URLSearchParams(location.search).get('tab') === 'critical',
      route: `${ROUTES.ALERTS}?tab=critical`,
    },
    {
      icon: <Icons.RulesIcon />,
      label: 'Alert Rules',
      active: location.pathname === ROUTES.ALERTS
        && new URLSearchParams(location.search).get('tab') === 'rules',
      route: `${ROUTES.ALERTS}?tab=rules`,
    },
  ];

  return (
    // Ant Design Layout.Sider — handles collapse width, transition
    <Sider
      className={styles.sider}
      collapsed={collapsed}
      collapsedWidth={64}
      width={250}
      trigger={null}
    >
      {/* ── Logo ── */}
      <SidebarLogo collapsed={collapsed} />

      {/* ── Navigation ── */}
      <div className={styles.nav}>

        {/* OVERVIEW */}
        <SectionHeader label="OVERVIEW" collapsed={collapsed} open chevron={false} />
        <NavItem
          icon={<Icons.DashIcon />}
          label="Dashboard"
          active={isOnDashboard}
          onClick={() => navigate(ROUTES.DASHBOARD)}
          collapsed={collapsed}
        />

        {/* PIPELINES */}
        <div className={styles.divider} />
        <SectionHeader
          label="PIPELINES"
          collapsed={collapsed}
          open={openSections.pipelines}
          onToggle={() => toggleSection('pipelines')}
        />
        {openSections.pipelines && (
          <>
            <StreamingPipelinesSection
              collapsed={collapsed}
              isOnDashboardWithTab={isOnOverviewWithTab}
              currentTab={currentTab}
              pipelineCount={pipelineCounts.stream}
              goDashTab={goDashTab}
              navigate={navigate}
              location={location}
            />
            <BatchPipelinesSection
              collapsed={collapsed}
              isOnDashboardWithTab={isOnOverviewWithTab}
              currentTab={currentTab}
              pipelineCount={pipelineCounts.batch}
              goDashTab={goDashTab}
              navigate={navigate}
              location={location}
            />
            <NavItem
              icon={<Icons.PlusIcon />}
              label="New Pipeline"
              active={false}
              onClick={() => setShowPipelineTypeModal(true)}
              collapsed={collapsed}
            />
          </>
        )}

        {/* ALERTS */}
        <div className={styles.divider} />
        <SectionHeader
          label="ALERTS"
          collapsed={collapsed}
          open={openSections.alerts}
          onToggle={() => toggleSection('alerts')}
        />
        {openSections.alerts && alertItems.map(({ icon, label, active, route }) => (
          <NavItem
            key={label}
            icon={icon}
            label={label}
            active={active}
            onClick={() => navigate(route)}
            collapsed={collapsed}
          />
        ))}

        {/* SYSTEM */}
        <div className={styles.divider} />
        <SectionHeader
          label="SYSTEM"
          collapsed={collapsed}
          open={openSections.system}
          onToggle={() => toggleSection('system')}
        />
        {openSections.system && (
          <>
            <NavItem
              icon={<Icons.DeployIcon />}
              label="Deployments"
              active={isActive(ROUTES.DEPLOY)}
              onClick={() => navigate(ROUTES.DEPLOY)}
              collapsed={collapsed}
            />
            <NavItem
              icon={<Icons.AuditIcon />}
              label="Audit Log"
              active={isActive(ROUTES.AUDIT)}
              onClick={() => navigate(ROUTES.AUDIT)}
              collapsed={collapsed}
            />
            {canAccessAdmin && (
              <NavItem
                icon={<Icons.SettingsIcon />}
                label="Admin"
                active={isActive(ROUTES.SYSTEM_ADMIN)}
                onClick={() => navigate(ROUTES.SYSTEM_ADMIN)}
                collapsed={collapsed}
              />
            )}
          </>
        )}

        {/* RECENT */}
        {!collapsed && (
          <RecentPipelinesSection
            open={openSections.recent}
            onToggle={() => toggleSection('recent')}
            recentPipelines={recentPipelines}
            navigate={navigate}
          />
        )}
      </div>

      {/* ── Collapse button — Ant Design Button + Tooltip ── */}
      <div className={styles.footer}>
        <Tooltip
          title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
          placement="right"
        >
          <Button
            className={styles.collapseBtn}
            onClick={onToggle}
            icon={collapsed ? <RightOutlined /> : <LeftOutlined />}
          />
        </Tooltip>
      </div>

      <PipelineTypeModal
        visible={showPipelineTypeModal}
        onClose={() => setShowPipelineTypeModal(false)}
        onSelectType={handlePipelineTypeSelect}
      />
    </Sider>
  );
};

export default Sidebar;