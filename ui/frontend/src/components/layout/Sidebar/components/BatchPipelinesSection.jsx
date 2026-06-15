// import { useState, useRef } from "react";
// import { ROUTES } from "../../../../utils/constants";
// import {
//   BatchIcon,
//   ChevronDown,
//   ChevronRight,
//   OverviewIcon,
//   ConnectionsIcon,
//   DestinationIcon,
// } from "../../../../utils/icons";
// import Badge from "./Badge";
// import styles from "./BatchPipelinesSection.module.css";

// const BatchPipelinesSection = ({
//   collapsed,
//   isOnDashboardWithTab,
//   currentTab,
//   pipelineCount,
//   goDashTab,
//   navigate,
//   location,
// }) => {
//   const [expanded, setExpanded] = useState(false);
//   const submenuRef = useRef(null);

//   // Only active when on /overview?tab=batch OR on batch-specific pages
//   const isActive = isOnDashboardWithTab && currentTab === "batch";
//   const connectionsActive = location.pathname === ROUTES.BATCH_CONNECTIONS;
//   const destinationActive = location.pathname === ROUTES.BATCH_DESTINATION;
  
//   // Parent section should be highlighted only when batch tab is active or on batch pages
//   const isParentActive = isActive || connectionsActive || destinationActive;

//   const handleParentClick = () => {
//     if (!collapsed) {
//       setExpanded((prev) => !prev);
//       goDashTab("batch");
//     } else {
//       goDashTab("batch");
//     }
//   };

//   return (
//     <div className={styles.wrapper}>
//       <div
//         className={`${styles.parent} ${isParentActive || expanded ? styles.active : ""} ${
//           collapsed ? styles.collapsed : ""
//         }`}
//         onClick={handleParentClick}
//       >
//         <span className={styles.icon}>
//           <BatchIcon />
//         </span>
//         {!collapsed && (
//           <>
//             <span className={styles.label}>Batch Pipelines</span>
//             {/* <Badge count={pipelineCount} color="var(--color-warning)" /> */}
//             <span className={styles.chevron}>
//               {expanded ? <ChevronDown /> : <ChevronRight />}
//             </span>
//           </>
//         )}
//       </div>

//       {!collapsed && (
//         <div
//           ref={submenuRef}
//           className={styles.submenuWrap}
//           style={{
//             maxHeight: expanded ? `${submenuRef.current?.scrollHeight || 200}px` : "0px",
//           }}
//         >
//           <div className={styles.submenu}>
//             <div className={styles.line} />
//             <div className={styles.items}>
//               <div
//                 className={`${styles.item} ${isActive ? styles.itemActive : ""}`}
//                 onClick={() => goDashTab("batch")}
//               >
//                 <span className={styles.itemIcon}>
//                   <OverviewIcon />
//                 </span>
//                 <span className={styles.itemLabel}>Overview</span>
//               </div>
//               <div
//                 className={`${styles.item} ${
//                   location.pathname === ROUTES.BATCH_CONNECTIONS ? styles.itemActive : ""
//                 }`}
//                 onClick={() => navigate(ROUTES.BATCH_CONNECTIONS)}
//               >
//                 <span className={styles.itemIcon}>
//                   <ConnectionsIcon />
//                 </span>
//                 <span className={styles.itemLabel}>Connections</span>
//               </div>
//               <div
//                 className={`${styles.item} ${
//                   location.pathname === ROUTES.BATCH_DESTINATION ? styles.itemActive : ""
//                 }`}
//                 onClick={() => navigate(ROUTES.BATCH_DESTINATION)}
//               >
//                 <span className={styles.itemIcon}>
//                   <DestinationIcon />
//                 </span>
//                 <span className={styles.itemLabel}>Destination</span>
//               </div>
//             </div>
//           </div>
//         </div>
//       )}
//     </div>
//   );
// };

// export default BatchPipelinesSection;

// BatchPipelinesSection.jsx
import { useState, useRef, useEffect } from 'react';
import { ROUTES } from '@/utils/constants';
import {
  BatchIcon, ChevronDown, ChevronRight,
  OverviewIcon, ConnectionsIcon, DestinationIcon,
} from '@/utils/icons';
import styles from './BatchPipelinesSection.module.css';

const BatchPipelinesSection = ({
  collapsed,
  isOnDashboardWithTab,
  currentTab,
  pipelineCount,
  goDashTab,
  navigate,
  location,
}) => {
  const [expanded, setExpanded] = useState(false);
  const submenuRef              = useRef(null);

  const isActive       = isOnDashboardWithTab && currentTab === 'batch';
  
  // Check if on batch wizard routes
  const isInBatchWizard = location.pathname.startsWith('/pipeline/batch/');
  
  // Connections submenu should be active when:
  // - On the connections management page (/batch/connections)
  // - In the batch wizard during connector/connection steps
  const connectionsActive = 
    location.pathname === ROUTES.BATCH_CONNECTIONS || 
    location.pathname === ROUTES.BATCH_CONNECTION_SELECT ||
    location.pathname === ROUTES.BATCH_CONNECTOR_LIST ||
    location.pathname === ROUTES.BATCH_SOURCE;
  
  // Destination submenu should be active when:
  // - On the destination management page (/batch/destination)
  // - In the batch wizard during destination step
  const destinationActive = 
    location.pathname === ROUTES.BATCH_DESTINATION ||
    location.pathname === ROUTES.BATCH_DESTINATION_SELECT;
  
  // Tables/Columns/Confirm steps don't highlight any submenu specifically
  // But the parent Batch Pipelines section should still be highlighted
  const isInOtherWizardSteps = 
    location.pathname === ROUTES.BATCH_TABLES ||
    location.pathname === ROUTES.BATCH_COLUMNS ||
    location.pathname === ROUTES.BATCH_CONFIRM;
  
  // Only highlight when explicitly on batch pages, not when on stream tab
  const isParentActive = (isActive || connectionsActive || destinationActive || isInOtherWizardSteps) && currentTab !== 'stream';

  useEffect(() => {
    if (!collapsed && isParentActive) {
      setExpanded(true);
    } else if (!isParentActive) {
      setExpanded(false);
    }
  }, [collapsed, isParentActive]);

  const handleParentClick = () => {
    if (!collapsed) setExpanded((prev) => !prev);
    goDashTab('batch');
  };

  const parentCls = [
    styles.parent,
    (isParentActive || expanded) && styles.parentActive,
    collapsed && styles.parentCollapsed,
  ].filter(Boolean).join(' ');

  // Sub-items config — adding a new item = one line here
  const subItems = [
    { label: 'Overview',    icon: <OverviewIcon />,    active: isActive,         onClick: () => goDashTab('batch') },
    { label: 'Connections', icon: <ConnectionsIcon />, active: connectionsActive, onClick: () => navigate(ROUTES.BATCH_CONNECTIONS) },
    { label: 'Destination', icon: <DestinationIcon />, active: destinationActive, onClick: () => navigate(ROUTES.BATCH_DESTINATION) },
  ];

  return (
    <div className={styles.wrapper}>
      {/* ── Parent row ── */}
      <div className={parentCls} onClick={handleParentClick}>
        <span className={styles.icon}><BatchIcon /></span>
        {!collapsed && (
          <>
            <span className={styles.label}>Batch Pipelines</span>
            <span className={styles.chevron}>
              {expanded ? <ChevronDown /> : <ChevronRight />}
            </span>
          </>
        )}
      </div>

      {/* ── Animated submenu ── */}
      {!collapsed && (
        <div
          ref={submenuRef}
          className={styles.submenuWrap}
          style={{
            maxHeight: expanded
              ? `${submenuRef.current?.scrollHeight || 200}px`
              : '0px',
          }}
        >
          <div className={styles.submenu}>
            <div className={styles.line} />
            <div className={styles.items}>
              {subItems.map(({ label, icon, active, onClick }) => (
                <div
                  key={label}
                  className={`${styles.item} ${active ? styles.itemActive : ''}`}
                  onClick={onClick}
                >
                  <span className={styles.itemIcon}>{icon}</span>
                  <span className={styles.itemLabel}>{label}</span>
                </div>
              ))}
            </div>
          </div>
        </div>
      )}
    </div>
  );
};

export default BatchPipelinesSection;