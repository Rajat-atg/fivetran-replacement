// import { useEffect, useRef, useState } from "react";
// import { ROUTES } from "../../../../utils/constants";
// import {
//   ChevronDown,
//   ChevronRight,
//   ConnectionsIcon,
//   DestinationIcon,
//   OverviewIcon,
//   StreamIcon,
// } from "../../../../utils/icons";
// import Badge from "./Badge";
// import styles from "./BatchPipelinesSection.module.css";

// const StreamingPipelinesSection = ({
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
  
//   // Only active when on /overview?tab=stream OR on streaming-specific pages
//   const isActive = isOnDashboardWithTab && currentTab === "stream";
//   const sourcesActive = location.pathname === ROUTES.STREAMING_SOURCES;
//   const sinksActive = location.pathname === ROUTES.STREAMING_SINKS;
  
//   // Parent section should be highlighted only when stream tab is active or on streaming pages
//   const isParentActive = isActive || sourcesActive || sinksActive;

//   useEffect(() => {
//     if (!collapsed && isParentActive) {
//       setExpanded(true);
//     }
//   }, [collapsed, isParentActive]);

//   const handleParentClick = () => {
//     if (!collapsed) {
//       setExpanded((prev) => !prev);
//       goDashTab("stream");
//     } else {
//       goDashTab("stream");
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
//           <StreamIcon />
//         </span>
//         {!collapsed && (
//           <>
//             <span className={styles.label}>Stream Pipelines</span>
//             {/* <Badge count={pipelineCount} color="var(--color-primary)" /> */}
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
//                 onClick={() => goDashTab("stream")}
//               >
//                 <span className={styles.itemIcon}>
//                   <OverviewIcon />
//                 </span>
//                 <span className={styles.itemLabel}>Overview</span>
//               </div>
//               <div
//                 className={`${styles.item} ${sourcesActive ? styles.itemActive : ""}`}
//                 onClick={() => navigate(ROUTES.STREAMING_SOURCES)}
//               >
//                 <span className={styles.itemIcon}>
//                   <ConnectionsIcon />
//                 </span>
//                 <span className={styles.itemLabel}>Sources</span>
//               </div>
//               <div
//                 className={`${styles.item} ${sinksActive ? styles.itemActive : ""}`}
//                 onClick={() => navigate(ROUTES.STREAMING_SINKS)}
//               >
//                 <span className={styles.itemIcon}>
//                   <DestinationIcon />
//                 </span>
//                 <span className={styles.itemLabel}>Sinks</span>
//               </div>
//             </div>
//           </div>
//         </div>
//       )}
//     </div>
//   );
// };

// export default StreamingPipelinesSection;


// StreamingPipelinesSection.jsx
import { useState, useRef, useEffect } from 'react';
import { ROUTES } from '@/utils/constants';
import {
  StreamIcon, ChevronDown, ChevronRight,
  OverviewIcon, ConnectionsIcon, DestinationIcon,
} from '@/utils/icons';
import styles from './StreamingPipelinesSection.module.css';

const StreamingPipelinesSection = ({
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

  const isActive      = isOnDashboardWithTab && currentTab === 'stream';
  
  // Check if on streaming wizard routes
  const isInStreamingWizard = location.pathname.startsWith('/pipeline/');
  
  // Sources submenu should be active when:
  // - On the sources management page (/streaming/sources)
  // - In the streaming wizard during source-related steps
  const sourcesActive = 
    location.pathname === ROUTES.STREAMING_SOURCES ||
    location.pathname === ROUTES.CONNECTOR_SELECT ||
    location.pathname === ROUTES.SOURCE_SELECT ||
    location.pathname === ROUTES.SOURCE;
  
  // Sinks submenu should be active when:
  // - On the sinks management page (/streaming/sinks)
  // - In the streaming wizard during sink-related steps
  const sinksActive = 
    location.pathname === ROUTES.STREAMING_SINKS ||
    location.pathname === ROUTES.SINK_CONNECTOR_SELECT ||
    location.pathname === ROUTES.SINK_SELECT ||
    location.pathname === ROUTES.SINK;
  
  // Contract/Review/Deploy steps don't highlight any submenu specifically
  // But the parent Stream Pipelines section should still be highlighted
  const isInOtherWizardSteps = 
    location.pathname === ROUTES.CONTRACT_DEDUPE ||
    location.pathname === ROUTES.REVIEW ||
    location.pathname === ROUTES.DEPLOY;
  
  // Only highlight when explicitly on streaming pages, not when on batch tab
  const isParentActive = (isActive || sourcesActive || sinksActive || isInOtherWizardSteps) && currentTab !== 'batch';

  useEffect(() => {
    if (!collapsed && isParentActive) {
      setExpanded(true);
    } else if (!isParentActive) {
      setExpanded(false);
    }
  }, [collapsed, isParentActive]);

  const handleParentClick = () => {
    if (!collapsed) setExpanded((prev) => !prev);
    goDashTab('stream');
  };

  const parentCls = [
    styles.parent,
    (isParentActive || expanded) && styles.parentActive,
    collapsed && styles.parentCollapsed,
  ].filter(Boolean).join(' ');

  // Sub-items config — adding a new item = one line here
  const subItems = [
    { label: 'Overview', icon: <OverviewIcon />,    active: isActive,      onClick: () => goDashTab('stream') },
    { label: 'Sources',  icon: <ConnectionsIcon />, active: sourcesActive, onClick: () => navigate(ROUTES.STREAMING_SOURCES) },
    { label: 'Sinks',    icon: <DestinationIcon />, active: sinksActive,   onClick: () => navigate(ROUTES.STREAMING_SINKS) },
  ];

  return (
    <div className={styles.wrapper}>
      {/* ── Parent row ── */}
      <div className={parentCls} onClick={handleParentClick}>
        <span className={styles.icon}><StreamIcon /></span>
        {!collapsed && (
          <>
            <span className={styles.label}>Stream Pipelines</span>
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

export default StreamingPipelinesSection;