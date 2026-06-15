// import React from "react";
// import { Link } from "react-router-dom";
// import { Avatar, Dropdown, Flex, Layout, Space, Typography } from "antd";
// import { useSelector } from "react-redux";
// import {
//   selectAuthMethod,
//   selectGcpConnected,
//   selectUser,
// } from "../../features/auth/authSlice";
// import useAuth from "../../hooks/useAuth";
// import { ROUTES } from "../../utils/constants";
// import ThemeToggle from "../ui/ThemeToggle";
// import { EnvironmentSelector } from "../environment/EnvironmentSelector";
// import "../../styles/header.css";

// const { Header: AntHeader } = Layout;
// const { Text } = Typography;

// const GcpIcon = () => (
//   <svg viewBox="0 0 24 24" width="14" height="14" fill="none">
//     <path
//       d="M12 0C5.373 0 0 5.373 0 12s5.373 12 12 12 12-5.373 12-12S18.627 0 12 0z"
//       fill="#4285F4"
//     />
//     <path
//       d="M17.5 12c0-3.038-2.462-5.5-5.5-5.5S6.5 8.962 6.5 12s2.462 5.5 5.5 5.5 5.5-2.462 5.5-5.5z"
//       fill="white"
//     />
//     <path d="M12 9.5a2.5 2.5 0 100 5 2.5 2.5 0 000-5z" fill="#4285F4" />
//   </svg>
// );

// const Header = ({ sidebarCollapsed, onToggleSidebar }) => {
//   const user = useSelector(selectUser);
//   const gcpConnected = useSelector(selectGcpConnected);
//   const authMethod = useSelector(selectAuthMethod);
//   const { logout } = useAuth();

//   const userInitial = user?.name?.[0]?.toUpperCase() || "U";
//   const firstName = user?.name?.split(" ")[0] || "User";
//   const authLabel = authMethod === "google" ? "Google OAuth" : "Service Account";
//   const gcpLabel = authMethod === "google" ? "Google Auth" : "SA Connected";

//   const menuItems = [
//     {
//       key: "user_info",
//       disabled: true,
//       label: (
//         <Flex vertical gap={2}>
//           <Text strong className="db-user-name">{user?.name}</Text>
//           <Text type="secondary" className="db-user-method">{user?.email}</Text>
//         </Flex>
//       ),
//     },
//     { type: "divider" },
//     {
//       key: "logout",
//       label: <Text type="danger">Sign out</Text>,
//       onClick: logout,
//     },
//   ];

//   return (
//     <AntHeader
//       className="db-header"
//       style={{ left: sidebarCollapsed ? 64 : 240 }}
//     >
//       {/* Left: Logo / Title */}
//       {/* <Link to={ROUTES.PIPELINE_SELECT} className="db-header-logo-link"> */}
//       <Link to={ROUTES.DASHBOARD_V2} className="db-header-logo-link">
//         <Flex vertical>
//           <Text strong className="db-header-title">DataBridge</Text>
//           <Text className="db-header-subtitle">Pipeline Orchestrator</Text>
//         </Flex>
//       </Link>

//       {/* Right: Controls */}
//       <Space size={14} align="center">
//         {/* <EnvironmentSelector size="small" style={{ minWidth: 180 }} /> */}
        
//         <ThemeToggle />

//         {gcpConnected && (
//           <Flex align="center" gap={6} className="db-gcp-chip">
//             <span className="db-gcp-dot" />
//             <GcpIcon />
//             <Text className="db-gcp-label">{gcpLabel}</Text>
//           </Flex>
//         )}

//         <Dropdown
//           menu={{ items: menuItems, className: "db-user-menu" }}
//           placement="bottomRight"
//           trigger={["click"]}
//         >
//           <Flex align="center" gap={8} className="db-user-trigger">
//             <Avatar size={32} className="db-user-avatar">
//               {userInitial}
//             </Avatar>
//             <Flex vertical>
//               <Text strong className="db-user-name">{firstName}</Text>
//               <Text className="db-user-method">{authLabel}</Text>
//             </Flex>
//           </Flex>
//         </Dropdown>
//       </Space>
//     </AntHeader>
//   );
// };

// export default Header;

// Header.jsx
// Ant Design: Layout.Header, Avatar, Dropdown, Flex, Space, Typography
// Header is intentionally always dark — fixed dark values annotated
import { useMemo } from 'react';
import { Link } from 'react-router-dom';
import { Avatar, Dropdown, Flex, Layout, Space, Typography } from 'antd';
import { useSelector } from 'react-redux';
import {
  selectAuthMethod,
  selectGcpConnected,
  selectUser,
} from '@/features/auth/authSlice';
import useAuth from '@/hooks/useAuth';
import { ROUTES } from '@/utils/constants';
import ThemeToggle from '@/components/ui/ThemeToggle';
import styles from './Header.module.css';

const { Header: AntHeader } = Layout;
const { Text } = Typography;

// ── Auth label map ────────────────────────────────────────────
const AUTH_LABELS = {
  google:  { auth: 'Google OAuth',    gcp: 'Google Auth'   },
  default: { auth: 'Service Account', gcp: 'SA Connected'  },
};

// ── GCP icon (inline SVG — no asset file needed) ──────────────
const GcpIcon = () => (
  <svg viewBox="0 0 24 24" width="14" height="14" fill="none" aria-hidden="true">
    <circle cx="12" cy="12" r="12" fill="#4285F4" />
    <circle cx="12" cy="12" r="5.5" fill="#fff" />
    <circle cx="12" cy="12" r="2.5" fill="#4285F4" />
  </svg>
);

// ── GCP status chip ───────────────────────────────────────────
const GcpChip = ({ label }) => (
  <Flex align="center" gap={6} className={styles.gcpChip}>
    {/* dot — dynamic glow via inline style */}
    <span
      style={{
        width: 7,
        height: 7,
        borderRadius: '50%',
        flexShrink: 0,
        background: 'var(--color-success)',
        boxShadow: '0 0 7px var(--color-success-light)',
      }}
    />
    <GcpIcon />
    {/* Ant Typography.Text — no CSS class needed */}
    <Text
      style={{
        fontWeight: 600,
        whiteSpace: 'nowrap',
        color: 'var(--color-success)',
        fontSize: 11,
      }}
    >
      {label}
    </Text>
  </Flex>
);

// ── User dropdown ─────────────────────────────────────────────
const UserDropdown = ({ user, authLabel, onLogout }) => {
  const userInitial = user?.name?.[0]?.toUpperCase() ?? 'U';
  const firstName   = user?.name?.split(' ')[0] ?? 'User';

  const menuItems = useMemo(() => [
    {
      key: 'user_info',
      disabled: true,
      label: (
        // Ant Flex + Typography — no CSS needed
        <Flex vertical gap={2}>
          <Text strong style={{ color: '#fff', fontSize: 13 }}>
            {user?.name}
          </Text>
          <Text style={{ color: '#6b829a', fontSize: 11 }}>
            {user?.email}
          </Text>
        </Flex>
      ),
    },
    { type: 'divider' },
    {
      key: 'logout',
      label: <Text type="danger">Sign out</Text>,
      onClick: onLogout,
    },
  ], [user, onLogout]);

  return (
    // Ant Dropdown — styling via ConfigProvider tokens
    <Dropdown
      menu={{ items: menuItems }}
      placement="bottomRight"
      trigger={['click']}
    >
      {/* trigger area — hover state from Header.module.css */}
      <Flex align="center" gap={8} className={styles.userTrigger}>
        {/* Ant Avatar — gradient via inline style (dynamic, not theme-dependent) */}
        <Avatar
          size={32}
          style={{
            background: 'linear-gradient(135deg, #1a73e8, #00bcd4)',
            fontWeight: 700,
            fontSize: 13,
            flexShrink: 0,
          }}
        >
          {userInitial}
        </Avatar>

        {/* Ant Typography — no CSS class needed */}
        <Flex vertical>
          <Text strong style={{ color: '#fff', fontSize: 13, lineHeight: 1.2 }}>
            {firstName}
          </Text>
          <Text style={{ color: '#6b829a', fontSize: 11, lineHeight: 1.2 }}>
            {authLabel}
          </Text>
        </Flex>
      </Flex>
    </Dropdown>
  );
};

// ── Header ────────────────────────────────────────────────────
const Header = ({ sidebarCollapsed }) => {
  const user         = useSelector(selectUser);
  const gcpConnected = useSelector(selectGcpConnected);
  const authMethod   = useSelector(selectAuthMethod);
  const { logout }   = useAuth();

  const labels = AUTH_LABELS[authMethod] ?? AUTH_LABELS.default;

  return (
    // Ant Layout.Header — left offset set dynamically via inline style
    <AntHeader
      className={styles.header}
      style={{ left: sidebarCollapsed ? 64 : 250 }}
    >
      {/* Brand logo — React Router Link */}
      <Link to={ROUTES.DASHBOARD} className={styles.logoLink}>
        <Flex vertical>
          <Text
            strong
            style={{ fontSize: 18, color: 'var(--text-primary)', fontWeight: 700 }}
          >
            DataBridge
          </Text>
          <Text
            style={{
              fontSize: 11,
              letterSpacing: '0.08em',
              textTransform: 'uppercase',
              color: '#6b829a', // intentionally fixed dark — header is always dark
              lineHeight: 1.2,
            }}
          >
            Pipeline Orchestrator
          </Text>
        </Flex>
      </Link>

      {/* Right controls — Ant Space handles gap */}
      <Space size={14} align="center">
        <ThemeToggle />
        {gcpConnected && <GcpChip label={labels.gcp} />}
        <UserDropdown user={user} authLabel={labels.auth} onLogout={logout} />
      </Space>
    </AntHeader>
  );
};

export default Header;