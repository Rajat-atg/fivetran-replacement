import { useState } from 'react';
import { Outlet } from 'react-router-dom';
import { Layout } from 'antd';
import Header from './Header';
import Sidebar from './Sidebar/index';

const { Header: AntHeader, Content } = Layout;

const AppLayout = () => {
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const toggle = () => setSidebarCollapsed((prev) => !prev);

  return (
    <Layout style={{ height: '100vh', background: 'linear-gradient(56deg, #030304 0%, #090d13 50%, #0b162a 100%)' }}>

      {/* Fixed sidebar */}
      <Sidebar collapsed={sidebarCollapsed} onToggle={toggle} />

      {/* Main column — flex column so header + content stack naturally */}
      <Layout
        style={{
          marginLeft: sidebarCollapsed ? 64 : 250,
          transition: 'margin-left 0.25s ease',
          background: 'transparent',
          display: 'flex',
          flexDirection: 'column',
          height: '100vh',        // full viewport height
          overflow: 'hidden',     // prevent double scrollbars
        }}
      >
        {/* Header — fixed height, no margin tricks needed */}
        <Header sidebarCollapsed={sidebarCollapsed} onToggle={toggle} />

        {/* Content — fills remaining height and scrolls internally */}
        <Content
          style={{
            flex: 1,              // takes all remaining space below header
            overflowY: 'auto',    // scroll happens here, not on body
            background: 'transparent',
          }}
        >
          <Outlet />
        </Content>
      </Layout>
    </Layout>
  );
};

export default AppLayout;