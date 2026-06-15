// import { Tooltip } from "antd";
// import Badge from "./Badge";
// import styles from "./NavItem.module.css";

// const NavItem = ({
//   icon,
//   label,
//   badge,
//   badgeColor,
//   active,
//   onClick,
//   collapsed,
//   indent = false,
// }) => {
//   const className = [
//     styles.item,
//     active && styles.active,
//     collapsed && styles.collapsed,
//     indent && styles.indented,
//   ]
//     .filter(Boolean)
//     .join(" ");

//   const content = (
//     <div className={className} onClick={onClick}>
//       <span className={styles.icon}>{icon}</span>
//       {!collapsed && (
//         <>
//           <span className={styles.label}>{label}</span>
//           {badge !== undefined && badge !== null && (
//             <Badge count={badge} color={badgeColor} />
//           )}
//         </>
//       )}
//     </div>
//   );

//   return collapsed ? (
//     <Tooltip title={label} placement="right">
//       {content}
//     </Tooltip>
//   ) : (
//     content
//   );
// };

// export default NavItem;


// NavItem.jsx — Ant Design Tooltip, mixins for all styling
import { Tooltip } from 'antd';
import styles from './NavItem.module.css';

const NavItem = ({
  icon,
  label,
  badge,
  badgeColor,
  active,
  onClick,
  collapsed,
  indent = false,
}) => {
  const cls = [
    styles.item,
    active    && styles.active,
    collapsed && styles.collapsed,
    indent    && styles.indented,
  ].filter(Boolean).join(' ');

  const content = (
    <div className={cls} onClick={onClick}>
      <span className={`${styles.icon} ${active ? styles.iconActive : ''}`}>
        {icon}
      </span>
      {!collapsed && (
        <>
          <span className={styles.label}>{label}</span>
          {badge != null && (
            // dynamic color from prop — inline style fine here
            <span
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                justifyContent: 'center',
                minWidth: 18,
                height: 18,
                borderRadius: 9,
                fontSize: 'var(--font-size-xs)',
                fontWeight: 'var(--font-weight-bold)',
                color: 'var(--color-white)',
                padding: '0 5px',
                marginLeft: 'auto',
                background: badgeColor || 'var(--color-primary)',
              }}
            >
              {badge}
            </span>
          )}
        </>
      )}
    </div>
  );

  // Ant Design Tooltip — no CSS needed, uses ConfigProvider tokens
  return collapsed
    ? <Tooltip title={label} placement="right">{content}</Tooltip>
    : content;
};

export default NavItem;