// import styles from "./Badge.module.css";

// const Badge = ({ count, color = "var(--color-primary)" }) => {
//   if (!count && count !== 0) return null;

//   return (
//     <span className={styles.badge} style={{ background: color }}>
//       {count}
//     </span>
//   );
// };

// export default Badge;


// Badge.jsx
import styles from './Badge.module.css';

const Badge = ({ count, color = 'var(--color-primary)' }) => {
  if (!count && count !== 0) return null;

  return (
    <span className={styles.badge} style={{ background: color }}>
      {count}
    </span>
  );
};

export default Badge;