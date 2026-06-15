// import { BoltIcon } from "../../../../utils/icons";
// import styles from "./SidebarLogo.module.css";

// const TIDE_LOGO = "https://web-assets.tide.co/assets/images/logo/Tide_Logo_White_RGB.svg";

// const SidebarLogo = ({ collapsed }) => {
//   return (
//     <div className={`${styles.logo} ${collapsed ? styles.collapsed : ""}`}>
//       {collapsed ? (
//         <div className={styles.bolt}>
//           <BoltIcon />
//         </div>
//       ) : (
//         <img src={TIDE_LOGO} alt="Tide" className={styles.logoImg} />
//       )}
//     </div>
//   );
// };

// export default SidebarLogo;

// SidebarLogo.jsx
import { BoltIcon } from '@/utils/icons';
import styles from './SidebarLogo.module.css';

const TIDE_LOGO = 'https://web-assets.tide.co/assets/images/logo/Tide_Logo_White_RGB.svg';

const SidebarLogo = ({ collapsed }) => (
  <div className={`${styles.logo} ${collapsed ? styles.logoCollapsed : ''}`}>
    {collapsed
      ? <div className={styles.bolt}><BoltIcon /></div>
      : <img src={TIDE_LOGO} alt="Tide" className={styles.logoImg} />
    }
  </div>
);

export default SidebarLogo;