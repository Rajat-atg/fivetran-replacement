// import { ChevronDown, ChevronRight } from "../../../../utils/icons";
// import styles from "./SectionHeader.module.css";

// const SectionHeader = ({ label, collapsed, open, onToggle, chevron = true }) => {
//   if (collapsed) {
//     return <div className={styles.divider} />;
//   }

//   return (
//     <div className={styles.header} onClick={onToggle}>
//       <span className={styles.label}>{label}</span>
//       {chevron && (
//         <span className={styles.chevron}>
//           {open ? <ChevronDown /> : <ChevronRight />}
//         </span>
//       )}
//     </div>
//   );
// };

// export default SectionHeader;


// SectionHeader.jsx — pure custom divs, mixins for all styling
import { ChevronDown, ChevronRight } from '@/utils/icons';
import styles from './SectionHeader.module.css';

const SectionHeader = ({ label, collapsed, open, onToggle, chevron = true }) => {
  // Collapsed → show divider only (Ant Divider would work too but adds margin overhead)
  if (collapsed) return <div className={styles.divider} />;

  return (
    <div className={styles.header} onClick={onToggle}>
      <span className={styles.label}>{label}</span>
      {chevron && (
        <span className={styles.chevron}>
          {open ? <ChevronDown /> : <ChevronRight />}
        </span>
      )}
    </div>
  );
};

export default SectionHeader;