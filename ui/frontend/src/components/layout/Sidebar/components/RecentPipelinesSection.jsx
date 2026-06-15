// import { ROUTES } from "../../../../utils/constants";
// import { getRecentStatus, timeAgo, STATUS_COLORS } from "../utils/pipelineUtils";
// import SectionHeader from "./SectionHeader";
// import styles from "./RecentPipelinesSection.module.css";

// const RecentPipelinesSection = ({ open, onToggle, recentPipelines, navigate }) => {
//   return (
//     <>
//       <div className={styles.divider} />
//       <SectionHeader label="RECENT" collapsed={false} open={open} onToggle={onToggle} />

//       {open && recentPipelines.length > 0 && (
//         <div className={styles.list}>
//           {recentPipelines.map((pipeline) => {
//             const status = getRecentStatus(pipeline);
//             const dotColor = STATUS_COLORS[status] || STATUS_COLORS.pending;
//             const name = pipeline.name || pipeline.pipeline_id || "Untitled";
//             const ago = timeAgo(pipeline.last_run_at || pipeline.created_at);

//             return (
//               <div
//                 key={pipeline.pipeline_id || pipeline.id}
//                 className={styles.item}
//                 onClick={() => navigate(`${ROUTES.OVERVIEW}?tab=${pipeline._pType}`)}
//               >
//                 <span className={styles.dot} style={{ background: dotColor }} />
//                 <div className={styles.text}>
//                   <div className={styles.name}>{name}</div>
//                   <div className={styles.meta}>
//                     {pipeline._pType} {ago && `· ${ago}`}
//                   </div>
//                 </div>
//               </div>
//             );
//           })}
//         </div>
//       )}

//       {open && recentPipelines.length === 0 && (
//         <div className={styles.empty}>No recent pipelines</div>
//       )}
//     </>
//   );
// };

// export default RecentPipelinesSection;


// RecentPipelinesSection.jsx
import { ROUTES } from '@/utils/constants';
import { getRecentStatus, timeAgo, STATUS_COLORS } from '../utils/pipelineUtils';
import SectionHeader from './SectionHeader';
import styles from './RecentPipelinesSection.module.css';

const RecentPipelinesSection = ({ open, onToggle, recentPipelines, navigate }) => (
  <>
    <div className={styles.divider} />
    <SectionHeader label="RECENT" collapsed={false} open={open} onToggle={onToggle} />

    {open && recentPipelines.length > 0 && (
      <div className={styles.list}>
        {recentPipelines.map((pipeline) => {
          const status   = getRecentStatus(pipeline);
          const dotColor = STATUS_COLORS[status] || STATUS_COLORS.pending;
          const name     = pipeline.name || pipeline.pipeline_id || 'Untitled';
          const ago      = timeAgo(pipeline.last_run_at || pipeline.created_at);

          return (
            <div
              key={pipeline.pipeline_id || pipeline.id}
              className={styles.item}
              onClick={() => navigate(`${ROUTES.OVERVIEW}?tab=${pipeline._pType}`)}
            >
              {/* dynamic color — inline style correct here */}
              <span className={styles.dot} style={{ background: dotColor }} />
              <div className={styles.text}>
                <div className={styles.name}>{name}</div>
                <div className={styles.meta}>
                  {pipeline._pType}{ago && ` · ${ago}`}
                </div>
              </div>
            </div>
          );
        })}
      </div>
    )}

    {open && recentPipelines.length === 0 && (
      <div className={styles.empty}>No recent pipelines</div>
    )}
  </>
);

export default RecentPipelinesSection;
