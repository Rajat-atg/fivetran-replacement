import { STATUS_COLORS } from "../constants/connectionConstants";
import { getStatusName } from "../utils/connectionUtils";

const ConnectionStatusBadge = ({ status }) => {
  const statusName = getStatusName(status, STATUS_COLORS);
  const colors = STATUS_COLORS[statusName];

  return (
    <span
      className="batch-connection-status"
      style={{
        background: colors.bg,
        color: colors.text,
        border: `1px solid ${colors.border}`,
      }}
    >
      <span
        className="batch-connection-status-dot"
        style={{ background: colors.dot }}
      />
      {statusName}
    </span>
  );
};

export default ConnectionStatusBadge;
