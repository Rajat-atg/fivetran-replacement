import { Card } from "antd";

const AppCard = ({ className = "", ...props }) => (
  <Card className={`dashboard__card ${className}`.trim()} {...props} />
);

export default AppCard;
