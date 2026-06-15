import { PlusOutlined } from "@ant-design/icons";

const AddConnectorCard = ({ onClick }) => (
  <div className="connector-card connector-card--add" onClick={onClick}>
    <PlusOutlined className="connector-card__add-icon" />
    <span className="connector-card__add-label">New connector</span>
  </div>
);

export default AddConnectorCard;
