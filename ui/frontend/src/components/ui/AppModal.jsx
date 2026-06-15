import { Modal } from "antd";

const AppModal = ({ children, ...props }) => (
  <Modal {...props}>
    {children}
  </Modal>
);

AppModal.confirm = ({
  title,
  content,
  okText = "Confirm",
  okType = "primary",
  cancelText = "Cancel",
  onOk,
  danger = false,
}) =>
  Modal.confirm({
    title,
    content,
    okText,
    okType: danger ? "danger" : okType,
    cancelText,
    onOk,
  });

export default AppModal;
