import { useEffect, useState } from "react";
import { useNavigate, Link } from "react-router-dom";
import { useSelector } from "react-redux";
import {
  Button,
  Form,
  Input,
  Tabs,
  Divider,
  Typography,
  Alert,
} from "antd";
import {
  MailOutlined,
  LockOutlined,
  UserOutlined,
  ArrowRightOutlined,
} from "@ant-design/icons";

import { selectIsAuthenticated, selectAuthError } from "../authSlice";
import useAuth from "@/hooks/useAuth";
import { ROUTES } from "@/utils/constants";
import "@/styles/loginPage.css";
import "./SignupPage.css";

const { Title, Text } = Typography;

/* ── SVG Icons ─────────────────────────────────────────────── */
const GoogleLogo = () => (
  <svg viewBox="0 0 24 24" width="18" height="18" className="signup-icon">
    <path d="M22.56 12.25c0-.78-.07-1.53-.2-2.25H12v4.26h5.92c-.26 1.37-1.04 2.53-2.21 3.31v2.77h3.57c2.08-1.92 3.28-4.74 3.28-8.09z" fill="#4285F4" />
    <path d="M12 23c2.97 0 5.46-.98 7.28-2.66l-3.57-2.77c-.98.66-2.23 1.06-3.71 1.06-2.86 0-5.29-1.93-6.16-4.53H2.18v2.84C3.99 20.53 7.7 23 12 23z" fill="#34A853" />
    <path d="M5.84 14.09c-.22-.66-.35-1.36-.35-2.09s.13-1.43.35-2.09V7.07H2.18C1.43 8.55 1 10.22 1 12s.43 3.45 1.18 4.93l2.85-2.22.81-.62z" fill="#FBBC05" />
    <path d="M12 5.38c1.62 0 3.06.56 4.21 1.64l3.15-3.15C17.45 2.09 14.97 1 12 1 7.7 1 3.99 3.47 2.18 7.07l3.66 2.84c.87-2.6 3.3-4.53 6.16-4.53z" fill="#EA4335" />
  </svg>
);

const TIDE_LOGO_URL = "https://web-assets.tide.co/assets/images/logo/Tide_Logo_White_RGB.svg";

const AwsIcon = () => (
  <svg width="18" height="18" viewBox="0 0 24 24" fill="none">
    <path
      d="M6.34 13.32c0 .2.02.36.06.49.04.12.1.25.17.4a.26.26 0 01.04.14c0 .06-.04.12-.12.18l-.4.27a.32.32 0 01-.16.06c-.06 0-.12-.03-.18-.08a2.5 2.5 0 01-.22-.28 4.6 4.6 0 01-.18-.35c-.45.54-1.02.81-1.71.81-.49 0-.88-.14-1.16-.42-.28-.28-.43-.65-.43-1.12 0-.5.18-.9.53-1.2.35-.3.83-.45 1.43-.45.2 0 .4.02.62.04.22.03.44.07.67.12v-.43c0-.44-.09-.75-.27-.93-.19-.18-.5-.27-.95-.27-.2 0-.41.02-.63.07-.22.05-.43.12-.63.19a1.66 1.66 0 01-.2.07.36.36 0 01-.09.01c-.08 0-.11-.06-.11-.17v-.27c0-.09.01-.15.04-.19.03-.04.08-.08.15-.12.2-.1.45-.19.73-.26.28-.08.59-.11.91-.11.7 0 1.2.16 1.52.48.32.32.48.8.48 1.45v1.91zm-2.36.88c.19 0 .39-.03.6-.1.21-.07.4-.19.55-.35.09-.11.16-.23.19-.36.03-.13.05-.29.05-.48v-.23c-.17-.04-.35-.07-.54-.09a4.4 4.4 0 00-.55-.03c-.39 0-.68.08-.87.24-.19.16-.28.39-.28.68 0 .28.07.48.22.63.14.14.35.09.63.09zm4.69.61c-.09 0-.15-.02-.19-.05-.04-.03-.07-.09-.1-.18L7.14 9.44a.76.76 0 01-.04-.19c0-.08.04-.11.12-.11h.47c.09 0 .15.02.19.05.04.03.07.09.09.18l.84 3.32.78-3.32c.02-.09.05-.15.09-.18.04-.03.1-.05.19-.05h.39c.09 0 .15.02.19.05.04.03.07.09.09.18l.79 3.36.87-3.36c.03-.09.06-.15.09-.18.04-.03.1-.05.19-.05h.44c.08 0 .12.03.12.11a.56.56 0 01-.03.13l-.01.06-1.21 3.49c-.03.09-.06.15-.1.18-.04.03-.1.05-.19.05h-.41c-.09 0-.15-.02-.19-.05-.04-.03-.07-.09-.09-.19l-.78-3.23-.77 3.23c-.02.1-.05.16-.09.19-.04.03-.1.05-.19.05h-.41zm6.43.13c-.25 0-.5-.03-.74-.08a4.3 4.3 0 01-.55-.18.72.72 0 01-.15-.14.35.35 0 01-.03-.14v-.28c0-.11.04-.17.13-.17a.32.32 0 01.1.02c.03.01.08.03.14.05.19.08.39.15.61.19.22.04.45.07.67.07.36 0 .63-.06.82-.18.19-.12.29-.3.29-.52 0-.15-.05-.28-.15-.39-.1-.1-.29-.2-.56-.29l-.79-.25c-.4-.13-.7-.31-.88-.56a1.33 1.33 0 01-.28-.82c0-.24.05-.45.15-.63.1-.18.24-.34.42-.47.18-.13.38-.23.6-.3.23-.07.47-.1.71-.1.12 0 .26.01.39.02.13.02.25.04.37.07.11.03.21.06.31.1.1.04.17.08.23.12.07.05.13.1.16.15a.35.35 0 01.05.2v.26c0 .11-.04.17-.12.17a.57.57 0 01-.2-.06 2.45 2.45 0 00-1.01-.21c-.32 0-.58.05-.76.16-.18.11-.27.28-.27.51 0 .15.06.28.16.39.11.1.31.21.61.3l.78.25c.4.12.68.3.85.53.17.22.25.48.25.77 0 .24-.05.46-.14.65-.1.19-.24.36-.41.5-.18.14-.39.25-.63.32-.25.08-.52.11-.8.11z"
      fill="#FF9900"
    />
  </svg>
);

const GcpIcon = () => (
  <svg width="18" height="18" viewBox="0 0 24 24" fill="none">
    <path d="M12 5.69l4.91 4.91-4.91 4.91L7.09 10.6 12 5.69zM12 2L4 10l8 8 8-8-8-8z" fill="#4285F4" />
    <path d="M12 15.51L7.09 10.6 4 13.69 12 21.69l8-8-3.09-3.09L12 15.51z" fill="#34A853" />
  </svg>
);

const TerraformIcon = () => (
  <svg width="18" height="18" viewBox="0 0 24 24" fill="none">
    <path d="M9 3.6L15.6 7.4v7.2L9 18.4V3.6z" fill="#5C4EE5" />
    <path d="M16.8 7.4L23.4 11.2v7.2L16.8 18.4V7.4z" fill="#4040B2" />
    <path d="M0.6 7.4L7.2 11.2v7.2L0.6 18.4V7.4z" fill="#5C4EE5" opacity="0.65" />
    <path d="M9 20.4L15.6 24v-5.6L9 14.8v5.6z" fill="#5C4EE5" opacity="0.85" />
  </svg>
);

/* ── Pipeline Step ──────────────────────────────────────────── */
const PipelineStep = ({ icon, title, description, showLine }) => (
  <div className="db-step">
    {showLine && <div className="db-step-line" />}
    <div className="db-step-icon">{icon}</div>
    <div>
      <div className="db-step-title">{title}</div>
      <p className="db-step-desc">{description}</p>
    </div>
  </div>
);

/* ── Email / Password Signup Form ──────────────────────────────────── */
const SignupForm = ({ onSubmit, loading, signupError }) => {
  const [form] = Form.useForm();

  const handleFinish = (values) => {
    if (onSubmit) onSubmit(values);
  };

  return (
    <Form
      form={form}
      layout="vertical"
      onFinish={handleFinish}
      className="db-form"
      requiredMark={false}
    >
      {signupError && (
        <Alert
          message={signupError}
          type="error"
          showIcon
          className="signup-error-alert"
          closable
        />
      )}

      <Form.Item
        label="Full Name"
        name="name"
        rules={[
          { required: true, message: "Please enter your full name." },
        ]}
      >
        <Input
          className="db-input-wrap"
          prefix={<UserOutlined />}
          placeholder="John Doe"
          autoComplete="name"
          size="large"
        />
      </Form.Item>

      <Form.Item
        label="Email"
        name="email"
        rules={[
          { required: true, message: "Please enter your email." },
          { type: "email", message: "Enter a valid email address." },
        ]}
      >
        <Input
          className="db-input-wrap"
          prefix={<MailOutlined />}
          placeholder="you@company.com"
          autoComplete="email"
          size="large"
        />
      </Form.Item>

      <Form.Item
        label="Password"
        name="password"
        rules={[
          { required: true, message: "Password cannot be empty." },
          { min: 8, message: "Password must be at least 8 characters." },
        ]}
      >
        <Input.Password
          className="db-input-password"
          prefix={<LockOutlined />}
          placeholder="Create a strong password"
          autoComplete="new-password"
          size="large"
        />
      </Form.Item>

      <Form.Item
        label="Confirm Password"
        name="confirmPassword"
        dependencies={['password']}
        rules={[
          { required: true, message: "Please confirm your password." },
          ({ getFieldValue }) => ({
            validator(_, value) {
              if (!value || getFieldValue('password') === value) {
                return Promise.resolve();
              }
              return Promise.reject(new Error('Passwords do not match.'));
            },
          }),
        ]}
      >
        <Input.Password
          className="db-input-password"
          prefix={<LockOutlined />}
          placeholder="Re-enter your password"
          autoComplete="new-password"
          size="large"
        />
      </Form.Item>

      <Form.Item className="signup-submit-item">
        <Button
          htmlType="submit"
          loading={loading}
          className="db-btn-primary db-btn-sa"
          icon={!loading && <ArrowRightOutlined />}
          iconPosition="end"
        >
          {loading ? "Creating account…" : "Create Account"}
        </Button>
      </Form.Item>
    </Form>
  );
};

/* ── Signup Page ─────────────────────────────────────────────── */
const SignupPage = () => {
  const navigate = useNavigate();
  const isAuthenticated = useSelector(selectIsAuthenticated);
  const authError = useSelector(selectAuthError);
  const { loginWithGoogle, signupWithEmail, loginWithOkta, loading } = useAuth();
  const [localSignupError, setLocalSignupError] = useState(null);

  /* Redirect if already authenticated */
  useEffect(() => {
    if (isAuthenticated) navigate(ROUTES.DASHBOARD, { replace: true });
  }, [isAuthenticated, navigate]);

  const handleEmailSignup = (values) => {
    setLocalSignupError(null);
    signupWithEmail(values.email, values.password, values.name);
  };

  const tabItems = [
    {
      key: "email",
      children: (
        <SignupForm onSubmit={handleEmailSignup} loading={loading} signupError={authError || localSignupError} />
      ),
    },
  ];

  return (
    <div className="db-login-page">
      {/* ── Background ─────────────────────────────────── */}
      <div className="db-bg">
        <div className="db-bg-gradient" />
        <div className="db-bg-grid" />
        <div className="db-bg-orb db-bg-orb-1" />
        <div className="db-bg-orb db-bg-orb-2" />
        <div className="db-bg-orb db-bg-orb-3" />
      </div>

      {/* ── Left Panel ─────────────────────────────────── */}
      <div className="db-left-panel">
        {/* Brand */}
        <div className="db-brand-row">
          <img
            src={TIDE_LOGO_URL}
            alt="Atgeir Solutions"
            className="db-brand-logo"
          />
        </div>

        {/* Hero copy */}
        <div className="db-hero-eyebrow">
          <span className="db-eyebrow-dot" />
          GCP-Powered · Real-time Streaming
        </div>

        <Title className="db-hero-title">
          Move Data.<br />
          <span className="db-accent">Without the Friction.</span>
        </Title>

        <Text className="db-hero-subtitle">
          Orchestrate end-to-end data pipelines from AWS SQS to Google
          BigQuery or Pub/Sub — deployed via Terraform, monitored in real time.
        </Text>

        {/* Pipeline steps */}
        <div className="db-steps">
          <PipelineStep
            icon={<AwsIcon />}
            title="1 · Connect Source"
            description="Link your AWS SQS queue with access key, secret, region & queue URL."
            showLine
          />
          <PipelineStep
            icon={<GcpIcon />}
            title="2 · Configure Sink"
            description="Choose BigQuery (dataset & table) or Google Pub/Sub (project & topic)."
            showLine
          />
          <PipelineStep
            icon={<TerraformIcon />}
            title="3 · Deploy Pipeline"
            description="Terraform runs automatically. Monitor deployment status in real time."
            showLine={false}
          />
        </div>
      </div>

      {/* ── Panel Divider ───────────────────────────────── */}
      <div className="db-panel-divider" />

      {/* ── Right Panel ────────────────────────────────── */}
      <div className="db-right-panel">
        <div className="db-login-card">
          {/* Card header */}
          <div className="db-card-header">
            <div className="db-secure-chip">
              <svg width="7" height="7" viewBox="0 0 8 8">
                <circle cx="4" cy="4" r="4" fill="#00BCD4" />
              </svg>
              Secure Auth · GCP Integrated
            </div>
            <Title level={3} className="db-card-title">
              Create your account
            </Title>
            <Text className="db-card-subtitle">
              Sign up to start building data pipelines
            </Text>
          </div>

          {/* Google OAuth */}
          <Button
            className="db-btn-google"
            icon={<GoogleLogo />}
            onClick={loginWithGoogle}
            loading={loading}
            block
          >
            {loading ? "Authenticating…" : "Sign up with Google"}
          </Button>

          <Button
            className="db-btn-google login-okta-button"
            onClick={loginWithOkta}
            loading={loading}
            block
          >
            {loading ? "Authenticating…" : "Sign up with Okta"}
          </Button>

          {/* Divider */}
          <Divider className="db-or-divider" plain>
            or
          </Divider>

          {/* Email Signup Form */}
          <Tabs
            defaultActiveKey="email"
            items={tabItems}
            className="db-auth-tabs"
            animated={{ tabPane: true }}
          />

          {/* Footer */}
          <div className="db-card-footer">
            <Text className="db-footer-text">
              By signing up you agree to the{" "}
              <a href="#" className="db-footer-link">
                Terms of Service
              </a>{" "}
              and{" "}
              <a href="#" className="db-footer-link">
                Privacy Policy
              </a>
            </Text>
            <Text className="db-footer-text">
              Already have an account?{" "}
              <Link to={ROUTES.LOGIN} className="db-footer-link db-signup-link">
                Sign in
              </Link>
            </Text>
          </div>
        </div>
      </div>
    </div>
  );
};

export default SignupPage;
