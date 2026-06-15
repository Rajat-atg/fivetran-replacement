/**
 * Demo / POC fixed credentials.
 * ⚠️  Replace with real auth before production.
 */
export const DEMO_CREDENTIALS = [
    {
        email: "admin@atgeir.com",
        password: "Atgeir@2025",
        name: "Admin User",
    },
    {
        email: "demo@atgeir.com",
        password: "Demo@1234",
        name: "Demo User",
    },
];

/** Key used to flag an active demo session in localStorage */
export const DEMO_SESSION_KEY = "demo_session";

/** Key used to persist a Google OAuth user profile in localStorage */
export const GOOGLE_SESSION_KEY = "google_session";

